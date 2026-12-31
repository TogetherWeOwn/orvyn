use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::Mutex,
    time::Instant,
};

use nzb_fuzz_harness::{
    corpus, fuzz_nntp, fuzz_nzb, fuzz_par2, fuzz_pipeline, fuzz_rar, fuzz_sevenz, fuzz_tar,
    fuzz_yenc, fuzz_zip, CountingAlloc,
};
use zip::{write::SimpleFileOptions, ZipWriter};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

static SERIAL: Mutex<()> = Mutex::new(());

fn replay_saved_inputs(
    corpus_root: &Path,
    regressions_root: &Path,
    name: &str,
    func: impl FnMut(&[u8]),
) -> usize {
    let bundle = corpus_root.join(format!("{name}.zip"));
    assert!(
        bundle.is_file(),
        "required saved corpus bundle is missing: {}",
        bundle.display()
    );
    corpus::for_each_input(corpus_root, regressions_root, name, func)
}

fn replay_target(name: &str, func: fn(&[u8])) {
    // CountingAlloc tracks process-wide live heap bytes, so serialize target replays
    // to measure each target's peak memory against the Worker limit without cross-talk.
    let _guard = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fuzz_dir = manifest_dir
        .parent()
        .unwrap_or_else(|| panic!("missing fuzz dir"));
    let started = Instant::now();
    let count = replay_saved_inputs(
        &fuzz_dir.join("corpus"),
        &fuzz_dir.join("regressions"),
        name,
        func,
    );
    assert!(
        count > 0,
        "fuzz target {name} has no saved corpus inputs to replay"
    );
    assert!(
        started.elapsed().as_secs() < 55,
        "replay of {name} ({count} inputs) took {:.1?}, exceeding CI budget",
        started.elapsed()
    );
}

#[test]
fn replay_nzb() {
    replay_target("nzb", fuzz_nzb);
}

#[test]
fn replay_yenc() {
    replay_target("yenc", fuzz_yenc);
}

#[test]
fn replay_nntp() {
    replay_target("nntp", fuzz_nntp);
}

#[test]
fn replay_par2() {
    replay_target("par2", fuzz_par2);
}

#[test]
fn replay_rar() {
    replay_target("rar", fuzz_rar);
}

#[test]
fn replay_sevenz() {
    replay_target("sevenz", fuzz_sevenz);
}

#[test]
fn replay_zip() {
    replay_target("zip", fuzz_zip);
}

#[test]
fn replay_tar() {
    replay_target("tar", fuzz_tar);
}

#[test]
fn replay_pipeline() {
    replay_target("pipeline", fuzz_pipeline);
}

#[test]
fn replay_cli_rejects_unknown_target_and_malformed_flags() {
    let bin = env!("CARGO_BIN_EXE_replay");
    for args in [
        &["rra"][..],
        &["--corpus"][..],
        &["--unpack"][..],
        &["--unknown", "nzb"][..],
        &["nzb", "--corpus"][..],
    ] {
        let output = Command::new(bin)
            .args(args)
            .output()
            .unwrap_or_else(|e| panic!("failed to run replay {args:?}: {e}"));
        assert!(
            !output.status.success(),
            "replay {args:?} unexpectedly exited with {}",
            output.status
        );
    }
}

fn scratch_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    if dir.exists() {
        fs::remove_dir_all(&dir).unwrap_or_else(|e| panic!("clear {}: {e}", dir.display()));
    }
    fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("mkdir {}: {e}", dir.display()));
    dir
}

fn replay_with_corpus(corpus: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_replay"))
        .arg("--corpus")
        .arg(corpus)
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("failed to run replay {args:?}: {e}"))
}

fn write_bundle(path: &Path, names: &[&str]) {
    let file = File::create(path).unwrap_or_else(|e| panic!("create {}: {e}", path.display()));
    let mut bundle = ZipWriter::new(file);
    for name in names {
        bundle
            .start_file(*name, SimpleFileOptions::default())
            .unwrap_or_else(|e| panic!("start {name}: {e}"));
        bundle
            .write_all(name.as_bytes())
            .unwrap_or_else(|e| panic!("write {name}: {e}"));
    }
    bundle
        .finish()
        .unwrap_or_else(|e| panic!("finish {}: {e}", path.display()));
}

#[test]
fn replay_cli_rejects_missing_corpus_dir() {
    let dir = scratch_dir("missing-corpus");
    let missing = dir.join("nope");
    let dest = dir.join("out");
    let dest = dest.to_string_lossy();
    for args in [&["nzb"][..], &[][..], &["--unpack", &dest][..]] {
        let output = replay_with_corpus(&missing, args);
        assert!(
            !output.status.success(),
            "replay {args:?} accepted a missing corpus directory"
        );
    }
}

#[test]
fn replay_cli_fails_when_saved_inputs_cannot_be_listed() {
    let dir = scratch_dir("unlistable-corpus");
    // The bundle alone replays fine, so only the unreadable loose inputs can fail the run.
    write_bundle(&dir.join("nzb.zip"), &["seed"]);
    assert!(replay_with_corpus(&dir, &["nzb"]).status.success());
    fs::write(dir.join("nzb"), b"not a directory").unwrap_or_else(|e| panic!("write: {e}"));
    assert!(!replay_with_corpus(&dir, &["nzb"]).status.success());
}

#[test]
fn unpack_rejects_entries_that_share_a_file_name() {
    let dir = scratch_dir("colliding-bundle");
    let dest = dir.join("out");
    let dest_arg = dest.to_string_lossy();
    write_bundle(&dir.join("nzb.zip"), &["a/seed", "b/other"]);
    assert!(replay_with_corpus(&dir, &["--unpack", &dest_arg])
        .status
        .success());
    write_bundle(&dir.join("nzb.zip"), &["a/seed", "b/seed"]);
    assert!(!replay_with_corpus(&dir, &["--unpack", &dest_arg])
        .status
        .success());
    let kept = fs::read(dest.join("nzb/seed")).unwrap_or_else(|e| panic!("read seed: {e}"));
    assert_eq!(kept, b"a/seed", "the second entry replaced the first");
}

#[test]
fn repository_replay_requires_each_saved_bundle() {
    let dir = scratch_dir("required-saved-bundles");
    let corpus_root = dir.join("corpus");
    let regressions_root = dir.join("regressions");
    let targets = [
        "nzb", "yenc", "nntp", "par2", "rar", "sevenz", "zip", "tar", "pipeline",
    ];
    for target in targets {
        let loose = corpus_root.join(target);
        let regressions = regressions_root.join(target);
        fs::create_dir_all(&loose).expect("prepare corpus replay fixture");
        fs::create_dir_all(&regressions).expect("prepare corpus replay fixture");
        fs::write(loose.join("input"), b"loose").expect("prepare corpus replay fixture");
        fs::write(regressions.join("input"), b"regression").expect("prepare corpus replay fixture");
        write_bundle(&corpus_root.join(format!("{target}.zip")), &["seed"]);
        let mut inputs = Vec::new();
        replay_saved_inputs(&corpus_root, &regressions_root, target, |input| {
            inputs.push(input.to_vec());
        });
        inputs.sort();
        assert_eq!(
            inputs,
            [b"loose".to_vec(), b"regression".to_vec(), b"seed".to_vec()]
        );
    }
    for target in targets {
        let bundle = corpus_root.join(format!("{target}.zip"));
        let held = bundle.with_extension("held");
        fs::rename(&bundle, &held).expect("prepare corpus replay fixture");
        let result = std::panic::catch_unwind(|| {
            replay_saved_inputs(&corpus_root, &regressions_root, target, |_| {});
        });
        fs::rename(&held, &bundle).expect("prepare corpus replay fixture");
        let error = result.expect_err("replay passed without its saved bundle");
        let message = error.downcast_ref::<String>().expect("a path diagnostic");
        assert!(message.contains(&bundle.display().to_string()), "{message}");
    }
}
