use std::{path::PathBuf, process::Command, sync::Mutex, time::Instant};

use nzb_fuzz_harness::{
    corpus, fuzz_nntp, fuzz_nzb, fuzz_par2, fuzz_pipeline, fuzz_rar, fuzz_sevenz, fuzz_tar,
    fuzz_yenc, fuzz_zip, CountingAlloc,
};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

static SERIAL: Mutex<()> = Mutex::new(());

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
    let count = corpus::for_each_input(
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
