#![allow(
    clippy::print_stdout,
    reason = "CLI replay runner prints summary statistics"
)]
#![allow(clippy::print_stderr, reason = "CLI replay runner prints usage errors")]

use std::{
    fs,
    path::{Path, PathBuf},
    time::Instant,
};

use nzb_fuzz_harness::{
    corpus, fuzz_nntp, fuzz_nzb, fuzz_par2, fuzz_pipeline, fuzz_rar, fuzz_sevenz, fuzz_tar,
    fuzz_yenc, fuzz_zip, CountingAlloc,
};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

type TargetFn = fn(&[u8]);

fn targets() -> [(&'static str, TargetFn); 9] {
    [
        ("nzb", fuzz_nzb),
        ("yenc", fuzz_yenc),
        ("nntp", fuzz_nntp),
        ("par2", fuzz_par2),
        ("rar", fuzz_rar),
        ("sevenz", fuzz_sevenz),
        ("zip", fuzz_zip),
        ("tar", fuzz_tar),
        ("pipeline", fuzz_pipeline),
    ]
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fuzz_dir = manifest_dir
        .parent()
        .unwrap_or_else(|| panic!("missing fuzz dir"));

    let mut corpus_root = fuzz_dir.join("corpus");
    let regressions_root = fuzz_dir.join("regressions");
    let mut filter: Option<String> = None;
    let mut idx = 0;
    while idx < args.len() {
        if args[idx] == "--corpus" && idx + 1 < args.len() {
            corpus_root = PathBuf::from(&args[idx + 1]);
            idx += 2;
        } else if args[idx] == "--unpack" && idx + 1 < args.len() {
            let dest = PathBuf::from(&args[idx + 1]);
            let mut total = 0usize;
            for (name, _) in targets() {
                let n = corpus::unpack_bundle(&corpus_root, name, &dest);
                println!(
                    "unpacked {name:10} {n:5} files -> {}",
                    dest.join(name).display()
                );
                total += n;
            }
            println!("TOTAL unpacked {total} files");
            return;
        } else if args.len() == 2 && !args[0].starts_with("--") {
            let target_name = &args[0];
            let input_path = Path::new(&args[1]);
            let (_, func) = targets()
                .into_iter()
                .find(|(name, _)| *name == target_name)
                .unwrap_or_else(|| panic!("unknown target: {target_name}"));
            let bytes = fs::read(input_path)
                .unwrap_or_else(|e| panic!("failed to read {}: {e}", input_path.display()));
            let start = Instant::now();
            func(&bytes);
            println!(
                "{target_name}: replayed {} ({} bytes) in {:.2?}",
                input_path.display(),
                bytes.len(),
                start.elapsed()
            );
            return;
        } else {
            filter = Some(args[idx].clone());
            idx += 1;
        }
    }

    let total_start = Instant::now();
    let mut total_files = 0usize;
    for (name, func) in targets() {
        if let Some(only) = filter.as_deref() {
            if only != name {
                continue;
            }
        }
        let t0 = Instant::now();
        let count = corpus::for_each_input(&corpus_root, &regressions_root, name, func);
        total_files += count;
        println!("{name:10} {count:5} inputs in {:7.2?}", t0.elapsed());
    }
    println!(
        "TOTAL      {total_files:5} inputs in {:7.2?}",
        total_start.elapsed()
    );
}
