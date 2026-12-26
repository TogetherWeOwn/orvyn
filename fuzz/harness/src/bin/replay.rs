#![allow(
    clippy::print_stdout,
    reason = "CLI replay runner prints summary statistics"
)]
#![allow(clippy::print_stderr, reason = "CLI replay runner prints usage errors")]

use std::{
    fs,
    path::{Path, PathBuf},
    process::ExitCode,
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

fn find_target(name: &str) -> Option<TargetFn> {
    targets()
        .into_iter()
        .find(|(candidate, _)| *candidate == name)
        .map(|(_, func)| func)
}

fn valid_target_names() -> String {
    targets()
        .into_iter()
        .map(|(name, _)| name)
        .collect::<Vec<_>>()
        .join(", ")
}

fn usage_error(msg: &str) -> ExitCode {
    eprintln!("error: {msg}");
    eprintln!("usage:");
    eprintln!("  replay [--corpus <dir>] [<target>]");
    eprintln!("  replay [--corpus <dir>] --unpack <dir>");
    eprintln!("  replay <target> <input-file>");
    eprintln!("valid targets: {}", valid_target_names());
    ExitCode::FAILURE
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fuzz_dir = manifest_dir
        .parent()
        .unwrap_or_else(|| panic!("missing fuzz dir"));

    let mut corpus_root = fuzz_dir.join("corpus");
    let regressions_root = fuzz_dir.join("regressions");
    let mut unpack_dest: Option<PathBuf> = None;
    let mut positional: Vec<String> = Vec::new();
    let mut idx = 0;

    while idx < args.len() {
        let arg = &args[idx];
        match arg.as_str() {
            "--corpus" => {
                let Some(dir) = args.get(idx + 1) else {
                    return usage_error("missing value for --corpus");
                };
                if dir.starts_with("--") {
                    return usage_error("missing value for --corpus");
                }
                corpus_root = PathBuf::from(dir);
                if !corpus_root.is_dir() {
                    return usage_error(&format!("--corpus is not a directory: {dir}"));
                }
                idx += 2;
            }
            "--unpack" => {
                let Some(dir) = args.get(idx + 1) else {
                    return usage_error("missing value for --unpack");
                };
                if dir.starts_with("--") {
                    return usage_error("missing value for --unpack");
                }
                unpack_dest = Some(PathBuf::from(dir));
                idx += 2;
            }
            flag if flag.starts_with("--") => {
                return usage_error(&format!("unknown option: {flag}"));
            }
            _ => {
                positional.push(arg.clone());
                idx += 1;
            }
        }
    }

    if let Some(dest) = unpack_dest {
        if !positional.is_empty() {
            return usage_error("--unpack does not take positional arguments");
        }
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
        return ExitCode::SUCCESS;
    }

    match positional.as_slice() {
        [target_name, input_path] => {
            let Some(func) = find_target(target_name) else {
                return usage_error(&format!("unknown target: {target_name}"));
            };
            let path = Path::new(input_path);
            let bytes = match fs::read(path) {
                Ok(bytes) => bytes,
                Err(err) => {
                    eprintln!("error: failed to read {}: {err}", path.display());
                    return ExitCode::FAILURE;
                }
            };
            let start = Instant::now();
            func(&bytes);
            println!(
                "{target_name}: replayed {} ({} bytes) in {:.2?}",
                path.display(),
                bytes.len(),
                start.elapsed()
            );
            ExitCode::SUCCESS
        }
        [target_name] => {
            let Some(func) = find_target(target_name) else {
                return usage_error(&format!("unknown target: {target_name}"));
            };
            let t0 = Instant::now();
            let count = corpus::for_each_input(&corpus_root, &regressions_root, target_name, func);
            println!("{target_name:10} {count:5} inputs in {:7.2?}", t0.elapsed());
            println!("TOTAL      {count:5} inputs in {:7.2?}", t0.elapsed());
            ExitCode::SUCCESS
        }
        [] => {
            let total_start = Instant::now();
            let mut total_files = 0usize;
            for (name, func) in targets() {
                let t0 = Instant::now();
                let count = corpus::for_each_input(&corpus_root, &regressions_root, name, func);
                total_files += count;
                println!("{name:10} {count:5} inputs in {:7.2?}", t0.elapsed());
            }
            println!(
                "TOTAL      {total_files:5} inputs in {:7.2?}",
                total_start.elapsed()
            );
            ExitCode::SUCCESS
        }
        _ => usage_error("too many arguments"),
    }
}
