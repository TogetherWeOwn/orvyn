use std::{
    collections::HashSet,
    fs::{self, File, Metadata},
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
};

use zip::ZipArchive;

/// Metadata of an optional corpus path. A path that exists but cannot be read panics,
/// so a replay never passes on part of the corpus.
fn optional_metadata(path: &Path) -> Option<Metadata> {
    match fs::metadata(path) {
        Ok(metadata) => Some(metadata),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => panic!("failed to inspect {}: {e}", path.display()),
    }
}

fn collect_loose(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries =
        fs::read_dir(dir).unwrap_or_else(|e| panic!("failed to list {}: {e}", dir.display()));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|e| panic!("failed to list {}: {e}", dir.display()))
            .path();
        let metadata = fs::metadata(&path)
            .unwrap_or_else(|e| panic!("failed to inspect {}: {e}", path.display()));
        if metadata.is_dir() {
            collect_loose(&path, out);
        } else if metadata.is_file() {
            out.push(path);
        }
    }
}

/// Replay every saved input for `target` from `<corpus_root>/<target>.zip` (if present),
/// loose files under `<corpus_root>/<target>/`, and `<fuzz_dir>/regressions/<target>/`.
/// Returns the total number of inputs replayed.
pub fn for_each_input(
    corpus_root: &Path,
    regressions_root: &Path,
    target: &str,
    mut f: impl FnMut(&[u8]),
) -> usize {
    let mut count = 0usize;

    let bundle_path = corpus_root.join(format!("{target}.zip"));
    if optional_metadata(&bundle_path).is_some() {
        let file = File::open(&bundle_path)
            .unwrap_or_else(|e| panic!("failed to open {}: {e}", bundle_path.display()));
        let mut archive = ZipArchive::new(file)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", bundle_path.display()));
        let mut buf = Vec::new();
        for index in 0..archive.len() {
            let mut entry = archive
                .by_index(index)
                .unwrap_or_else(|e| panic!("zip entry {index} in {}: {e}", bundle_path.display()));
            if entry.is_dir() {
                continue;
            }
            buf.clear();
            entry
                .read_to_end(&mut buf)
                .unwrap_or_else(|e| panic!("read entry {index} in {}: {e}", bundle_path.display()));
            f(&buf);
            count += 1;
        }
    }

    let mut loose = Vec::new();
    for dir in [corpus_root.join(target), regressions_root.join(target)] {
        if optional_metadata(&dir).is_some() {
            collect_loose(&dir, &mut loose);
        }
    }
    loose.sort();
    for path in loose {
        let bytes =
            fs::read(&path).unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        f(&bytes);
        count += 1;
    }

    count
}

/// Unpack `<corpus_root>/<target>.zip` into `<dest_root>/<target>/` for live fuzzing.
/// Panics if two entries share a file name, because one would overwrite the other.
pub fn unpack_bundle(corpus_root: &Path, target: &str, dest_root: &Path) -> usize {
    let bundle_path = corpus_root.join(format!("{target}.zip"));
    if optional_metadata(&bundle_path).is_none() {
        return 0;
    }
    let out_dir = dest_root.join(target);
    fs::create_dir_all(&out_dir).unwrap_or_else(|e| panic!("mkdir {}: {e}", out_dir.display()));
    let file = File::open(&bundle_path)
        .unwrap_or_else(|e| panic!("failed to open {}: {e}", bundle_path.display()));
    let mut archive = ZipArchive::new(file)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", bundle_path.display()));
    let mut names = HashSet::new();
    let mut buf = Vec::new();
    for index in 0..archive.len() {
        let mut entry = archive
            .by_index(index)
            .unwrap_or_else(|e| panic!("zip entry {index} in {}: {e}", bundle_path.display()));
        if entry.is_dir() {
            continue;
        }
        let raw_name = entry
            .name()
            .unwrap_or_else(|e| panic!("entry name {index} in {}: {e}", bundle_path.display()));
        let name = raw_name
            .rsplit('/')
            .next()
            .filter(|n| !n.is_empty() && *n != "." && *n != "..")
            .unwrap_or_else(|| panic!("invalid corpus entry name in {}", bundle_path.display()))
            .to_owned();
        assert!(
            names.insert(name.clone()),
            "two entries in {} would unpack to {name}",
            bundle_path.display()
        );
        buf.clear();
        entry
            .read_to_end(&mut buf)
            .unwrap_or_else(|e| panic!("read entry {index} in {}: {e}", bundle_path.display()));
        let out_path = out_dir.join(name);
        fs::write(&out_path, &buf).unwrap_or_else(|e| panic!("write {}: {e}", out_path.display()));
    }
    names.len()
}
