use std::collections::BTreeSet;

pub(super) fn fallback_name(
    scope: &str,
    preferred: &str,
    reserved: &mut BTreeSet<String>,
) -> String {
    if reserved.insert(preferred.to_ascii_lowercase()) {
        return preferred.to_owned();
    }
    let extension = preferred
        .strip_prefix(scope.rsplit('-').next().unwrap_or("file"))
        .unwrap_or("");
    let mut candidate = format!("unknown-{scope}{extension}");
    let mut suffix = 2;
    while !reserved.insert(candidate.to_ascii_lowercase()) {
        candidate = format!("unknown-{scope}-{suffix}{extension}");
        suffix += 1;
    }
    candidate
}

#[test]
fn fallback_skips_every_occupied_name() {
    let mut reserved =
        BTreeSet::from(["d0", "unknown-job-d0", "unknown-job-d0-2"].map(String::from));
    let name = fallback_name("Job-d0", "d0", &mut reserved);
    assert_eq!(name, "unknown-Job-d0-3");
    assert!(reserved.contains("unknown-job-d0-3"));
}

/// Tracks `(name, bytes, etag)` to drop duplicate named postings. Unnamed files
/// are never deduplicated here because distinct files with unsafe yEnc names
/// and no safe subject fallback share the empty name before fallback naming.
pub(super) fn keep_download(
    name: &str,
    bytes: u64,
    etag: Option<&str>,
    seen: &mut BTreeSet<(String, u64, String)>,
) -> bool {
    if name.is_empty() {
        return true;
    }
    etag.is_none_or(|etag| seen.insert((name.to_owned(), bytes, etag.to_owned())))
}

#[test]
fn keep_download_preserves_unnamed_files_and_drops_named_copies() {
    let mut seen = BTreeSet::new();
    assert!(keep_download("", 16, Some("same"), &mut seen));
    assert!(keep_download("", 16, Some("same"), &mut seen));
    assert!(keep_download("dup.bin", 16, Some("same"), &mut seen));
    assert!(!keep_download("dup.bin", 16, Some("same"), &mut seen));
    assert!(keep_download("dup.bin", 16, None, &mut seen));
    assert!(keep_download("dup.bin", 16, None, &mut seen));
}

pub(super) trait Staged {
    fn identity(&self) -> (&str, &str, u64, Option<String>);
}

pub(super) fn covered<T: Staged>(staged: &[T], saved: &[T]) -> bool {
    !saved.is_empty()
        && saved.iter().all(|planned| {
            let identity = planned.identity();
            identity.3.is_some() && staged.iter().any(|file| file.identity() == identity)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct File {
        scope: &'static str,
        key: &'static str,
        bytes: u64,
        etag: Option<&'static str>,
    }

    impl Staged for File {
        fn identity(&self) -> (&str, &str, u64, Option<String>) {
            (
                self.scope,
                self.key,
                self.bytes,
                self.etag.map(String::from),
            )
        }
    }

    fn file(key: &'static str, bytes: u64) -> File {
        File {
            scope: "job-1",
            key,
            bytes,
            etag: Some("etag"),
        }
    }

    #[test]
    fn a_plan_over_the_staged_files_is_continued() {
        let staged = [file("a", 10), file("b", 5), file("c", 1)];
        assert!(covered(&staged, &[file("b", 5), file("a", 10)]));
        assert!(covered(&staged, &[file("c", 1)]));
    }

    #[test]
    fn a_plan_for_other_staged_files_is_ignored() {
        let staged = [file("a", 10), file("b", 5)];
        assert!(!covered(&staged, &[]));
        assert!(!covered(&staged, &[file("a", 10), file("c", 5)]));
        assert!(!covered(&staged, &[file("a", 11)]));
        let unidentified = File {
            etag: None,
            ..file("a", 10)
        };
        assert!(!covered(
            &[File {
                etag: None,
                ..file("a", 10)
            }],
            std::slice::from_ref(&unidentified)
        ));
        assert!(!covered(&staged, &[unidentified]));
        let other = File {
            scope: "job-2",
            key: "a",
            etag: Some("etag"),
            bytes: 10,
        };
        assert!(!covered(&staged, &[other]));
    }

    #[test]
    fn a_multi_file_plan_requires_exact_identity_but_allows_repeated_references() {
        let staged = [file("a", 10), file("b", 5), file("c", 1)];
        assert!(covered(
            &staged,
            &[file("b", 5), file("a", 10), file("b", 5)]
        ));
        assert!(!covered(&staged, &[file("b", 5), file("a", 11)]));
        assert!(!covered(&staged, &[file("b", 5), file("missing", 10)]));
        let other_scope = File {
            scope: "job-2",
            key: "a",
            etag: Some("etag"),
            bytes: 10,
        };
        assert!(!covered(&staged, &[file("b", 5), other_scope]));
    }
}
