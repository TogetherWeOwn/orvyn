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
