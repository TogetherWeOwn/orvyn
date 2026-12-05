use std::collections::BTreeSet;

/// An output file identified by where it was staged.
pub(super) trait Staged {
    /// Staging scope, staged object key and size.
    fn identity(&self) -> (&str, &str, u64);
}

/// A retried publication continues the plan its first attempt saved, so files it already
/// published keep their names even if a rename since then would derive others. The saved
/// plan applies only when every file in it is still staged for this job. It was validated
/// for paths and collisions when it was saved.
pub(super) fn covered<T: Staged>(staged: &[T], saved: &[T]) -> bool {
    match saved {
        [] => false,
        [planned] => {
            let identity = planned.identity();
            staged.iter().any(|file| file.identity() == identity)
        }
        _ => {
            let mut remaining: BTreeSet<_> = saved.iter().map(Staged::identity).collect();
            for file in staged {
                remaining.remove(&file.identity());
                if remaining.is_empty() {
                    return true;
                }
            }
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct File {
        scope: &'static str,
        key: &'static str,
        bytes: u64,
    }

    impl Staged for File {
        fn identity(&self) -> (&str, &str, u64) {
            (self.scope, self.key, self.bytes)
        }
    }

    fn file(key: &'static str, bytes: u64) -> File {
        File {
            scope: "job-1",
            key,
            bytes,
        }
    }

    #[test]
    fn a_plan_over_the_staged_files_is_continued() {
        let staged = [file("a", 10), file("b", 5), file("c", 1)];
        assert!(covered(&staged, &[file("b", 5), file("a", 10)]));
        // Cleanup or the collision policy may have dropped a staged file from the plan.
        assert!(covered(&staged, &[file("c", 1)]));
    }

    #[test]
    fn a_plan_for_other_staged_files_is_ignored() {
        let staged = [file("a", 10), file("b", 5)];
        assert!(!covered(&staged, &[]));
        assert!(!covered(&staged, &[file("a", 10), file("c", 5)]));
        assert!(!covered(&staged, &[file("a", 11)]));
        let other = File {
            scope: "job-2",
            key: "a",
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
            bytes: 10,
        };
        assert!(!covered(&staged, &[file("b", 5), other_scope]));
    }
}
