/// An output file with a staged identity and a final name.
pub(super) trait Named {
    /// Staging scope, staged object key and size.
    fn identity(&self) -> (&str, &str, u64);
    fn name(&self) -> &str;
    fn set_name(&mut self, name: &str);
}

/// A retried publication keeps the names its first attempt saved, so files it already
/// published are not published again under new names. The saved plan applies only when it
/// covers exactly the same staged files in the same order. Returns whether it applied.
pub(super) fn reuse<T: Named>(files: &mut [T], saved: &[T]) -> bool {
    let same = files.len() == saved.len()
        && files
            .iter()
            .zip(saved)
            .all(|(file, saved)| file.identity() == saved.identity());
    if same {
        for (file, saved) in files.iter_mut().zip(saved) {
            file.set_name(saved.name());
        }
    }
    same
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, PartialEq)]
    struct File {
        scope: &'static str,
        key: &'static str,
        bytes: u64,
        name: String,
    }

    impl Named for File {
        fn identity(&self) -> (&str, &str, u64) {
            (self.scope, self.key, self.bytes)
        }
        fn name(&self) -> &str {
            &self.name
        }
        fn set_name(&mut self, name: &str) {
            self.name = name.to_owned();
        }
    }

    fn file(key: &'static str, bytes: u64, name: &str) -> File {
        File {
            scope: "job-1",
            key,
            bytes,
            name: name.to_owned(),
        }
    }

    #[test]
    fn retry_after_rename_keeps_the_names_already_published() {
        let saved = [file("a", 10, "Old.mkv"), file("b", 5, "Old.nfo")];
        let mut retry = [file("a", 10, "New.mkv"), file("b", 5, "New.nfo")];
        assert!(reuse(&mut retry, &saved));
        assert_eq!(retry, saved);
    }

    #[test]
    fn a_plan_for_other_staged_files_is_ignored() {
        let current = [file("a", 10, "New.mkv"), file("b", 5, "New.nfo")];
        for saved in [
            vec![file("a", 10, "Old.mkv")],
            vec![file("a", 10, "Old.mkv"), file("c", 5, "Old.nfo")],
            vec![file("a", 11, "Old.mkv"), file("b", 5, "Old.nfo")],
            vec![file("b", 5, "Old.nfo"), file("a", 10, "Old.mkv")],
        ] {
            let mut retry = current.clone();
            assert!(!reuse(&mut retry, &saved));
            assert_eq!(retry, current);
        }
        let mut retry = current.clone();
        let mut other = current.clone();
        other[0].scope = "job-2";
        other[0].name = "Old.mkv".into();
        assert!(!reuse(&mut retry, &other));
        assert_eq!(retry, current);
    }
}
