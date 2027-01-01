//! SFV files and MD5 lists, and what they say about the files of a post.
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ListKind {
    Sfv,
    Md5,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Checksum {
    Crc32(u32),
    Md5([u8; 16]),
}

/// Two lines give one file different checksums.
#[derive(Debug, PartialEq, Eq)]
pub struct Conflict;

impl ListKind {
    /// The kind of list that has this name: `name.sfv`, `name.md5`, `MD5SUMS` or `md5sum`, also with
    /// `.txt` after it.
    pub fn of(name: &str) -> Option<Self> {
        let name = name.to_ascii_lowercase();
        let name = name.strip_suffix(".txt").unwrap_or(&name);
        match name.rsplit('.').next()? {
            "sfv" => Some(Self::Sfv),
            "md5" | "md5sum" | "md5sums" => Some(Self::Md5),
            _ => None,
        }
    }

    fn checksum(self, text: &str) -> Option<Checksum> {
        let digits = match self {
            Self::Sfv => 8,
            Self::Md5 => 32,
        };
        if text.len() != digits || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        let value = u128::from_str_radix(text, 16).ok()?;
        Some(match self {
            Self::Sfv => Checksum::Crc32(value as u32),
            Self::Md5 => Checksum::Md5(value.to_be_bytes()),
        })
    }

    /// Reads `name checksum`. An MD5 list can also have `checksum *name` or `MD5 (name) = checksum`.
    fn line(self, line: &str) -> Option<(&str, Checksum)> {
        let line = line.trim_start();
        if line.starts_with(';') {
            return None;
        }
        if let Some((checksum, name)) = line.split_once(char::is_whitespace) {
            if let (Self::Md5, Some(checksum)) = (self, self.checksum(checksum)) {
                // GNU md5sum puts one mode marker after the separator, before the filename.
                // Only the record terminator can follow the filename.
                let name = name.strip_suffix('\r').unwrap_or(name);
                let name = name
                    .strip_prefix([' ', '*'])
                    .unwrap_or_else(|| name.trim_start());
                return Some((name, checksum));
            }
        }
        let (name, checksum) = line.trim_end().rsplit_once(char::is_whitespace)?;
        let (name, checksum) = (name.trim_end(), self.checksum(checksum)?);
        let tagged = name
            .strip_prefix("MD5 (")
            .and_then(|name| name.strip_suffix(") ="));
        Some((tagged.unwrap_or(name), checksum))
    }
}

/// What the lists say about one file of the post.
#[derive(Debug, PartialEq, Eq)]
pub struct Claim {
    /// The files with the name in the list. One of them must have one of the checksums.
    pub files: Vec<usize>,
    pub checksums: Vec<Checksum>,
}

// The post has no folders. Distinct directories can contribute alternative checksums,
// but two different checksums in one directory contradict each other.
struct Ranked {
    in_folder: bool,
    directories: BTreeMap<String, Option<Checksum>>,
}

/// Collects what the lists of a post say about its files. What they say about other files is left out,
/// because an NZB can be for a part of a post.
pub struct Claims<'a> {
    /// The names of the files, by their lower case.
    names: BTreeMap<String, Vec<(&'a str, usize)>>,
    claims: BTreeMap<(ListKind, Vec<usize>), Ranked>,
}

impl<'a> Claims<'a> {
    /// Takes the names with the number of the file. A file can have several.
    pub fn new(files: impl IntoIterator<Item = (&'a str, usize)>) -> Self {
        let mut names = BTreeMap::<_, Vec<_>>::new();
        for name in files {
            names.entry(name.0.to_lowercase()).or_default().push(name);
        }
        Self {
            names,
            claims: BTreeMap::new(),
        }
    }

    /// The files with this name, or else with the same name in another case if only one name is.
    fn named(&self, name: &str) -> Option<Vec<usize>> {
        let names = self.names.get(&name.to_lowercase())?;
        let exact = names.iter().any(|(known, _)| *known == name);
        let name = if exact { name } else { names[0].0 };
        if !exact && names.iter().any(|(known, _)| *known != name) {
            return None;
        }
        let same = names.iter().filter(|(known, _)| *known == name);
        Some(same.map(|&(_, file)| file).collect())
    }

    /// Reads the list that is file `own`. Returns whether it has a line that can be used.
    pub fn read(&mut self, own: usize, kind: ListKind, text: &str) -> bool {
        let mut usable = false;
        for (path, checksum) in text
            .trim_start_matches('\u{feff}')
            .lines()
            .filter_map(|line| kind.line(line))
        {
            let (files, folder) = if let Some(files) = self.named(path) {
                (files, String::new())
            } else {
                let Some((folder, leaf)) = path.rsplit_once(['/', '\\']) else {
                    continue;
                };
                let Some(files) = self.named(leaf) else {
                    continue;
                };
                let folder = folder
                    .split(['/', '\\'])
                    .filter(|part| !matches!(*part, "" | "."))
                    .collect::<Vec<_>>()
                    .join("/");
                (files, folder)
            };
            // Many tools add the list to itself before it is finished.
            if files.contains(&own) {
                continue;
            }
            usable = true;
            // Case variants resolved to the same files carry equal weight. Only a
            // folder can refer to an archive member instead of the posted file.
            let in_folder = !folder.is_empty();
            let claim = self.claims.entry((kind, files)).or_insert_with(|| Ranked {
                in_folder,
                directories: BTreeMap::new(),
            });
            if claim.in_folder && !in_folder {
                claim.in_folder = false;
                claim.directories.clear();
            }
            if in_folder == claim.in_folder {
                let prior = claim.directories.entry(folder).or_insert(Some(checksum));
                if *prior != Some(checksum) {
                    *prior = None;
                }
            }
        }
        usable
    }

    pub fn finish(self) -> Result<Vec<Claim>, Conflict> {
        let mut claims = Vec::new();
        for ((_, files), ranked) in self.claims {
            let mut checksums = Vec::new();
            for sum in ranked.directories.into_values() {
                let sum = sum.ok_or(Conflict)?;
                if !checksums.contains(&sum) {
                    checksums.push(sum);
                }
            }
            claims.push(Claim { files, checksums });
        }
        Ok(claims)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "0123456789abcdef0123456789ABCDEF";
    const B: &str = "00000000000000000000000000000001";

    fn md5(text: &str) -> Checksum {
        ListKind::Md5.checksum(text).unwrap()
    }

    type Found = Vec<(Vec<usize>, Vec<Checksum>)>;

    fn claims(names: &[&str], lists: &[(ListKind, String)]) -> Result<Found, Conflict> {
        let mut claims = Claims::new(names.iter().enumerate().map(|(file, name)| (*name, file)));
        for (list, (kind, text)) in lists.iter().enumerate() {
            claims.read(100 + list, *kind, text);
        }
        Ok(claims
            .finish()?
            .into_iter()
            .map(|claim| (claim.files, claim.checksums))
            .collect())
    }

    #[test]
    fn knows_a_list_by_its_name() {
        for (name, kind) in [
            ("film.SFV", Some(ListKind::Sfv)),
            ("film.md5", Some(ListKind::Md5)),
            ("MD5SUMS", Some(ListKind::Md5)),
            ("md5sum.txt", Some(ListKind::Md5)),
            ("film.mkv", None),
            ("about md5", None),
            ("SHA256SUMS", None),
        ] {
            assert_eq!(ListKind::of(name), kind, "{name}");
        }
    }

    #[test]
    fn reads_the_lines_that_tools_write() {
        for line in [
            format!("{A}  a film.mkv"),
            format!("{A} *a film.mkv\r"),
            format!("MD5 (a film.mkv) = {A}"),
            format!("a film.mkv {A}"),
        ] {
            assert_eq!(
                ListKind::Md5.line(&line),
                Some(("a film.mkv", md5(A))),
                "{line}"
            );
        }
        assert_eq!(
            ListKind::Sfv.line("a film.mkv 0BADCAFE"),
            Some(("a film.mkv", Checksum::Crc32(0x0bad_cafe)))
        );
        for line in [
            "",
            "; film.mkv 0badcafe",
            "film.mkv",
            "0badcafe film.mkv",
            "film.mkv +badcafe",
        ] {
            assert_eq!(ListKind::Sfv.line(line), None, "{line}");
        }
        assert_eq!(ListKind::Md5.line("film.mkv 0badcafe"), None);
    }

    #[test]
    fn md5sum_mode_marker_is_separate_from_a_literal_star() {
        for marker in [' ', '*'] {
            let starred = format!("{A} {marker}*film.bin");
            let both = format!("{starred}\n{B} {marker}film.bin");
            assert_eq!(
                claims(&["*film.bin"], &[(ListKind::Md5, starred)]),
                Ok(vec![(vec![0], vec![md5(A)])])
            );
            assert_eq!(
                claims(&["*film.bin", "film.bin"], &[(ListKind::Md5, both)]),
                Ok(vec![(vec![0], vec![md5(A)]), (vec![1], vec![md5(B)])])
            );
        }
    }

    #[test]
    fn md5sum_preserves_filename_whitespace_through_record_end() {
        for marker in [' ', '*'] {
            for name in ["film.bin ", "film.bin  ", "film.bin\t", " film.bin "] {
                let first = format!("{A} {marker}{name}");
                assert_eq!(
                    claims(&[name], &[(ListKind::Md5, first.clone())]),
                    Ok(vec![(vec![0], vec![md5(A)])])
                );
                let both = format!("{first}\r\n{B} {marker}film.bin\n");
                assert_eq!(
                    claims(&[name, "film.bin"], &[(ListKind::Md5, both)]),
                    Ok(vec![(vec![0], vec![md5(A)]), (vec![1], vec![md5(B)])])
                );
            }
        }
    }

    #[test]
    fn finds_the_file_that_a_line_names() {
        let list = |text: String| [(ListKind::Md5, text)];
        let one = |file, sum| Ok(vec![(vec![file], vec![md5(sum)])]);
        // The exact name comes first, then another case, then a file in a folder.
        assert_eq!(claims(&["a", "A"], &list(format!("{A} A\n"))), one(1, A));
        assert_eq!(claims(&["a.bin"], &list(format!("{A} A.BIN\n"))), one(0, A));
        assert_eq!(
            claims(
                &["a.bin"],
                &list(format!("{A} A.BIN\n{A} a.bin\n{B} x/a.bin\n"))
            ),
            one(0, A)
        );
        assert_eq!(
            claims(&["a.bin"], &list(format!("{A} ./x/a.bin\n"))),
            one(0, A)
        );
        assert_eq!(
            claims(&["a.bin"], &list(format!("{A} x\\a.bin\n{B} y\\a.bin\n"))),
            Ok(vec![(vec![0], vec![md5(A), md5(B)])])
        );
        // These could be either file, or a file that is not here.
        assert_eq!(
            claims(&["a.b", "A.b"], &list(format!("{A} A.B\n{A} c\n"))),
            Ok(vec![])
        );
        // Two files were posted with this name.
        assert_eq!(
            claims(&["a", "a"], &list(format!("{A} a\n"))),
            Ok(vec![(vec![0, 1], vec![md5(A)])])
        );
    }

    #[test]
    fn refuses_two_checksums_for_one_file() {
        let list = |sum| (ListKind::Md5, format!("{sum} a\n"));
        assert_eq!(claims(&["a"], &[list(A), list(B)]), Err(Conflict));
        for (first, second) in [
            ("./a", "./a"),
            ("a", ".\\a"),
            ("x/a", "./x\\a"),
            ("x/A", "x/A"),
            ("x/A", "x/a"),
            ("A", "a"),
            ("a", "A"),
        ] {
            let line = |sum: &str, path: &str| (ListKind::Md5, format!("{sum} *{path}"));
            assert_eq!(
                claims(&["a"], &[line(A, first), line(B, second)]),
                Err(Conflict)
            );
            assert!(claims(&["a"], &[line(A, first), line(A, second)]).is_ok());
        }
        assert_eq!(
            claims(
                &["a"],
                &[(ListKind::Sfv, "x/a 00000000\nx/a 00000001".into())]
            ),
            Err(Conflict)
        );
        let other = |sum| (ListKind::Md5, format!("{sum} A\n"));
        assert_eq!(claims(&["a"], &[other(A), other(B)]), Err(Conflict));
        assert_eq!(
            claims(&["a"], &[other(A), other(B), list(A)]),
            Err(Conflict)
        );
        assert!(claims(
            &["a"],
            &[list(A), list(A), (ListKind::Sfv, "a 0badcafe".into())]
        )
        .is_ok_and(|claims| claims.len() == 2));
    }

    #[test]
    fn a_list_says_nothing_about_itself() {
        let mut claims = Claims::new([("MD5SUMS", 0), ("a", 1)]);
        assert!(!claims.read(0, ListKind::Md5, &format!("{B}  MD5SUMS\n")));
        assert!(!claims.read(0, ListKind::Md5, &format!("{B}  absent")));
        assert!(!claims.read(0, ListKind::Md5, "no list"));
        assert_eq!(claims.finish(), Ok(vec![]));
    }
}
