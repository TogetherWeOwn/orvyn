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
        let line = line.trim();
        if line.starts_with(';') {
            return None;
        }
        if let Some((checksum, name)) = line.split_once(char::is_whitespace) {
            if let (Self::Md5, Some(checksum)) = (self, self.checksum(checksum)) {
                let name = name.trim_start();
                return Some((name.strip_prefix('*').unwrap_or(name), checksum));
            }
        }
        let (name, checksum) = line.rsplit_once(char::is_whitespace)?;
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
    /// How much of the name is the same. A better name in the lists replaces a claim.
    rank: usize,
}

/// Collects what the lists of a post say about its files. What they say about other files is left out,
/// because an NZB can be for a part of a post.
pub struct Claims<'a> {
    /// The names of the files, by their lower case.
    names: BTreeMap<String, Vec<(&'a str, usize)>>,
    claims: BTreeMap<(ListKind, Vec<usize>), Claim>,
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
    fn named(&self, name: &str) -> Option<(usize, Vec<usize>)> {
        let names = self.names.get(&name.to_lowercase())?;
        let exact = names.iter().any(|(known, _)| *known == name);
        let name = if exact { name } else { names[0].0 };
        if !exact && names.iter().any(|(known, _)| *known != name) {
            return None;
        }
        let same = names.iter().filter(|(known, _)| *known == name);
        Some((usize::from(!exact), same.map(|&(_, file)| file).collect()))
    }

    /// Reads the list that is file `own`. Returns whether it has a line that can be used.
    pub fn read(&mut self, own: usize, kind: ListKind, text: &str) -> bool {
        let mut usable = false;
        for (path, checksum) in text
            .trim_start_matches('\u{feff}')
            .lines()
            .filter_map(|line| kind.line(line))
        {
            let leaf = path.rsplit(['/', '\\']).next().unwrap_or(path);
            let named = self.named(path);
            let Some((rank, files)) = named.or_else(|| {
                let (rank, files) = self.named(leaf)?;
                Some((rank + 2, files))
            }) else {
                continue;
            };
            // Many tools add the list to itself before it is finished.
            if files.contains(&own) {
                continue;
            }
            usable = true;
            let claim = self
                .claims
                .entry((kind, files))
                .or_insert_with_key(|(_, files)| Claim {
                    files: files.clone(),
                    checksums: Vec::new(),
                    rank,
                });
            if rank < claim.rank {
                claim.rank = rank;
                claim.checksums.clear();
            }
            if rank == claim.rank && !claim.checksums.contains(&checksum) {
                claim.checksums.push(checksum);
            }
        }
        usable
    }

    pub fn finish(self) -> Result<Vec<Claim>, Conflict> {
        let claims: Vec<_> = self.claims.into_values().collect();
        // Files in two folders can have one name, and the post has no folders.
        let unclear = |claim: &Claim| claim.rank < 2 && claim.checksums.len() > 1;
        if claims.iter().any(unclear) {
            return Err(Conflict);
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
    fn finds_the_file_that_a_line_names() {
        let list = |text: String| [(ListKind::Md5, text)];
        let one = |file, sum| Ok(vec![(vec![file], vec![md5(sum)])]);
        // The exact name comes first, then another case, then a file in a folder.
        assert_eq!(claims(&["a", "A"], &list(format!("{A} A\n"))), one(1, A));
        assert_eq!(claims(&["a.bin"], &list(format!("{A} A.BIN\n"))), one(0, A));
        assert_eq!(
            claims(
                &["a.bin"],
                &list(format!("{B} A.BIN\n{A} a.bin\n{B} x/a.bin\n"))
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
        let other = |sum| (ListKind::Md5, format!("{sum} A\n"));
        assert_eq!(claims(&["a"], &[other(A), other(B)]), Err(Conflict));
        assert!(claims(&["a"], &[other(A), other(B), list(A)]).is_ok());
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
