#![cfg(not(target_arch = "wasm32"))]

#[path = "../src/pipeline/volumes.rs"]
mod volumes;

type Archive = (String, &'static str, Vec<&'static str>);

struct Grouped {
    groups: Vec<Archive>,
    singles: Vec<&'static str>,
    ambiguous: Vec<&'static str>,
}

fn group(names: &[&'static str]) -> Grouped {
    let grouped = volumes::group(names.to_vec(), |name: &&str| *name);
    Grouped {
        groups: grouped
            .groups
            .into_iter()
            .map(|group| (group.prefix, group.format, group.volumes))
            .collect(),
        singles: grouped.singles,
        ambiguous: grouped
            .ambiguous
            .into_iter()
            .flat_map(|(_, files)| files)
            .collect(),
    }
}

#[test]
fn orders_volumes_across_case_and_naming_schemes() {
    let grouped = group(&[
        "Show.part02.rar",
        "show.part01.rar",
        "notes.txt",
        "pack.7z.002",
        "pack.7z.001",
        "old.r00",
        "old.rar",
    ]);
    assert_eq!(
        grouped.groups,
        [
            ("old".into(), "rar", vec!["old.rar", "old.r00"]),
            ("pack".into(), "7z", vec!["pack.7z.001", "pack.7z.002"]),
            (
                "show".into(),
                "rar",
                vec!["show.part01.rar", "Show.part02.rar"]
            ),
        ]
    );
    assert_eq!(grouped.singles, ["notes.txt"]);
    assert!(grouped.ambiguous.is_empty());
}

#[test]
fn reports_groups_where_two_files_claim_one_volume() {
    for names in [
        // Names that differ only in case.
        &["Pack.part01.rar", "pack.part01.rar", "pack.part02.rar"][..],
        &["Pack.zip", "pack.zip"],
        // Two names for the first volume.
        &["pack.7z", "pack.7z.000", "pack.7z.001"],
        &["pack.part1.rar", "pack.r00"],
        &["pack.part01.rar", "pack.part001.rar"],
        &["pack.z01", "pack.zip.001", "pack.zip"],
    ] {
        let grouped = group(names);
        assert!(grouped.groups.is_empty(), "{names:?}");
        assert!(grouped.singles.is_empty(), "{names:?}");
        let mut ambiguous = grouped.ambiguous;
        ambiguous.sort_unstable();
        let mut expected = names.to_vec();
        expected.sort_unstable();
        assert_eq!(ambiguous, expected);
    }
}

#[test]
fn ambiguous_group_does_not_affect_other_archives() {
    let grouped = group(&["a.rar", "A.rar", "b.part1.rar", "b.part2.rar", "c.txt"]);
    assert_eq!(
        grouped.groups,
        [("b".into(), "rar", vec!["b.part1.rar", "b.part2.rar"])]
    );
    assert_eq!(grouped.singles, ["c.txt"]);
    assert_eq!(grouped.ambiguous, ["a.rar", "A.rar"]);
}

#[test]
fn prefixes_avoid_ambiguous_files() {
    // Nested extraction publishes ambiguous files under their own names, so an archive
    // whose prefix matches one of them extracts elsewhere.
    let grouped = group(&["x.rar", "X.rar", "x.rar.part1.rar", "x.rar.part2.rar"]);
    assert_eq!(
        grouped.groups,
        [(
            "archive-0-rar".into(),
            "rar",
            vec!["x.rar.part1.rar", "x.rar.part2.rar"]
        )]
    );
    assert_eq!(grouped.ambiguous, ["x.rar", "X.rar"]);
}
