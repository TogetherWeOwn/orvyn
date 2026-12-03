#![cfg(not(target_arch = "wasm32"))]

#[path = "../src/pipeline/volumes.rs"]
mod volumes;

fn group(
    names: &[&'static str],
) -> (
    Vec<(String, &'static str, Vec<&'static str>)>,
    Vec<&'static str>,
) {
    let (groups, singles) = volumes::group(names.to_vec(), |name: &&str| *name);
    (
        groups
            .into_iter()
            .map(|group| (group.prefix, group.format, group.volumes))
            .collect(),
        singles,
    )
}

#[test]
fn orders_volumes_across_case_and_naming_schemes() {
    let (groups, singles) = group(&[
        "Show.part02.rar",
        "show.part01.rar",
        "notes.txt",
        "pack.7z.002",
        "pack.7z.001",
        "old.r00",
        "old.rar",
    ]);
    assert_eq!(
        groups,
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
    assert_eq!(singles, ["notes.txt"]);
}

#[test]
fn leaves_files_single_when_two_claim_one_volume() {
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
        let (groups, singles) = group(names);
        assert!(groups.is_empty(), "{names:?}");
        let mut singles = singles;
        singles.sort_unstable();
        let mut expected = names.to_vec();
        expected.sort_unstable();
        assert_eq!(singles, expected);
    }
}

#[test]
fn refused_group_does_not_affect_other_archives() {
    let (groups, singles) = group(&["a.rar", "A.rar", "b.part1.rar", "b.part2.rar"]);
    assert_eq!(
        groups,
        [("b".into(), "rar", vec!["b.part1.rar", "b.part2.rar"])]
    );
    assert_eq!(singles, ["a.rar", "A.rar"]);
}

#[test]
fn prefixes_avoid_files_of_a_refused_group() {
    // The refused group's files are published under their own names, so an archive
    // whose prefix matches one of them extracts elsewhere.
    let (groups, singles) = group(&["x.rar", "X.rar", "x.rar.part1.rar", "x.rar.part2.rar"]);
    assert_eq!(
        groups,
        [(
            "archive-0-rar".into(),
            "rar",
            vec!["x.rar.part1.rar", "x.rar.part2.rar"]
        )]
    );
    assert_eq!(singles, ["x.rar", "X.rar"]);
}
