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

#[test]
fn preserves_mixed_archive_order_and_collision_suffixes() {
    let grouped = volumes::group(
        vec![
            "X.rar.part2.rar",
            "SHOW.zip",
            "Show.r00",
            "ARCHIVE-0-RAR_",
            "Z.7Z.002",
            "x.part01.rar",
            "É",
            "X.r00",
            "é.tar",
            "archive-0-rar__.tar",
            "ARCHIVE-0-RAR",
            "Z.7z.001",
            "z.7z.000",
            "Z.7Z",
            "show.rar",
            "X.rar",
            "x.RAR",
            "x.rar.part1.rar",
            ".rar",
            "É.tar",
        ],
        |name| name,
    );
    let groups: Vec<_> = grouped
        .groups
        .iter()
        .map(|group| {
            (
                group.prefix.as_str(),
                group.format,
                group.volumes.as_slice(),
            )
        })
        .collect();
    assert_eq!(
        groups,
        [
            ("archive-0-rar__", "rar", &[".rar"][..]),
            ("archive-1-tar", "tar", &["archive-0-rar__.tar"]),
            ("show", "rar", &["show.rar", "Show.r00"]),
            ("archive-3-zip", "zip", &["SHOW.zip"]),
            (
                "archive-4-rar",
                "rar",
                &["x.rar.part1.rar", "X.rar.part2.rar"]
            ),
            ("archive-5-tar", "tar", &["É.tar"]),
            ("é", "tar", &["é.tar"]),
        ]
    );
    assert_eq!(grouped.singles, ["ARCHIVE-0-RAR_", "É", "ARCHIVE-0-RAR"]);
    assert_eq!(
        grouped.ambiguous,
        [
            ("rar", vec!["X.rar", "x.RAR", "x.part01.rar", "X.r00"]),
            ("7z", vec!["z.7z.000", "Z.7Z", "Z.7z.001", "Z.7Z.002"]),
        ]
    );
}

#[test]
fn reads_each_unambiguous_name_once() {
    use std::cell::Cell;

    let files: Vec<_> = (0..256)
        .map(|index| format!("Group-{index:03}.zip"))
        .chain((0..1024).map(|index| format!("Single-{index:04}.txt")))
        .collect();
    let reads = Cell::new(0);
    let grouped = volumes::group(files.clone(), |name| {
        reads.set(reads.get() + 1);
        name
    });

    assert_eq!(grouped.groups.len(), 256);
    for (index, group) in grouped.groups.iter().enumerate() {
        assert_eq!(group.prefix, format!("group-{index:03}"));
        assert_eq!(group.format, "zip");
        assert_eq!(group.volumes, files[index..=index]);
    }
    assert_eq!(grouped.singles, files[256..]);
    assert!(grouped.ambiguous.is_empty());
    assert_eq!(reads.get(), files.len(), "filename reads");
}
