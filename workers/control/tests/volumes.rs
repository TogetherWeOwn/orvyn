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

fn overlap_routes(names: &[&str]) -> ((bool, usize), (bool, usize)) {
    let grouped = volumes::group(names.iter().copied().enumerate().collect(), |(_, name)| {
        name
    });
    let [plan] = grouped.groups.as_slice() else {
        return ((false, 0), (false, 0));
    };
    if plan.format != "rar" || plan.volumes.len() < 2 {
        return ((false, 0), (false, 0));
    }

    let is_parity = |index: usize| {
        names[index]
            .rsplit_once('.')
            .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("par2"))
    };
    let mut previous_visits = 0;
    let previous = (0..names.len()).all(|index| {
        plan.volumes.iter().any(|&(volume, _)| {
            previous_visits += 1;
            volume == index
        }) || is_parity(index)
    });

    let mut marked = 0;
    let current = volumes::all_archive_or_parity(
        names.len(),
        plan.volumes
            .iter()
            .map(|&(index, _)| index)
            .inspect(|_| marked += 1),
        is_parity,
    );
    ((previous, previous_visits), (current, marked + names.len()))
}

#[test]
#[allow(clippy::print_stdout, reason = "reports the index visits it measures")]
fn overlap_membership_visits_each_volume_once() {
    let mut names = Vec::new();
    for position in 0..512 {
        if position == 0 {
            names.push("fixture.PAR2".to_owned());
        } else if position % 16 == 0 {
            names.push(format!("fixture.vol{position}+1.par2"));
        }
        let part = (position * 173 + 71) % 512 + 1;
        names.push(format!("fixture.part{part:03}.rar"));
    }
    let names = names.iter().map(String::as_str).collect::<Vec<_>>();
    let ((previous, previous_visits), (current, current_visits)) = overlap_routes(&names);
    assert!(previous && current);
    assert_eq!(current_visits, 512 + names.len());
    assert!(
        current_visits * 20 <= previous_visits,
        "{previous_visits} -> {current_visits} index visits"
    );
    println!("overlap selected, {previous_visits} -> {current_visits} index visits");
}

#[test]
fn overlap_membership_preserves_fallbacks() {
    for (names, overlaps) in [
        (
            &["fixture.part3.rar", "fixture.part1.rar", "notes.txt"][..],
            false,
        ),
        (&["fixture.part3.rar", "", "fixture.part1.rar"], false),
        (&["fixture.part1.rar", "fixture.par2"], false),
        (&["fixture.7z.002", "fixture.7z.001"], false),
        (
            &["fixture.part2.rar", "fixture.part1.rar", "other.rar"],
            false,
        ),
        (
            &["fixture.part3.rar", "fixture.part1.rar", "fixture.par2"],
            true,
        ),
    ] {
        let ((previous, _), (current, _)) = overlap_routes(names);
        assert_eq!((previous, current), (overlaps, overlaps), "{names:?}");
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
fn old_rar_volumes_go_on_after_r99() {
    let set = |count: usize| {
        let volume = |n: usize| format!("Film.{}{:02}", char::from(b"rStuvwXy"[n / 100]), n % 100);
        std::iter::once("film.rar".to_owned())
            .chain((0..count).map(volume))
            .collect::<Vec<_>>()
    };
    // None of these follows the last volume. `film.s+1` would be a number for `parse`.
    let others = [
        "film.s+1",
        "film.t05",
        "film.x6",
        "film.x64",
        "film.x064",
        "film.é0",
        "other.s00",
        "setup.x64",
    ];
    for (count, others) in [
        (99, &["film.s00"][..]),
        (100, &others),
        (100, &["film.s01"]),
        (101, &others),
        (201, &others),
        (800, &["film.z00.txt", "film.é0"]),
    ] {
        let mut names = set(count);
        names.reverse();
        names.extend(others.iter().map(|&name| name.to_owned()));
        let grouped = volumes::group(names, |name| name);
        let [film] = grouped.groups.as_slice() else {
            panic!("{count} volumes: {} groups", grouped.groups.len());
        };
        assert_eq!((film.prefix.as_str(), film.format), ("film", "rar"));
        assert_eq!(film.volumes, set(count));
        assert_eq!(grouped.singles, others);
        assert!(grouped.ambiguous.is_empty());
    }
}

#[test]
fn reports_groups_where_two_files_claim_one_volume() {
    for names in [
        &["Pack.part01.rar", "pack.part01.rar", "pack.part02.rar"][..],
        &["Pack.zip", "pack.zip"],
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
#[allow(clippy::print_stdout, reason = "reports the index work it measures")]
fn direct_hints_keep_positions_without_index_strings() {
    let names = [
        "Zulu.part2.rar",
        "alpha.zip",
        "alpha.z01",
        "x.rar",
        "X.rar",
        "x.rar.part02.rar",
        "X.rar.part01.rar",
        "ARCHIVE-2-RAR",
        "zulu.part1.rar",
    ]
    .map(str::to_owned)
    .into_iter()
    .chain((0..503).map(|offset| format!("bulk.part{:03}.rar", (offset * 173 + 71) % 503 + 1)))
    .collect::<Vec<_>>();
    assert_eq!(names.len(), 512);

    let mut encodes = 0;
    let mut parses = 0;
    let old_hints = names
        .iter()
        .enumerate()
        .map(|(index, name)| {
            encodes += 1;
            (index.to_string(), name.clone())
        })
        .collect();
    let mut previous = volumes::group(old_hints, |(_, name)| name)
        .groups
        .into_iter()
        .map(|group| {
            let volumes = group
                .volumes
                .into_iter()
                .map(|(scope, name)| {
                    parses += 1;
                    (scope.parse::<usize>().unwrap(), name)
                })
                .collect::<Vec<_>>();
            (group.prefix, group.format, volumes)
        })
        .collect::<Vec<_>>();
    previous.sort_by_key(|(_, _, volumes)| volumes.iter().map(|(index, _)| *index).min());

    let current = volumes::group_hints(names.iter().map(String::as_str));
    assert_eq!(current.len(), previous.len());
    for (group, (prefix, format, previous_volumes)) in current.iter().zip(&previous) {
        assert_eq!((&group.prefix, group.format), (prefix, *format));
        assert!(group.volumes.iter().copied().eq(previous_volumes
            .iter()
            .map(|(index, name)| (*index, name.as_str()))));
        for &(index, hint) in &group.volumes {
            assert!(std::ptr::eq(hint, names[index].as_str()));
        }
    }
    assert_eq!(
        current
            .iter()
            .map(|group| group.prefix.as_str())
            .collect::<Vec<_>>(),
        ["zulu", "alpha", "archive-2-rar_", "bulk"]
    );

    let order = [0, 5, 1, 2, 6, 8, 3, 4, 7]
        .into_iter()
        .chain(9..512)
        .collect::<Vec<_>>();
    let boundaries = |groups: Vec<Vec<usize>>| {
        let mut pauses = groups
            .into_iter()
            .map(|indices| {
                order
                    .iter()
                    .rposition(|index| indices.contains(index))
                    .unwrap()
            })
            .collect::<Vec<_>>();
        pauses.sort_unstable();
        pauses
            .into_iter()
            .map(|position| order[position])
            .collect::<Vec<_>>()
    };
    let previous_pauses = boundaries(
        previous
            .iter()
            .map(|(_, _, volumes)| volumes.iter().map(|(index, _)| *index).collect())
            .collect(),
    );
    let current_pauses = boundaries(
        current
            .iter()
            .map(|group| group.volumes.iter().map(|&(index, _)| index).collect())
            .collect(),
    );
    assert_eq!(current_pauses, previous_pauses);
    assert_eq!(current_pauses, [2, 6, 8, 511]);
    assert_eq!((encodes, parses), (512, 509));
    println!("512 hints: index string encodes {encodes} -> 0, parses {parses} -> 0");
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
