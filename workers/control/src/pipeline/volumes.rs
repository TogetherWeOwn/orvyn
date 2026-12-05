//! Archive volume naming and grouping. Kept free of Worker types so host tests can include it.

use std::collections::{BTreeMap, BTreeSet};

pub struct Group<T> {
    pub prefix: String,
    pub format: &'static str,
    pub volumes: Vec<T>,
}

pub struct Grouped<T> {
    pub groups: Vec<Group<T>>,
    pub singles: Vec<T>,
    /// Format and files of each group in which two files claim one volume: names that
    /// differ only in case, or two numbering schemes for the same volume. Their order is
    /// unknown, so they are neither grouped nor single.
    pub ambiguous: Vec<(&'static str, Vec<T>)>,
}

/// Plan archives in first NZB appearance order, keeping each volume's original position.
pub fn group_hints<'a>(hints: impl IntoIterator<Item = &'a str>) -> Vec<Group<(usize, &'a str)>> {
    let hints = hints
        .into_iter()
        .enumerate()
        .filter(|&(_, hint)| !hint.is_empty())
        .collect();
    let mut groups = group(hints, |&(_, hint)| hint).groups;
    groups.sort_by_key(|group| group.volumes.iter().map(|&(index, _)| index).min());
    groups
}

/// Visit each planned volume index once, then check files outside the archive.
pub fn all_archive_or_parity(
    file_count: usize,
    volume_indices: impl IntoIterator<Item = usize>,
    is_parity: impl Fn(usize) -> bool,
) -> bool {
    let mut is_volume = vec![false; file_count];
    for index in volume_indices {
        is_volume[index] = true;
    }
    is_volume
        .into_iter()
        .enumerate()
        .all(|(index, volume)| volume || is_parity(index))
}

/// Groups archive volumes by base name and format, ignoring ASCII case, and orders each
/// group by volume number.
pub fn group<T>(files: Vec<T>, name: impl Fn(&T) -> &str) -> Grouped<T> {
    let mut found = BTreeMap::<(String, &'static str), Vec<(u32, T)>>::new();
    let mut singles = Vec::new();
    let mut occupied = BTreeSet::new();
    for file in files {
        let lower = name(&file).to_ascii_lowercase();
        let Some((base, format, number)) = archive_volume(&lower) else {
            occupied.insert(lower);
            singles.push(file);
            continue;
        };
        found
            .entry((base.into(), format))
            .or_default()
            .push((number, file));
    }
    let mut ordered = Vec::new();
    let mut ambiguous = Vec::new();
    for (key, mut volumes) in found {
        volumes.sort_by_key(|entry| entry.0);
        if volumes.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            // Callers may publish ambiguous files under their own names.
            occupied.extend(
                volumes
                    .iter()
                    .map(|(_, file)| name(file).to_ascii_lowercase()),
            );
            ambiguous.push((key.1, volumes.into_iter().map(|entry| entry.1).collect()));
        } else {
            ordered.push((key, volumes));
        }
    }
    let mut groups = Vec::new();
    for ((base, format), volumes) in ordered {
        let mut prefix = base;
        if prefix.is_empty() || prefix == "." || prefix == ".." || occupied.contains(&prefix) {
            prefix = format!("archive-{}-{format}", groups.len());
            while occupied.contains(&prefix) {
                prefix.push('_');
            }
        }
        occupied.insert(prefix.clone());
        groups.push(Group {
            prefix,
            format,
            volumes: volumes.into_iter().map(|entry| entry.1).collect(),
        });
    }
    Grouped {
        groups,
        singles,
        ambiguous,
    }
}

/// Base name, format and volume number of a lowercase archive volume name.
pub fn archive_volume(name: &str) -> Option<(&str, &'static str, u32)> {
    let (base, extension) = name.rsplit_once('.')?;
    match extension {
        "rar" => {
            if let Some((stem, part)) = base.rsplit_once(".part") {
                if let Ok(number) = part.parse() {
                    return Some((stem, "rar", number));
                }
            }
            Some((base, "rar", 0))
        }
        "7z" => Some((base, "7z", 0)),
        "zip" => Some((base, "zip", u32::MAX)),
        "tar" => Some((base, "tar", 0)),
        other if other.len() == 3 => {
            let (prefix, tail) = other.split_at_checked(1)?;
            match prefix {
                "r" => Some((base, "rar", tail.parse::<u32>().ok()? + 1)),
                "z" => Some((base, "zip", tail.parse().ok()?)),
                _ => {
                    let number = other.parse().ok()?;
                    if let Some(stem) = base.strip_suffix(".7z") {
                        Some((stem, "7z", number))
                    } else {
                        base.strip_suffix(".zip").map(|stem| (stem, "zip", number))
                    }
                }
            }
        }
        _ => None,
    }
}
