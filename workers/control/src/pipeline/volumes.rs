use std::collections::{BTreeMap, BTreeSet};

pub struct Group<T> {
    pub prefix: String,
    pub format: &'static str,
    pub volumes: Vec<T>,
}

pub struct Grouped<T> {
    pub groups: Vec<Group<T>>,
    pub singles: Vec<T>,
    pub ambiguous: Vec<(&'static str, Vec<T>)>,
}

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

/// The old-style RAR sets that go up to `.r99`, by the lowercase name without the extension.
pub fn full_sets<'a>(names: impl IntoIterator<Item = &'a str>) -> BTreeSet<String> {
    names
        .into_iter()
        .filter_map(|name| name.rsplit_once('.'))
        .filter(|(_, extension)| extension.eq_ignore_ascii_case("r99"))
        .map(|(base, _)| base.to_ascii_lowercase())
        .collect()
}

/// Like `archive_volume`, but knows that `.s00` to `.y99` follow the `.r99` of a full set.
/// Without that set the extension proves nothing: `setup.x64` is a program.
pub fn volume_among<'a>(
    name: &'a str,
    full: &BTreeSet<String>,
) -> Option<(&'a str, &'static str, u32)> {
    archive_volume(name).or_else(|| {
        let (base, extension) = name.rsplit_once('.')?;
        if extension.len() != 3 || !full.contains(base) {
            return None;
        }
        let (letter, number) = extension.split_at_checked(1)?;
        let hundreds = "rstuvwxy".find(letter)? as u32;
        Some((
            base,
            "rar",
            hundreds * 100 + number.parse::<u32>().ok()? + 1,
        ))
    })
}

pub fn group<T>(files: Vec<T>, name: impl Fn(&T) -> &str) -> Grouped<T> {
    let files: Vec<_> = files
        .into_iter()
        .map(|file| (name(&file).to_ascii_lowercase(), file))
        .collect();
    let full = full_sets(files.iter().map(|(lower, _)| lower.as_str()));
    let mut found = BTreeMap::<(String, &'static str), Vec<(u32, T)>>::new();
    let mut singles = Vec::new();
    let mut occupied = BTreeSet::new();
    for (lower, file) in files {
        let Some((base, format, number)) = volume_among(&lower, &full) else {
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
