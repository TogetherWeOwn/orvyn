use crate::{validate_path, Error, Result};

/// Map staged archive paths to destination paths, preserving each input index
/// so callers can publish from the original staging object.
pub fn publication_paths(prefix: &str, paths: &[&str]) -> Result<Vec<(usize, String)>> {
    if !prefix.is_empty() {
        validate_path(prefix)?;
    }
    let relative = paths
        .iter()
        .map(|path| {
            validate_path(path)?;
            if prefix.is_empty() {
                return Ok(*path);
            }
            path.strip_prefix(prefix)
                .and_then(|path| path.strip_prefix('/'))
                .ok_or(Error::Invalid("output path outside archive prefix"))
        })
        .collect::<Result<Vec<_>>>()?;

    let text_sidecars = relative.iter().any(|path| {
        !is_sidecar(path, false)
            && path.rsplit_once('.').is_some_and(|(_, ext)| {
                [
                    "mkv", "mp4", "m4v", "avi", "mov", "webm", "m2ts", "flac", "mp3", "m4a", "wav",
                ]
                .iter()
                .any(|known| ext.eq_ignore_ascii_case(known))
            })
    });
    let mut payloads = relative
        .iter()
        .enumerate()
        .filter(|(_, path)| !is_sidecar(path, text_sidecars));
    let only_payload = match (payloads.next(), payloads.next(), relative.as_slice()) {
        (Some(payload), None, _) => Some(payload),
        (None, None, [path]) => Some((0, path)),
        _ => None,
    };
    if let Some((index, path)) = only_payload {
        let leaf = path.rsplit('/').next().unwrap_or(path);
        let (parent, outer) = prefix.rsplit_once('/').unwrap_or(("", prefix));
        let prefix = if outer.len() >= 24 && outer.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            parent
        } else {
            prefix
        };
        let key = join(prefix, leaf);
        if validate_path(&key).is_ok() {
            return Ok(vec![(index, key)]);
        }
    }

    // Strip one wrapper directory only when every member shares it. The
    // remaining relative paths and supplemental files preserve the release layout.
    let wrapper = relative
        .first()
        .and_then(|first| first.split_once('/'))
        .map(|(root, _)| root)
        .filter(|root| {
            relative.iter().all(|path| {
                path.split_once('/').is_some_and(|(first, rest)| {
                    first == *root && validate_path(&join(prefix, rest)).is_ok()
                })
            })
        });
    Ok(relative
        .into_iter()
        .enumerate()
        .map(|(index, path)| {
            let key = match wrapper {
                Some(root) => join(prefix, &path[root.len() + 1..]),
                None => paths[index].to_owned(),
            };
            (index, key)
        })
        .collect())
}

fn join(prefix: &str, path: &str) -> String {
    if prefix.is_empty() {
        path.to_owned()
    } else {
        format!("{prefix}/{path}")
    }
}

fn is_sidecar(path: &str, text_sidecars: bool) -> bool {
    let (directories, leaf) = path.rsplit_once('/').unwrap_or(("", path));
    if directories.split('/').any(is_auxiliary_name) {
        return true;
    }
    leaf.rsplit_once('.').is_some_and(|(stem, ext)| {
        ["nfo", "sfv"]
            .iter()
            .any(|suffix| ext.eq_ignore_ascii_case(suffix))
            || (text_sidecars && ext.eq_ignore_ascii_case("txt"))
            || is_auxiliary_name(stem)
            || stem
                .rsplit(['.', '-', '_', ' '])
                .next()
                .is_some_and(is_auxiliary_name)
    })
}

fn is_auxiliary_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("sample") || name.eq_ignore_ascii_case("proof")
}
