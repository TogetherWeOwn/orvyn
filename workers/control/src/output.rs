use serde::{Deserialize, Serialize};

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(default)]
pub struct Policy {
    pub sorters: Vec<Sorter>,
    pub unwanted_extensions: Vec<String>,
    pub extension_mode: ExtensionMode,
    pub unwanted_action: UnwantedAction,
    pub cleanup_extensions: Vec<String>,
    pub rename_ignore_extensions: Vec<String>,
    pub ignore_samples: bool,
    pub deobfuscate: bool,
    pub flat: bool,
    pub collapse_folders: bool,
    pub replace_spaces: bool,
    pub replace_underscores: bool,
    pub replace_dots: bool,
    pub ascii_names: bool,
    pub max_folder_bytes: usize,
    pub collision: Collision,
    pub download_all_parity: bool,
    pub fast_fail: bool,
    pub retain_failed_output: bool,
    pub keep_parity: bool,
    pub quick_verify: bool,
    pub verify_extracted_parity: bool,
    pub quick_verify_ignored_extensions: Vec<String>,
    pub direct_unpack: bool,
    pub direct_unpack_concurrency: usize,
    pub pause_download_during_processing: bool,
    pub resubmit_nzb_only: bool,
    pub unpack_rar: bool,
    pub unpack_7z: bool,
    pub unpack_tar: bool,
    pub join_numbered_parts: bool,
    pub join_transport_streams: bool,
    pub recursive_unpack: bool,
    pub password_action: PasswordAction,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            sorters: Vec::new(),
            unwanted_extensions: Vec::new(),
            extension_mode: ExtensionMode::DenyList,
            unwanted_action: UnwantedAction::Allow,
            cleanup_extensions: Vec::new(),
            rename_ignore_extensions: Vec::new(),
            ignore_samples: false,
            deobfuscate: true,
            flat: false,
            collapse_folders: false,
            replace_spaces: false,
            replace_underscores: false,
            replace_dots: false,
            ascii_names: false,
            max_folder_bytes: 240,
            collision: Collision::Fail,
            download_all_parity: false,
            fast_fail: true,
            retain_failed_output: false,
            keep_parity: false,
            quick_verify: false,
            verify_extracted_parity: false,
            quick_verify_ignored_extensions: Vec::new(),
            direct_unpack: true,
            direct_unpack_concurrency: 1,
            pause_download_during_processing: false,
            resubmit_nzb_only: false,
            unpack_rar: true,
            unpack_7z: true,
            unpack_tar: false,
            join_numbered_parts: false,
            join_transport_streams: false,
            recursive_unpack: false,
            password_action: PasswordAction::Fail,
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionMode {
    #[default]
    DenyList,
    AllowList,
}

#[derive(Clone, Copy, Deserialize, Serialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum UnwantedAction {
    #[default]
    Allow,
    Skip,
    Pause,
    Fail,
    Abort,
}

#[derive(Clone, Copy, Deserialize, Serialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Collision {
    #[default]
    Fail,
    Suffix,
    Replace,
}

#[derive(Clone, Copy, Deserialize, Serialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PasswordAction {
    #[default]
    Fail,
    Pause,
    KeepArchive,
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(default)]
pub struct Sorter {
    pub enabled: bool,
    pub kind: Kind,
    pub categories: Vec<String>,
    pub folder: String,
    pub filename: String,
    pub minimum_bytes: u64,
    pub part_label: String,
}

impl Default for Sorter {
    fn default() -> Self {
        Self {
            enabled: true,
            kind: Kind::Release,
            categories: Vec::new(),
            folder: "{release}".into(),
            filename: String::new(),
            minimum_bytes: 0,
            part_label: " - Part {part}".into(),
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Episode,
    Season,
    Movie,
    Date,
    #[default]
    Release,
}

struct Metadata<'a> {
    release: &'a str,
    title: String,
    season: String,
    episode: String,
    year: String,
    date: String,
}

pub(crate) fn leaf(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

pub(crate) fn stem_ext(path: &str) -> (&str, &str) {
    leaf(path).rsplit_once('.').unwrap_or((leaf(path), ""))
}

fn listed(list: &[String], extension: &str) -> bool {
    list.iter()
        .any(|item| item.trim_start_matches('.').eq_ignore_ascii_case(extension))
}

pub(crate) fn is_media(extension: &str) -> bool {
    matches!(
        extension.to_ascii_lowercase().as_str(),
        "mkv"
            | "mp4"
            | "m4v"
            | "avi"
            | "mov"
            | "webm"
            | "m2ts"
            | "ts"
            | "flac"
            | "mp3"
            | "m4a"
            | "wav"
    )
}

pub(crate) fn is_sidecar(extension: &str) -> bool {
    matches!(
        extension.to_ascii_lowercase().as_str(),
        "srt" | "ass" | "ssa" | "vtt" | "sub" | "idx" | "nfo" | "smi" | "sup"
    )
}

pub(crate) fn words(value: &str) -> impl DoubleEndedIterator<Item = &str> {
    value
        .split(['.', '_', ' ', '-'])
        .filter(|word| !word.is_empty())
}

pub(crate) fn number(text: &str, digits: usize) -> Option<u32> {
    (text.len() == digits && text.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| text.parse().ok())
        .flatten()
}

impl<'a> Metadata<'a> {
    fn parse(release: &'a str, kind: Kind) -> Option<Self> {
        let parts = words(release).collect::<Vec<_>>();
        let mut result = Self {
            release,
            title: parts.join(" "),
            season: String::new(),
            episode: String::new(),
            year: String::new(),
            date: String::new(),
        };
        if matches!(kind, Kind::Release) {
            return Some(result);
        }
        for (index, part) in parts.iter().enumerate().skip(1) {
            let lower = part.to_ascii_lowercase();
            let season = lower.strip_prefix('s');
            let year = number(part, 4).filter(|year| (1900..=2199).contains(year));
            match kind {
                Kind::Episode => {
                    let pair = season
                        .and_then(|suffix| suffix.split_once('e'))
                        .or_else(|| lower.split_once('x'));
                    let Some((season, episode)) = pair else {
                        continue;
                    };
                    let (Some(season), Some(episode)) = (
                        number(season, 1).or_else(|| number(season, 2)),
                        number(episode, 2).or_else(|| number(episode, 3)),
                    ) else {
                        continue;
                    };
                    result.season = format!("{season:02}");
                    result.episode = format!("{episode:02}");
                }
                Kind::Season => {
                    let Some(season) = season.and_then(|suffix| number(suffix, 2)) else {
                        continue;
                    };
                    result.season = format!("{season:02}");
                }
                Kind::Movie => {
                    let Some(year) = year else { continue };
                    result.year = year.to_string();
                }
                Kind::Date => {
                    let Some((year, month, day)) = year
                        .zip(parts.get(index + 1).and_then(|part| number(part, 2)))
                        .zip(parts.get(index + 2).and_then(|part| number(part, 2)))
                        .map(|((year, month), day)| (year, month, day))
                        .filter(|&(year, month, day)| valid_date(year, month, day))
                    else {
                        continue;
                    };
                    result.year = year.to_string();
                    result.date = format!("{year}-{month:02}-{day:02}");
                }
                Kind::Release => unreachable!(),
            }
            result.title = parts[..index].join(" ");
            return Some(result);
        }
        None
    }

    fn value(&self, token: &str) -> Option<&str> {
        match token {
            "release" => Some(self.release),
            "title" => Some(&self.title),
            "season" => Some(&self.season),
            "episode" => Some(&self.episode),
            "year" => Some(&self.year),
            "date" => Some(&self.date),
            _ => None,
        }
    }
}

fn valid_date(year: u32, month: u32, day: u32) -> bool {
    let february =
        if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) {
            29
        } else {
            28
        };
    [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
        .get(month.wrapping_sub(1) as usize)
        .is_some_and(|&end| (1..=end).contains(&day))
}

fn render(template: &str, mut token: impl FnMut(&str) -> Option<String>) -> Option<String> {
    let mut result = String::new();
    let mut remaining = template;
    while let Some(open) = remaining.find('{') {
        let (before, tail) = remaining.split_at(open);
        if before.contains('}') {
            return None;
        }
        let (key, tail) = tail[1..].split_once('}')?;
        result.push_str(before);
        result.push_str(&token(key)?);
        if result.len() > 4096 {
            return None;
        }
        remaining = tail;
    }
    if remaining.contains('}') {
        return None;
    }
    result.push_str(remaining);
    Some(result)
}

fn allowed_token(kind: Kind, token: &str) -> bool {
    matches!(token, "title" | "release")
        || match kind {
            Kind::Episode => matches!(token, "season" | "episode"),
            Kind::Season => token == "season",
            Kind::Movie => token == "year",
            Kind::Date => matches!(token, "date" | "year"),
            Kind::Release => false,
        }
}

pub(crate) fn safe_path(path: &str) -> bool {
    !path.contains(['\\', ':'])
        && !path.chars().any(char::is_control)
        && path
            .split('/')
            .all(|part| !part.is_empty() && !matches!(part.trim(), "" | "." | ".."))
}

impl Policy {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !(1..=2).contains(&self.direct_unpack_concurrency) {
            return Err("Use one or two concurrent Direct Unpack archives");
        }
        if !(32..=240).contains(&self.max_folder_bytes) {
            return Err("Use a maximum folder length between 32 and 240 bytes");
        }
        for list in [
            &self.unwanted_extensions,
            &self.cleanup_extensions,
            &self.rename_ignore_extensions,
            &self.quick_verify_ignored_extensions,
        ] {
            if list.len() > 64
                || list.iter().any(|ext| {
                    let ext = ext.strip_prefix('.').unwrap_or(ext);
                    ext.is_empty()
                        || ext.len() > 16
                        || !ext.bytes().all(|byte| byte.is_ascii_alphanumeric())
                })
            {
                return Err("Use up to 64 file extensions containing letters or numbers");
            }
        }
        if self.sorters.len() > 12 {
            return Err("Use up to 12 output sorters");
        }
        for sorter in &self.sorters {
            let sample = |template: &str| {
                render(template, |token| {
                    allowed_token(sorter.kind, token).then(|| "sample".into())
                })
            };
            if sorter.categories.len() > 40
                || sorter
                    .categories
                    .iter()
                    .any(|name| !crate::config::valid_category(name))
                || sorter.minimum_bytes > 9_007_199_254_740_991
                || sorter.folder.len() > 256
                || sorter.folder.split('/').count() > 8
                || !sample(&sorter.folder).is_some_and(|path| safe_path(&path))
                || sorter.filename.len() > 160
                || !sorter.filename.is_empty()
                    && !sample(&sorter.filename)
                        .is_some_and(|path| safe_path(&path) && !path.contains('/'))
                || sorter.part_label.len() > 48
                || !sorter.part_label.contains("{part}")
                || !render(&sorter.part_label, |token| {
                    (token == "part").then(|| "1".into())
                })
                .is_some_and(|value| safe_path(&value) && !value.contains('/'))
            {
                return Err("Check sorter categories, templates, part label and minimum file size");
            }
        }
        Ok(())
    }

    pub(crate) fn sort<'a>(&'a self, release: &'a str, category: &str) -> Option<Sort<'a>> {
        self.sorters.iter().find_map(|sorter| {
            if !sorter.enabled
                || !sorter.categories.is_empty()
                    && !sorter.categories.iter().any(|name| name == category)
            {
                return None;
            }
            Metadata::parse(release, sorter.kind).map(|metadata| Sort { sorter, metadata })
        })
    }

    pub(crate) fn unwanted(&self, path: &str) -> bool {
        let contains = listed(&self.unwanted_extensions, stem_ext(path).1);
        match self.extension_mode {
            ExtensionMode::DenyList => contains,
            ExtensionMode::AllowList => !contains,
        }
    }

    pub(crate) fn cleanup_extension(&self, path: &str) -> bool {
        listed(&self.cleanup_extensions, stem_ext(path).1)
    }

    pub(crate) fn cleanup(&self, path: &str) -> bool {
        let (stem, ext) = stem_ext(path);
        self.cleanup_extension(path)
            || self.ignore_samples
                && is_media(ext)
                && (words(stem).any(|word| word.eq_ignore_ascii_case("sample"))
                    || path
                        .split('/')
                        .any(|component| component.eq_ignore_ascii_case("sample")))
    }

    pub(crate) fn rename_ignored(&self, path: &str) -> bool {
        listed(&self.rename_ignore_extensions, stem_ext(path).1)
    }

    pub(crate) fn quick_verify_ignored(&self, path: &str) -> bool {
        listed(&self.quick_verify_ignored_extensions, stem_ext(path).1)
    }

    fn component(&self, value: &str, limit: usize) -> String {
        let mut result = String::new();
        for ch in value.chars() {
            let ch = match ch {
                ' ' if self.replace_spaces => '_',
                '_' if self.replace_underscores => ' ',
                '.' if self.replace_dots => ' ',
                ch if self.ascii_names
                    && !(ch.is_ascii_alphanumeric() || matches!(ch, ' ' | '_' | '-' | '.')) =>
                {
                    '_'
                }
                ch => ch,
            };
            if result.len() + ch.len_utf8() > limit {
                break;
            }
            result.push(ch);
        }
        let result = result.trim_matches([' ', '.']);
        if result.is_empty() {
            "_".into()
        } else {
            result.to_owned()
        }
    }

    pub(crate) fn folder_path(&self, path: &str) -> String {
        path.split('/')
            .map(|part| self.component(part, self.max_folder_bytes))
            .collect::<Vec<_>>()
            .join("/")
    }

    pub(crate) fn file_path(&self, directory: &str, stem: &str, extension: &str) -> String {
        let suffix = if extension.is_empty() {
            String::new()
        } else {
            format!(".{extension}")
        };
        let leaf = self.component(stem, 240usize.saturating_sub(suffix.len()));
        self.relative_path(directory, &format!("{leaf}{suffix}"))
    }

    pub(crate) fn relative_path(&self, directory: &str, leaf: &str) -> String {
        if directory.is_empty() || self.flat {
            leaf.to_owned()
        } else {
            format!("{}/{leaf}", self.folder_path(directory))
        }
    }
}

pub(crate) struct Sort<'a> {
    sorter: &'a Sorter,
    metadata: Metadata<'a>,
}

impl Sort<'_> {
    pub(crate) fn folder(&self) -> String {
        self.render(&self.sorter.folder)
    }

    pub(crate) fn filename(&self, bytes: u64, extension: &str) -> Option<String> {
        (!self.sorter.filename.is_empty()
            && bytes >= self.sorter.minimum_bytes
            && is_media(extension))
        .then(|| self.render(&self.sorter.filename))
    }

    pub(crate) fn part_label(&self, part: usize) -> String {
        render(&self.sorter.part_label, |key| {
            (key == "part").then(|| part.to_string())
        })
        .expect("validated part label")
    }

    fn render(&self, template: &str) -> String {
        render(template, |token| {
            self.metadata.value(token).map(str::to_owned)
        })
        .unwrap_or_else(|| self.metadata.release.to_owned())
    }
}
