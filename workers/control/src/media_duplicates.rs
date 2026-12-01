use serde::{Deserialize, Serialize};
use worker::{wasm_bindgen::JsValue, Result};

use crate::{
    db::Db,
    output::{number, words},
};

pub const HOLD_PHASE: &str = "Possible media duplicate";

#[derive(Clone, Copy, Default, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    #[default]
    Allow = 0,
    Warn = 1,
    Hold = 2,
    Reject = 3,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Policy {
    pub episode: Action,
    pub season: Action,
    pub movie: Action,
    pub allow_corrections: bool,
}

impl Policy {
    pub fn enabled(&self) -> bool {
        [self.episode, self.season, self.movie]
            .into_iter()
            .any(|action| action != Action::Allow)
    }

    pub fn intake(&self, name: &str) -> Intake {
        let Some(identity) = Identity::parse(name) else {
            return Intake::default();
        };
        let action = match identity.kind {
            Kind::Episode => self.episode,
            Kind::Season => self.season,
            Kind::Movie => self.movie,
        };
        Intake {
            revision: identity.revision,
            minimum_revision: if self.allow_corrections {
                identity.revision
            } else {
                0
            },
            key: identity.key,
            action,
        }
    }
}

#[derive(Default)]
pub struct Intake {
    pub action: Action,
    key: String,
    revision: u32,
    minimum_revision: u32,
}

impl Intake {
    pub fn bindings(&self) -> [JsValue; 4] {
        [
            self.key.as_str().into(),
            self.revision.into(),
            self.minimum_revision.into(),
            (self.action as u8).into(),
        ]
    }
}

// Keep the test and the admission write inside one D1 statement. An intake
// reservation counts even while the owning request is still writing its NZB.
pub const VERDICT: &str = "CASE WHEN incoming.action <> 0 AND EXISTS (
    SELECT 1 FROM jobs AS other
    WHERE other.media_key = incoming.media_key AND other.media_key <> ''
      AND other.id <> incoming.id AND (incoming.parent IS NULL OR other.id <> incoming.parent)
      AND other.media_revision >= incoming.minimum_revision
      AND other.state IN ('ingesting', 'queued', 'paused', 'active', 'cancelling', 'completed')
) THEN incoming.action ELSE 0 END";

enum Kind {
    Episode,
    Season,
    Movie,
}

struct Identity {
    kind: Kind,
    key: String,
    revision: u32,
}

impl Identity {
    fn parse(name: &str) -> Option<Self> {
        let parts: Vec<_> = words(name).map(str::to_lowercase).collect();
        for (index, word) in parts.iter().enumerate().skip(1) {
            let pair = episode_pair(word);
            if let Some((season, episode)) = pair.and_then(|(season, episode)| {
                Some((season_number(season)?, episode_number(episode)?))
            }) {
                if parts
                    .get(index + 1)
                    .is_some_and(|next| episode_suffix(next) || episode_pair(next).is_some())
                {
                    return None;
                }
                return Some(Self::new(
                    Kind::Episode,
                    &parts,
                    index,
                    format!("episode:{season}:{episode}"),
                ));
            }
            if let Some(season) = word.strip_prefix('s').and_then(|s| number(s, 2)) {
                if parts.get(index + 1).is_some_and(|next| {
                    episode_suffix(next)
                        || next.strip_prefix('s').and_then(|s| number(s, 2)).is_some()
                }) {
                    return None;
                }
                return Some(Self::new(
                    Kind::Season,
                    &parts,
                    index,
                    format!("season:{season}"),
                ));
            }
            if pair.is_some_and(|(season, rest)| {
                season_number(season).is_some()
                    && rest.bytes().next().is_some_and(|b| b.is_ascii_digit())
            }) {
                return None;
            }
        }
        // Prefer the last plausible year before the release metadata, to allow
        // titles such as a film ending in a four-digit number.
        let (index, year) = parts
            .iter()
            .enumerate()
            .skip(1)
            .rev()
            .find_map(|(index, part)| {
                let year = number(part, 4).filter(|year| (1900..=2199).contains(year))?;
                let suffix = &parts[index + 1..];
                (suffix.is_empty() || suffix.iter().any(|part| movie_release_marker(part)))
                    .then_some((index, year))
            })?;
        if parts
            .get(index + 1)
            .and_then(|part| number(part, 2))
            .is_some()
            && parts
                .get(index + 2)
                .and_then(|part| number(part, 2))
                .is_some()
        {
            return None;
        }
        Some(Self::new(
            Kind::Movie,
            &parts,
            index,
            format!("movie:{year}"),
        ))
    }

    fn new(kind: Kind, parts: &[String], index: usize, marker: String) -> Self {
        let revision = parts[index + 1..]
            .iter()
            .filter_map(|word| {
                let revision = word
                    .strip_prefix("proper")
                    .or_else(|| word.strip_prefix("repack"))?;
                if revision.is_empty() {
                    Some(1)
                } else {
                    number(revision, 1).or_else(|| number(revision, 2))
                }
            })
            .max()
            .unwrap_or(0);
        let key = format!("{marker}:{}", parts[..index].join(" "));
        Self {
            kind,
            key,
            revision,
        }
    }
}

fn season_number(value: &str) -> Option<u32> {
    number(value, 1).or_else(|| number(value, 2))
}

fn episode_number(value: &str) -> Option<u32> {
    number(value, 2).or_else(|| number(value, 3))
}

fn episode_pair(value: &str) -> Option<(&str, &str)> {
    value
        .strip_prefix('s')
        .and_then(|word| word.split_once('e'))
        .or_else(|| value.split_once('x'))
        .filter(|(season, _)| season_number(season).is_some())
}

fn episode_suffix(value: &str) -> bool {
    value.strip_prefix('e').and_then(episode_number).is_some() || episode_number(value).is_some()
}

fn movie_release_marker(value: &str) -> bool {
    matches!(
        value,
        "480p"
            | "576p"
            | "720p"
            | "1080p"
            | "1080i"
            | "2160p"
            | "4320p"
            | "bluray"
            | "bdrip"
            | "brrip"
            | "web"
            | "webdl"
            | "webrip"
            | "dvdrip"
            | "hdtv"
            | "remux"
            | "x264"
            | "x265"
            | "h264"
            | "h265"
            | "hevc"
    ) || ["proper", "repack"]
        .iter()
        .any(|marker| value.starts_with(marker))
}

pub async fn index_older_jobs(db: &Db) -> Result<bool> {
    #[derive(Deserialize)]
    struct LegacyJob {
        id: String,
        name: String,
        grab_payload: Option<String>,
    }

    const BATCH: usize = 64;
    let jobs: Vec<LegacyJob> = db
        .sql(
            "SELECT id, name, CASE WHEN grab_payload IS NOT NULL THEN '' END AS grab_payload
             FROM jobs WHERE media_key IS NULL ORDER BY sequence LIMIT ?",
            &[(BATCH as u32).into()],
        )?
        .all()
        .await?
        .results()?;
    if jobs.is_empty() {
        return Ok(true);
    }
    let updates: Vec<_> = jobs
        .iter()
        .map(|job| {
            let identity = job
                .grab_payload
                .is_none()
                .then(|| Identity::parse(&job.name))
                .flatten();
            let (key, revision) = identity.map_or((String::new(), 0), |identity| {
                (identity.key, identity.revision)
            });
            (job.id.as_str(), key, revision)
        })
        .collect();
    db.sql(
        "WITH updates AS MATERIALIZED (
            SELECT value ->> 0 AS id, value ->> 1 AS media_key, value ->> 2 AS media_revision
            FROM json_each(?)
         ) UPDATE jobs SET media_key = updates.media_key, media_revision = updates.media_revision
         FROM updates WHERE jobs.id = updates.id AND jobs.media_key IS NULL",
        &[serde_json::to_string(&updates)?.into()],
    )?
    .run()
    .await?;
    Ok(jobs.len() < BATCH)
}
