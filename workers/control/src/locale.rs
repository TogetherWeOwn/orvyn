use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::json;
use worker::{Env, Response, Result};

use crate::{
    api::{arg, failure, Params},
    config,
    db::Db,
};

pub const SPANISH: &str = include_str!("../ui/es.json");

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Language {
    #[default]
    En,
    Es,
}

impl Language {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "en" => Some(Self::En),
            "es" => Some(Self::Es),
            _ => None,
        }
    }

    fn code(self) -> &'static str {
        match self {
            Self::En => "en",
            Self::Es => "es",
        }
    }
}

pub async fn translate(env: &Env, db: &Db, params: &Params) -> Result<Response> {
    let requested = crate::api::first_arg(params, &["lang", "language"]);
    let language = if requested.is_empty() {
        config::current(env, db).await?.interface_language
    } else if let Some(language) = Language::parse(requested) {
        language
    } else {
        return failure("Choose a supported language: en or es", 400);
    };
    let mut messages: BTreeMap<String, String> = serde_json::from_str(SPANISH)?;
    if matches!(language, Language::En) {
        for (original, translation) in &mut messages {
            translation.clone_from(original);
        }
    }
    let value = arg(params, "value");
    if value.len() > 1024 {
        return failure("Translation key exceeds the size limit", 400);
    }
    if value.is_empty() {
        if arg(params, "output").eq_ignore_ascii_case("xml") {
            let entries: Vec<_> = messages
                .into_iter()
                .map(|(source, translation)| json!({"source": source, "translation": translation}))
                .collect();
            return Response::from_json(&json!({"language": language.code(), "messages": entries}));
        }
        Response::from_json(&json!({"language": language.code(), "messages": messages}))
    } else {
        let translated = messages.get(value).map_or(value, String::as_str);
        Response::from_json(&json!({"language": language.code(), "translation": translated}))
    }
}
