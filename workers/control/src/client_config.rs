use serde_json::{json, Value};
use worker::{Env, Response, Result};

use crate::{
    api::{arg, client_categories, failure, Params},
    config::{self, Settings},
    db::Db,
    diagnostics::Level,
};

fn view(settings: &Settings) -> Value {
    let servers: Vec<_> = settings
        .servers
        .iter()
        .map(|server| {
            json!({
                "name": server.label(), "host": server.host, "port": server.port,
                "connections": server.connections, "priority": server.tier, "ssl": true,
                "enable": server.enabled, "policy": server.policy,
            })
        })
        .collect();
    let sorters: Vec<_> = settings
        .output
        .sorters
        .iter()
        .enumerate()
        .map(|(index, sorter)| {
            let categories: Vec<_> = sorter.categories.iter().map(|name| {
                if name == "default" { "Default" } else { name.as_str() }
            }).collect();
            json!({
                "name": index.to_string(), "enable": sorter.enabled, "kind": sorter.kind,
                "is_active": sorter.enabled, "sort_cats": categories,
                "categories": sorter.categories, "folder": sorter.folder, "filename": sorter.filename,
                "minimum_bytes": sorter.minimum_bytes, "part_label": sorter.part_label,
            })
        })
        .collect();
    json!({
        "misc": {
            "complete_dir": settings.completed_path,
            "pre_check": settings.download.preflight,
            "selftest_host": settings.selftest_host,
            "quota_period": settings.quota_period,
            "quota_rollover_day": settings.quota_rollover_day,
            "enable_tv_sorting": false,
            "enable_date_sorting": false,
            "enable_movie_sorting": false,
            "history_retention": "",
            "history_retention_option": if settings.history_max_entries == 0 { "all" } else { "number-archive" },
            "history_retention_number": settings.history_max_entries,
            "log_level": settings.log_level,
            "api_logging": settings.api_logging,
            "api_warnings": settings.api_warnings,
            "language": settings.interface_language,
        },
        "categories": client_categories(settings),
        "servers": servers,
        "sorters": sorters,
    })
}

pub async fn get(env: &Env, db: &Db, params: &Params) -> Result<Response> {
    let current = config::current(env, db).await?;
    let config = view(&current);
    let section = arg(params, "section");
    let keyword = arg(params, "keyword");
    if section.is_empty() && keyword.is_empty() {
        return Response::from_json(&json!({"config": config}));
    }

    let Some(value) = config.get(section) else {
        return failure("Unknown configuration section", 400);
    };
    let value = match (value, keyword) {
        (value, "") => value.clone(),
        (Value::Array(items), key) => {
            let matching: Vec<_> = items.iter().filter(|item| item["name"] == key).collect();
            json!(matching)
        }
        (value, key) => {
            let Some(field) = value.get(key) else {
                return failure("Unknown configuration keyword", 400);
            };
            json!({key: field})
        }
    };
    Response::from_json(&json!({"config": {section: value}}))
}

pub async fn edit(env: &Env, db: &Db, params: &Params) -> Result<Response> {
    let sealed = config::sealed_current(db).await?;
    let previous = config::decode(env, sealed.clone())?;
    let mut settings = previous.clone();
    let section = arg(params, "section");
    let keyword = arg(params, "keyword");
    let mode = arg(params, "mode");
    let defaults = Settings::default();

    let result = match (mode, section) {
        ("del_config", "categories") if !matches!(keyword, "" | "*" | "default") => {
            if !settings
                .categories
                .iter()
                .any(|category| category == keyword)
            {
                return failure("Unknown category", 404);
            }
            settings.categories.retain(|category| category != keyword);
            settings.category_rules.remove(keyword);
            Ok(())
        }
        ("del_config", "sorters") => match keyword.parse::<usize>() {
            Ok(index) if index < settings.output.sorters.len() => {
                settings.output.sorters.remove(index);
                Ok(())
            }
            _ => Err("Unknown sorter"),
        },
        ("set_config", "misc") => match params.get("value") {
            Some(value) => update_misc(&mut settings, keyword, value, &defaults),
            None => Err("Provide a configuration value"),
        },
        ("set_config_default" | "del_config", "misc") => {
            let value = view(&defaults)["misc"][keyword].clone();
            let raw = value
                .as_str()
                .map_or_else(|| value.to_string(), str::to_owned);
            update_misc(&mut settings, keyword, &raw, &defaults)
        }
        _ => Err("Unsupported configuration section or keyword"),
    };
    if let Err(message) = result.and_then(|()| settings.validate()) {
        return failure(message, 400);
    }
    crate::admin::save(
        env,
        db,
        sealed.as_deref(),
        &settings,
        crate::admin::SettingsChange::edit(&settings, previous),
    )
    .await
}

fn read_bool(value: &str) -> std::result::Result<bool, &'static str> {
    match value {
        "0" | "false" => Ok(false),
        "1" | "true" => Ok(true),
        _ => Err("Provide a boolean value"),
    }
}

fn update_misc(
    settings: &mut Settings,
    key: &str,
    value: &str,
    defaults: &Settings,
) -> std::result::Result<(), &'static str> {
    match key {
        "selftest_host" => settings.selftest_host = value.trim().to_owned(),
        "complete_dir" => settings.completed_path = value.to_owned(),
        "language" => {
            settings.interface_language = crate::locale::Language::parse(value)
                .ok_or("Choose a supported language: en or es")?;
        }
        "quota_period" => {
            settings.quota_period = serde_json::from_value(json!(value))
                .map_err(|_| "Choose daily, weekly or monthly")?;
        }
        "quota_rollover_day" => {
            settings.quota_rollover_day =
                value.parse().map_err(|_| "Provide a day of the month")?;
        }
        "history_retention_number" => {
            settings.history_max_entries = value.parse().map_err(|_| "Provide a history count")?;
        }
        "history_retention_option" if value == "all" => {
            settings.history_max_entries = defaults.history_max_entries;
        }
        "log_level" => {
            settings.log_level = match value {
                "off" => Level::Off,
                "error" | "0" => Level::Error,
                "warn" | "1" => Level::Warn,
                "info" | "2" => Level::Info,
                _ => return Err("Choose off, error, warn or info"),
            };
        }
        "api_logging" => settings.api_logging = read_bool(value)?,
        "api_warnings" => settings.api_warnings = read_bool(value)?,
        _ => return Err("Unsupported configuration keyword"),
    }
    Ok(())
}
