use worker::Method;

use crate::{
    access::Role,
    api::{arg, delete_completed_files, import_acknowledgment, Params},
    credentials::{Credential, Scope},
};

pub fn required(method: Method, path: &str, params: &Params) -> Role {
    let fixture_submission = matches!(
        (method.clone(), path, arg(params, "mode")),
        (Method::Post, "/api/submit", _)
            | (Method::Post, "/api", "addfile")
            | (Method::Get | Method::Post, "/api", "addurl")
    );
    if fixture_submission && params.contains_key("proof_fixture") {
        return Role::Admin;
    }
    if path == "/api" && matches!(method, Method::Get | Method::Post) {
        return match (arg(params, "mode"), arg(params, "name")) {
            ("addfile", _) if method == Method::Post => Role::Submitter,
            ("addurl", _) => Role::Submitter,
            ("history", "delete") if delete_completed_files(params) => Role::Admin,
            ("queue" | "history" | "status" | "fullstatus", "")
            | (
                "version" | "get_cats" | "get_scripts" | "get_config" | "get_files" | "translate",
                _,
            ) => Role::Reader,
            (
                "queue",
                "priority" | "rename" | "switch" | "sort" | "purge" | "delete" | "delete_nzf"
                | "pause" | "resume",
            )
            | ("history", "purge" | "delete" | "archive" | "restore" | "mark_as_completed")
            | (
                "switch" | "change_cat" | "change_opts" | "retry" | "retry_all" | "pause"
                | "resume" | "cancel_pp" | "move_nzf_bulk" | "server_stats" | "disconnect",
                _,
            ) => Role::Operator,
            _ => Role::Admin,
        };
    }

    match (method, path) {
        (Method::Post, "/api/submit") => Role::Submitter,
        (
            Method::Get,
            "/api/jobs" | "/api/jobs/selection" | "/api/media-client" | "/api/speedlimit",
        ) => Role::Reader,
        (Method::Get, path) if path.starts_with("/api/audit/") => Role::Reader,
        (Method::Get, "/api/receipts") => Role::Reader,
        (Method::Get, path) if path.starts_with("/api/receipts/") => Role::Reader,
        (Method::Post, "/api/jobs/retry" | "/api/jobs/purge") => Role::Operator,
        _ => Role::Admin,
    }
}

pub fn permits(role: Role, credential: Credential, required: Role) -> bool {
    if credential == Credential::Submit && required != Role::Submitter {
        return false;
    }
    if credential == Credential::Retired && required == Role::Admin {
        return false;
    }
    match role {
        Role::Admin => true,
        Role::Operator => required != Role::Admin,
        Role::Reader => required == Role::Reader,
        Role::Submitter => required == Role::Submitter,
    }
}

pub fn credential_scope(path: &str, params: &Params) -> Option<Scope> {
    match path {
        "/api/admin/credentials/full" => Some(Scope::Full),
        "/api/admin/credentials/submit" => Some(Scope::Submit),
        "/api" if arg(params, "mode") == "config" => match arg(params, "name") {
            "set_apikey" => Some(Scope::Full),
            "set_nzbkey" => Some(Scope::Submit),
            _ => None,
        },
        _ => None,
    }
}

pub fn audit_action(method: Method, path: &str, params: &Params) -> Option<&'static str> {
    if let Some(scope) = credential_scope(path, params) {
        return match (method, scope) {
            (Method::Post, Scope::Full) => Some("rotate_full_credential"),
            (Method::Post, Scope::Submit) => Some("rotate_submit_credential"),
            (Method::Delete, Scope::Full) if path != "/api" => {
                Some("restore_deployment_credential")
            }
            (Method::Delete, Scope::Submit) if path != "/api" => Some("revoke_submit_credential"),
            _ => None,
        };
    }
    if path == "/api" && matches!(method, Method::Get | Method::Post) {
        return match (arg(params, "mode"), arg(params, "name")) {
            ("config", "create_backup") => Some("backup_settings"),
            ("config", "set_speedlimit" | "speedlimit") | ("speedlimit", _) => {
                Some("change_speed_limit")
            }
            ("config", "set_pause") | ("pause_pp" | "resume_pp", _) => {
                Some("change_post_processing_pause")
            }
            ("status", "unblock_server") => Some("provider_control"),
            ("status", "delete_orphan" | "delete_all_orphan") if method == Method::Post => {
                Some("delete_orphan_staging")
            }
            ("status", "add_orphan" | "add_all_orphan") if method == Method::Post => {
                Some("recover_orphan_index")
            }
            ("disconnect", _) => Some("provider_control"),
            ("reset_quota", _) => Some("reset_transfer_quota"),
            ("history", "delete")
                if delete_completed_files(params) && !import_acknowledgment(&method, params) =>
            {
                Some("delete_completed_output")
            }
            ("history", "delete") => Some("delete_history"),
            ("set_config" | "set_config_default" | "del_config", _) => {
                Some("edit_compatibility_settings")
            }
            _ => None,
        };
    }
    match (method, path) {
        (Method::Put, "/api/settings") => Some("save_settings"),
        (Method::Put, "/api/settings/dashboard") => Some("save_dashboard_preferences"),
        (Method::Post, "/api/categories/rename") => Some("rename_category"),
        (Method::Post, "/api/admin/backup") => Some("backup_settings"),
        (Method::Post, "/api/admin/restore") => Some("restore_settings"),
        (Method::Post, "/api/admin/configuration/export") => Some("export_configuration"),
        (Method::Post, "/api/admin/configuration/import") => Some("import_configuration"),
        (Method::Put, "/api/admin/settings-lock") => Some("change_settings_lock"),
        (Method::Put, "/api/admin/quota") => Some("change_quota"),
        (Method::Post, "/api/admin/quota/reset" | "/api/server-stats/reset") => {
            Some("reset_transfer_quota")
        }
        (Method::Put, "/api/admin/post-processing-pause") => Some("change_post_processing_pause"),
        (Method::Post, "/api/servers/control") => Some("provider_control"),
        _ => None,
    }
}
