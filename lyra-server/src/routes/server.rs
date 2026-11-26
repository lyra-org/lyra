// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::HashMap,
    path::Path,
};

#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::{
    Json,
    Router,
    http::{
        HeaderMap,
        StatusCode,
    },
    routing::{
        get,
        patch,
    },
};
use serde::{
    Deserialize,
    Serialize,
};

use crate::routes::request::bearer_credential;
use crate::{
    services::STATE,
    services::{
        auth::{
            Principal,
            require_manage_plugins,
            require_manage_server,
            require_permission,
        },
        settings::server::{
            self as server_settings,
            ApplyMode,
            Config,
            EffectiveSetting,
            Kind,
            SettingSource,
            UpdateError,
            resolve_path,
        },
    },
};
use lyra_db::Permission;

use super::{
    AppError,
    forbid_api_key_credential,
};

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct ServerInfoResponse {
    server_id: String,
    /// The `server_name` setting, or a name taken from the host name while it is unset.
    name: String,
    version: String,
    published_url: Option<String>,
    setup: crate::services::setup::Status,
    auth_enabled: bool,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum SettingSourceResponse {
    Default,
    Database,
    File,
}

impl From<SettingSource> for SettingSourceResponse {
    fn from(source: SettingSource) -> Self {
        match source {
            SettingSource::Default => Self::Default,
            SettingSource::Database => Self::Database,
            SettingSource::File => Self::File,
        }
    }
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct SettingPropsResponse {
    label: String,
    description: String,
    required: bool,
    /// Set in `config.json`; the API cannot change it.
    locked: bool,
    source: SettingSourceResponse,
    /// A change takes effect on the next restart rather than live.
    restart_required: bool,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
#[serde(tag = "type")]
enum SettingFieldResponse {
    #[serde(rename = "string")]
    String {
        key: String,
        #[serde(flatten)]
        props: SettingPropsResponse,
        value: Option<String>,
        default: Option<String>,
        /// What the server takes this setting to be: for a path setting, the directory `value`
        /// points at, as relative values sit under the data directory; for the server name, the
        /// name in effect, taken from the host name while `value` is unset.
        #[serde(skip_serializing_if = "Option::is_none")]
        resolved: Option<String>,
    },
    /// Integers travel as JSON integers so large values round-trip exactly.
    #[serde(rename = "number")]
    Number {
        key: String,
        #[serde(flatten)]
        props: SettingPropsResponse,
        min: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<u64>,
        value: Option<u64>,
        default: Option<u64>,
    },
    #[serde(rename = "bool")]
    Bool {
        key: String,
        #[serde(flatten)]
        props: SettingPropsResponse,
        value: Option<bool>,
        default: Option<bool>,
    },
    #[serde(rename = "string_list")]
    StringList {
        key: String,
        #[serde(flatten)]
        props: SettingPropsResponse,
        value: Option<Vec<String>>,
        default: Option<Vec<String>>,
    },
    /// `value` is always one of `options`.
    #[serde(rename = "choice")]
    Choice {
        key: String,
        #[serde(flatten)]
        props: SettingPropsResponse,
        options: Vec<String>,
        value: Option<String>,
        default: Option<String>,
    },
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct SettingGroupResponse {
    id: String,
    label: String,
    /// The permission changing a setting in this group takes; Admin holds every permission.
    permission: Permission,
    fields: Vec<SettingFieldResponse>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct BootDbResponse {
    kind: String,
    path: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct BootTlsResponse {
    cert: String,
    key: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct BootResponse {
    port: u16,
    /// The certificate and key files the port serves HTTPS with, or `null` when it serves HTTP.
    tls: Option<BootTlsResponse>,
    data_dir: String,
    db: BootDbResponse,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct ServerSettingsResponse {
    groups: Vec<SettingGroupResponse>,
    /// Restart-required settings whose effective value differs from the one
    /// this process started with.
    pending_restart: Vec<String>,
    boot: BootResponse,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct UpdateServerSettingsRequest {
    /// `null` clears the stored value so the default applies again.
    values: HashMap<String, serde_json::Value>,
}

fn map_update_error(error: UpdateError) -> AppError {
    match error {
        UpdateError::Undeclared(_) | UpdateError::Invalid { .. } => {
            AppError::bad_request(error.to_string())
        }
        UpdateError::Locked(_) => AppError::conflict(error.to_string()),
    }
}

fn string_of(value: &serde_json::Value) -> Option<String> {
    value.as_str().map(String::from)
}

fn string_list_of(value: &serde_json::Value) -> Option<Vec<String>> {
    value.as_array().map(|items| {
        items
            .iter()
            .filter_map(|item| item.as_str().map(String::from))
            .collect()
    })
}

fn field_response(
    setting: &EffectiveSetting,
    config: &Config,
    data_dir: &Path,
) -> SettingFieldResponse {
    let definition = setting.definition;
    let kind = definition.kind;
    let key = definition.key.to_string();
    let default = kind.default();
    let value = &setting.value;
    let props = |required: bool| SettingPropsResponse {
        label: definition.label.to_string(),
        description: definition.description.to_string(),
        required,
        locked: setting.locked,
        source: setting.source.into(),
        restart_required: definition.apply == ApplyMode::RestartRequired,
    };

    match kind {
        Kind::Bool { .. } => SettingFieldResponse::Bool {
            key,
            props: props(true),
            value: value.as_bool(),
            default: default.as_bool(),
        },
        Kind::U32 { .. } | Kind::U64 { .. } | Kind::NullableU64 => SettingFieldResponse::Number {
            key,
            props: props(!matches!(kind, Kind::NullableU64)),
            min: 0,
            max: matches!(kind, Kind::U32 { .. }).then_some(u64::from(u32::MAX)),
            value: value.as_u64(),
            default: default.as_u64(),
        },
        Kind::NullableOrigin => SettingFieldResponse::String {
            key,
            props: props(false),
            value: string_of(value),
            default: string_of(&default),
            resolved: None,
        },
        Kind::NullableText { .. } => SettingFieldResponse::String {
            resolved: (definition.key == "server_name").then(|| config.server_name.clone()),
            key,
            props: props(false),
            value: string_of(value),
            default: string_of(&default),
        },
        Kind::Path { .. } => SettingFieldResponse::String {
            key,
            props: props(true),
            resolved: value.as_str().map(|path| {
                resolve_path(data_dir, Path::new(path))
                    .display()
                    .to_string()
            }),
            value: string_of(value),
            default: string_of(&default),
        },
        Kind::OriginList { .. } | Kind::IpRangeList { .. } => SettingFieldResponse::StringList {
            key,
            props: props(true),
            value: string_list_of(value),
            default: string_list_of(&default),
        },
        Kind::Choice { options, .. } => SettingFieldResponse::Choice {
            key,
            props: props(true),
            options: options.iter().map(ToString::to_string).collect(),
            value: string_of(value),
            default: string_of(&default),
        },
    }
}

/// One snapshot of `STATE.settings` feeds the whole body, so values,
/// provenance, and the pending-restart list describe the same resolution.
fn settings_response() -> Result<ServerSettingsResponse, AppError> {
    let boot = STATE.boot.get();
    let current = STATE.settings.get();
    let startup = STATE.startup_settings.get();

    let mut groups: Vec<SettingGroupResponse> = Vec::new();
    for setting in &current.effective {
        let group = setting.definition.group;
        let field = field_response(setting, &current.config, &boot.data_dir);
        match groups.iter_mut().find(|existing| existing.id == group.id) {
            Some(existing) => existing.fields.push(field),
            None => groups.push(SettingGroupResponse {
                id: group.id.to_string(),
                label: group.label.to_string(),
                permission: group.permission,
                fields: vec![field],
            }),
        }
    }

    let pending_restart = current
        .effective
        .iter()
        .filter(|setting| setting.definition.apply == ApplyMode::RestartRequired)
        .filter(|setting| {
            startup
                .iter()
                .find(|started| started.definition.key == setting.definition.key)
                .is_none_or(|started| started.value != setting.value)
        })
        .map(|setting| setting.definition.key.to_string())
        .collect();

    Ok(ServerSettingsResponse {
        groups,
        pending_restart,
        boot: BootResponse {
            port: boot.port,
            tls: boot.tls.as_ref().map(|tls| BootTlsResponse {
                cert: tls.cert.display().to_string(),
                key: tls.key.display().to_string(),
            }),
            data_dir: boot.data_dir.display().to_string(),
            db: BootDbResponse {
                kind: boot.db.kind.as_str().to_string(),
                path: boot.db.path.display().to_string(),
            },
        },
    })
}

/// Writes need an interactive session holding `manage_server`; an API key
/// alone must not be able to disable authentication.
async fn require_manage_server_session(headers: &HeaderMap) -> Result<Principal, AppError> {
    let auth = forbid_api_key_credential(headers).await?;
    require_permission(&auth.principal, Permission::ManageServer)?;
    Ok(auth.principal)
}

fn require_permissions(
    principal: &Principal,
    permissions: impl IntoIterator<Item = Permission>,
) -> Result<(), AppError> {
    for permission in permissions {
        require_permission(principal, permission)?;
    }
    Ok(())
}

async fn get_server_info() -> Result<Json<ServerInfoResponse>, AppError> {
    let db = STATE.db.read().await;
    let info = lyra_db::server::get(&db)?
        .ok_or_else(|| AppError::not_found("server info not initialized"))?;

    let config = STATE.config();
    drop(db);
    let setup = crate::services::setup::status().await?;

    Ok(Json(ServerInfoResponse {
        server_id: info.id,
        name: config.server_name.clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        published_url: config.published_url.clone(),
        setup,
        auth_enabled: config.auth.enabled,
    }))
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateSetupRequest {
    plugin_selection_skipped: bool,
}

async fn update_setup(
    headers: HeaderMap,
    Json(request): Json<UpdateSetupRequest>,
) -> Result<StatusCode, AppError> {
    require_manage_plugins(bearer_credential(&headers)).await?;
    let mut db = STATE.db.write().await;
    lyra_db::server::set_plugin_selection_skipped(&mut *db, request.plugin_selection_skipped)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_server_settings(headers: HeaderMap) -> Result<Json<ServerSettingsResponse>, AppError> {
    let _principal = require_manage_server(bearer_credential(&headers)).await?;
    Ok(Json(settings_response()?))
}

async fn update_server_settings(
    headers: HeaderMap,
    Json(request): Json<UpdateServerSettingsRequest>,
) -> Result<Json<ServerSettingsResponse>, AppError> {
    let principal = require_manage_server_session(&headers).await?;
    {
        let mut db = STATE.db.write().await;
        // The caller may have lost a permission since the request was authorized.
        let principal = principal.current_with(&db, Permission::ManageServer)?;
        // Read under the write lock so lock flags reflect the latest republish.
        let current = STATE.settings.get();
        let changes = server_settings::validate_updates(&current, &request.values)
            .map_err(map_update_error)?;
        require_permissions(
            &principal,
            changes
                .iter()
                .filter_map(|change| server_settings::permission(change.key())),
        )?;
        server_settings::apply_updates(&mut db, &changes)?;
        server_settings::republish(&mut db)?;
    }
    server_settings::apply_live().await;
    Ok(Json(settings_response()?))
}

async fn delete_server_settings(
    headers: HeaderMap,
) -> Result<Json<ServerSettingsResponse>, AppError> {
    let principal = require_manage_server_session(&headers).await?;
    {
        let mut db = STATE.db.write().await;
        let principal = principal.current_with(&db, Permission::ManageServer)?;
        require_permissions(&principal, server_settings::stored_permissions(&mut db)?)?;
        server_settings::reset_stored(&mut db)?;
        server_settings::republish(&mut db)?;
    }
    server_settings::apply_live().await;
    Ok(Json(settings_response()?))
}

#[cfg(feature = "docgen")]
fn get_server_info_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get public server info").description(
        "Returns server identity and name, setup status, and whether authentication is enabled.",
    )
}

#[cfg(feature = "docgen")]
fn update_setup_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Update server setup")
        .description(
            "Records or clears the plugin-selection skip. Requires manage_plugins permission.",
        )
        .response::<204, ()>()
}

#[cfg(feature = "docgen")]
fn get_server_settings_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get server settings").description(
        "Returns every server setting grouped for display with its effective value, default, source, lock state, and whether a change needs a restart, each group with the permission changing it takes, plus the restart-required settings changed since startup and the boot values in use.",
    )
}

#[cfg(feature = "docgen")]
fn update_server_settings_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Update server settings").description(
        "Stores the given values (`null` clears one back to its default) and returns the updated settings. Requires a session credential and the `permission` of each group the request touches. Undeclared keys and invalid values are rejected with 400. A request touching any key set in `config.json` is rejected with 409 listing the locked keys, and nothing is written.",
    )
}

#[cfg(feature = "docgen")]
fn delete_server_settings_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Reset server settings").description(
        "Clears every stored server setting so file values and defaults apply again, and returns the updated settings. Requires a session credential and the `permission` of each group with a stored value.",
    )
}

pub fn server_routes() -> Router {
    Router::new()
        .route("/public", get(get_server_info))
        .route("/setup", patch(update_setup))
        .route(
            "/settings",
            get(get_server_settings)
                .patch(update_server_settings)
                .delete(delete_server_settings),
        )
}

#[cfg(feature = "docgen")]
pub(crate) fn server_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::{
        delete_with,
        get_with,
        patch_with,
    };

    aide::axum::ApiRouter::new()
        .api_route("/public", get_with(get_server_info, get_server_info_docs))
        .api_route("/setup", patch_with(update_setup, update_setup_docs))
        .api_route(
            "/settings",
            get_with(get_server_settings, get_server_settings_docs),
        )
        .api_route(
            "/settings",
            patch_with(update_server_settings, update_server_settings_docs),
        )
        .api_route(
            "/settings",
            delete_with(delete_server_settings, delete_server_settings_docs),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        services::auth::api_keys,
        services::testing::runtime_test_lock,
    };
    use axum::{
        body::to_bytes,
        http::{
            StatusCode,
            header::AUTHORIZATION,
        },
        response::IntoResponse,
    };
    use lyra_db::nanoid;
    use lyra_db::{
        roles::Role,
        users::User,
    };
    use serde_json::{
        Value,
        json,
    };

    async fn initialize_test_state(file: &[(&str, Value)]) -> anyhow::Result<()> {
        crate::plugins::testing::init_test_state_with_file_settings(
            file.iter()
                .map(|(key, value)| ((*key).to_string(), value.clone()))
                .collect(),
        )?;
        {
            let mut db = STATE.db.write().await;
            lyra_db::server::ensure(&mut db)?;
        }
        // A file that disables auth resolves every request to the default
        // user, which the server creates at startup.
        crate::services::auth::ensure_default_user(&STATE.config()).await
    }

    async fn user_with(permissions: Vec<Permission>) -> anyhow::Result<agdb::DbId> {
        let mut db = STATE.db.write().await;
        lyra_db::roles::ensure_builtin_roles(&mut db)?;
        let user_db_id = lyra_db::users::create(
            &mut db,
            &User {
                db_id: None,
                id: nanoid(),
                username: format!("server-route-test-{}", nanoid()),
                password: "unused".to_string(),
            },
        )?;
        let role_name = format!("server-route-test-{}", nanoid());
        lyra_db::roles::create(
            &mut db,
            &Role {
                db_id: None,
                id: nanoid(),
                name: role_name.clone(),
                permissions,
            },
        )?;
        lyra_db::roles::ensure_user_has_role(&mut db, user_db_id, &role_name)?;
        Ok(user_db_id)
    }

    fn bearer_headers(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {token}")
                .parse()
                .expect("valid auth header"),
        );
        headers
    }

    async fn headers_with(permissions: Vec<Permission>) -> anyhow::Result<HeaderMap> {
        let user_db_id = user_with(permissions).await?;
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        Ok(bearer_headers(&session.token))
    }

    async fn manage_server_headers() -> anyhow::Result<HeaderMap> {
        headers_with(vec![Permission::ManageServer]).await
    }

    fn request(values: &[(&str, Value)]) -> Json<UpdateServerSettingsRequest> {
        Json(UpdateServerSettingsRequest {
            values: values
                .iter()
                .map(|(key, value)| ((*key).to_string(), value.clone()))
                .collect(),
        })
    }

    fn field<'a>(body: &'a Value, key: &str) -> &'a Value {
        body["groups"]
            .as_array()
            .expect("groups")
            .iter()
            .flat_map(|group| group["fields"].as_array().expect("fields"))
            .find(|field| field["key"] == key)
            .unwrap_or_else(|| panic!("field {key} missing"))
    }

    fn body(result: Result<Json<ServerSettingsResponse>, AppError>) -> Value {
        match result {
            Ok(Json(response)) => serde_json::to_value(response).expect("serializes"),
            Err(error) => panic!("expected success, got {error:?}"),
        }
    }

    async fn error<T>(result: Result<T, AppError>) -> (StatusCode, String) {
        let Err(error) = result else {
            panic!("expected an error response");
        };
        let response = error.into_response();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    async fn stored_keys() -> anyhow::Result<Vec<String>> {
        let db = STATE.db.read().await;
        let mut keys: Vec<String> = lyra_db::settings::server::get_all_with(&db)?
            .into_iter()
            .map(|entry| entry.key)
            .collect();
        keys.sort_unstable();
        Ok(keys)
    }

    #[tokio::test]
    async fn public_setup_tracks_account_creation_and_explicit_skip() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await.expect("request succeeds");
        let Json(info) = get_server_info().await.expect("request succeeds");
        let value = serde_json::to_value(info)?;
        assert!(value.get("setup_complete").is_none());
        assert_eq!(value["setup"]["account_required"], true);
        assert_eq!(value["setup"]["setup_code_required"], false);

        let headers = headers_with(vec![Permission::Admin])
            .await
            .expect("request succeeds");
        assert_eq!(
            update_setup(
                headers,
                Json(UpdateSetupRequest {
                    plugin_selection_skipped: true
                })
            )
            .await
            .expect("request succeeds"),
            StatusCode::NO_CONTENT
        );
        let Json(info) = get_server_info().await.expect("request succeeds");
        assert!(!info.setup.account_required);
        assert!(!info.setup.plugin_selection_required);
        Ok(())
    }

    #[tokio::test]
    async fn public_setup_asks_for_the_setup_code_only_while_unclaimed() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await.expect("request succeeds");
        crate::services::testing::require_setup_code().await?;
        let Json(info) = get_server_info().await.expect("request succeeds");
        assert!(info.setup.account_required);
        assert!(info.setup.setup_code_required);

        headers_with(vec![Permission::Admin])
            .await
            .expect("request succeeds");
        let Json(info) = get_server_info().await.expect("request succeeds");
        assert!(!info.setup.account_required);
        assert!(!info.setup.setup_code_required);
        Ok(())
    }

    #[tokio::test]
    async fn setup_changes_require_manage_plugins() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await.expect("request succeeds");
        let request = || {
            Json(UpdateSetupRequest {
                plugin_selection_skipped: true,
            })
        };
        assert_eq!(
            error(update_setup(HeaderMap::new(), request()).await)
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
        let headers = headers_with(vec![Permission::ManageServer])
            .await
            .expect("request succeeds");
        assert_eq!(
            error(update_setup(headers, request()).await).await.0,
            StatusCode::FORBIDDEN
        );
        assert!(!lyra_db::server::plugin_selection_skipped(
            &*STATE.db.read().await
        )?);
        let headers = headers_with(vec![Permission::ManagePlugins])
            .await
            .expect("request succeeds");
        update_setup(headers.clone(), request())
            .await
            .expect("request succeeds");
        assert!(lyra_db::server::plugin_selection_skipped(
            &*STATE.db.read().await
        )?);
        update_setup(
            headers,
            Json(UpdateSetupRequest {
                plugin_selection_skipped: false,
            }),
        )
        .await
        .expect("request succeeds");
        assert!(!lyra_db::server::plugin_selection_skipped(
            &*STATE.db.read().await
        )?);
        Ok(())
    }

    #[tokio::test]
    async fn get_reports_shape_and_file_locks() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[("auth.enabled", json!(false))]).await?;
        let headers = manage_server_headers().await?;

        let body = body(get_server_settings(headers).await);

        let group_ids: Vec<&str> = body["groups"]
            .as_array()
            .expect("groups")
            .iter()
            .map(|group| group["id"].as_str().expect("id"))
            .collect();
        assert_eq!(
            group_ids,
            vec![
                "server",
                "storage",
                "cors",
                "rate_limit",
                "auth",
                "sync",
                "hls",
                "transcoding",
                "covers",
                "plugins",
                "discovery"
            ]
        );
        assert_eq!(body["groups"][4]["label"], json!("Authentication"));

        let auth_enabled = field(&body, "auth.enabled");
        assert_eq!(auth_enabled["type"], json!("bool"));
        assert_eq!(auth_enabled["value"], json!(false));
        assert_eq!(auth_enabled["default"], json!(true));
        assert_eq!(auth_enabled["locked"], json!(true));
        assert_eq!(auth_enabled["source"], json!("file"));
        assert_eq!(auth_enabled["required"], json!(true));
        assert_eq!(auth_enabled["restart_required"], json!(false));
        assert_eq!(auth_enabled["label"], json!("Enabled"));

        let login_burst = field(&body, "rate_limit.login_burst");
        assert_eq!(login_burst["type"], json!("number"));
        assert_eq!(login_burst["value"], json!(3));
        assert_eq!(login_burst["min"], json!(0));
        assert_eq!(login_burst["max"], json!(u32::MAX));
        assert_eq!(login_burst["locked"], json!(false));
        assert_eq!(login_burst["source"], json!("default"));
        assert_eq!(login_burst["restart_required"], json!(true));

        let ttl = field(&body, "auth.session_ttl_seconds");
        assert_eq!(ttl["value"], json!(2_592_000));
        assert!(ttl.get("max").is_none());

        let budget = field(&body, "hls.temp_disk_budget_bytes");
        assert_eq!(budget["type"], json!("number"));
        assert_eq!(budget["value"], Value::Null);
        assert_eq!(budget["required"], json!(false));

        let published = field(&body, "published_url");
        assert_eq!(published["type"], json!("string"));
        assert_eq!(published["value"], Value::Null);
        assert_eq!(published["default"], Value::Null);
        assert_eq!(published["required"], json!(false));

        let origins = field(&body, "cors.allowed_origins");
        assert_eq!(origins["type"], json!("string_list"));
        assert_eq!(origins["value"], json!([]));

        let proxies = field(&body, "rate_limit.trusted_proxies");
        assert_eq!(proxies["type"], json!("string_list"));
        assert_eq!(proxies["value"], json!(["127.0.0.1", "::1"]));
        assert_eq!(proxies["default"], json!(["127.0.0.1", "::1"]));

        let client_ip_header = field(&body, "rate_limit.client_ip_header");
        assert_eq!(client_ip_header["type"], json!("choice"));
        assert_eq!(
            client_ip_header["options"],
            json!(["x-forwarded-for", "x-real-ip", "forwarded"])
        );
        assert_eq!(client_ip_header["value"], json!("x-forwarded-for"));
        assert_eq!(client_ip_header["default"], json!("x-forwarded-for"));
        assert_eq!(client_ip_header["required"], json!(true));
        assert_eq!(client_ip_header["restart_required"], json!(true));

        assert_eq!(body["pending_restart"], json!([]));
        assert_eq!(body["boot"]["port"], json!(0));
        assert!(body["boot"]["tls"].is_null());
        assert_eq!(body["boot"]["db"]["kind"], json!("memory"));
        assert!(body["boot"]["data_dir"].is_string());
        Ok(())
    }

    #[tokio::test]
    async fn patch_locked_key_returns_conflict_and_writes_nothing() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[("auth.enabled", json!(false))]).await?;
        let headers = manage_server_headers().await?;

        let (status, message) = error(
            update_server_settings(
                headers,
                request(&[
                    ("auth.enabled", json!(true)),
                    ("sync.interval_secs", json!(5)),
                ]),
            )
            .await,
        )
        .await;

        assert_eq!(status, StatusCode::CONFLICT);
        assert!(message.contains("auth.enabled"), "{message}");
        assert!(stored_keys().await?.is_empty());
        assert_eq!(STATE.config().sync.interval_secs, 0);
        assert!(!STATE.config().auth.enabled);
        Ok(())
    }

    #[tokio::test]
    async fn patch_rejects_undeclared_keys_and_invalid_values() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers = manage_server_headers().await?;

        let (status, message) = error(
            update_server_settings(headers.clone(), request(&[("nope.key", json!(1))])).await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(message.contains("nope.key"), "{message}");

        let (status, message) = error(
            update_server_settings(
                headers.clone(),
                request(&[("rate_limit.client_ip_header", json!("cf-connecting-ip"))]),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(message.contains("rate_limit.client_ip_header"), "{message}");
        assert!(message.contains("x-forwarded-for"), "{message}");

        let (status, message) = error(
            update_server_settings(headers, request(&[("auth.enabled", json!("yes"))])).await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(message.contains("auth.enabled"), "{message}");
        assert!(message.contains("boolean"), "{message}");

        assert!(stored_keys().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn patch_updates_config_and_stored_entry() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers = manage_server_headers().await?;

        let body = body(
            update_server_settings(
                headers,
                request(&[
                    ("sync.interval_secs", json!(5)),
                    ("published_url", json!("http://LOCALHOST:8080/")),
                ]),
            )
            .await,
        );

        let config = STATE.config();
        assert_eq!(config.sync.interval_secs, 5);
        assert_eq!(
            config.published_url.as_deref(),
            Some("http://localhost:8080")
        );
        assert_eq!(
            stored_keys().await?,
            vec!["published_url", "sync.interval_secs"]
        );

        let interval = field(&body, "sync.interval_secs");
        assert_eq!(interval["value"], json!(5));
        assert_eq!(interval["source"], json!("database"));
        assert_eq!(interval["locked"], json!(false));
        assert_eq!(
            field(&body, "published_url")["value"],
            json!("http://localhost:8080")
        );
        Ok(())
    }

    #[tokio::test]
    async fn path_settings_store_the_written_value_and_report_the_resolved_one()
    -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers = headers_with(vec![Permission::Admin]).await?;

        let body = body(
            update_server_settings(headers, request(&[("covers_path", json!("./art/covers"))]))
                .await,
        );

        let expected = STATE.boot.get().data_dir.join("art/covers");
        assert_eq!(STATE.config().covers_path, expected);
        let covers = field(&body, "covers_path");
        assert_eq!(covers["value"], json!("art/covers"));
        assert_eq!(covers["default"], json!("covers"));
        assert_eq!(covers["resolved"], json!(expected.display().to_string()));
        assert!(field(&body, "published_url").get("resolved").is_none());
        Ok(())
    }

    #[tokio::test]
    async fn the_server_name_reports_the_name_in_effect() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers = manage_server_headers().await?;
        let default_name = STATE.boot.get().default_server_name.clone();

        let unset = body(get_server_settings(headers.clone()).await);
        let name = field(&unset, "server_name");
        assert_eq!(name["type"], json!("string"));
        assert_eq!(name["value"], Value::Null);
        assert_eq!(name["required"], json!(false));
        assert_eq!(name["resolved"], json!(default_name));

        let named = body(
            update_server_settings(
                headers.clone(),
                request(&[("server_name", json!(" Living room "))]),
            )
            .await,
        );
        let name = field(&named, "server_name");
        assert_eq!(name["value"], json!("Living room"));
        assert_eq!(name["resolved"], json!("Living room"));
        assert_eq!(STATE.config().server_name, "Living room");

        let (status, message) = error(
            update_server_settings(headers, request(&[("server_name", json!("a".repeat(129)))]))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(message.contains("at most 128 bytes"), "{message}");
        assert_eq!(STATE.config().server_name, "Living room");
        Ok(())
    }

    #[tokio::test]
    async fn a_file_null_server_name_reports_the_default_name_over_a_stored_one()
    -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[("server_name", Value::Null)]).await?;
        {
            let mut db = STATE.db.write().await;
            lyra_db::settings::server::ensure(&mut db)?;
            db.transaction_mut(|t| {
                lyra_db::settings::server::upsert_with(t, "server_name".into(), "\"Den\"".into())
            })?;
            server_settings::republish(&mut db)?;
        }
        let headers = manage_server_headers().await?;

        let body = body(get_server_settings(headers).await);

        let name = field(&body, "server_name");
        assert_eq!(name["value"], Value::Null);
        assert_eq!(name["locked"], json!(true));
        assert_eq!(name["source"], json!("file"));
        assert_eq!(
            name["resolved"],
            json!(STATE.boot.get().default_server_name)
        );
        assert_eq!(stored_keys().await?, vec!["server_name"]);
        Ok(())
    }

    #[tokio::test]
    async fn integers_round_trip_exactly() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers = headers_with(vec![Permission::Admin]).await?;

        let first = body(
            update_server_settings(
                headers.clone(),
                request(&[("hls.temp_disk_budget_bytes", json!(u64::MAX))]),
            )
            .await,
        );
        assert_eq!(
            field(&first, "hls.temp_disk_budget_bytes")["value"],
            json!(u64::MAX)
        );
        assert_eq!(STATE.config().hls.temp_disk_budget_bytes, Some(u64::MAX));

        // Feed every integer the GET body reports straight back.
        let echoed: Vec<(String, Value)> = first["groups"]
            .as_array()
            .expect("groups")
            .iter()
            .flat_map(|group| group["fields"].as_array().expect("fields"))
            .filter(|field| field["type"] == "number")
            .map(|field| {
                (
                    field["key"].as_str().expect("key").to_string(),
                    field["value"].clone(),
                )
            })
            .collect();
        let values: HashMap<String, Value> = echoed.into_iter().collect();
        assert!(values.contains_key("auth.session_ttl_seconds"));

        let second = body(
            update_server_settings(
                headers.clone(),
                Json(UpdateServerSettingsRequest { values }),
            )
            .await,
        );
        assert_eq!(
            field(&second, "auth.session_ttl_seconds")["value"],
            json!(2_592_000)
        );
        assert_eq!(
            field(&second, "hls.temp_disk_budget_bytes")["value"],
            json!(u64::MAX)
        );

        let third = body(
            update_server_settings(headers, request(&[("sync.interval_secs", json!(5.0))])).await,
        );
        assert_eq!(field(&third, "sync.interval_secs")["value"], json!(5));
        Ok(())
    }

    #[tokio::test]
    async fn patch_null_clears_back_to_default() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers = manage_server_headers().await?;

        body(
            update_server_settings(
                headers.clone(),
                request(&[("sync.interval_secs", json!(5))]),
            )
            .await,
        );
        assert_eq!(STATE.config().sync.interval_secs, 5);

        let body = body(
            update_server_settings(headers, request(&[("sync.interval_secs", Value::Null)])).await,
        );

        assert_eq!(STATE.config().sync.interval_secs, 0);
        assert!(stored_keys().await?.is_empty());
        let interval = field(&body, "sync.interval_secs");
        assert_eq!(interval["value"], json!(0));
        assert_eq!(interval["source"], json!("default"));
        Ok(())
    }

    #[tokio::test]
    async fn delete_resets_stored_values() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers = manage_server_headers().await?;

        body(
            update_server_settings(
                headers.clone(),
                request(&[
                    ("sync.interval_secs", json!(5)),
                    ("transcoding.max_concurrent", json!(2)),
                ]),
            )
            .await,
        );
        assert_eq!(stored_keys().await?.len(), 2);

        let body = body(delete_server_settings(headers).await);

        assert!(stored_keys().await?.is_empty());
        let config = STATE.config();
        assert_eq!(config.sync.interval_secs, 0);
        assert_eq!(config.transcoding.max_concurrent, 8);
        assert_eq!(
            field(&body, "transcoding.max_concurrent")["source"],
            json!("default")
        );
        Ok(())
    }

    #[tokio::test]
    async fn auth_settings_require_admin() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let manager = manage_server_headers().await?;
        let admin = headers_with(vec![Permission::Admin]).await?;

        let settings = body(get_server_settings(manager.clone()).await);
        let permissions: HashMap<&str, &Value> = settings["groups"]
            .as_array()
            .expect("groups")
            .iter()
            .map(|group| (group["id"].as_str().expect("id"), &group["permission"]))
            .collect();
        assert_eq!(permissions["auth"], &json!("admin"));
        assert_eq!(permissions["sync"], &json!("manage_server"));

        let (status, message) = error(
            update_server_settings(
                manager.clone(),
                request(&[
                    ("auth.enabled", json!(false)),
                    ("sync.interval_secs", json!(5)),
                ]),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(message.contains("Admin"), "{message}");
        assert!(STATE.config().auth.enabled);
        assert!(stored_keys().await?.is_empty());

        body(
            update_server_settings(
                admin.clone(),
                request(&[("auth.session_ttl_seconds", json!(60))]),
            )
            .await,
        );
        let (status, _) = error(delete_server_settings(manager.clone()).await).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(stored_keys().await?, vec!["auth.session_ttl_seconds"]);

        body(delete_server_settings(admin).await);
        assert!(stored_keys().await?.is_empty());
        body(update_server_settings(manager, request(&[("sync.interval_secs", json!(5))])).await);
        Ok(())
    }

    #[tokio::test]
    async fn the_covers_path_requires_admin() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let manager = manage_server_headers().await?;

        let settings = body(get_server_settings(manager.clone()).await);
        let permissions: HashMap<&str, &Value> = settings["groups"]
            .as_array()
            .expect("groups")
            .iter()
            .map(|group| (group["id"].as_str().expect("id"), &group["permission"]))
            .collect();
        assert_eq!(permissions["storage"], &json!("admin"));
        assert_eq!(permissions["server"], &json!("manage_server"));

        let (status, message) = error(
            update_server_settings(manager.clone(), request(&[("covers_path", json!("/"))])).await,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(message.contains("Admin"), "{message}");
        assert!(stored_keys().await?.is_empty());

        body(
            update_server_settings(
                manager,
                request(&[
                    ("published_url", json!("https://music.example")),
                    ("instance_stats", json!(false)),
                ]),
            )
            .await,
        );
        assert_eq!(
            stored_keys().await?,
            vec!["instance_stats", "published_url"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn pending_restart_tracks_restart_required_changes() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers = manage_server_headers().await?;

        let first = body(
            update_server_settings(
                headers.clone(),
                request(&[
                    ("rate_limit.login_burst", json!(9)),
                    ("sync.interval_secs", json!(5)),
                ]),
            )
            .await,
        );
        assert_eq!(first["pending_restart"], json!(["rate_limit.login_burst"]));
        assert_eq!(STATE.config().rate_limit.login_burst, 9);

        let second = body(
            update_server_settings(
                headers.clone(),
                request(&[("rate_limit.login_burst", json!(3))]),
            )
            .await,
        );
        assert_eq!(second["pending_restart"], json!([]));
        assert_eq!(
            field(&second, "rate_limit.login_burst")["source"],
            json!("database")
        );

        let third = body(
            update_server_settings(
                headers,
                request(&[("hls.cleanup_startup_purge", json!(false))]),
            )
            .await,
        );
        assert_eq!(
            third["pending_restart"],
            json!(["hls.cleanup_startup_purge"])
        );
        Ok(())
    }

    #[tokio::test]
    async fn user_without_manage_server_is_forbidden() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers =
            headers_with(vec![Permission::ManageUsers, Permission::ManagePlugins]).await?;

        let (status, _) = error(get_server_settings(headers.clone()).await).await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let (status, _) = error(
            update_server_settings(
                headers.clone(),
                request(&[("sync.interval_secs", json!(5))]),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(stored_keys().await?.is_empty());

        let (status, _) = error(delete_server_settings(headers).await).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        Ok(())
    }

    #[tokio::test]
    async fn writes_require_a_session_credential() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let user_db_id = user_with(vec![Permission::ManageServer]).await?;
        let principal = crate::services::testing::user_principal(user_db_id).await?;
        let api_key = api_keys::create_api_key(&principal, "automation").await?;
        let headers = bearer_headers(&api_key.key);

        body(get_server_settings(headers.clone()).await);

        let (status, message) = error(
            update_server_settings(headers.clone(), request(&[("auth.enabled", json!(false))]))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(message.contains("api key"), "{message}");
        assert!(STATE.config().auth.enabled);

        let (status, _) = error(delete_server_settings(headers).await).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        Ok(())
    }

    #[tokio::test]
    async fn public_info_reports_auth_enabled() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[("auth.enabled", json!(false))]).await?;

        let info = match get_server_info().await {
            Ok(Json(info)) => info,
            Err(error) => panic!("server info should resolve, got {error:?}"),
        };

        assert!(!info.auth_enabled);
        assert_eq!(info.name, STATE.boot.get().default_server_name);
        Ok(())
    }

    #[tokio::test]
    async fn public_info_follows_the_server_name() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        initialize_test_state(&[]).await?;
        let headers = manage_server_headers().await?;
        let name = || async {
            match get_server_info().await {
                Ok(Json(info)) => info.name,
                Err(error) => panic!("server info should resolve, got {error:?}"),
            }
        };

        body(
            update_server_settings(headers.clone(), request(&[("server_name", json!("Den"))]))
                .await,
        );
        assert_eq!(name().await, "Den");

        body(update_server_settings(headers, request(&[("server_name", Value::Null)])).await);
        assert_eq!(name().await, STATE.boot.get().default_server_name);
        Ok(())
    }
}
