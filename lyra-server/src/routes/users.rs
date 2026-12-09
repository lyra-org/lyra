// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::Json;
use axum::extract::{
    Extension,
    Path,
    Query,
};
use axum::http::{
    HeaderMap,
    StatusCode,
    header::{
        AUTHORIZATION,
        USER_AGENT,
    },
};
use axum::{
    Router,
    routing::{
        delete,
        get,
        post,
        put,
    },
};
use serde::{
    Deserialize,
    Serialize,
};

use crate::routes::request::bearer_credential;
use crate::{
    routes::{
        AppError,
        deserialize_inc,
        forbid_api_key_credential,
    },
    services::STATE,
    services::auth::caller::ClientAddress,
    services::{
        auth::{
            AuthCredential,
            accounts,
            api_keys,
            device_logins::{
                self,
                DeviceLoginClaim,
            },
            login_with_password,
            logout_with_token,
            owners,
            require_held_permissions,
            require_manage_roles,
            require_manage_users,
            require_permission,
            require_principal,
            sessions::SessionMetadata,
        },
        remote::{
            constants::CloseReason,
            registry as remote_registry,
        },
    },
};
use lyra_db::{
    Permission,
    users::DEFAULT_USERNAME,
};

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct LoginResponse {
    token: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize)]
struct ApiKeyResponse {
    id: String,
    name: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "API key creation time as an RFC3339 timestamp.")
    )]
    created_at: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Most recent API key use time as an RFC3339 timestamp.")
    )]
    last_used_at: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize)]
struct CreatedApiKeyResponse {
    id: String,
    name: String,
    key: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "API key creation time as an RFC3339 timestamp.")
    )]
    created_at: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Most recent API key use time as an RFC3339 timestamp.")
    )]
    last_used_at: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct UserRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "ASCII username, minimum 3 characters.")
    )]
    username: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "ASCII password, minimum 8 characters.")
    )]
    password: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "The setup code the server logged at startup, in any case, with or without its dashes. Read only when the request creates the first admin."
        )
    )]
    setup_code: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct LoginRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "ASCII username, minimum 3 characters.")
    )]
    username: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "ASCII password, minimum 8 characters.")
    )]
    password: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional human-readable client label stored with the session (e.g. \"Lyra Desktop 1.2\")."
        )
    )]
    #[serde(default)]
    client_name: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct BeginDeviceLoginRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional human-readable client label shown to the approver and stored with the session."
        )
    )]
    #[serde(default)]
    client_name: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct BeginDeviceLoginResponse {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Six-letter login code for the device to show.")
    )]
    code: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Secret the device claims the login with.")
    )]
    secret: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Creation time as an RFC3339 timestamp.")
    )]
    created_at: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Expiry time as an RFC3339 timestamp.")
    )]
    expires_at: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct ClaimDeviceLoginRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Secret the device login began with.")
    )]
    secret: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum ClaimDeviceLoginResponse {
    Pending,
    Complete {
        #[cfg_attr(feature = "docgen", schemars(description = "Session token."))]
        token: String,
    },
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct ApproveDeviceLoginRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Login code the device shows; case and whitespace are ignored.")
    )]
    code: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct DeviceLoginPreviewResponse {
    client_name: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Address the device login began from: an IPv4 address or an IPv6 /64. \
                           Null when the server doesn't know it."
        )
    )]
    address: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Creation time as an RFC3339 timestamp.")
    )]
    created_at: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Expiry time as an RFC3339 timestamp.")
    )]
    expires_at: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct PublicUser {
    id: String,
    username: String,
    role: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct MeResponse {
    id: String,
    username: String,
    role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    permissions: Option<Vec<Permission>>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct UpdatePasswordRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "New password, minimum 8 ASCII characters.")
    )]
    password: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct UpdateRoleRequest {
    #[cfg_attr(feature = "docgen", schemars(description = "Role name to assign."))]
    role: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct UpdateMeRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Current password, required when changing password.")
    )]
    current_password: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "New password, minimum 8 ASCII characters.")
    )]
    new_password: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct CreateApiKeyRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Human-readable API key name.")
    )]
    name: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct MeQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Comma-separated values: permissions.")
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
}

impl From<api_keys::ApiKeyInfo> for ApiKeyResponse {
    fn from(api_key: api_keys::ApiKeyInfo) -> Self {
        Self {
            id: api_key.id,
            name: api_key.name,
            created_at: crate::services::timestamps::unix_ms_to_rfc3339_i64(api_key.created_at_ms),
            last_used_at: api_key
                .last_used_at_ms
                .map(crate::services::timestamps::unix_ms_to_rfc3339_i64),
        }
    }
}

impl From<api_keys::CreatedApiKey> for CreatedApiKeyResponse {
    fn from(api_key: api_keys::CreatedApiKey) -> Self {
        Self {
            id: api_key.id,
            name: api_key.name,
            key: api_key.key,
            created_at: crate::services::timestamps::unix_ms_to_rfc3339_i64(api_key.created_at_ms),
            last_used_at: api_key
                .last_used_at_ms
                .map(crate::services::timestamps::unix_ms_to_rfc3339_i64),
        }
    }
}

fn parse_me_includes(inc: Option<Vec<String>>) -> Result<bool, AppError> {
    let values = super::parse_inc_values(inc, &[("permissions", &[])])?;
    Ok(values.iter().any(|value| value == "permissions"))
}

async fn create_user(
    headers: HeaderMap,
    Json(user): Json<UserRequest>,
) -> Result<(StatusCode, Json<PublicUser>), AppError> {
    let created = accounts::create_user(
        bearer_credential(&headers),
        &user.username,
        &user.password,
        user.setup_code.as_deref(),
    )
    .await?;
    Ok((
        StatusCode::CREATED,
        Json(PublicUser {
            id: created.id,
            username: created.username,
            role: Some(created.role.to_string()),
        }),
    ))
}

async fn list_users(headers: HeaderMap) -> Result<Json<Vec<PublicUser>>, AppError> {
    let _principal = require_manage_users(bearer_credential(&headers)).await?;

    let public_users = STATE.db.read(|db| -> Result<_, AppError> {
        let users = accounts::list(db)?;
        Ok(users
            .into_iter()
            .map(|user| {
                let role_name = user
                    .db_id
                    .and_then(|db_id| lyra_db::roles::get_role_for_user(db, db_id).ok().flatten())
                    .map(|role| role.name);
                PublicUser {
                    id: user.id,
                    username: user.username,
                    role: role_name,
                }
            })
            .collect())
    })?;

    Ok(Json(public_users))
}

async fn delete_user(
    headers: HeaderMap,
    Path(user_id): Path<String>,
) -> Result<StatusCode, AppError> {
    let principal = require_manage_users(bearer_credential(&headers)).await?;

    let (user, revoked_api_key_ids) = STATE
        .db
        .write(|db| -> Result<_, AppError> {
            let caller = principal.current(db)?;
            require_permission(&caller, Permission::ManageUsers)?;
            let user = lyra_db::users::get_by_public_id(db, &user_id)?
                .ok_or_else(|| AppError::not_found(format!("user not found: {user_id}")))?;
            let user_db_id = user
                .db_id
                .ok_or_else(|| AppError::not_found(format!("user has no db_id: {user_id}")))?;

            if user.username == DEFAULT_USERNAME {
                return Err(AppError::bad_request("cannot delete the default user"));
            }

            if user_db_id == caller.require(db)? {
                return Err(AppError::bad_request("cannot delete yourself"));
            }

            if !owners::holds_permissions_of(db, &caller, user_db_id)? {
                return Err(AppError::forbidden(
                    "cannot delete a user with permissions you do not hold",
                ));
            }

            if lyra_db::roles::has_admin_role(db, user_db_id)?
                && lyra_db::roles::count_admins(db)? <= 1
            {
                return Err(AppError::bad_request("cannot delete the last admin"));
            }

            let revoked = lyra_db::api_keys::delete_all_for_user(db, user_db_id)?;
            lyra_db::users::delete_user(db, user_db_id)?;
            Ok((user, revoked))
        })
        .await?;
    crate::services::playbacks::bindings::clear_for_user(&user.id);
    api_keys::forget_last_used_many(revoked_api_key_ids);
    remote_registry::close_user_connections(&user.id, CloseReason::UserDeleted).await;
    Ok(StatusCode::NO_CONTENT)
}

async fn update_password(
    headers: HeaderMap,
    Path(user_id): Path<String>,
    Json(body): Json<UpdatePasswordRequest>,
) -> Result<StatusCode, AppError> {
    let principal = forbid_api_key_credential(&headers).await?.principal;
    require_permission(&principal, Permission::ManageUsers)?;
    accounts::set_password(&principal, &user_id, &body.password).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn update_role(
    headers: HeaderMap,
    Path(user_id): Path<String>,
    Json(body): Json<UpdateRoleRequest>,
) -> Result<StatusCode, AppError> {
    let principal = require_manage_roles(bearer_credential(&headers)).await?;

    STATE
        .db
        .write(|db| -> Result<_, AppError> {
            let caller = principal.current(db)?;
            require_permission(&caller, Permission::ManageRoles)?;
            let user = lyra_db::users::get_by_public_id(db, &user_id)?
                .ok_or_else(|| AppError::not_found(format!("user not found: {user_id}")))?;
            let user_db_id = user
                .db_id
                .ok_or_else(|| AppError::not_found(format!("user has no db_id: {user_id}")))?;

            let target_role = lyra_db::roles::get_by_name(db, &body.role)?
                .ok_or_else(|| AppError::not_found(format!("role not found: {}", body.role)))?;
            let target_role_db_id = target_role
                .db_id
                .ok_or_else(|| AppError::not_found("role has no db_id"))?;

            require_held_permissions(&caller, &target_role.permissions)?;

            if !owners::holds_permissions_of(db, &caller, user_db_id)? {
                return Err(AppError::forbidden(
                    "cannot change the role of a user with permissions you do not hold",
                ));
            }

            let target_has_admin = target_role.permissions.contains(&Permission::Admin);
            let current_is_admin = lyra_db::roles::has_admin_role(db, user_db_id)?;

            if current_is_admin && !target_has_admin {
                if user.username == DEFAULT_USERNAME {
                    return Err(AppError::bad_request("cannot demote the default user"));
                }
                if user_db_id == caller.require(db)? {
                    return Err(AppError::bad_request("cannot demote yourself"));
                }
                if lyra_db::roles::count_admins(db)? <= 1 {
                    return Err(AppError::bad_request("cannot demote the last admin"));
                }
            }

            lyra_db::roles::assign_role_to_user(db, user_db_id, target_role_db_id)?;
            Ok(())
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn update_me(
    Extension(client): Extension<ClientAddress>,
    headers: HeaderMap,
    Json(body): Json<UpdateMeRequest>,
) -> Result<StatusCode, AppError> {
    let auth = forbid_api_key_credential(&headers).await?;
    let principal = auth.principal;

    if let Some(new_password) = &body.new_password {
        let session_public_id = match auth.credential {
            AuthCredential::Session { public_id } => public_id,
            AuthCredential::Default => {
                return Err(AppError::forbidden(
                    "password change is not supported when authentication is disabled",
                ));
            }
            AuthCredential::ApiKey { .. } => {
                unreachable!("forbid_api_key_credential already rejected api key credentials")
            }
        };

        let current_password = body.current_password.as_deref().ok_or_else(|| {
            AppError::bad_request("current_password is required to change password")
        })?;

        accounts::change_own_password(
            &principal,
            &session_public_id,
            current_password,
            new_password,
            client,
        )
        .await?;
    }

    Ok(StatusCode::NO_CONTENT)
}

async fn get_me(
    headers: HeaderMap,
    Query(query): Query<MeQuery>,
) -> Result<Json<MeResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;
    let include_permissions = parse_me_includes(query.inc)?;

    let user = STATE.db.read(|db| -> Result<_, AppError> {
        let user_db_id = principal.require(db)?;
        lyra_db::users::get_by_id(db, user_db_id)?
            .ok_or_else(|| AppError::not_found("user not found"))
    })?;

    Ok(Json(MeResponse {
        id: user.id,
        username: user.username,
        role: principal.role_name,
        permissions: include_permissions.then_some(principal.permissions),
    }))
}

fn user_agent(headers: &HeaderMap) -> Option<String> {
    headers
        .get(USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

async fn begin_device_login(
    Extension(client): Extension<ClientAddress>,
    headers: HeaderMap,
    Json(body): Json<BeginDeviceLoginRequest>,
) -> Result<(StatusCode, Json<BeginDeviceLoginResponse>), AppError> {
    let begun = device_logins::begin(
        SessionMetadata {
            user_agent: user_agent(&headers),
            client_name: body.client_name,
        },
        client,
        None,
        None,
    )?;
    Ok((
        StatusCode::CREATED,
        Json(BeginDeviceLoginResponse {
            code: begun.code,
            secret: begun.secret,
            created_at: crate::services::timestamps::unix_ms_to_rfc3339_i64(begun.created_at_ms),
            expires_at: crate::services::timestamps::unix_ms_to_rfc3339_i64(begun.expires_at_ms),
        }),
    ))
}

async fn claim_device_login(
    Json(body): Json<ClaimDeviceLoginRequest>,
) -> Result<Json<ClaimDeviceLoginResponse>, AppError> {
    Ok(Json(match device_logins::claim(&body.secret).await? {
        DeviceLoginClaim::Pending => ClaimDeviceLoginResponse::Pending,
        DeviceLoginClaim::Complete { login, .. } => {
            ClaimDeviceLoginResponse::Complete { token: login.token }
        }
    }))
}

async fn approve_device_login(
    headers: HeaderMap,
    Json(body): Json<ApproveDeviceLoginRequest>,
) -> Result<StatusCode, AppError> {
    let auth = forbid_api_key_credential(&headers).await?;
    device_logins::approve(&auth.principal, &auth.credential, &body.code, None).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn preview_device_login_approval(
    headers: HeaderMap,
    Json(body): Json<ApproveDeviceLoginRequest>,
) -> Result<Json<DeviceLoginPreviewResponse>, AppError> {
    let auth = forbid_api_key_credential(&headers).await?;
    let preview = device_logins::lookup(&auth.principal, &body.code)?;
    Ok(Json(DeviceLoginPreviewResponse {
        client_name: preview.client_name,
        address: preview.client.known(),
        created_at: crate::services::timestamps::unix_ms_to_rfc3339_i64(preview.created_at_ms),
        expires_at: crate::services::timestamps::unix_ms_to_rfc3339_i64(preview.expires_at_ms),
    }))
}

async fn login_user(
    Extension(client): Extension<ClientAddress>,
    headers: HeaderMap,
    Json(body): Json<LoginRequest>,
) -> Result<Json<LoginResponse>, AppError> {
    let config = STATE.config();
    if !config.auth.enabled {
        if !config.auth.allow_default_login_when_disabled {
            return Err(AppError::forbidden(
                "password login is disabled because authentication is disabled",
            ));
        }
        if body.username.trim().to_lowercase() != DEFAULT_USERNAME {
            return Err(AppError::forbidden(
                "password login for non-default users is disabled because authentication is disabled",
            ));
        }
    }

    let metadata = SessionMetadata {
        user_agent: user_agent(&headers),
        client_name: body.client_name,
    };

    let Some(login_result) =
        login_with_password(&body.username, &body.password, metadata, client).await?
    else {
        return Err(AppError::unauthorized("invalid username or password"));
    };

    Ok(Json(LoginResponse {
        token: login_result.token,
    }))
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let header = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = header.split_once(char::is_whitespace)?;
    if scheme.eq_ignore_ascii_case("bearer") {
        Some(token.trim())
    } else {
        None
    }
}

async fn logout_user(headers: HeaderMap) -> Result<StatusCode, AppError> {
    logout_with_token(bearer_token(&headers)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn create_api_key(
    headers: HeaderMap,
    Json(body): Json<CreateApiKeyRequest>,
) -> Result<(StatusCode, Json<CreatedApiKeyResponse>), AppError> {
    let principal = forbid_api_key_credential(&headers).await?.principal;
    let api_key = api_keys::create_api_key(&principal, &body.name).await?;

    Ok((StatusCode::CREATED, Json(api_key.into())))
}

async fn list_api_keys(headers: HeaderMap) -> Result<Json<Vec<ApiKeyResponse>>, AppError> {
    let principal = forbid_api_key_credential(&headers).await?.principal;
    let api_keys = api_keys::list_api_keys_for_user(&principal).await?;

    Ok(Json(api_keys.into_iter().map(Into::into).collect()))
}

async fn delete_api_key(
    headers: HeaderMap,
    Path(api_key_id): Path<String>,
) -> Result<StatusCode, AppError> {
    let principal = forbid_api_key_credential(&headers).await?.principal;
    if !api_keys::revoke_api_key_for_user(&principal, &api_key_id).await? {
        return Err(AppError::not_found("api key not found"));
    }

    Ok(StatusCode::NO_CONTENT)
}

#[cfg(feature = "docgen")]
fn create_user_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Create user")
        .description(
            "Creates a new user account. Requires ManageUsers permission after initial setup. \
             During initial setup (no admin exists), the first user is created as admin without \
             authentication. While the public server info reports `setup.setup_code_required`, \
             that request must carry the setup code the server logged at startup in \
             `setup_code`: a missing or incorrect code is refused with 403, as is every such \
             request on a server that lost its admins while running, until it restarts.",
        )
        .response::<201, Json<PublicUser>>()
}

#[cfg(feature = "docgen")]
fn list_users_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List users").description(
        "Returns all users. The default user is left out while authentication is enabled. \
             Requires ManageUsers permission.",
    )
}

#[cfg(feature = "docgen")]
fn delete_user_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Delete user")
        .description(
            "Deletes a user and revokes all their sessions. Requires ManageUsers permission and \
             every permission the user holds. The default user cannot be deleted.",
        )
        .response::<204, ()>()
}

#[cfg(feature = "docgen")]
fn update_password_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Update user password")
        .description(
            "Updates another user's password and revokes all their sessions. Requires \
             ManageUsers permission, every permission the user holds, and access to every \
             library they can access. API keys are refused. Callers change their own password \
             through the current user endpoint.",
        )
        .response::<204, ()>()
}

#[cfg(feature = "docgen")]
fn update_role_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Update user role")
        .description(
            "Assigns a role to a user. Requires ManageRoles permission, every permission the \
             role grants, and every permission the user holds now.",
        )
        .response::<204, ()>()
}

#[cfg(feature = "docgen")]
fn update_me_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Update current user")
        .description(
            "Updates the authenticated user's own account. Currently supports password changes \
             with `current_password` and `new_password`. Wrong current passwords count against \
             the account's failed-login limit, which answers 429 with `Retry-After` once it is \
             spent.",
        )
        .response::<204, ()>()
}

#[cfg(feature = "docgen")]
fn get_me_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get current user").description(
        "Returns the authenticated user's account information. Use `inc=permissions` to include the resolved effective permissions.",
    )
}

#[cfg(feature = "docgen")]
fn login_user_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Login user").description(
        "Validates credentials and returns a session token. Failed logins are limited per \
             client address and per username, whichever address they come from; past either \
             limit the response is 429 with `Retry-After`. A username's limit does not apply to \
             an address its user logged in from in the last 30 days.",
    )
}

#[cfg(feature = "docgen")]
fn begin_device_login_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Begin device login")
        .description(
            "Starts a sign-in for a device that shows a six-letter login code for an already signed-in device to approve. The device keeps `secret` and claims with it. The request lives 10 minutes. Counts against the client address's login limit; past it the response is 429 with `Retry-After`. An address keeps at most its 8 newest waiting requests and the server its 4096 newest, dropping the oldest. Answers 403 while authentication is disabled.",
        )
        .response::<201, Json<BeginDeviceLoginResponse>>()
}

#[cfg(feature = "docgen")]
fn claim_device_login_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Claim device login").description(
        "Returns `pending` until the device login is approved, then signs in the device holding `secret` and returns its session token. Claiming again returns the same token until 10 minutes after the first claim, so a client can retry. Answers 404 when the secret is unknown or expired, or when since the approval the approved user was deleted, that user's password changed, or the session that approved was revoked, and 403 while authentication is disabled.",
    )
}

#[cfg(feature = "docgen")]
fn approve_device_login_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Approve device login")
        .description(
            "Approves the login code a device shows, signing that device in as the caller. API keys cannot approve. Answers 404 when the code is unknown or expired and 409 when it is already approved; a first approval wins. Too many unknown codes answer 429 with `Retry-After`. Answers 403 while authentication is disabled.",
        )
        .response::<204, ()>()
}

#[cfg(feature = "docgen")]
fn preview_device_login_approval_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Preview device login approval").description(
        "Shows which device a login code belongs to before approving it, and approves nothing. API keys cannot preview. Answers 404 when the code is unknown or expired, and 403 while authentication is disabled. Codes it doesn't find count against the same limit as approvals, which answers 429 with `Retry-After`.",
    )
}

#[cfg(feature = "docgen")]
fn logout_user_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Logout user")
        .description("Revokes the current bearer session token when it is a session token.")
        .response::<204, ()>()
}

#[cfg(feature = "docgen")]
fn create_api_key_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Create API key")
        .description(
            "Creates an API key for the authenticated user. The key secret is returned only once.",
        )
        .response::<201, Json<CreatedApiKeyResponse>>()
}

#[cfg(feature = "docgen")]
fn list_api_keys_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List API keys")
        .description("Returns metadata for the authenticated user's API keys.")
}

#[cfg(feature = "docgen")]
fn delete_api_key_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Delete API key")
        .description("Deletes one of the authenticated user's API keys.")
        .response::<204, ()>()
}

pub fn user_routes() -> Router {
    Router::new()
        .route("/", post(create_user))
        .route("/", get(list_users))
        .route("/{user_id}", delete(delete_user))
        .route("/{user_id}/password", put(update_password))
        .route("/{user_id}/role", put(update_role))
        .route("/login", post(login_user))
        .route("/logout", post(logout_user))
        .route("/device-logins", post(begin_device_login))
        .route("/device-logins/claim", post(claim_device_login))
        .route("/device-logins/approve", post(approve_device_login))
        .route(
            "/device-logins/approve/preview",
            post(preview_device_login_approval),
        )
}

#[cfg(feature = "docgen")]
pub(crate) fn user_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::{
        delete_with,
        get_with,
        post_with,
        put_with,
    };

    aide::axum::ApiRouter::new()
        .api_route("/", post_with(create_user, create_user_docs))
        .api_route("/", get_with(list_users, list_users_docs))
        .api_route("/{user_id}", delete_with(delete_user, delete_user_docs))
        .api_route(
            "/{user_id}/password",
            put_with(update_password, update_password_docs),
        )
        .api_route("/{user_id}/role", put_with(update_role, update_role_docs))
        .api_route("/login", post_with(login_user, login_user_docs))
        .api_route("/logout", post_with(logout_user, logout_user_docs))
        .api_route(
            "/device-logins",
            post_with(begin_device_login, begin_device_login_docs),
        )
        .api_route(
            "/device-logins/claim",
            post_with(claim_device_login, claim_device_login_docs),
        )
        .api_route(
            "/device-logins/approve",
            post_with(approve_device_login, approve_device_login_docs),
        )
        .api_route(
            "/device-logins/approve/preview",
            post_with(
                preview_device_login_approval,
                preview_device_login_approval_docs,
            ),
        )
}

pub(super) fn me_account_routes() -> Router {
    Router::new()
        .route("/", get(get_me).patch(update_me))
        .route("/api-keys", get(list_api_keys).post(create_api_key))
        .route("/api-keys/{api_key_id}", delete(delete_api_key))
}

#[cfg(feature = "docgen")]
pub(super) fn me_account_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::{
        delete_with,
        get_with,
    };

    aide::axum::ApiRouter::new()
        .api_route(
            "/",
            get_with(get_me, get_me_docs).patch_with(update_me, update_me_docs),
        )
        .api_route(
            "/api-keys",
            get_with(list_api_keys, list_api_keys_docs)
                .post_with(create_api_key, create_api_key_docs),
        )
        .api_route(
            "/api-keys/{api_key_id}",
            delete_with(delete_api_key, delete_api_key_docs),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::testing::init_library_test_state;
    use crate::services::testing::runtime_test_lock;
    use axum::{
        Json,
        body::to_bytes,
        extract::Path,
        http::{
            HeaderMap,
            StatusCode,
            header::AUTHORIZATION,
        },
        response::IntoResponse,
    };
    use lyra_db::User;
    use lyra_db::nanoid;
    use std::{
        path::PathBuf,
        time::{
            SystemTime,
            UNIX_EPOCH,
        },
    };

    async fn initialize_test_runtime() -> anyhow::Result<PathBuf> {
        let test_dir = std::env::temp_dir().join(format!(
            "lyra-user-routes-test-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
        std::fs::create_dir_all(&test_dir)?;
        init_library_test_state(test_dir.clone()).await?;
        Ok(test_dir)
    }

    async fn create_user(username: &str) -> anyhow::Result<(String, agdb::DbId)> {
        let user = User {
            db_id: None,
            id: nanoid(),
            username: username.to_string(),
            password: "unused".to_string(),
        };
        let public_id = user.id.clone();
        let db_id = STATE
            .db
            .write(|db| lyra_db::users::create(db, &user))
            .await?;
        Ok((public_id, db_id))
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

    async fn create_headers_with_role(
        username: &str,
        role_name: &str,
    ) -> anyhow::Result<HeaderMap> {
        create_headers_with_permissions(username, role_name, vec![Permission::ManageRoles]).await
    }

    async fn create_headers_for_user(user_db_id: agdb::DbId) -> anyhow::Result<HeaderMap> {
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        Ok(bearer_headers(&session.token))
    }

    async fn create_headers_with_permissions(
        username: &str,
        role_name: &str,
        permissions: Vec<Permission>,
    ) -> anyhow::Result<HeaderMap> {
        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user = User {
                    db_id: None,
                    id: nanoid(),
                    username: username.to_string(),
                    password: "unused".to_string(),
                };
                let user_db_id = lyra_db::users::create(db, &user)?;
                let assigned_role_name = if lyra_db::roles::is_builtin_role_name(role_name) {
                    role_name.to_string()
                } else {
                    let role = lyra_db::roles::Role {
                        db_id: None,
                        id: nanoid(),
                        name: role_name.to_string(),
                        permissions,
                    };
                    lyra_db::roles::create(db, &role)?;
                    role_name.to_string()
                };

                lyra_db::roles::ensure_user_has_role(db, user_db_id, &assigned_role_name)?;
                Ok(user_db_id)
            })
            .await?;

        create_headers_for_user(user_db_id).await
    }

    fn status_of<T>(result: Result<T, AppError>) -> StatusCode {
        result.map_or_else(|error| error.into_response().status(), |_| StatusCode::OK)
    }

    /// Runs `request` as a fresh admin, naming a fresh target user, while at gap `gap` the admin
    /// is deleted.
    async fn request_as_deleted_caller(
        gap: Option<usize>,
        request: impl AsyncFnOnce(HeaderMap, String) -> StatusCode,
    ) -> anyhow::Result<(bool, StatusCode)> {
        let password = crate::services::auth::passwords::hash("caller-password").await?;
        let (caller_db_id, target_id) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let caller_db_id = lyra_db::users::create(
                    db,
                    &User {
                        db_id: None,
                        id: nanoid(),
                        username: format!("caller-{}", nanoid()),
                        password,
                    },
                )?;
                lyra_db::roles::ensure_user_has_role(
                    db,
                    caller_db_id,
                    lyra_db::roles::BUILTIN_ADMIN_ROLE,
                )?;
                let target = lyra_db::fixtures::test_user(&format!("target-{}", nanoid()))?;
                lyra_db::users::create(db, &target)?;
                Ok((caller_db_id, target.id))
            })
            .await?;
        let headers = create_headers_for_user(caller_db_id).await?;
        Ok(crate::services::testing::run_with_recycle_at(
            gap,
            request(headers, target_id),
            move |db| {
                lyra_db::users::delete_user(db, caller_db_id).expect("delete caller");
            },
        )
        .await)
    }

    async fn assert_deleted_caller_unauthorized(
        request: impl AsyncFn(HeaderMap, String) -> StatusCode,
    ) -> anyhow::Result<()> {
        let (_, control) = request_as_deleted_caller(None, &request).await?;
        assert!(control.is_success(), "control run failed with {control}");
        crate::services::testing::for_each_db_gap(
            async |gap| request_as_deleted_caller(gap, &request).await,
            async |gap, status| {
                assert_eq!(status, StatusCode::UNAUTHORIZED, "gap {gap}");
                Ok(())
            },
        )
        .await
    }

    #[tokio::test]
    async fn get_me_rejects_a_caller_deleted_mid_request() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        assert_deleted_caller_unauthorized(async |headers, _| {
            status_of(get_me(headers, Query(MeQuery { inc: None })).await)
        })
        .await?;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn update_me_rejects_a_caller_deleted_mid_request() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        assert_deleted_caller_unauthorized(async |headers, _| {
            status_of(
                update_me(
                    Extension(ClientAddress::default()),
                    headers,
                    Json(UpdateMeRequest {
                        current_password: Some("caller-password".to_string()),
                        new_password: Some("rotated-password".to_string()),
                    }),
                )
                .await,
            )
        })
        .await?;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn delete_user_rejects_a_caller_deleted_mid_request() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        assert_deleted_caller_unauthorized(async |headers, target_id| {
            status_of(delete_user(headers, Path(target_id)).await)
        })
        .await?;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn delete_user_clears_that_users_connection_bindings() -> anyhow::Result<()> {
        use crate::services::playbacks::bindings::{
            ConnectionKey,
            bind_current,
            get,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let admin_headers = create_headers_with_permissions(
            "scope-admin",
            "scope-admin",
            vec![Permission::ManageUsers],
        )
        .await?;
        let (target_id, _) = create_user("scope-owner").await?;
        let (bystander_id, _) = create_user("scope-bystander").await?;
        let scope = |user_public_id| ConnectionKey::new(user_public_id, "device");
        for user_public_id in [target_id.as_str(), bystander_id.as_str()] {
            bind_current(
                &scope(user_public_id),
                "playback",
                agdb::DbId(1),
                &crate::services::playbacks::bindings::bound_session("playback", 2),
                1,
            );
        }

        delete_user(admin_headers, Path(target_id.clone()))
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;

        assert!(get(&scope(&target_id)).is_none());
        assert!(get(&scope(&bystander_id)).is_some());

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn delete_user_closes_that_users_sockets() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        for connection in remote_registry::list_connections().await {
            remote_registry::unregister(connection.connection_id).await;
        }
        let admin_headers = create_headers_with_permissions(
            "socket-admin",
            "socket-admin",
            vec![Permission::ManageUsers],
        )
        .await?;
        let (target_id, _) = create_user("socket-owner").await?;
        let (bystander_id, _) = create_user("socket-bystander").await?;
        let (target_close, target_rx) = tokio::sync::watch::channel(None);
        let (bystander_close, bystander_rx) = tokio::sync::watch::channel(None);
        let target =
            remote_registry::register(target_id.clone(), None, "device".into(), target_close)
                .await
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        let bystander =
            remote_registry::register(bystander_id, None, "device".into(), bystander_close)
                .await
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;

        delete_user(admin_headers, Path(target_id))
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;

        assert_eq!(*target_rx.borrow(), Some(CloseReason::UserDeleted));
        assert_eq!(*bystander_rx.borrow(), None);

        remote_registry::unregister(target.connection_id).await;
        remote_registry::unregister(bystander.connection_id).await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    fn set_auth_enabled(enabled: bool) {
        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = enabled;
        crate::services::testing::publish_config(config);
    }

    async fn listed_usernames(headers: HeaderMap) -> Vec<String> {
        let Ok(Json(users)) = list_users(headers).await else {
            panic!("listing users should succeed");
        };
        users.into_iter().map(|user| user.username).collect()
    }

    #[tokio::test]
    async fn list_users_shows_the_default_user_only_while_auth_is_off() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        crate::services::auth::ensure_default_user(&STATE.config()).await?;
        let headers = create_headers_with_permissions(
            "listing-manager",
            "listing-manager",
            vec![Permission::ManageUsers],
        )
        .await?;

        let listed = listed_usernames(headers).await;
        assert!(
            listed.contains(&"listing-manager".to_string()),
            "{listed:?}"
        );
        assert!(
            !listed.contains(&DEFAULT_USERNAME.to_string()),
            "{listed:?}"
        );

        set_auth_enabled(false);
        let listed = listed_usernames(HeaderMap::new()).await;
        assert!(
            listed.contains(&"listing-manager".to_string()),
            "{listed:?}"
        );
        assert!(listed.contains(&DEFAULT_USERNAME.to_string()), "{listed:?}");

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn delete_user_refuses_the_default_user_in_both_auth_modes() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        crate::services::auth::ensure_default_user(&STATE.config()).await?;
        let admin_headers =
            create_headers_with_role("first-admin", lyra_db::roles::BUILTIN_ADMIN_ROLE).await?;
        create_headers_with_role("second-admin", lyra_db::roles::BUILTIN_ADMIN_ROLE).await?;
        let default_id = STATE
            .db
            .read(|db| lyra_db::users::get_by_username(db, DEFAULT_USERNAME))?
            .expect("default user exists")
            .id;

        for (auth_enabled, headers) in [(true, admin_headers), (false, HeaderMap::new())] {
            set_auth_enabled(auth_enabled);
            let response = delete_user(headers, Path(default_id.clone()))
                .await
                .expect_err("the default user can't be deleted")
                .into_response();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = to_bytes(response.into_body(), usize::MAX).await?;
            let body = String::from_utf8(body.to_vec())?;
            assert!(body.contains("cannot delete the default user"), "{body}");
        }

        assert!(
            STATE
                .db
                .read(|db| lyra_db::users::get_by_public_id(db, &default_id))?
                .is_some()
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn manage_roles_without_admin_cannot_assign_admin_role() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role("role-manager", "role-manager").await?;
        let (target_user_id, _target_db_id) = create_user("listener").await?;

        let status = update_role(
            headers,
            Path(target_user_id),
            Json(UpdateRoleRequest {
                role: lyra_db::roles::BUILTIN_ADMIN_ROLE.to_string(),
            }),
        )
        .await
        .expect_err("non-admin role manager should not assign admin role")
        .into_response()
        .status();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    async fn create_user_with_permissions(
        username: &str,
        permissions: Vec<Permission>,
    ) -> anyhow::Result<String> {
        let (public_id, db_id) = create_user(username).await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::create(
                    db,
                    &lyra_db::roles::Role {
                        db_id: None,
                        id: nanoid(),
                        name: format!("{username}-role"),
                        permissions,
                    },
                )?;
                lyra_db::roles::ensure_user_has_role(db, db_id, &format!("{username}-role"))?;
                Ok(())
            })
            .await?;
        Ok(public_id)
    }

    #[tokio::test]
    async fn managers_cannot_act_on_a_user_holding_more_than_they_do() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_permissions(
            "manager",
            "manager",
            vec![Permission::ManageUsers, Permission::ManageRoles],
        )
        .await?;
        let target_id = create_user_with_permissions(
            "plugin-owner",
            vec![Permission::ManageUsers, Permission::ManagePlugins],
        )
        .await?;

        assert_eq!(
            status_of(delete_user(headers.clone(), Path(target_id.clone())).await),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            status_of(
                update_password(
                    headers.clone(),
                    Path(target_id.clone()),
                    Json(UpdatePasswordRequest {
                        password: "long-enough-password".to_string(),
                    }),
                )
                .await
            ),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            status_of(
                update_role(
                    headers,
                    Path(target_id.clone()),
                    Json(UpdateRoleRequest {
                        role: lyra_db::roles::BUILTIN_USER_ROLE.to_string(),
                    }),
                )
                .await
            ),
            StatusCode::FORBIDDEN
        );

        let role = STATE
            .db
            .read(|db| -> anyhow::Result<_> {
                let target =
                    lyra_db::users::get_by_public_id(db, &target_id)?.expect("target remains");
                lyra_db::roles::get_role_for_user(db, target.db_id.expect("stored id"))
            })?
            .expect("target keeps its role");
        assert_eq!(role.name, "plugin-owner-role");

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn managers_can_delete_a_peer() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers =
            create_headers_with_permissions("manager", "manager", vec![Permission::ManageUsers])
                .await?;
        let peer_id = create_user_with_permissions("peer", vec![Permission::ManageUsers]).await?;

        delete_user(headers, Path(peer_id.clone()))
            .await
            .expect("a peer holds nothing the caller lacks");

        assert!(
            STATE
                .db
                .read(|db| lyra_db::users::get_by_public_id(db, &peer_id))?
                .is_none()
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn manage_roles_without_admin_cannot_demote_admin() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role("role-manager", "role-manager").await?;
        let (admin_user_id, admin_db_id) = create_user("owner").await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_user_has_role(
                    db,
                    admin_db_id,
                    lyra_db::roles::BUILTIN_ADMIN_ROLE,
                )?;
                Ok(())
            })
            .await?;

        let status = status_of(
            update_role(
                headers,
                Path(admin_user_id),
                Json(UpdateRoleRequest {
                    role: lyra_db::roles::BUILTIN_USER_ROLE.to_string(),
                }),
            )
            .await,
        );
        assert_eq!(status, StatusCode::FORBIDDEN);

        let (has_admin_role, has_non_default_admin) = STATE.db.read(|db| -> anyhow::Result<_> {
            Ok((
                lyra_db::roles::has_admin_role(db, admin_db_id)?,
                lyra_db::roles::has_non_default_admin(db)?,
            ))
        })?;
        assert!(has_admin_role);
        assert!(has_non_default_admin);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn default_user_cannot_demote_last_signed_in_admin() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let (admin_user_id, admin_db_id) = create_user("owner").await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                lyra_db::roles::ensure_user_has_role(
                    db,
                    admin_db_id,
                    lyra_db::roles::BUILTIN_ADMIN_ROLE,
                )?;
                Ok(())
            })
            .await?;
        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = false;
        crate::services::testing::publish_config(config);
        crate::services::auth::ensure_default_user(&STATE.config()).await?;
        let headers = HeaderMap::new();

        let status = status_of(
            update_role(
                headers,
                Path(admin_user_id),
                Json(UpdateRoleRequest {
                    role: lyra_db::roles::BUILTIN_USER_ROLE.to_string(),
                }),
            )
            .await,
        );
        assert_eq!(status, StatusCode::BAD_REQUEST);

        assert!(
            STATE
                .db
                .read(|db| lyra_db::roles::has_admin_role(db, admin_db_id))?
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn manage_roles_without_admin_cannot_assign_role_with_unheld_permissions()
    -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role("role-manager", "role-manager").await?;
        let (target_user_id, _target_db_id) = create_user("listener").await?;

        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::create(
                    db,
                    &lyra_db::roles::Role {
                        db_id: None,
                        id: nanoid(),
                        name: "escalated".to_string(),
                        permissions: vec![Permission::ManageUsers, Permission::ManagePlugins],
                    },
                )?;
                Ok(())
            })
            .await?;

        let status = update_role(
            headers,
            Path(target_user_id),
            Json(UpdateRoleRequest {
                role: "escalated".to_string(),
            }),
        )
        .await
        .expect_err("role manager should not assign permissions they do not hold")
        .into_response()
        .status();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn api_key_routes_create_list_and_delete_current_user_keys() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role("api-key-user", "api-key-user").await?;

        let (_, Json(created)) = create_api_key(
            headers.clone(),
            Json(CreateApiKeyRequest {
                name: " laptop ".to_string(),
            }),
        )
        .await
        .expect("session auth should create an api key");

        assert_eq!(created.name, "laptop");
        assert_eq!(created.key.len(), 32);
        assert!(created.key.chars().all(|ch| ch.is_ascii_hexdigit()));
        assert_eq!(created.key, created.key.to_ascii_lowercase());
        assert!(created.last_used_at.is_none());

        let Json(listed) = list_api_keys(headers.clone())
            .await
            .expect("session auth should list api keys");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, created.id);
        assert_eq!(listed[0].name, "laptop");
        assert_eq!(listed[0].created_at, created.created_at);
        assert_eq!(listed[0].last_used_at, None);

        delete_api_key(headers.clone(), Path(created.id.clone()))
            .await
            .expect("session auth should delete its api key");
        let Json(listed) = list_api_keys(headers)
            .await
            .expect("session auth should list api keys after delete");
        assert!(listed.is_empty());

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn api_key_routes_do_not_allow_api_keys_to_manage_keys() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role("api-key-user", "api-key-user").await?;

        let (_, Json(created)) = create_api_key(
            headers,
            Json(CreateApiKeyRequest {
                name: "laptop".to_string(),
            }),
        )
        .await
        .expect("session auth should create an api key");

        let status = list_api_keys(bearer_headers(&created.key))
            .await
            .expect_err("api keys should not manage api keys")
            .into_response()
            .status();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn update_me_password_change_revokes_api_keys() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;

        let initial_password_hash =
            crate::services::auth::passwords::hash("initial-password-abc").await?;
        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user = User {
                    db_id: None,
                    id: nanoid(),
                    username: "rotate-user".to_string(),
                    password: initial_password_hash,
                };
                let user_db_id = lyra_db::users::create(db, &user)?;
                lyra_db::roles::ensure_user_has_role(db, user_db_id, "admin")?;
                Ok(user_db_id)
            })
            .await?;

        let session_headers = create_headers_for_user(user_db_id).await?;

        let (_, Json(created)) = create_api_key(
            session_headers.clone(),
            Json(CreateApiKeyRequest {
                name: "laptop".to_string(),
            }),
        )
        .await
        .expect("session auth should create api key");

        assert!(
            api_keys::resolve_api_key(&created.key).await?.is_some(),
            "api key should resolve before password rotation"
        );

        update_me(
            Extension(ClientAddress::default()),
            session_headers,
            Json(UpdateMeRequest {
                current_password: Some("initial-password-abc".to_string()),
                new_password: Some("rotated-password-xyz".to_string()),
            }),
        )
        .await
        .expect("password rotation should succeed");

        assert!(
            api_keys::resolve_api_key(&created.key).await?.is_none(),
            "api key must not resolve after password rotation"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn update_password_refuses_an_api_key() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers =
            create_headers_with_permissions("manager", "manager", vec![Permission::ManageUsers])
                .await?;
        let (_, Json(created)) = create_api_key(
            headers,
            Json(CreateApiKeyRequest {
                name: "script".to_string(),
            }),
        )
        .await
        .expect("session auth should create an api key");
        let (target_id, _) = create_user("listener").await?;

        let status = status_of(
            update_password(
                bearer_headers(&created.key),
                Path(target_id),
                Json(UpdatePasswordRequest {
                    password: "long-enough-password".to_string(),
                }),
            )
            .await,
        );
        assert_eq!(status, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn update_password_as_admin_revokes_target_user_api_keys() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;

        let target_user_id = nanoid();
        let target = User {
            db_id: None,
            id: target_user_id.clone(),
            username: "target-user".to_string(),
            password: crate::services::auth::passwords::hash("original-password-abc").await?,
        };
        let target_user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                lyra_db::users::create(db, &target)
            })
            .await?;
        let target_user_principal =
            crate::services::testing::user_principal(target_user_db_id).await?;

        let target_session_headers = create_headers_for_user(target_user_db_id).await?;
        let (_, Json(target_api_key)) = create_api_key(
            target_session_headers,
            Json(CreateApiKeyRequest {
                name: "target-laptop".to_string(),
            }),
        )
        .await
        .expect("target user should create api key");

        assert!(
            api_keys::resolve_api_key(&target_api_key.key)
                .await?
                .is_some(),
            "api key should resolve before an admin sets the password"
        );

        let admin_headers = create_headers_with_permissions(
            "admin-user",
            "admin-user",
            vec![Permission::ManageUsers, Permission::ManageRoles],
        )
        .await?;

        update_password(
            admin_headers,
            Path(target_user_id),
            Json(UpdatePasswordRequest {
                password: "admin-set-password-xyz".to_string(),
            }),
        )
        .await
        .expect("admin should set the password");

        assert!(
            api_keys::resolve_api_key(&target_api_key.key)
                .await?
                .is_none(),
            "target's api key must not resolve after an admin sets the password"
        );

        let listed = api_keys::list_api_keys_for_user(&target_user_principal).await?;
        assert!(
            listed.is_empty(),
            "target user should have no api keys after an admin sets the password; got {listed:?}"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn update_me_rejects_api_key_credentials() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let session_headers = create_headers_with_role("update-me-user", "update-me-user").await?;

        let (_, Json(created)) = create_api_key(
            session_headers,
            Json(CreateApiKeyRequest {
                name: "laptop".to_string(),
            }),
        )
        .await
        .expect("session auth should create an api key");

        let status = update_me(
            Extension(ClientAddress::default()),
            bearer_headers(&created.key),
            Json(UpdateMeRequest {
                current_password: Some("irrelevant".to_string()),
                new_password: Some("new-password-123".to_string()),
            }),
        )
        .await
        .expect_err("api keys must not be able to call update_me")
        .into_response()
        .status();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn delete_api_key_rejects_other_users_keys() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let owner_headers = create_headers_with_role("api-key-owner", "api-key-owner").await?;
        let other_headers = create_headers_with_role("api-key-other", "api-key-other").await?;

        let (_, Json(created)) = create_api_key(
            owner_headers.clone(),
            Json(CreateApiKeyRequest {
                name: "laptop".to_string(),
            }),
        )
        .await
        .expect("session auth should create an api key");

        let status = delete_api_key(other_headers, Path(created.id.clone()))
            .await
            .expect_err("users should not delete other users' api keys")
            .into_response()
            .status();
        assert_eq!(status, StatusCode::NOT_FOUND);

        let Json(listed) = list_api_keys(owner_headers)
            .await
            .expect("owner api key should remain listed");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, created.id);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn get_me_returns_role_without_permissions_by_default() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role("role-manager", "role-manager").await?;

        let Json(response) = get_me(headers, Query(MeQuery { inc: None }))
            .await
            .expect("authenticated user should be able to fetch self");
        assert_eq!(response.username, "role-manager");
        assert_eq!(response.role.as_deref(), Some("role-manager"));
        assert!(response.permissions.is_none());

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn get_me_includes_permissions_when_requested() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_permissions(
            "metadata-user",
            "metadata-user",
            vec![Permission::ManageMetadata, Permission::Download],
        )
        .await?;

        let Json(response) = get_me(
            headers,
            Query(MeQuery {
                inc: Some(vec!["permissions".to_string()]),
            }),
        )
        .await
        .expect("authenticated user should receive requested permissions");
        assert_eq!(response.role.as_deref(), Some("metadata-user"));
        assert_eq!(
            response.permissions,
            Some(vec![Permission::ManageMetadata, Permission::Download])
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn login_user_persists_user_agent_and_client_name_on_session() -> anyhow::Result<()> {
        use crate::services::auth::hash_secret;

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;

        let password = "session-meta-pass";
        let user = User {
            db_id: None,
            id: nanoid(),
            username: "session-meta".to_string(),
            password: crate::services::auth::passwords::hash(password).await?,
        };
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user_db_id = lyra_db::users::create(db, &user)?;
                lyra_db::roles::ensure_user_has_role(
                    db,
                    user_db_id,
                    lyra_db::roles::BUILTIN_USER_ROLE,
                )?;
                Ok(())
            })
            .await?;

        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, "lyra-test/1.0 (integration)".parse()?);

        let Json(login) = login_user(
            Extension(ClientAddress::new(std::net::IpAddr::from([
                203, 0, 113, 41,
            ]))),
            headers,
            Json(LoginRequest {
                username: "session-meta".to_string(),
                password: password.to_string(),
                client_name: Some("  Lyra Desktop  ".to_string()),
            }),
        )
        .await
        .expect("valid credentials should log in");

        let (_, session, _) = STATE
            .db
            .read(|db| lyra_db::users::find_by_session_token_hash(db, &hash_secret(&login.token)))?
            .ok_or_else(|| anyhow::anyhow!("session must exist after login"))?;

        assert_eq!(
            session.user_agent.as_deref(),
            Some("lyra-test/1.0 (integration)")
        );
        assert_eq!(session.client_name.as_deref(), Some("Lyra Desktop"));
        assert!(session.created_at_ms > 0);
        assert_eq!(session.last_seen_at_ms, session.created_at_ms);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn login_user_rejects_unusable_client_name() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;

        let password = "bad-client-name-pass";
        let user = User {
            db_id: None,
            id: nanoid(),
            username: "bad-client-name".to_string(),
            password: crate::services::auth::passwords::hash(password).await?,
        };
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user_db_id = lyra_db::users::create(db, &user)?;
                lyra_db::roles::ensure_user_has_role(
                    db,
                    user_db_id,
                    lyra_db::roles::BUILTIN_USER_ROLE,
                )?;
                Ok(())
            })
            .await?;

        for client_name in ["Lyra\nDesktop".to_string(), "x".repeat(129)] {
            let result = login_user(
                // An address no other login test uses: the rate limiter
                // buckets by client and would otherwise answer 429 here.
                Extension(ClientAddress::new(std::net::IpAddr::from([
                    203, 0, 113, 43,
                ]))),
                HeaderMap::new(),
                Json(LoginRequest {
                    username: "bad-client-name".to_string(),
                    password: password.to_string(),
                    client_name: Some(client_name),
                }),
            )
            .await;

            let Err(error) = result else {
                anyhow::bail!("an unusable client_name should be rejected");
            };
            assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
        }

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    async fn auth_enabled_test_runtime() -> anyhow::Result<PathBuf> {
        let test_dir = initialize_test_runtime().await?;
        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        crate::services::testing::publish_config(config);
        Ok(test_dir)
    }

    async fn begin_rest_device_login() -> Result<BeginDeviceLoginResponse, AppError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            USER_AGENT,
            "Device Agent".parse().expect("valid user agent"),
        );
        let (status, Json(begun)) = begin_device_login(
            Extension(crate::services::rate_limit::password_checks::fresh_address()),
            headers,
            Json(BeginDeviceLoginRequest {
                client_name: Some("Living Room".to_string()),
            }),
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);
        Ok(begun)
    }

    async fn claim_rest_device_login(secret: &str) -> Result<ClaimDeviceLoginResponse, AppError> {
        let Json(claim) = claim_device_login(Json(ClaimDeviceLoginRequest {
            secret: secret.to_string(),
        }))
        .await?;
        Ok(claim)
    }

    async fn approve_rest_device_login(headers: &HeaderMap, code: &str) -> StatusCode {
        match approve_device_login(
            headers.clone(),
            Json(ApproveDeviceLoginRequest {
                code: code.to_string(),
            }),
        )
        .await
        {
            Ok(status) => status,
            Err(error) => error.into_response().status(),
        }
    }

    #[tokio::test]
    async fn device_login_runs_from_a_code_to_a_session() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = auth_enabled_test_runtime().await?;
        let (user_id, user_db_id) = create_user("device-owner").await?;
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let approver = bearer_headers(&session.token);

        let begun = begin_rest_device_login().await.expect("begins");
        assert_eq!(begun.code.len(), 6);
        assert!(begun.code.bytes().all(|byte| byte.is_ascii_uppercase()));
        assert!(matches!(
            claim_rest_device_login(&begun.secret)
                .await
                .expect("claims"),
            ClaimDeviceLoginResponse::Pending
        ));

        let Json(preview) = preview_device_login_approval(
            approver.clone(),
            Json(ApproveDeviceLoginRequest {
                code: begun.code.clone(),
            }),
        )
        .await
        .expect("previews");
        assert_eq!(preview.client_name.as_deref(), Some("Living Room"));
        assert!(preview.address.is_some());
        assert_eq!(preview.created_at, begun.created_at);

        assert_eq!(
            approve_rest_device_login(&approver, &begun.code.to_lowercase()).await,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            approve_rest_device_login(&approver, &begun.code).await,
            StatusCode::CONFLICT
        );
        assert_eq!(
            approve_rest_device_login(&approver, "NOSUCH").await,
            StatusCode::NOT_FOUND
        );

        let ClaimDeviceLoginResponse::Complete { token } = claim_rest_device_login(&begun.secret)
            .await
            .expect("claims")
        else {
            anyhow::bail!("an approved login completes");
        };
        let ClaimDeviceLoginResponse::Complete { token: retried } =
            claim_rest_device_login(&begun.secret)
                .await
                .expect("claims")
        else {
            anyhow::bail!("a retried claim completes");
        };
        assert_eq!(token, retried);

        let auth = crate::services::auth::require_auth(Some(&token)).await?;
        assert_eq!(auth.principal.user_public_id, user_id);
        assert_eq!(auth.client_name.as_deref(), Some("Living Room"));

        let unknown = claim_rest_device_login("no-such-secret").await.err();
        assert_eq!(
            unknown.expect("not found").into_response().status(),
            StatusCode::NOT_FOUND
        );
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn device_login_approval_refuses_api_keys() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = auth_enabled_test_runtime().await?;
        let (_, user_db_id) = create_user("key-holder").await?;
        let principal = crate::services::testing::user_principal(user_db_id).await?;
        let key = api_keys::create_api_key(&principal, "script").await?;
        let begun = begin_rest_device_login().await.expect("begins");

        assert_eq!(
            approve_rest_device_login(&bearer_headers(&key.key), &begun.code).await,
            StatusCode::FORBIDDEN
        );
        let preview = preview_device_login_approval(
            bearer_headers(&key.key),
            Json(ApproveDeviceLoginRequest {
                code: begun.code.clone(),
            }),
        )
        .await
        .err();
        assert_eq!(
            preview.expect("refused").into_response().status(),
            StatusCode::FORBIDDEN
        );
        assert!(matches!(
            claim_rest_device_login(&begun.secret)
                .await
                .expect("claims"),
            ClaimDeviceLoginResponse::Pending
        ));
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn device_login_is_forbidden_while_authentication_is_disabled() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = false;
        crate::services::testing::publish_config(config);
        crate::services::auth::ensure_default_user(&STATE.config()).await?;

        let begin = begin_rest_device_login().await.err();
        assert_eq!(
            begin.expect("refused").into_response().status(),
            StatusCode::FORBIDDEN
        );
        let claim = claim_rest_device_login("secret").await.err();
        assert_eq!(
            claim.expect("refused").into_response().status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            approve_rest_device_login(&HeaderMap::new(), "ABCDEF").await,
            StatusCode::FORBIDDEN
        );
        let preview = preview_device_login_approval(
            HeaderMap::new(),
            Json(ApproveDeviceLoginRequest {
                code: "ABCDEF".to_string(),
            }),
        )
        .await
        .err();
        assert_eq!(
            preview.expect("refused").into_response().status(),
            StatusCode::FORBIDDEN
        );
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn login_rate_limit_returns_retry_after() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let mut config = STATE.config().as_ref().clone();
        config.rate_limit.enabled = true;
        config.rate_limit.login_per_minute = 60;
        config.rate_limit.login_burst = 2;
        STATE
            .startup_config
            .replace(std::sync::Arc::new(config.clone()));
        crate::services::testing::publish_config(config);

        let attempt = || {
            login_user(
                Extension(ClientAddress::new(std::net::IpAddr::from([
                    203, 0, 113, 42,
                ]))),
                HeaderMap::new(),
                Json(LoginRequest {
                    username: "rate-limit-probe".to_string(),
                    password: "wrong-password".to_string(),
                    client_name: None,
                }),
            )
        };

        for _ in 0..2 {
            let err = match attempt().await {
                Ok(_) => panic!("unknown user should fail login"),
                Err(err) => err,
            };
            assert_eq!(err.into_response().status(), StatusCode::UNAUTHORIZED);
        }

        let err = match attempt().await {
            Ok(_) => panic!("burst exhaustion should throttle"),
            Err(err) => err,
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .is_some()
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }
}
