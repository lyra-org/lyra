// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

use std::{
    collections::HashSet,
    fmt::Write,
};

use agdb::DbId;
use rand::{
    Rng,
    rand_core::UnwrapErr,
    rngs::SysRng,
};

use crate::{
    services::STATE,
    services::settings::server::Config,
};
use lyra_db::{
    Permission,
    users::DEFAULT_USERNAME,
};

pub(crate) mod access;
pub(crate) mod accounts;
pub(crate) mod api_keys;
pub(crate) mod caller;
mod codes;
pub(crate) mod device_logins;
pub(crate) mod media_tokens;
pub(crate) mod owners;
pub(crate) mod passwords;
pub(crate) mod sessions;
pub(crate) mod setup_code;
pub(crate) mod socket_tickets;
pub(crate) mod touches;

pub(crate) fn random_hex_secret<const BYTES: usize>() -> String {
    let mut bytes = [0u8; BYTES];
    UnwrapErr(SysRng).fill_bytes(&mut bytes);

    let mut secret = String::with_capacity(BYTES * 2);
    for byte in bytes {
        write!(&mut secret, "{byte:02x}").expect("writing to String cannot fail");
    }
    secret
}

pub(crate) fn hash_secret(secret: &str) -> String {
    blake3::hash(secret.as_bytes()).to_hex().to_string()
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum AuthError {
    #[error("missing bearer credential")]
    MissingBearerCredential,
    #[error("invalid bearer credential")]
    InvalidBearerCredential,
    #[error("session expired")]
    SessionExpired,
    #[error(transparent)]
    InvalidClientName(#[from] sessions::ClientNameError),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("too many requests")]
    RateLimited(std::time::Duration),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<agdb::DbError> for AuthError {
    fn from(error: agdb::DbError) -> Self {
        Self::Internal(error.into())
    }
}

impl From<sessions::SessionServiceError> for AuthError {
    fn from(error: sessions::SessionServiceError) -> Self {
        match error {
            sessions::SessionServiceError::InvalidClientName(error) => {
                Self::InvalidClientName(error)
            }
            sessions::SessionServiceError::Internal(error) => Self::Internal(error),
        }
    }
}

type AuthResult<T> = std::result::Result<T, AuthError>;

#[derive(Clone, Debug)]
pub(crate) struct Principal {
    /// Only [`Principal::require`] hands this out, verified in the caller's read or write.
    user_db_id: DbId,
    pub(crate) user_public_id: String,
    pub(crate) username: String,
    pub(crate) permissions: Vec<Permission>,
    pub(crate) role_name: Option<String>,
    pub(crate) accessible_library_ids: HashSet<String>,
}

impl Principal {
    #[cfg(test)]
    pub(crate) fn from_parts(
        user_db_id: DbId,
        user_public_id: String,
        username: String,
        permissions: Vec<Permission>,
        role_name: Option<String>,
        accessible_library_ids: HashSet<String>,
    ) -> Self {
        Self {
            user_db_id,
            user_public_id,
            username,
            permissions,
            role_name,
            accessible_library_ids,
        }
    }

    /// The principal of `user_db_id`, read in the caller's read or write, or `None` when the user is
    /// gone.
    pub(crate) fn load(
        db: &impl lyra_db::DbAccess,
        user_db_id: DbId,
    ) -> anyhow::Result<Option<Self>> {
        let Some(user) = lyra_db::users::get_by_id(db, user_db_id)? else {
            return Ok(None);
        };
        let (permissions, role_name) = lyra_db::roles::get_role_for_user(db, user_db_id)?
            .map_or((Vec::new(), None), |role| {
                (role.permissions, Some(role.name))
            });
        let accessible_library_ids = if permissions.contains(&Permission::Admin) {
            lyra_db::libraries::get(db)?
                .into_iter()
                .map(|library| library.id)
                .collect()
        } else {
            lyra_db::libraries::accessible_library_ids(db, user_db_id)?
        };
        Ok(Some(Self {
            user_db_id,
            user_public_id: user.id,
            username: user.username,
            permissions,
            role_name,
            accessible_library_ids,
        }))
    }

    /// A principal for an existing user with the given grants.
    #[cfg(test)]
    pub(crate) fn for_user(
        db: &impl lyra_db::DbAccess,
        user_db_id: DbId,
        permissions: Vec<Permission>,
        accessible_library_ids: HashSet<String>,
    ) -> Self {
        let user = lyra_db::users::get_by_id(db, user_db_id)
            .expect("principal user lookup")
            .expect("principal user exists");
        Self {
            user_db_id,
            user_public_id: user.id,
            username: user.username,
            permissions,
            role_name: None,
            accessible_library_ids,
        }
    }

    /// The user's `DbId`, verified in the caller's read or write. `DbId`s are recycled, so the stored
    /// id only counts while it still points at a User with this principal's public id. Call it
    /// in the same read or write as the operation it authorizes.
    pub(crate) fn require(&self, db: &impl lyra_db::DbAccess) -> AuthResult<DbId> {
        match lyra_db::users::get_by_id(db, self.user_db_id)? {
            Some(user) if user.id == self.user_public_id => Ok(self.user_db_id),
            _ => Err(AuthError::InvalidBearerCredential),
        }
    }

    /// The principal as the database has it now, in the caller's read or write: the user must still
    /// exist, and keeps only the permissions it both had and still has. Its libraries are the
    /// ones it can see now, so a library created or granted since counts and a revoked one does
    /// not.
    pub(crate) fn current(&self, db: &impl DbAccess) -> AuthResult<Principal> {
        let user_db_id = self.require(db)?;
        let user =
            lyra_db::users::get_by_id(db, user_db_id)?.ok_or(AuthError::InvalidBearerCredential)?;
        let mut current = resolve_principal(db, user_db_id, user);
        current
            .permissions
            .retain(|permission| self.permissions.contains(permission));
        Ok(current)
    }

    /// [`Principal::current`] for a write that checks the caller as the database has it when the
    /// write runs.
    pub(crate) fn recheck(&self, db: &impl DbAccess) -> Result<Principal, Recheck> {
        self.current(db).map_err(|error| match error {
            AuthError::Internal(error) => Recheck::Internal(error),
            _ => Recheck::Revoked,
        })
    }

    /// [`Principal::recheck`], holding `permission`.
    pub(crate) fn current_with(
        &self,
        db: &impl DbAccess,
        permission: Permission,
    ) -> Result<Principal, Recheck> {
        let current = self.recheck(db)?;
        if !lyra_db::roles::has_permission(&current.permissions, permission) {
            return Err(Recheck::Missing(permission));
        }
        Ok(current)
    }
}

/// Why [`Principal::current_with`] refused the caller.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Recheck {
    #[error("the caller is no longer authorized")]
    Revoked,
    #[error("{0:?} permission required")]
    Missing(Permission),
    #[error(transparent)]
    Internal(anyhow::Error),
}

impl From<Recheck> for AuthError {
    fn from(error: Recheck) -> Self {
        match error {
            Recheck::Internal(error) => Self::Internal(error),
            other => Self::Forbidden(other.to_string()),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) enum AuthCredential {
    Session { public_id: String },
    ApiKey { public_id: String, name: String },
    Default,
}

impl AuthCredential {
    /// Whether this credential still authenticates `user_db_id`, read in the caller's read or write:
    /// the session is unexpired and unrevoked, the API key unrevoked, or authentication still
    /// disabled for the default credential.
    pub(crate) fn is_live(
        &self,
        db: &impl lyra_db::DbAccess,
        user_db_id: DbId,
    ) -> anyhow::Result<bool> {
        match self {
            Self::Session { public_id } => {
                let Some((session_id, session)) =
                    lyra_db::users::find_session_by_public_id(db, public_id)?
                else {
                    return Ok(false);
                };
                Ok(!sessions::is_expired(&session)
                    && lyra_db::users::session_owner(db, session_id)?.and_then(|user| user.db_id)
                        == Some(user_db_id))
            }
            Self::ApiKey { public_id, .. } => {
                let Some(key_id) =
                    lyra_db::api_keys::get_by_public_id(db, public_id)?.and_then(|key| key.db_id)
                else {
                    return Ok(false);
                };
                Ok(lyra_db::api_keys::get_owner_id(db, key_id.into())? == Some(user_db_id))
            }
            Self::Default => Ok(!STATE.config().auth.enabled),
        }
    }
}

/// A user and the credential that authenticated them. Whatever outlives the request that
/// authenticated them keeps this and not their principal, so it only works while that credential
/// still authenticates that user.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct CredentialHolder {
    user_public_id: String,
    credential: AuthCredential,
}

impl CredentialHolder {
    pub(crate) fn new(user_public_id: String, credential: AuthCredential) -> Self {
        Self {
            user_public_id,
            credential,
        }
    }

    pub(crate) fn user_public_id(&self) -> &str {
        &self.user_public_id
    }

    pub(crate) fn credential(&self) -> &AuthCredential {
        &self.credential
    }

    /// Whom the holder's use is charged to: the user, whichever credential authenticated them.
    pub(crate) fn caller(&self) -> caller::Caller {
        caller::Caller::User(self.user_public_id.clone())
    }

    /// The holder's principal as it stands now, read in the caller's read or write, or `None` when
    /// the user is gone or the credential no longer authenticates them. No credential
    /// authenticates the default user while authentication is enabled.
    pub(crate) fn principal(
        &self,
        db: &impl lyra_db::DbAccess,
    ) -> anyhow::Result<Option<Principal>> {
        let Some(user_db_id) = lyra_db::users::find_db_id_by_public_id(db, &self.user_public_id)?
        else {
            return Ok(None);
        };
        if !self.credential.is_live(db, user_db_id)? {
            return Ok(None);
        }
        let principal = Principal::load(db, user_db_id)?;
        Ok(principal.filter(|principal| {
            !STATE.config().auth.enabled || principal.username != DEFAULT_USERNAME
        }))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ResolvedAuth {
    pub(crate) principal: Principal,
    pub(crate) credential: AuthCredential,
    pub(crate) client_name: Option<String>,
}

impl ResolvedAuth {
    pub(crate) fn holder(&self) -> CredentialHolder {
        CredentialHolder::new(
            self.principal.user_public_id.clone(),
            self.credential.clone(),
        )
    }

    pub(crate) fn into_principal(self) -> Principal {
        self.principal
    }
}

pub(crate) fn require_permission(
    principal: &Principal,
    permission: Permission,
) -> Result<(), AuthError> {
    if !lyra_db::roles::has_permission(&principal.permissions, permission) {
        return Err(AuthError::Forbidden(format!(
            "{permission:?} permission required"
        )));
    }
    Ok(())
}

pub(crate) fn require_held_permissions(
    principal: &Principal,
    permissions: &[Permission],
) -> Result<(), AuthError> {
    let missing: Vec<String> = permissions
        .iter()
        .filter(|permission| !lyra_db::roles::has_permission(&principal.permissions, **permission))
        .map(|permission| format!("{permission:?}"))
        .collect();
    if !missing.is_empty() {
        return Err(AuthError::Forbidden(format!(
            "requires permissions you do not hold: {}",
            missing.join(", ")
        )));
    }
    Ok(())
}

async fn require_permission_principal(
    bearer: Option<&str>,
    permission: Permission,
) -> AuthResult<Principal> {
    let principal = require_principal(bearer).await?;
    require_permission(&principal, permission)?;
    Ok(principal)
}

pub(crate) async fn require_authenticated(bearer: Option<&str>) -> AuthResult<Principal> {
    require_principal(bearer).await
}

macro_rules! define_permission_guard {
    ($name:ident, $permission:expr) => {
        pub(crate) async fn $name(bearer: Option<&str>) -> AuthResult<Principal> {
            require_permission_principal(bearer, $permission).await
        }
    };
}

define_permission_guard!(require_manage_metadata, Permission::ManageMetadata);
define_permission_guard!(require_manage_plugins, Permission::ManagePlugins);
define_permission_guard!(require_manage_providers, Permission::ManageProviders);
define_permission_guard!(require_manage_roles, Permission::ManageRoles);
define_permission_guard!(require_manage_server, Permission::ManageServer);
define_permission_guard!(require_manage_users, Permission::ManageUsers);
define_permission_guard!(require_sync_metadata, Permission::SyncMetadata);

/// A library's directory names what on the host the server reads, so only an admin chooses one.
pub(crate) async fn require_can_create_library(bearer: Option<&str>) -> AuthResult<Principal> {
    require_permission_principal(bearer, Permission::Admin).await
}

#[derive(Clone)]
pub(crate) struct LoginResult {
    pub(crate) token: String,
}

fn resolve_role_info(db: &impl DbAccess, user_db_id: DbId) -> (Vec<Permission>, Option<String>) {
    match lyra_db::roles::get_role_for_user(db, user_db_id) {
        Ok(Some(role)) => (role.permissions, Some(role.name)),
        Ok(None) => (vec![], None),
        Err(e) => {
            tracing::warn!(
                user_db_id = user_db_id.0,
                error = %e,
                "failed to resolve role for user, defaulting to no permissions"
            );
            (vec![], None)
        }
    }
}

fn resolve_accessible_library_ids(
    db: &impl DbAccess,
    user_db_id: DbId,
    permissions: &[Permission],
) -> HashSet<String> {
    let resolved = if permissions.contains(&Permission::Admin) {
        lyra_db::libraries::get(db)
            .map(|libraries| libraries.into_iter().map(|library| library.id).collect())
    } else {
        lyra_db::libraries::accessible_library_ids(db, user_db_id)
    };

    match resolved {
        Ok(ids) => ids,
        Err(e) => {
            tracing::warn!(
                user_db_id = user_db_id.0,
                error = %e,
                "failed to resolve library access for user, defaulting to no libraries"
            );
            HashSet::new()
        }
    }
}

pub(crate) fn resolve_principal(
    db: &impl DbAccess,
    user_db_id: DbId,
    user: lyra_db::User,
) -> Principal {
    let (permissions, role_name) = resolve_role_info(db, user_db_id);
    let accessible_library_ids = resolve_accessible_library_ids(db, user_db_id, &permissions);

    Principal {
        user_db_id,
        user_public_id: user.id,
        username: user.username,
        permissions,
        role_name,
        accessible_library_ids,
    }
}

fn warn_auth_disabled_bearer_collapse(
    credential_kind: &'static str,
    bearer_principal: &Principal,
    default_principal: &Principal,
) {
    tracing::warn!(
        credential_kind,
        bearer_user_public_id = %bearer_principal.user_public_id,
        bearer_username = %bearer_principal.username,
        default_user_public_id = %default_principal.user_public_id,
        default_username = %default_principal.username,
        "authentication is disabled; non-default bearer credential collapsed to default user"
    );
}

async fn resolve_auth_from_session_token(token: &str) -> AuthResult<Option<ResolvedAuth>> {
    let token = token.trim();
    if token.is_empty() {
        return Ok(None);
    }

    let token_hash = hash_secret(token);
    let found = STATE.db.read(|db| -> AuthResult<_> {
        let Some((user, session, _)) =
            lyra_db::users::find_by_session_token_hash(db, &token_hash).map_err(AuthError::from)?
        else {
            return Ok(None);
        };
        let Some(user_db_id) = user.db_id else {
            return Ok(None);
        };
        if sessions::is_expired(&session) {
            return Ok(Some(None));
        }
        let principal = resolve_principal(db, user_db_id, user);
        Ok(Some(Some((session.client_name, session.id, principal))))
    })?;
    let Some(found) = found else {
        return Ok(None);
    };
    let Some((client_name, session_public_id, principal)) = found else {
        if let Err(e) = sessions::revoke_expired_session(&token_hash).await {
            tracing::warn!(error = %e, "failed to revoke expired session");
        }
        return Err(AuthError::SessionExpired);
    };

    sessions::touch_last_seen(&session_public_id);

    Ok(Some(ResolvedAuth {
        principal,
        credential: AuthCredential::Session {
            public_id: session_public_id,
        },
        client_name,
    }))
}

async fn resolve_auth_from_api_key(key: &str) -> AuthResult<Option<ResolvedAuth>> {
    let Some(api_key) = api_keys::resolve_api_key(key)
        .await
        .map_err(AuthError::Internal)?
    else {
        return Ok(None);
    };

    // A key is named for what uses it, so its name labels the client as a login's
    // `client_name` does.
    let client_name = sessions::tidy_client_name(Some(api_key.name.clone()));
    Ok(Some(ResolvedAuth {
        principal: api_key.principal,
        credential: AuthCredential::ApiKey {
            public_id: api_key.public_id,
            name: api_key.name,
        },
        client_name,
    }))
}

pub(crate) async fn resolve_auth_from_bearer(
    bearer: Option<&str>,
) -> AuthResult<Option<ResolvedAuth>> {
    let bearer = bearer.map(str::trim).filter(|bearer| !bearer.is_empty());

    if !STATE.config().auth.enabled {
        let default_principal = resolve_default_principal().await?;
        let Some(bearer) = bearer else {
            return Ok(Some(ResolvedAuth {
                principal: default_principal,
                credential: AuthCredential::Default,
                client_name: None,
            }));
        };

        if let Some(session_auth) = resolve_auth_from_session_token(bearer).await.ok().flatten() {
            if session_auth.principal.user_public_id == default_principal.user_public_id {
                return Ok(Some(session_auth));
            }
            warn_auth_disabled_bearer_collapse(
                "session",
                &session_auth.principal,
                &default_principal,
            );
        }

        if let Some(api_key_auth) = resolve_auth_from_api_key(bearer).await.ok().flatten() {
            if api_key_auth.principal.user_public_id == default_principal.user_public_id {
                return Ok(Some(api_key_auth));
            }
            warn_auth_disabled_bearer_collapse(
                "api_key",
                &api_key_auth.principal,
                &default_principal,
            );
        }

        return Ok(Some(ResolvedAuth {
            principal: default_principal,
            credential: AuthCredential::Default,
            client_name: None,
        }));
    }

    let Some(bearer) = bearer else {
        return Ok(None);
    };

    let auth = match resolve_auth_from_session_token(bearer).await? {
        Some(session_auth) => Some(session_auth),
        None => resolve_auth_from_api_key(bearer).await?,
    };
    // Sessions and keys the default user got while authentication was disabled must not outlive it.
    Ok(auth.filter(|auth| auth.principal.username != DEFAULT_USERNAME))
}

async fn resolve_default_principal() -> AuthResult<Principal> {
    let username = DEFAULT_USERNAME;

    STATE.db.read(|db| -> AuthResult<_> {
        let user = lyra_db::users::get_by_username(db, username)?
            .ok_or_else(|| anyhow::anyhow!("default user '{}' does not exist", DEFAULT_USERNAME))?;
        let user_db_id = user
            .db_id
            .ok_or_else(|| anyhow::anyhow!("default user '{}' has no db_id", DEFAULT_USERNAME))?;

        Ok(resolve_principal(db, user_db_id, user))
    })
}

pub(crate) async fn logout_with_token(token: Option<&str>) -> AuthResult<bool> {
    let token = token.map(str::trim).filter(|token| !token.is_empty());
    let Some(token) = token else {
        return Ok(false);
    };

    sessions::revoke_session_by_token(token)
        .await
        .map_err(AuthError::from)
}

async fn create_login_result(
    principal: Principal,
    metadata: sessions::SessionMetadata,
) -> AuthResult<LoginResult> {
    let session = sessions::create_session_for_user(&principal, metadata).await?;

    Ok(LoginResult {
        token: session.token,
    })
}

pub(crate) async fn login_with_password(
    username: &str,
    password: &str,
    metadata: sessions::SessionMetadata,
    client: caller::ClientAddress,
) -> AuthResult<Option<LoginResult>> {
    if let Err(retry_after) = crate::services::rate_limit::check_login_rate(client) {
        return Err(AuthError::RateLimited(retry_after));
    }

    let username = username.trim();
    if username.is_empty() {
        return Ok(None);
    }

    if !STATE.config().auth.enabled {
        if !STATE.config().auth.allow_default_login_when_disabled {
            return Ok(None);
        }

        let default_username = DEFAULT_USERNAME;
        if username.to_lowercase() != default_username {
            return Ok(None);
        }

        let principal = STATE.db.read(|db| -> AuthResult<_> {
            let user = lyra_db::users::get_by_username(db, default_username)
                .map_err(AuthError::from)?
                .ok_or_else(|| {
                    anyhow::anyhow!("default user '{}' does not exist", DEFAULT_USERNAME)
                })
                .map_err(AuthError::from)?;

            let user_db_id = user
                .db_id
                .ok_or_else(|| anyhow::anyhow!("default user has no db_id"))?;
            Ok(resolve_principal(db, user_db_id, user))
        })?;

        return create_login_result(principal, metadata).await.map(Some);
    }

    let maybe_user = if username.eq_ignore_ascii_case(DEFAULT_USERNAME) {
        None
    } else {
        STATE
            .db
            .read(|db| lyra_db::users::get_by_username(db, username))
            .map_err(AuthError::from)?
    };
    // Reserved before any hashing and kept unless the login completes, whether the name is
    // unknown or the password wrong.
    let admission = crate::services::rate_limit::password_checks::admit(
        username,
        maybe_user.as_ref().map(|user| user.id.as_str()),
        client,
    )
    .map_err(AuthError::RateLimited)?;
    let Some(user) = maybe_user else {
        passwords::match_nothing(password).await?;
        return Ok(None);
    };
    if !passwords::matches(password, user.password.clone()).await? {
        return Ok(None);
    }

    let user_db_id = user
        .db_id
        .ok_or_else(|| anyhow::anyhow!("user has no db_id"))?;
    // Remembered before the read that shows the password current: a change that read misses
    // commits after it and forgets this login once committed.
    crate::services::rate_limit::password_checks::remember_login(&user.id, client);
    // The check ran without the lock, so the user must still exist with the password it checked.
    let principal = STATE.db.read(|db| -> AuthResult<_> {
        let Some(current) = lyra_db::users::get_by_id(db, user_db_id)
            .map_err(AuthError::from)?
            .filter(|current| current.password == user.password)
        else {
            return Ok(None);
        };
        Ok(Some(resolve_principal(db, user_db_id, current)))
    })?;
    let Some(principal) = principal else {
        crate::services::rate_limit::password_checks::forget_logins(&user.id);
        return Ok(None);
    };

    let login = create_login_result(principal, metadata).await?;
    admission.refund();
    Ok(Some(login))
}

pub(crate) async fn require_principal(bearer: Option<&str>) -> Result<Principal, AuthError> {
    Ok(require_auth(bearer).await?.into_principal())
}

pub(crate) async fn require_auth(bearer: Option<&str>) -> Result<ResolvedAuth, AuthError> {
    if STATE.config().auth.enabled && bearer.is_none() {
        return Err(AuthError::MissingBearerCredential);
    }

    let Some(auth) = resolve_auth_from_bearer(bearer).await? else {
        return Err(AuthError::InvalidBearerCredential);
    };

    STATE.db.read(|db| auth.principal.require(db))?;

    Ok(auth)
}

pub(crate) async fn resolve_optional_auth(
    bearer: Option<&str>,
) -> AuthResult<Option<ResolvedAuth>> {
    let auth = match resolve_auth_from_bearer(bearer).await {
        Ok(Some(auth)) => auth,
        Ok(None) | Err(AuthError::SessionExpired) => return Ok(None),
        Err(err) => return Err(err),
    };

    match STATE.db.read(|db| auth.principal.require(db)) {
        Ok(_) => Ok(Some(auth)),
        Err(AuthError::InvalidBearerCredential) => Ok(None),
        Err(err) => Err(err),
    }
}

/// The default user is intentionally promoted to admin on every boot. When
/// authentication is disabled, every request resolves to this principal.
pub(crate) async fn ensure_default_user(config: &Config) -> anyhow::Result<()> {
    let unusable_password = passwords::unusable().await?;
    passwords::prepare().await?;
    STATE
        .db
        .write(|db| -> anyhow::Result<()> {
            let user_db_id = lyra_db::users::ensure_default_user(db, &unusable_password)?;
            lyra_db::roles::ensure_builtin_roles(db)?;
            lyra_db::roles::ensure_user_has_role(
                db,
                user_db_id,
                lyra_db::roles::BUILTIN_ADMIN_ROLE,
            )?;
            Ok(())
        })
        .await?;
    if !config.auth.enabled {
        tracing::warn!(
            default_user = DEFAULT_USERNAME,
            "authentication is disabled; all requests have admin privileges — do not use in production"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use lyra_db::DbAccessMut;

    use super::*;
    use crate::services::rate_limit::password_checks;

    async fn initialize_auth_test_runtime() -> anyhow::Result<()> {
        crate::services::testing::init_library_test_state(std::path::PathBuf::from(".")).await
    }

    const LOGIN_PASSWORD: &str = "correct-login-password";

    /// A user who logs in with [`LOGIN_PASSWORD`], by public id.
    async fn insert_login_user(username: &str) -> anyhow::Result<String> {
        let mut user = lyra_db::fixtures::test_user(username)?;
        user.password = passwords::hash(LOGIN_PASSWORD).await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<()> {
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
        Ok(user.id)
    }

    async fn login_from(
        username: &str,
        password: &str,
        client: caller::ClientAddress,
    ) -> AuthResult<Option<LoginResult>> {
        login_with_password(username, password, Default::default(), client).await
    }

    async fn login(username: &str, password: &str) -> AuthResult<Option<LoginResult>> {
        login_from(username, password, password_checks::fresh_address()).await
    }

    const NAME_BURST: u32 = 10;

    #[tokio::test]
    async fn a_throttled_name_is_refused_without_hashing() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;
        insert_login_user("throttled").await?;
        password_checks::spend("throttled", NAME_BURST);

        let _slots = passwords::hold_all_slots().await;
        for username in ["throttled", " Throttled "] {
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                login(username, LOGIN_PASSWORD),
            )
            .await
            .expect("refused before hashing");
            assert!(matches!(result, Err(AuthError::RateLimited(_))));
        }
        Ok(())
    }

    #[tokio::test]
    async fn unknown_and_real_names_are_charged_and_refused_alike() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;
        insert_login_user("real-name").await?;

        let mut refusals = Vec::new();
        for username in ["real-name", "no-such-name"] {
            password_checks::spend(username, NAME_BURST - 1);
            assert!(login(username, "wrong-password").await?.is_none());
            let Err(AuthError::RateLimited(retry_after)) = login(username, "wrong-password").await
            else {
                anyhow::bail!("{username} should be throttled once its burst is spent");
            };
            refusals.push(retry_after);
        }

        assert!(refusals[0].abs_diff(refusals[1]) <= std::time::Duration::from_secs(1));
        Ok(())
    }

    #[tokio::test]
    async fn a_successful_login_neither_drains_nor_refills_its_name() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;
        insert_login_user("regular").await?;
        password_checks::spend("regular", NAME_BURST - 1);

        for _ in 0..3 {
            assert!(login("regular", LOGIN_PASSWORD).await?.is_some());
        }

        assert!(login("regular", "wrong-password").await?.is_none());
        assert!(matches!(
            login("regular", LOGIN_PASSWORD).await,
            Err(AuthError::RateLimited(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn an_address_the_user_logged_in_from_is_not_throttled_by_other_guesses()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;
        insert_login_user("resident").await?;
        let home = password_checks::fresh_address();
        assert!(
            login_from("resident", LOGIN_PASSWORD, home)
                .await?
                .is_some()
        );
        password_checks::spend("resident", NAME_BURST);

        assert!(
            login_from("resident", LOGIN_PASSWORD, home)
                .await?
                .is_some()
        );
        assert!(matches!(
            login("resident", LOGIN_PASSWORD).await,
            Err(AuthError::RateLimited(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn the_passwordless_default_login_is_neither_throttled_nor_charged() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;
        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = false;
        config.auth.allow_default_login_when_disabled = true;
        crate::services::testing::publish_config(config);
        ensure_default_user(&STATE.config()).await?;

        password_checks::spend(DEFAULT_USERNAME, NAME_BURST - 1);
        for _ in 0..3 {
            assert!(login(DEFAULT_USERNAME, "").await?.is_some());
        }
        password_checks::spend(DEFAULT_USERNAME, 1);
        password_checks::spend("elsewhere", NAME_BURST);
        assert!(login(DEFAULT_USERNAME, "").await?.is_some());
        assert!(login("elsewhere", "").await?.is_none());
        Ok(())
    }

    fn library_insert(name: &str, suffix: &str) -> lyra_db::libraries::LibraryInsert {
        let path = std::path::PathBuf::from(format!(
            "/tmp/lyra-auth-test-{}-{suffix}",
            lyra_db::nanoid()
        ));
        let path_key = lyra_db::libraries::path_key_for(&path);
        lyra_db::libraries::LibraryInsert {
            id: lyra_db::nanoid(),
            name: name.to_string(),
            path,
            path_key,
            language: None,
            country: None,
            follow_links: false,
        }
    }

    #[tokio::test]
    async fn resolve_auth_from_bearer_accepts_api_key() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("alice")?)
            })
            .await?;
        let principal = crate::services::testing::user_principal(user_db_id).await?;
        let api_key = api_keys::create_api_key(&principal, "laptop").await?;
        let auth = resolve_auth_from_bearer(Some(&api_key.key))
            .await?
            .ok_or_else(|| anyhow::anyhow!("api key should resolve"))?;

        assert_eq!(auth.principal.user_db_id, user_db_id);
        assert_eq!(auth.principal.username, "alice");
        assert_eq!(
            auth.credential,
            AuthCredential::ApiKey {
                public_id: api_key.id.clone(),
                name: "laptop".to_string()
            }
        );
        assert_eq!(auth.client_name.as_deref(), Some("laptop"));

        Ok(())
    }

    #[tokio::test]
    async fn resolve_auth_rejects_expired_session() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        config.auth.session_ttl_seconds = 60;
        crate::services::testing::publish_config(config);

        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("expiring")?)
            })
            .await?;
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let session_db_id = STATE.db.read(|db| -> anyhow::Result<_> {
            lyra_db::users::find_by_session_token_hash(db, &hash_secret(&session.token))?
                .map(|(_, _, session_id)| session_id)
                .ok_or_else(|| anyhow::anyhow!("session should have a db id"))
        })?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                db.exec_mut(
                    agdb::QueryBuilder::insert()
                        .values_uniform([("expires_at_ms", lyra_db::users::now_ms() - 1).into()])
                        .ids(session_db_id)
                        .query(),
                )?;
                Ok(())
            })
            .await?;

        let err = resolve_auth_from_bearer(Some(&session.token))
            .await
            .expect_err("expired session must not resolve");
        assert!(matches!(err, AuthError::SessionExpired), "got {err:?}");

        STATE.db.read(|db| -> anyhow::Result<_> {
            assert!(
                lyra_db::users::find_by_session_token_hash(db, &hash_secret(&session.token))?
                    .is_none(),
                "expired session should be revoked"
            );
            Ok(())
        })?;

        Ok(())
    }

    /// Resolves alice's expired session while, at gap `gap`, it is deleted and bob logs in with a
    /// session that takes its `DbId`.
    async fn resolve_expired_session_with_recycle(
        gap: Option<usize>,
    ) -> anyhow::Result<(bool, AuthResult<Option<ResolvedAuth>>)> {
        initialize_auth_test_runtime().await?;
        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        config.auth.session_ttl_seconds = 60;
        crate::services::testing::publish_config(config);

        let (alice_session_id, bob) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let alice = lyra_db::users::create(db, &lyra_db::fixtures::test_user("alice")?)?;
                let bob = lyra_db::users::create(db, &lyra_db::fixtures::test_user("bob")?)?;
                let mut expired = lyra_db::test_db::test_session(&hash_secret("alice-token"));
                expired.expires_at_ms = lyra_db::users::now_ms() - 1;
                Ok((lyra_db::users::login(db, alice, &expired)?, bob))
            })
            .await?;

        Ok(crate::services::testing::run_with_recycle_at(
            gap,
            resolve_auth_from_bearer(Some("alice-token")),
            move |db| {
                db.exec_mut(agdb::QueryBuilder::remove().ids(alice_session_id).query())
                    .expect("remove alice session");
                let recycled =
                    lyra_db::users::login(db, bob, &lyra_db::test_db::test_session("bob-hash"))
                        .expect("log bob in");
                assert_eq!(
                    recycled, alice_session_id,
                    "agdb must reuse the session DbId"
                );
            },
        )
        .await)
    }

    #[tokio::test]
    async fn expired_session_revoke_spares_a_session_that_took_its_id() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let (_, control) = resolve_expired_session_with_recycle(None).await?;
        assert!(
            matches!(control, Err(AuthError::SessionExpired)),
            "got {control:?}"
        );
        assert!(
            STATE
                .db
                .read(|db| lyra_db::users::find_by_session_token_hash(
                    db,
                    &hash_secret("alice-token")
                ))?
                .is_none(),
            "the control run must revoke the expired session"
        );

        crate::services::testing::for_each_db_gap(
            resolve_expired_session_with_recycle,
            async |gap, _| {
                STATE.db.read(|db| -> anyhow::Result<()> {
                    assert!(
                        lyra_db::users::find_by_session_token_hash(db, "bob-hash")?.is_some(),
                        "bob's session revoked at gap {gap}"
                    );
                    Ok(())
                })?;
                Ok(())
            },
        )
        .await
    }

    #[tokio::test]
    async fn resolve_optional_auth_treats_expired_session_as_absent() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        config.auth.session_ttl_seconds = 60;
        crate::services::testing::publish_config(config);

        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("optional-expiring")?)
            })
            .await?;
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let session_db_id = STATE.db.read(|db| -> anyhow::Result<_> {
            lyra_db::users::find_by_session_token_hash(db, &hash_secret(&session.token))?
                .map(|(_, _, session_id)| session_id)
                .ok_or_else(|| anyhow::anyhow!("session should have a db id"))
        })?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                db.exec_mut(
                    agdb::QueryBuilder::insert()
                        .values_uniform([("expires_at_ms", lyra_db::users::now_ms() - 1).into()])
                        .ids(session_db_id)
                        .query(),
                )?;
                Ok(())
            })
            .await?;

        let auth = resolve_optional_auth(Some(&session.token)).await?;
        assert!(auth.is_none(), "expired optional session should be absent");

        STATE.db.read(|db| -> anyhow::Result<_> {
            assert!(
                lyra_db::users::find_by_session_token_hash(db, &hash_secret(&session.token))?
                    .is_none(),
                "expired session should be revoked"
            );
            Ok(())
        })?;

        Ok(())
    }

    #[tokio::test]
    async fn resolve_auth_allows_ttl_disabled_session_after_config_tightens() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        config.auth.session_ttl_seconds = 0;
        crate::services::testing::publish_config(config);

        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("no-ttl")?)
            })
            .await?;
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.session_ttl_seconds = 1;
        crate::services::testing::publish_config(config);

        let auth = resolve_auth_from_bearer(Some(&session.token))
            .await?
            .ok_or_else(|| anyhow::anyhow!("ttl-disabled session should still resolve"))?;
        assert_eq!(auth.principal.user_db_id, user_db_id);

        Ok(())
    }

    #[tokio::test]
    async fn resolve_auth_from_bearer_prefers_session_over_api_key() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let (session_user_db_id, api_key_user_db_id) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let session_user_db_id =
                    lyra_db::users::create(db, &lyra_db::fixtures::test_user("session-user")?)?;
                let api_key_user_db_id =
                    lyra_db::users::create(db, &lyra_db::fixtures::test_user("api-key-user")?)?;
                Ok((session_user_db_id, api_key_user_db_id))
            })
            .await?;

        let session = crate::services::testing::create_session(
            session_user_db_id,
            sessions::SessionMetadata {
                user_agent: None,
                client_name: Some("Lyra Web".to_string()),
            },
        )
        .await?;
        let session_public_id = STATE.db.read(|db| -> anyhow::Result<_> {
            lyra_db::users::find_by_session_token_hash(db, &hash_secret(&session.token))?
                .map(|(_, stored, _)| stored.id)
                .ok_or_else(|| anyhow::anyhow!("session should have a db id"))
        })?;
        let key_hash = blake3::hash(session.token.as_bytes()).to_hex().to_string();
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::api_keys::create(
                    db,
                    api_key_user_db_id,
                    "colliding key",
                    &key_hash,
                    lyra_db::users::now_ms(),
                )?;
                Ok(())
            })
            .await?;

        let auth = resolve_auth_from_bearer(Some(&session.token))
            .await?
            .ok_or_else(|| anyhow::anyhow!("session should resolve"))?;

        assert_eq!(auth.principal.user_db_id, session_user_db_id);
        assert_eq!(
            auth.credential,
            AuthCredential::Session {
                public_id: session_public_id,
            }
        );
        assert_eq!(auth.client_name.as_deref(), Some("Lyra Web"));

        Ok(())
    }

    #[tokio::test]
    async fn auth_disabled_does_not_persist_unknown_bearer_as_session() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = false;
        crate::services::testing::publish_config(config);
        ensure_default_user(&STATE.config()).await?;

        let bearer = "not-a-session";
        let auth = resolve_auth_from_bearer(Some(bearer))
            .await?
            .ok_or_else(|| anyhow::anyhow!("default auth should resolve"))?;
        assert_eq!(auth.credential, AuthCredential::Default);

        STATE.db.read(|db| -> anyhow::Result<_> {
            let token_hash = hash_secret(bearer);
            assert!(lyra_db::users::find_by_session_token_hash(db, &token_hash)?.is_none());
            Ok(())
        })?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        crate::services::testing::publish_config(config);

        assert!(resolve_auth_from_bearer(Some(bearer)).await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn default_user_credentials_stop_resolving_once_auth_is_enabled() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = false;
        crate::services::testing::publish_config(config);
        ensure_default_user(&STATE.config()).await?;

        let default_principal = resolve_default_principal().await?;
        let default_db_id = STATE.db.read(|db| default_principal.require(db))?;
        let session =
            crate::services::testing::create_session(default_db_id, Default::default()).await?;
        let api_key = api_keys::create_api_key(&default_principal, "left behind").await?;
        let mut holders = Vec::new();
        for bearer in [&session.token, &api_key.key] {
            let auth = resolve_auth_from_bearer(Some(bearer))
                .await?
                .ok_or_else(|| anyhow::anyhow!("default credential should resolve"))?;
            assert_ne!(auth.credential, AuthCredential::Default);
            let holder = auth.holder();
            assert!(STATE.db.read(|db| holder.principal(db))?.is_some());
            holders.push(holder);
        }

        let password = "known-default-password";
        let hash = passwords::hash(password).await?;
        STATE
            .db
            .write(|db| lyra_db::users::update_user_password(db, default_db_id, &hash))
            .await?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        crate::services::testing::publish_config(config);

        for bearer in [&session.token, &api_key.key] {
            assert!(resolve_auth_from_bearer(Some(bearer)).await?.is_none());
            assert!(matches!(
                require_auth(Some(bearer)).await,
                Err(AuthError::InvalidBearerCredential)
            ));
        }
        for holder in &holders {
            assert!(STATE.db.read(|db| holder.principal(db))?.is_none());
        }
        let login = login_with_password(
            DEFAULT_USERNAME,
            password,
            Default::default(),
            caller::ClientAddress::new(std::net::IpAddr::from([192, 0, 2, 41])),
        )
        .await?;
        assert!(login.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn auth_disabled_collapses_non_default_bearer_to_default_user() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = false;
        crate::services::testing::publish_config(config);
        ensure_default_user(&STATE.config()).await?;

        let other_user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("other-user")?)
            })
            .await?;
        let other_session =
            crate::services::testing::create_session(other_user_db_id, Default::default()).await?;

        let auth = resolve_auth_from_bearer(Some(&other_session.token))
            .await?
            .ok_or_else(|| anyhow::anyhow!("default auth should resolve"))?;

        assert_eq!(auth.credential, AuthCredential::Default);
        assert_eq!(auth.principal.username, DEFAULT_USERNAME);

        Ok(())
    }

    #[tokio::test]
    async fn resolved_principal_includes_explicit_library_access() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("listener")?)
            })
            .await?;
        let library = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                Ok(lyra_db::libraries::create_with_creator(
                    db,
                    library_insert("Music", "explicit"),
                    user_db_id,
                )?)
            })
            .await?;

        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let auth = resolve_auth_from_bearer(Some(&session.token))
            .await?
            .ok_or_else(|| anyhow::anyhow!("session should resolve"))?;

        assert!(auth.principal.accessible_library_ids.contains(&library.id));
        Ok(())
    }

    #[tokio::test]
    async fn resolved_admin_principal_includes_all_library_ids() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let (user_db_id, library_id) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user_db_id =
                    lyra_db::users::create(db, &lyra_db::fixtures::test_user("admin-user")?)?;
                lyra_db::roles::ensure_user_has_role(
                    db,
                    user_db_id,
                    lyra_db::roles::BUILTIN_ADMIN_ROLE,
                )?;
                let library =
                    lyra_db::libraries::create_system(db, library_insert("System Music", "admin"))?;
                Ok((user_db_id, library.id))
            })
            .await?;

        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let auth = resolve_auth_from_bearer(Some(&session.token))
            .await?
            .ok_or_else(|| anyhow::anyhow!("admin session should resolve"))?;

        assert!(auth.principal.permissions.contains(&Permission::Admin));
        assert!(auth.principal.accessible_library_ids.contains(&library_id));
        Ok(())
    }

    #[tokio::test]
    async fn require_manage_libraries_on_requires_library_access() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let (user_db_id, library_db_id, library_id) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let user_db_id =
                    lyra_db::users::create(db, &lyra_db::fixtures::test_user("library-manager")?)?;
                let role = lyra_db::roles::Role {
                    db_id: None,
                    id: lyra_db::nanoid(),
                    name: "library-manager".to_string(),
                    permissions: vec![Permission::ManageLibraries],
                };
                let role_db_id = lyra_db::roles::create(db, &role)?;
                lyra_db::roles::assign_role_to_user(db, user_db_id, role_db_id)?;
                let library =
                    lyra_db::libraries::create_system(db, library_insert("Hidden Music", "guard"))?;
                let library_db_id = library.db_id.expect("library db_id after insert");
                Ok((user_db_id, library_db_id, library.id))
            })
            .await?;

        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let err = crate::services::libraries::control::require_manage_libraries_on(
            Some(&session.token),
            &library_id,
        )
        .await
        .expect_err("manager without library access must not pass scoped guard");
        assert!(matches!(err, AuthError::NotFound(_)), "got {err:?}");

        STATE
            .db
            .write(|db| {
                lyra_db::libraries::grant_access(
                    db,
                    user_db_id,
                    library_db_id,
                    lyra_db::libraries::AccessKind::ReadWrite,
                )
            })
            .await?;

        let principal = crate::services::libraries::control::require_manage_libraries_on(
            Some(&session.token),
            &library_id,
        )
        .await?;
        assert_eq!(principal.user_db_id, user_db_id);
        Ok(())
    }

    /// Authenticates with alice's api key while, at gap `gap`, alice is deleted and bob takes
    /// her `DbId`.
    async fn api_key_auth_with_recycled_owner(
        gap: Option<usize>,
    ) -> anyhow::Result<(bool, AuthResult<ResolvedAuth>)> {
        initialize_auth_test_runtime().await?;
        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        crate::services::testing::publish_config(config);

        let alice_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("alice")?)
            })
            .await?;
        let alice = crate::services::testing::user_principal(alice_db_id).await?;
        let api_key = api_keys::create_api_key(&alice, "laptop").await?;
        Ok(crate::services::testing::run_with_recycle_at(
            gap,
            require_auth(Some(&api_key.key)),
            move |db| {
                lyra_db::test_db::recycle_user(db, alice_db_id, "bob").expect("recycle alice");
            },
        )
        .await)
    }

    #[tokio::test]
    async fn api_key_auth_does_not_bind_to_recycled_owner_db_id() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let (_, control) = api_key_auth_with_recycled_owner(None).await?;
        assert_eq!(control?.principal.username, "alice");

        crate::services::testing::for_each_db_gap(
            api_key_auth_with_recycled_owner,
            async |gap, auth| match auth {
                Err(AuthError::InvalidBearerCredential) => Ok(()),
                Ok(auth) => panic!(
                    "deleted user's api key authenticated as {} at gap {gap}",
                    auth.principal.username
                ),
                Err(err) => panic!("unexpected error at gap {gap}: {err:?}"),
            },
        )
        .await
    }

    #[tokio::test]
    async fn session_creation_rejects_recycled_user_db_id() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let alice_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("alice")?)
            })
            .await?;
        let stale_alice = crate::services::testing::user_principal(alice_db_id).await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::test_db::recycle_user(db, alice_db_id, "bob")?;
                Ok(())
            })
            .await?;

        let result = create_login_result(stale_alice, Default::default()).await;
        assert!(
            result.is_err(),
            "login verified for a deleted user must not create a session"
        );
        STATE.db.read(|db| -> anyhow::Result<()> {
            assert!(lyra_db::users::find_sessions_for_user(db, alice_db_id)?.is_empty());

            Ok(())
        })?;
        Ok(())
    }

    #[tokio::test]
    async fn principal_require_rejects_recycled_user_db_id() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        initialize_auth_test_runtime().await?;

        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("recycled")?)
            })
            .await?;
        let user_public_id = STATE.db.read(|db| -> anyhow::Result<_> {
            Ok(lyra_db::users::get_by_id(db, user_db_id)?
                .ok_or_else(|| anyhow::anyhow!("user must exist"))?
                .id)
        })?;

        let stale_principal = Principal {
            user_db_id,
            user_public_id: user_public_id.clone(),
            username: "recycled".to_string(),
            permissions: vec![],
            role_name: None,
            accessible_library_ids: HashSet::new(),
        };

        STATE.db.read(|db| -> anyhow::Result<_> {
            assert_eq!(stale_principal.require(db)?, user_db_id);
            Ok(())
        })?;

        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::delete_user(db, user_db_id)?;
                Ok(())
            })
            .await?;

        STATE.db.read(|db| -> anyhow::Result<_> {
            assert!(
                stale_principal.require(db).is_err(),
                "deleted-user public id must fail revalidation"
            );
            Ok(())
        })?;

        let new_user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("recycled-replacement")?)
            })
            .await?;

        assert_eq!(new_user_db_id, user_db_id, "agdb reuses the freed DbId");
        STATE.db.read(|db| -> anyhow::Result<_> {
            assert!(
                stale_principal.require(db).is_err(),
                "stale principal must not bind to a freshly-inserted user even if agdb reused the slot"
            );
            let new_user = lyra_db::users::get_by_id(db, new_user_db_id)?
                .ok_or_else(|| anyhow::anyhow!("new user must exist"))?;
            let fresh_principal = Principal {
                user_db_id: new_user_db_id,
                user_public_id: new_user.id,
                username: new_user.username,
                permissions: vec![],
                role_name: None,
                accessible_library_ids: HashSet::new(),
            };
            assert_eq!(fresh_principal.require(db)?, new_user_db_id);
            Ok(())
        })?;

        Ok(())
    }
}
