// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Which users read as accounts, creating users and changing their passwords. Each change is
//! authorised and checked before its password is hashed, then checked again in the write,
//! since hashing runs before it.

use lyra_db::DbAccess;

use agdb::DbId;
use lyra_db::nanoid;

use super::{
    AuthError,
    Principal,
    Recheck,
    api_keys,
    owners,
    passwords::{
        self,
        InvalidPassword,
    },
    require_principal,
    setup_code,
};
use crate::services::{
    STATE,
    auth::caller::ClientAddress,
    rate_limit::password_checks,
};
use lyra_db::{
    Permission,
    User,
    users::DEFAULT_USERNAME,
};

#[derive(Debug, thiserror::Error)]
pub(crate) enum AccountError {
    #[error("{0}")]
    InvalidRequest(String),
    #[error(transparent)]
    InvalidPassword(#[from] InvalidPassword),
    #[error("incorrect current password")]
    IncorrectCurrentPassword,
    #[error(transparent)]
    Auth(#[from] AuthError),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<Recheck> for AccountError {
    fn from(error: Recheck) -> Self {
        match error {
            Recheck::Internal(error) => Self::Internal(error),
            other => AuthError::Forbidden(other.to_string()).into(),
        }
    }
}

impl From<agdb::DbError> for AccountError {
    fn from(error: agdb::DbError) -> Self {
        Self::Internal(error.into())
    }
}

type AccountResult<T> = Result<T, AccountError>;

/// The default user stands in for callers only while authentication is off. While it is on the
/// user is no one's account, though its data stays stored.
pub(crate) fn is_account(user: &User) -> bool {
    !STATE.config().auth.enabled || user.username != DEFAULT_USERNAME
}

/// Every user that reads as an account.
pub(crate) fn list(db: &impl lyra_db::DbAccess) -> anyhow::Result<Vec<User>> {
    let mut users = lyra_db::users::get(db)?;
    users.retain(is_account);
    Ok(users)
}

/// The user with this public id, if it reads as an account.
pub(crate) fn get_by_public_id(
    db: &impl lyra_db::DbAccess,
    id: &str,
) -> anyhow::Result<Option<User>> {
    Ok(lyra_db::users::get_by_public_id(db, id)?.filter(is_account))
}

/// The user with this username, compared as sign-in compares it, if it reads as an account.
pub(crate) fn get_by_username(
    db: &impl lyra_db::DbAccess,
    username: &str,
) -> anyhow::Result<Option<User>> {
    Ok(lyra_db::users::get_by_username(db, username)?.filter(is_account))
}

pub(crate) struct CreatedUser {
    pub(crate) id: String,
    pub(crate) username: String,
    pub(crate) role: &'static str,
}

/// Creates a user. Until a real admin exists anyone holding the setup code, where one is
/// required, may create one, and it becomes the admin; after that the caller needs `ManageUsers`.
pub(crate) async fn create_user(
    bearer: Option<&str>,
    username: &str,
    password: &str,
    setup_code: Option<&str>,
) -> AccountResult<CreatedUser> {
    let normalized_username = validate_username(username)?;
    if normalized_username == DEFAULT_USERNAME {
        return Err(AccountError::InvalidRequest(format!(
            "username '{DEFAULT_USERNAME}' is reserved"
        )));
    }
    passwords::validate(password)?;

    let caller = match require_principal(bearer).await {
        Ok(principal) => Some(principal),
        Err(AuthError::MissingBearerCredential) => None,
        Err(error) => return Err(error.into()),
    };
    STATE.db.read(|db| {
        authorize_create(
            db,
            caller.as_ref(),
            username,
            &normalized_username,
            setup_code,
        )
    })?;

    let password_hash = passwords::hash(password).await?;

    let user = User {
        db_id: None,
        id: nanoid(),
        username: normalized_username,
        password: password_hash,
    };
    let role = STATE
        .db
        .write(|db| -> AccountResult<_> {
            let role = authorize_create(db, caller.as_ref(), username, &user.username, setup_code)?;
            let user_db_id = lyra_db::users::create(db, &user)?;
            lyra_db::roles::ensure_user_has_role(db, user_db_id, role)?;
            Ok(role)
        })
        .await?;
    if role == lyra_db::roles::BUILTIN_ADMIN_ROLE {
        setup_code::retire();
    }

    Ok(CreatedUser {
        id: user.id,
        username: user.username,
        role,
    })
}

/// Sets another user's password and signs them out everywhere. Whoever sets it can sign in as
/// that user, so the caller must already hold everything the account would give them.
pub(crate) async fn set_password(
    principal: &Principal,
    user_public_id: &str,
    password: &str,
) -> AccountResult<()> {
    passwords::validate(password)?;
    STATE
        .db
        .read(|db| authorize_set_password(db, principal, user_public_id))?;

    let password_hash = passwords::hash(password).await?;

    let revoked_api_key_ids = STATE
        .db
        .write_outside_catalog(|db| -> AccountResult<Vec<DbId>> {
            let user_db_id = authorize_set_password(db, principal, user_public_id)?;
            lyra_db::users::update_user_password(db, user_db_id, &password_hash)?;
            lyra_db::users::revoke_all_sessions_for_user(db, user_db_id)?;
            Ok(lyra_db::api_keys::delete_all_for_user(db, user_db_id)?)
        })
        .await?;
    password_checks::forget_logins(user_public_id);
    api_keys::forget_last_used_many(revoked_api_key_ids);
    Ok(())
}

/// Changes the caller's own password, keeping only the session that changed it. The current
/// password is checked under the limit a login for the account is.
pub(crate) async fn change_own_password(
    principal: &Principal,
    session_public_id: &str,
    current_password: &str,
    new_password: &str,
    client: ClientAddress,
) -> AccountResult<()> {
    passwords::validate(new_password)?;

    let user = STATE.db.read(|db| -> AccountResult<_> {
        let user_db_id = principal.require(db)?;
        Ok(lyra_db::users::get_by_id(db, user_db_id)?
            .ok_or_else(|| AuthError::NotFound("user not found".to_string()))?)
    })?;
    let admission = password_checks::admit(&user.username, Some(&user.id), client)
        .map_err(AuthError::RateLimited)?;
    let checked_hash = user.password;
    if !passwords::matches(current_password, checked_hash.clone()).await? {
        return Err(AccountError::IncorrectCurrentPassword);
    }

    let new_hash = passwords::hash(new_password).await?;

    let revoked_api_key_ids = STATE
        .db
        .write_outside_catalog(|db| -> AccountResult<Vec<DbId>> {
            let user_db_id = principal.require(db)?;
            let user = lyra_db::users::get_by_id(db, user_db_id)?
                .ok_or_else(|| AuthError::NotFound("user not found".to_string()))?;
            if user.password != checked_hash {
                return Err(AccountError::IncorrectCurrentPassword);
            }

            lyra_db::users::update_user_password(db, user_db_id, &new_hash)?;
            lyra_db::users::revoke_sessions_for_user_except(db, user_db_id, session_public_id)?;
            Ok(lyra_db::api_keys::delete_all_for_user(db, user_db_id)?)
        })
        .await?;
    password_checks::forget_logins(&user.id);
    admission.refund();
    api_keys::forget_last_used_many(revoked_api_key_ids);
    Ok(())
}

fn validate_username(username: &str) -> AccountResult<String> {
    let invalid = |message: &str| Err(AccountError::InvalidRequest(message.to_string()));
    if username.trim().is_empty() {
        return invalid("username cannot be empty");
    }
    if username.len() < 3 {
        return invalid("username must be at least 3 characters long");
    }
    if !username.is_ascii() {
        return invalid("username must be ASCII");
    }
    if username.contains(' ') {
        return invalid("username cannot contain any spaces");
    }
    Ok(username.to_lowercase())
}

/// Returns the role the new user gets. Checks the caller as the database has it now, since a
/// caller can lose its rights while the password hashes.
fn authorize_create(
    db: &impl DbAccess,
    caller: Option<&Principal>,
    username: &str,
    normalized_username: &str,
    setup_code: Option<&str>,
) -> AccountResult<&'static str> {
    let role = if lyra_db::roles::has_non_default_admin(db)? {
        let caller = caller.ok_or(AuthError::MissingBearerCredential)?;
        caller.current_with(db, Permission::ManageUsers)?;
        lyra_db::roles::BUILTIN_USER_ROLE
    } else {
        setup_code::check(setup_code)?;
        lyra_db::roles::BUILTIN_ADMIN_ROLE
    };
    if lyra_db::users::get_by_username(db, normalized_username)?.is_some() {
        return Err(AccountError::InvalidRequest(format!(
            "user {username} already exists"
        )));
    }
    Ok(role)
}

/// Checks the caller as the database has it now, like [`authorize_create`]. The caller's own
/// password changes through [`change_own_password`], which proves the current one.
fn authorize_set_password(
    db: &impl DbAccess,
    principal: &Principal,
    user_public_id: &str,
) -> AccountResult<DbId> {
    let caller = principal.current_with(db, Permission::ManageUsers)?;
    let user_db_id = lyra_db::users::get_by_public_id(db, user_public_id)?
        .ok_or_else(|| AuthError::NotFound(format!("user not found: {user_public_id}")))?
        .db_id
        .ok_or_else(|| AuthError::NotFound(format!("user has no db_id: {user_public_id}")))?;
    if user_db_id == caller.user_db_id {
        return Err(AccountError::InvalidRequest(
            "cannot set your own password through this route".to_string(),
        ));
    }
    if !owners::holds_permissions_of(db, &caller, user_db_id)? {
        return Err(AuthError::Forbidden(
            "cannot set the password of a user with permissions you do not hold".to_string(),
        )
        .into());
    }
    if !lyra_db::libraries::accessible_library_ids(db, user_db_id)?
        .is_subset(&caller.accessible_library_ids)
    {
        return Err(AuthError::Forbidden(
            "cannot set the password of a user with libraries you cannot access".to_string(),
        )
        .into());
    }
    Ok(user_db_id)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::services::testing::{
        init_default_test_state,
        require_setup_code,
        runtime_test_lock,
        user_principal,
    };

    async fn insert_user(username: &str, role: &str) -> anyhow::Result<DbId> {
        let user = lyra_db::fixtures::test_user(username)?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user_db_id = lyra_db::users::create(db, &user)?;
                lyra_db::roles::ensure_user_has_role(db, user_db_id, role)?;
                Ok(user_db_id)
            })
            .await
    }

    /// Fails if `work` waits for a password slot, which [`passwords::hold_all_slots`] keeps taken.
    async fn without_hashing<T>(work: impl Future<Output = T>) -> T {
        let _slots = passwords::hold_all_slots().await;
        tokio::time::timeout(Duration::from_secs(5), work)
            .await
            .expect("refused before hashing")
    }

    const CURRENT_PASSWORD: &str = "current-password";
    const NAME_BURST: u32 = 10;

    /// A user whose password is [`CURRENT_PASSWORD`].
    async fn insert_user_with_password(username: &str) -> anyhow::Result<(Principal, String)> {
        let user_db_id = insert_user(username, lyra_db::roles::BUILTIN_USER_ROLE).await?;
        let hash = passwords::hash(CURRENT_PASSWORD).await?;
        STATE
            .db
            .write(|db| lyra_db::users::update_user_password(db, user_db_id, &hash))
            .await?;
        let principal = user_principal(user_db_id).await?;
        let public_id = principal.user_public_id.clone();
        Ok((principal, public_id))
    }

    async fn change_password_from(
        principal: &Principal,
        current_password: &str,
        client: ClientAddress,
    ) -> AccountResult<()> {
        change_own_password(
            principal,
            "session",
            current_password,
            "replacement-password",
            client,
        )
        .await
    }

    #[tokio::test]
    async fn changing_a_password_on_a_throttled_account_is_refused_before_hashing()
    -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (principal, _) = insert_user_with_password("throttled").await?;
        password_checks::spend("throttled", NAME_BURST);

        let result = without_hashing(change_password_from(
            &principal,
            CURRENT_PASSWORD,
            password_checks::fresh_address(),
        ))
        .await;

        assert!(matches!(
            result,
            Err(AccountError::Auth(AuthError::RateLimited(_)))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn a_wrong_current_password_is_charged_and_a_right_one_is_not() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (principal, _) = insert_user_with_password("rotating").await?;
        let client = password_checks::fresh_address();
        password_checks::spend("rotating", NAME_BURST - 2);

        assert!(matches!(
            change_password_from(&principal, "wrong-password", client).await,
            Err(AccountError::IncorrectCurrentPassword)
        ));
        change_password_from(&principal, CURRENT_PASSWORD, client).await?;

        password_checks::spend("rotating", 1);
        assert!(matches!(
            change_password_from(&principal, "replacement-password", client).await,
            Err(AccountError::Auth(AuthError::RateLimited(_)))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn a_known_address_changes_its_users_password_while_the_account_is_throttled()
    -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (principal, user_id) = insert_user_with_password("resident").await?;
        let home = password_checks::fresh_address();
        password_checks::remember_login(&user_id, home);
        password_checks::spend("resident", NAME_BURST);

        change_password_from(&principal, CURRENT_PASSWORD, home).await?;

        assert!(
            password_checks::admit("resident", Some(&user_id), home).is_err(),
            "the change forgets where the user logged in from"
        );
        Ok(())
    }

    #[tokio::test]
    async fn setting_a_users_password_forgets_where_they_logged_in_from() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (_, user_id) = insert_user_with_password("resident").await?;
        let admin_db_id = insert_user("admin", lyra_db::roles::BUILTIN_ADMIN_ROLE).await?;
        let admin = user_principal(admin_db_id).await?;
        let home = password_checks::fresh_address();
        password_checks::remember_login(&user_id, home);
        password_checks::spend("resident", NAME_BURST);
        assert!(password_checks::admit("resident", Some(&user_id), home).is_ok());

        set_password(&admin, &user_id, "long-enough-password").await?;

        assert!(password_checks::admit("resident", Some(&user_id), home).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn anonymous_create_after_setup_is_refused_before_hashing() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        insert_user("first-admin", lyra_db::roles::BUILTIN_ADMIN_ROLE).await?;

        let result =
            without_hashing(create_user(None, "intruder", "long-enough-password", None)).await;

        assert!(matches!(
            result,
            Err(AccountError::Auth(AuthError::MissingBearerCredential))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn non_admin_setting_an_admin_password_is_refused_before_hashing() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let admin_db_id = insert_user("target-admin", lyra_db::roles::BUILTIN_ADMIN_ROLE).await?;
        let admin_id = STATE
            .db
            .read(|db| lyra_db::users::get_by_id(db, admin_db_id))?
            .ok_or_else(|| anyhow::anyhow!("admin should exist"))?
            .id;
        let caller_db_id = insert_user("plain-user", lyra_db::roles::BUILTIN_USER_ROLE).await?;
        let caller = user_principal(caller_db_id).await?;

        let result =
            without_hashing(set_password(&caller, &admin_id, "long-enough-password")).await;

        assert!(matches!(
            result,
            Err(AccountError::Auth(AuthError::Forbidden(_)))
        ));
        Ok(())
    }

    async fn insert_user_with_permissions(
        username: &str,
        permissions: Vec<Permission>,
    ) -> anyhow::Result<(DbId, String)> {
        let role_name = format!("{username}-role");
        let user = lyra_db::fixtures::test_user(username)?;
        let public_id = user.id.clone();
        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::create(
                    db,
                    &lyra_db::roles::Role {
                        db_id: None,
                        id: nanoid(),
                        name: role_name.clone(),
                        permissions,
                    },
                )?;
                let user_db_id = lyra_db::users::create(db, &user)?;
                lyra_db::roles::ensure_user_has_role(db, user_db_id, &role_name)?;
                Ok(user_db_id)
            })
            .await?;
        Ok((user_db_id, public_id))
    }

    async fn grant_library(user_db_id: DbId, library_db_id: DbId) -> anyhow::Result<()> {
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
            .await
    }

    #[tokio::test]
    async fn setting_the_password_of_a_user_holding_more_is_refused_before_hashing()
    -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (caller_db_id, _) =
            insert_user_with_permissions("manager", vec![Permission::ManageUsers]).await?;
        let (_, target_id) = insert_user_with_permissions(
            "plugin-owner",
            vec![Permission::ManageUsers, Permission::ManagePlugins],
        )
        .await?;
        let caller = user_principal(caller_db_id).await?;

        let result =
            without_hashing(set_password(&caller, &target_id, "long-enough-password")).await;

        assert!(matches!(
            result,
            Err(AccountError::Auth(AuthError::Forbidden(_)))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn setting_a_password_needs_every_library_the_user_has() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (caller_db_id, _) =
            insert_user_with_permissions("manager", vec![Permission::ManageUsers]).await?;
        let (target_db_id, target_id) =
            insert_user_with_permissions("listener", Vec::new()).await?;
        let library_db_id = STATE
            .db
            .write(|db| lyra_db::test_db::insert_library(db, "Private", "/accounts/private"))
            .await?;
        grant_library(target_db_id, library_db_id).await?;

        let caller = user_principal(caller_db_id).await?;
        let refused =
            without_hashing(set_password(&caller, &target_id, "long-enough-password")).await;
        assert!(matches!(
            refused,
            Err(AccountError::Auth(AuthError::Forbidden(_)))
        ));

        grant_library(caller_db_id, library_db_id).await?;
        let caller = user_principal(caller_db_id).await?;
        set_password(&caller, &target_id, "long-enough-password").await?;
        Ok(())
    }

    #[tokio::test]
    async fn setting_your_own_password_this_way_is_refused_before_hashing() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (caller_db_id, caller_id) =
            insert_user_with_permissions("manager", vec![Permission::ManageUsers]).await?;
        let caller = user_principal(caller_db_id).await?;

        let result =
            without_hashing(set_password(&caller, &caller_id, "long-enough-password")).await;

        assert!(matches!(result, Err(AccountError::InvalidRequest(_))));
        Ok(())
    }

    #[tokio::test]
    async fn caller_demoted_while_the_password_hashes_cannot_set_it() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let caller_db_id = insert_user("demoted-admin", lyra_db::roles::BUILTIN_ADMIN_ROLE).await?;
        let target_db_id = insert_user("target-user", lyra_db::roles::BUILTIN_USER_ROLE).await?;
        let target_id = STATE
            .db
            .read(|db| lyra_db::users::get_by_id(db, target_db_id))?
            .ok_or_else(|| anyhow::anyhow!("target should exist"))?
            .id;
        let caller = user_principal(caller_db_id).await?;

        let slots = passwords::hold_all_slots().await;
        let change = crate::services::testing::spawn_once_waiting(async move {
            set_password(&caller, &target_id, "long-enough-password").await
        })
        .await?;
        STATE
            .db
            .write(|db| {
                lyra_db::roles::ensure_user_has_role(
                    db,
                    caller_db_id,
                    lyra_db::roles::BUILTIN_USER_ROLE,
                )
            })
            .await?;
        drop(slots);

        assert!(matches!(
            change.await?,
            Err(AccountError::Auth(AuthError::Forbidden(_)))
        ));
        Ok(())
    }

    async fn create_first_admin(setup_code: Option<&str>) -> AccountResult<CreatedUser> {
        create_user(None, "first-admin", "long-enough-password", setup_code).await
    }

    fn assert_refused(result: AccountResult<CreatedUser>, message: &str) {
        match result {
            Err(AccountError::Auth(AuthError::Forbidden(refusal))) => assert_eq!(refusal, message),
            Err(error) => panic!("expected a refusal, got {error}"),
            Ok(_) => panic!("expected a refusal, got an account"),
        }
    }

    async fn ensure_builtin_roles() -> anyhow::Result<()> {
        STATE
            .db
            .write(|db| lyra_db::roles::ensure_builtin_roles(db))
            .await
    }

    #[tokio::test]
    async fn first_admin_without_the_setup_code_is_refused_before_hashing() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        ensure_builtin_roles().await?;
        let code = require_setup_code().await?.expect("a code is drawn");
        let wrong = if code.starts_with('A') { "B" } else { "A" }.to_string() + &code[1..];

        assert_refused(
            without_hashing(create_first_admin(None)).await,
            "setup code required",
        );
        assert_refused(
            without_hashing(create_first_admin(Some(&wrong))).await,
            "incorrect setup code",
        );
        assert!(
            !STATE
                .db
                .read(|db| lyra_db::roles::has_non_default_admin(db))?
        );
        Ok(())
    }

    #[tokio::test]
    async fn the_setup_code_creates_the_first_admin_and_dies_with_it() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        ensure_builtin_roles().await?;
        let code = require_setup_code().await?.expect("a code is drawn");
        let typed = format!(
            " {}-{}-{}\n",
            code[..4].to_lowercase(),
            &code[4..8],
            &code[8..]
        );

        let first = create_first_admin(Some(&typed)).await?;
        assert_eq!(first.role, lyra_db::roles::BUILTIN_ADMIN_ROLE);

        let admin_db_id = STATE
            .db
            .read(|db| lyra_db::users::get_by_public_id(db, &first.id))?
            .and_then(|user| user.db_id)
            .expect("the admin is stored");
        STATE
            .db
            .write(|db| {
                lyra_db::roles::ensure_user_has_role(
                    db,
                    admin_db_id,
                    lyra_db::roles::BUILTIN_USER_ROLE,
                )
            })
            .await?;
        assert_refused(
            without_hashing(create_user(
                None,
                "second-admin",
                "long-enough-password",
                Some(&code),
            ))
            .await,
            "setup is closed: this server has no setup code",
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_claimed_server_draws_no_setup_code() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        insert_user("first-admin", lyra_db::roles::BUILTIN_ADMIN_ROLE).await?;

        assert!(require_setup_code().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn first_user_becomes_admin_and_closes_setup() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        STATE
            .db
            .write(|db| lyra_db::roles::ensure_builtin_roles(db))
            .await?;

        let first = create_user(None, "First-Admin", "long-enough-password", None).await?;
        assert_eq!(first.username, "first-admin");
        assert_eq!(first.role, lyra_db::roles::BUILTIN_ADMIN_ROLE);

        let second = create_user(None, "second-admin", "long-enough-password", None).await;
        assert!(matches!(
            second,
            Err(AccountError::Auth(AuthError::MissingBearerCredential))
        ));
        Ok(())
    }
}
