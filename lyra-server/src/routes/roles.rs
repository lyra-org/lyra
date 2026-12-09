// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::Json;
use axum::extract::Path;
use axum::http::{
    HeaderMap,
    StatusCode,
};
use axum::{
    Router,
    routing::{
        get,
        patch,
    },
};
use lyra_db::nanoid;
use serde::{
    Deserialize,
    Serialize,
};

use crate::routes::request::bearer_credential;
use crate::{
    routes::AppError,
    services::STATE,
    services::auth::{
        Principal,
        require_held_permissions,
        require_manage_roles,
        require_permission,
    },
};
use lyra_db::{
    Permission,
    roles::Role,
};

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize)]
struct RoleResponse {
    id: String,
    name: String,
    permissions: Vec<Permission>,
    builtin: bool,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct RoleRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Role name. ASCII, no spaces.")
    )]
    name: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Permissions granted to the role.")
    )]
    permissions: Vec<Permission>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct UpdateRoleDefinitionRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Updated role name. ASCII, no spaces.")
    )]
    name: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Updated permission set for the role.")
    )]
    permissions: Option<Vec<Permission>>,
}

fn validate_role_name(name: &str) -> Result<String, AppError> {
    let normalized = name.trim().to_lowercase();
    if normalized.is_empty() {
        return Err(AppError::bad_request("role name cannot be empty"));
    }
    if !normalized.is_ascii() {
        return Err(AppError::bad_request("role name must be ASCII"));
    }
    if normalized.contains(' ') {
        return Err(AppError::bad_request("role name cannot contain any spaces"));
    }
    if lyra_db::roles::is_builtin_role_name(&normalized) {
        return Err(AppError::bad_request(format!(
            "role name '{}' is reserved",
            normalized
        )));
    }
    Ok(normalized)
}

fn normalize_permissions(permissions: Vec<Permission>) -> Vec<Permission> {
    let mut normalized = Vec::new();
    for permission in permissions {
        if !normalized.contains(&permission) {
            normalized.push(permission);
        }
    }
    normalized
}

fn principal_has_admin(principal: &Principal) -> bool {
    lyra_db::roles::has_permission(&principal.permissions, Permission::Admin)
}

fn role_to_response(role: Role) -> RoleResponse {
    RoleResponse {
        id: role.id,
        name: role.name.clone(),
        permissions: role.permissions,
        builtin: lyra_db::roles::is_builtin_role_name(&role.name),
    }
}

fn resolve_role_by_public_id(
    db: &impl DbAccess,
    role_id: &str,
) -> Result<(agdb::DbId, Role), AppError> {
    let role_db_id = lyra_db::lookup::find_node_id_by_id(db, role_id)?
        .ok_or_else(|| AppError::not_found(format!("role not found: {role_id}")))?;
    let role = lyra_db::roles::get_by_id(db, role_db_id)?
        .ok_or_else(|| AppError::not_found(format!("role not found: {role_id}")))?;
    Ok((role_db_id, role))
}

fn forbid_builtin_role_mutation(role: &Role, action: &str) -> Result<(), AppError> {
    if lyra_db::roles::is_builtin_role_name(&role.name) {
        return Err(AppError::forbidden(format!(
            "builtin role '{}' cannot be {}",
            role.name, action
        )));
    }
    Ok(())
}

fn require_admin_for_admin_role(
    principal: &Principal,
    permissions: &[Permission],
    action: &str,
) -> Result<(), AppError> {
    if permissions.contains(&Permission::Admin) && !principal_has_admin(principal) {
        return Err(AppError::forbidden(format!(
            "Admin permission required to {} an admin role",
            action
        )));
    }
    Ok(())
}

fn ensure_admin_permission_removal_allowed(
    db: &impl DbAccess,
    principal: &Principal,
    role_db_id: agdb::DbId,
    role: &Role,
    next_permissions: &[Permission],
) -> Result<(), AppError> {
    let current_has_admin = role.permissions.contains(&Permission::Admin);
    let next_has_admin = next_permissions.contains(&Permission::Admin);
    if !current_has_admin || next_has_admin {
        return Ok(());
    }

    let assigned_users = lyra_db::roles::get_users_with_role(db, role_db_id)?;
    if assigned_users
        .iter()
        .any(|user| user.username == lyra_db::users::DEFAULT_USERNAME)
    {
        return Err(AppError::bad_request(
            "cannot remove admin permission from a role assigned to the default user",
        ));
    }
    let own_db_id = principal.require(db)?;
    if assigned_users
        .iter()
        .any(|user| user.db_id == Some(own_db_id))
    {
        return Err(AppError::bad_request(
            "cannot remove admin permission from your own role",
        ));
    }

    let remaining_admins = lyra_db::roles::count_admins(db)?.saturating_sub(assigned_users.len());
    if remaining_admins == 0 {
        return Err(AppError::bad_request(
            "cannot remove admin permission from the last admin role",
        ));
    }

    Ok(())
}

async fn list_roles(headers: HeaderMap) -> Result<Json<Vec<RoleResponse>>, AppError> {
    let _principal = require_manage_roles(bearer_credential(&headers)).await?;

    let roles = STATE.db.read(|db| lyra_db::roles::get(db))?;
    Ok(Json(roles.into_iter().map(role_to_response).collect()))
}

async fn create_role(
    headers: HeaderMap,
    Json(body): Json<RoleRequest>,
) -> Result<(StatusCode, Json<RoleResponse>), AppError> {
    let principal = require_manage_roles(bearer_credential(&headers)).await?;
    let name = validate_role_name(&body.name)?;
    let permissions = normalize_permissions(body.permissions);
    require_held_permissions(&principal, &permissions)?;

    let created = STATE
        .db
        .write(|db| -> Result<_, AppError> {
            if lyra_db::roles::get_by_name(db, &name)?.is_some() {
                return Err(AppError::bad_request(format!(
                    "role '{}' already exists",
                    name
                )));
            }

            let role = Role {
                db_id: None,
                id: nanoid(),
                name,
                permissions,
            };
            let role_db_id = lyra_db::roles::create(db, &role)?;
            lyra_db::roles::get_by_id(db, role_db_id)?
                .ok_or_else(|| AppError::not_found("created role not found"))
        })
        .await?;

    Ok((StatusCode::CREATED, Json(role_to_response(created))))
}

async fn update_role_definition(
    headers: HeaderMap,
    Path(role_id): Path<String>,
    Json(body): Json<UpdateRoleDefinitionRequest>,
) -> Result<Json<RoleResponse>, AppError> {
    let principal = require_manage_roles(bearer_credential(&headers)).await?;
    if body.name.is_none() && body.permissions.is_none() {
        return Err(AppError::bad_request("no role fields provided"));
    }

    let updated_role = STATE
        .db
        .write(|db| -> Result<_, AppError> {
            let principal = principal.current(db)?;
            require_permission(&principal, Permission::ManageRoles)?;
            let (role_db_id, current_role) = resolve_role_by_public_id(db, &role_id)?;
            forbid_builtin_role_mutation(&current_role, "updated")?;

            let next_name = match body.name {
                Some(name) => validate_role_name(&name)?,
                None => current_role.name.clone(),
            };
            let next_permissions = body
                .permissions
                .map(normalize_permissions)
                .unwrap_or_else(|| current_role.permissions.clone());

            require_held_permissions(&principal, &current_role.permissions)?;
            require_held_permissions(&principal, &next_permissions)?;
            ensure_admin_permission_removal_allowed(
                db,
                &principal,
                role_db_id,
                &current_role,
                &next_permissions,
            )?;

            if let Some(existing) = lyra_db::roles::get_by_name(db, &next_name)?
                && existing.db_id != Some(role_db_id)
            {
                return Err(AppError::bad_request(format!(
                    "role '{}' already exists",
                    next_name
                )));
            }

            let updated_role = Role {
                db_id: Some(role_db_id),
                id: current_role.id,
                name: next_name,
                permissions: next_permissions,
            };
            lyra_db::roles::update(db, &updated_role)?;
            Ok(updated_role)
        })
        .await?;

    Ok(Json(role_to_response(updated_role)))
}

async fn delete_role_definition(
    headers: HeaderMap,
    Path(role_id): Path<String>,
) -> Result<StatusCode, AppError> {
    let principal = require_manage_roles(bearer_credential(&headers)).await?;

    STATE
        .db
        .write(|db| -> Result<_, AppError> {
            let (role_db_id, role) = resolve_role_by_public_id(db, &role_id)?;
            forbid_builtin_role_mutation(&role, "deleted")?;
            require_admin_for_admin_role(&principal, &role.permissions, "delete")?;

            let assigned_users = lyra_db::roles::count_users_with_role(db, role_db_id)?;
            if assigned_users > 0 {
                return Err(AppError::conflict(format!(
                    "cannot delete role '{}' while it is assigned to users",
                    role.name
                )));
            }

            lyra_db::roles::delete(db, role_db_id)?;
            Ok(())
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(feature = "docgen")]
fn list_roles_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List roles")
        .description("Returns all roles. Requires ManageRoles permission.")
}

#[cfg(feature = "docgen")]
fn create_role_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Create role").description(
        "Creates a custom role. Built-in role names are reserved. Creating admin-capable roles requires Admin permission.",
    )
    .response::<201, Json<RoleResponse>>()
}

#[cfg(feature = "docgen")]
fn update_role_definition_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Update role").description(
        "Updates a custom role's name and/or permissions. Built-in roles are immutable. Requires every permission the role grants, before and after the update.",
    )
}

#[cfg(feature = "docgen")]
fn delete_role_definition_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Delete role").description(
        "Deletes a custom role when it is not assigned to any users. Built-in roles are immutable. Deleting admin-capable roles requires Admin permission.",
    ).response::<204, ()>()
}

pub fn role_routes() -> Router {
    Router::new()
        .route("/", get(list_roles).post(create_role))
        .route(
            "/{role_id}",
            patch(update_role_definition).delete(delete_role_definition),
        )
}

#[cfg(feature = "docgen")]
pub(crate) fn role_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::{
        get_with,
        patch_with,
    };

    aide::axum::ApiRouter::new()
        .api_route(
            "/",
            get_with(list_roles, list_roles_docs).post_with(create_role, create_role_docs),
        )
        .api_route(
            "/{role_id}",
            patch_with(update_role_definition, update_role_definition_docs)
                .delete_with(delete_role_definition, delete_role_definition_docs),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        plugins::testing::init_library_test_state,
        services::testing::runtime_test_lock,
    };
    use axum::{
        Json,
        extract::Path,
        http::{
            HeaderMap,
            StatusCode,
            header::AUTHORIZATION,
        },
        response::IntoResponse,
    };
    use lyra_db::User;
    use std::{
        path::PathBuf,
        time::{
            SystemTime,
            UNIX_EPOCH,
        },
    };

    async fn initialize_test_runtime() -> anyhow::Result<PathBuf> {
        let test_dir = std::env::temp_dir().join(format!(
            "lyra-role-routes-test-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
        std::fs::create_dir_all(&test_dir)?;
        init_library_test_state(test_dir.clone()).await?;
        Ok(test_dir)
    }

    async fn create_headers_with_role(
        username: &str,
        role_name: &str,
        role_permissions: Vec<Permission>,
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
                    let role = Role {
                        db_id: None,
                        id: nanoid(),
                        name: role_name.to_string(),
                        permissions: role_permissions,
                    };
                    lyra_db::roles::create(db, &role)?;
                    role_name.to_string()
                };
                lyra_db::roles::ensure_user_has_role(db, user_db_id, &assigned_role_name)?;
                Ok(user_db_id)
            })
            .await?;

        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {}", session.token)
                .parse()
                .expect("valid auth header"),
        );
        Ok(headers)
    }

    #[tokio::test]
    async fn admin_can_create_update_and_delete_custom_role() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role("admin-user", "admin", vec![]).await?;

        let (status, Json(created)) = create_role(
            headers.clone(),
            Json(RoleRequest {
                name: "editor".to_string(),
                permissions: vec![Permission::ManageMetadata, Permission::ManageRoles],
            }),
        )
        .await
        .expect("admin should be able to create custom role");
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(created.name, "editor");
        assert_eq!(
            created.permissions,
            vec![Permission::ManageMetadata, Permission::ManageRoles]
        );
        assert!(!created.builtin);

        let Json(updated) = update_role_definition(
            headers.clone(),
            Path(created.id.clone()),
            Json(UpdateRoleDefinitionRequest {
                name: Some("editor_plus".to_string()),
                permissions: Some(vec![Permission::ManageMetadata]),
            }),
        )
        .await
        .expect("admin should be able to update custom role");
        assert_eq!(updated.name, "editor_plus");
        assert_eq!(updated.permissions, vec![Permission::ManageMetadata]);

        delete_role_definition(headers, Path(created.id))
            .await
            .expect("admin should be able to delete custom role");

        assert!(
            STATE
                .db
                .read(|db| lyra_db::roles::get_by_name(db, "editor_plus"))?
                .is_none()
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn manage_roles_without_admin_cannot_create_admin_role() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role(
            "role-manager",
            "role-manager",
            vec![Permission::ManageRoles],
        )
        .await?;

        let status = create_role(
            headers,
            Json(RoleRequest {
                name: "ops_admin".to_string(),
                permissions: vec![Permission::Admin],
            }),
        )
        .await
        .expect_err("non-admin role manager should not create admin role")
        .into_response()
        .status();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn manage_roles_without_admin_cannot_grant_unheld_permissions() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role(
            "role-manager",
            "role-manager",
            vec![Permission::ManageRoles],
        )
        .await?;

        let status = create_role(
            headers.clone(),
            Json(RoleRequest {
                name: "escalated".to_string(),
                permissions: vec![Permission::ManageUsers, Permission::ManagePlugins],
            }),
        )
        .await
        .expect_err("role manager should not grant permissions they do not hold")
        .into_response()
        .status();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let (status, Json(created)) = create_role(
            headers.clone(),
            Json(RoleRequest {
                name: "delegated".to_string(),
                permissions: vec![Permission::ManageRoles],
            }),
        )
        .await
        .expect("role manager should grant permissions they hold");
        assert_eq!(status, StatusCode::CREATED);

        let update_status = update_role_definition(
            headers,
            Path(created.id),
            Json(UpdateRoleDefinitionRequest {
                name: None,
                permissions: Some(vec![Permission::ManageRoles, Permission::ManageUsers]),
            }),
        )
        .await
        .expect_err("role manager should not add permissions they do not hold")
        .into_response()
        .status();
        assert_eq!(update_status, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn manage_roles_cannot_remove_a_permission_it_does_not_hold() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role(
            "role-manager",
            "role-manager",
            vec![Permission::ManageRoles],
        )
        .await?;
        let role_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let role = Role {
                    db_id: None,
                    id: nanoid(),
                    name: "plugin_admin".to_string(),
                    permissions: vec![Permission::ManagePlugins],
                };
                lyra_db::roles::create(db, &role)?;
                Ok(role.id)
            })
            .await?;

        let status = update_role_definition(
            headers,
            Path(role_id),
            Json(UpdateRoleDefinitionRequest {
                name: None,
                permissions: Some(vec![]),
            }),
        )
        .await
        .expect_err("role manager should not strip a permission it does not hold")
        .into_response()
        .status();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let role = STATE
            .db
            .read(|db| lyra_db::roles::get_by_name(db, "plugin_admin"))?
            .expect("role exists");
        assert_eq!(role.permissions, vec![Permission::ManagePlugins]);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn builtin_roles_are_immutable() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let headers = create_headers_with_role("admin-user", "admin", vec![]).await?;

        let admin_role_id = STATE
            .db
            .read(|db| lyra_db::roles::get_by_name(db, lyra_db::roles::BUILTIN_ADMIN_ROLE))?
            .expect("builtin admin role")
            .id;

        let update_status = update_role_definition(
            headers.clone(),
            Path(admin_role_id.clone()),
            Json(UpdateRoleDefinitionRequest {
                name: Some("renamed_admin".to_string()),
                permissions: None,
            }),
        )
        .await
        .expect_err("builtin admin role should not be mutable")
        .into_response()
        .status();
        assert_eq!(update_status, StatusCode::FORBIDDEN);

        let delete_status = delete_role_definition(headers, Path(admin_role_id))
            .await
            .expect_err("builtin admin role should not be deletable")
            .into_response()
            .status();
        assert_eq!(delete_status, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }
}
