// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use agdb::DbId;
#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::{
    Json,
    extract::{
        Path,
        Query,
    },
    http::{
        HeaderMap,
        StatusCode,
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
use std::collections::HashMap;

use crate::routes::request::bearer_credential;
use crate::routes::targets::{
    resolve_target,
    validate_target_id,
};
use crate::{
    routes::AppError,
    services::STATE,
    services::{
        auth::require_authenticated,
        favorites as favorite_service,
    },
};

const CHECK_TARGET_CAP: usize = 500;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct FavoriteStateResponseQuery {}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct FavoriteStateResponse {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Whether this target is favorited by the authenticated user.")
    )]
    favorited: bool,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct CheckRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Target IDs to check. At most 500 submitted entries, counted before duplicate IDs are collapsed."
        )
    )]
    target_ids: Vec<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct CheckResponse {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Dense `{ [id]: bool }`. Missing and non-visible IDs map to `false`; \
                       empty input returns an empty map and duplicate IDs collapse to one key."
        )
    )]
    favorited: HashMap<String, bool>,
}

async fn put_favorite(
    headers: HeaderMap,
    Path(target_id): Path<String>,
) -> Result<StatusCode, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    validate_target_id(&target_id)?;

    let outcome = STATE
        .db
        .write_outside_catalog(|db| -> Result<_, AppError> {
            let Some(target_db_id) = lyra_db::lookup::find_node_id_by_id(db, &target_id)? else {
                principal.require(db)?;
                return Ok(None);
            };
            Ok(Some(favorite_service::add_for_principal(
                db,
                &principal,
                target_db_id,
            )?))
        })
        .await?;
    let Some(outcome) = outcome else {
        return Err(target_not_found(&target_id));
    };
    mutation_response(outcome.announce(), &target_id)
}

async fn delete_favorite(
    headers: HeaderMap,
    Path(target_id): Path<String>,
) -> Result<StatusCode, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    validate_target_id(&target_id)?;

    let outcome = STATE
        .db
        .write_outside_catalog(|db| -> Result<_, AppError> {
            principal.require(db)?;
            let target_db_id = resolve_target(db, &target_id, || target_not_found(&target_id))?;
            Ok(favorite_service::remove_for_principal(
                db,
                &principal,
                target_db_id,
            )?)
        })
        .await?;
    mutation_response(outcome.announce(), &target_id)
}

fn mutation_response(
    outcome: favorite_service::MutationOutcome,
    target_id: &str,
) -> Result<StatusCode, AppError> {
    match outcome {
        favorite_service::MutationOutcome::Applied => Ok(StatusCode::NO_CONTENT),
        favorite_service::MutationOutcome::NotTargetable => Err(target_not_found(target_id)),
    }
}

fn target_not_found(target_id: &str) -> AppError {
    AppError::not_found(format!("favorite target not found: {target_id}"))
}

async fn get_favorite_state(
    headers: HeaderMap,
    Path(target_id): Path<String>,
    Query(_): Query<FavoriteStateResponseQuery>,
) -> Result<Json<FavoriteStateResponse>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    validate_target_id(&target_id)?;

    let favorited = STATE.db.read(|db| -> Result<_, AppError> {
        Ok(match lyra_db::lookup::find_node_id_by_id(db, &target_id)? {
            Some(target_db_id) => {
                favorite_service::has_for_principal(db, &principal, target_db_id)?
            }
            None => {
                principal.require(db)?;
                false
            }
        })
    })?;
    Ok(Json(FavoriteStateResponse { favorited }))
}

async fn check_favorites(
    headers: HeaderMap,
    Json(request): Json<CheckRequest>,
) -> Result<Json<CheckResponse>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;

    if request.target_ids.len() > CHECK_TARGET_CAP {
        return Err(AppError::bad_request(format!(
            "favorite check cap exceeded: {} > {}",
            request.target_ids.len(),
            CHECK_TARGET_CAP,
        )));
    }

    let mut favorited: HashMap<String, bool> = request
        .target_ids
        .iter()
        .map(|target_id| (target_id.clone(), false))
        .collect();
    let target_ids: Vec<&str> = favorited.keys().map(String::as_str).collect();
    let (resolved, favorited_db_ids) = STATE.db.read(|db| -> Result<_, AppError> {
        let resolved = lyra_db::lookup::find_node_ids_by_ids(db, &target_ids)?;
        let target_db_ids: Vec<DbId> = resolved.values().copied().collect();
        let favorited_db_ids =
            favorite_service::favorited_at_for_principal(db, &principal, &target_db_ids)?;
        Ok((resolved, favorited_db_ids))
    })?;
    for (target_id, target_db_id) in resolved {
        if favorited_db_ids.contains_key(&target_db_id) {
            favorited.insert(target_id, true);
        }
    }
    Ok(Json(CheckResponse { favorited }))
}

#[cfg(feature = "docgen")]
fn put_favorite_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Mark a target as favorited")
        .description(
            "Marks a target as favorited. Idempotent: repeated PUT requests refresh \
         `last_refreshed_at` but leave `first_favorited_at` unchanged, so paginated \
         lists are not reordered. To bump a favorite's position, DELETE then PUT. Returns \
         204 on success, 400 for malformed IDs, and 404 when the target is not a track, \
         release, artist, or visible playlist.",
        )
        .response::<204, ()>()
}

#[cfg(feature = "docgen")]
fn delete_favorite_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Unmark a target as favorited")
        .description(
            "Unmarks a target as favorited. Idempotent: returns 204 whether an edge existed \
         or not. Returns 400 for malformed IDs, and 404 when the target is missing, not a \
         supported kind, or one the authenticated user cannot see, such as a private \
         playlist; the favorite of a target they can no longer see is still removed.",
        )
        .response::<204, ()>()
}

#[cfg(feature = "docgen")]
fn get_favorite_state_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Check target favorite state").description(
        "Returns `{ favorited: bool }`. Returns `false` for missing, unsupported, or \
             non-visible targets.",
    )
}

#[cfg(feature = "docgen")]
fn check_favorites_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Check target favorite states").description(
        "Checks up to 500 submitted target IDs, counted before duplicate IDs are collapsed, and \
         returns a dense `{ favorited: { [submitted_id]: bool } }` map. Empty input returns an \
         empty map and duplicate IDs collapse to one key. Malformed, missing, unsupported, and \
         non-visible IDs all map to `false`. Requests containing more than 500 submitted IDs \
         return 400.",
    )
}

pub(super) fn me_favorite_routes() -> Router {
    Router::new()
        .route("/check", post(check_favorites))
        .route("/{target_id}", put(put_favorite))
        .route("/{target_id}", delete(delete_favorite))
        .route("/{target_id}", get(get_favorite_state))
}

#[cfg(feature = "docgen")]
pub(super) fn me_favorite_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::{
        get_with,
        post_with,
        put_with,
    };

    aide::axum::ApiRouter::new()
        .api_route("/check", post_with(check_favorites, check_favorites_docs))
        .api_route("/{target_id}", put_with(put_favorite, put_favorite_docs))
        .api_route(
            "/{target_id}",
            aide::axum::routing::delete_with(delete_favorite, delete_favorite_docs),
        )
        .api_route(
            "/{target_id}",
            get_with(get_favorite_state, get_favorite_state_docs),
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
        body::{
            Body,
            to_bytes,
        },
        http::{
            Request,
            header::{
                AUTHORIZATION,
                CONTENT_TYPE,
            },
        },
        response::IntoResponse,
    };
    use lyra_db::fixtures::{
        insert_track,
        place_track,
    };
    use lyra_db::test_db::insert_library;
    use tower::ServiceExt;

    async fn send(
        routes: &Router,
        method: &str,
        uri: &str,
        authorization: &str,
        body: Option<serde_json::Value>,
    ) -> anyhow::Result<(StatusCode, String)> {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header(AUTHORIZATION, authorization);
        let request = match body {
            Some(body) => request
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&body)?))?,
            None => request.body(Body::empty())?,
        };
        let response = routes.clone().oneshot(request).await?;
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await?;
        Ok((status, String::from_utf8(body.to_vec())?))
    }

    #[tokio::test]
    async fn favorite_routes_resolve_public_ids() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_library_test_state(std::path::PathBuf::from(".")).await?;

        let (user_db_id, track_id, user_id) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user_db_id = lyra_db::users::create(
                    db,
                    &lyra_db::fixtures::test_user("favorites-route-admin")?,
                )?;
                lyra_db::roles::ensure_user_has_role(
                    db,
                    user_db_id,
                    lyra_db::roles::BUILTIN_ADMIN_ROLE,
                )?;
                let library = insert_library(db, "Favorites", "/tmp/lyra-favorites-route")?;
                let track = insert_track(db, "Favorite Track")?;
                place_track(db, library, track)?;
                Ok((
                    user_db_id,
                    lyra_db::lookup::find_id_by_db_id(db, track)?.unwrap(),
                    lyra_db::lookup::find_id_by_db_id(db, user_db_id)?.unwrap(),
                ))
            })
            .await?;
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let auth = format!("Bearer {}", session.token);
        let routes = me_favorite_routes();
        let missing_id = "missing-favorite-target";

        for method in ["PUT", "DELETE"] {
            assert_eq!(
                send(&routes, method, "/bad!id", &auth, None).await?,
                (
                    StatusCode::BAD_REQUEST,
                    "Error: malformed target id: bad!id".to_string()
                ),
            );
            for target in [missing_id, user_id.as_str()] {
                assert_eq!(
                    send(&routes, method, &format!("/{target}"), &auth, None).await?,
                    (
                        StatusCode::NOT_FOUND,
                        format!("Error: favorite target not found: {target}")
                    ),
                );
            }
        }
        for target in [missing_id, user_id.as_str(), track_id.as_str()] {
            assert_eq!(
                send(&routes, "GET", &format!("/{target}"), &auth, None).await?,
                (StatusCode::OK, r#"{"favorited":false}"#.to_string()),
            );
        }

        assert_eq!(
            send(&routes, "PUT", &format!("/{track_id}"), &auth, None)
                .await?
                .0,
            StatusCode::NO_CONTENT,
        );
        assert_eq!(
            send(&routes, "GET", &format!("/{track_id}"), &auth, None).await?,
            (StatusCode::OK, r#"{"favorited":true}"#.to_string()),
        );
        let (status, body) = send(
            &routes,
            "POST",
            "/check",
            &auth,
            Some(serde_json::json!({
                "target_ids": [track_id, track_id, missing_id, "bad/id", user_id],
            })),
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body)?,
            serde_json::json!({
                "favorited": {
                    track_id.clone(): true,
                    missing_id: false,
                    "bad/id": false,
                    user_id: false,
                },
            }),
        );

        assert_eq!(
            send(&routes, "DELETE", &format!("/{track_id}"), &auth, None)
                .await?
                .0,
            StatusCode::NO_CONTENT,
        );
        assert_eq!(
            send(&routes, "GET", &format!("/{track_id}"), &auth, None).await?,
            (StatusCode::OK, r#"{"favorited":false}"#.to_string()),
        );
        Ok(())
    }

    #[tokio::test]
    async fn favorite_routes_hide_targets_outside_the_callers_libraries() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_library_test_state(std::path::PathBuf::from(".")).await?;

        let (viewer, visible_id, hidden_id) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let viewer = lyra_db::users::create(
                    db,
                    &lyra_db::fixtures::test_user("favorites-route-viewer")?,
                )?;
                let visible_library =
                    insert_library(db, "Visible", "/tmp/lyra-favorites-route-visible")?;
                let hidden_library =
                    insert_library(db, "Hidden", "/tmp/lyra-favorites-route-hidden")?;
                lyra_db::libraries::grant_access(
                    db,
                    viewer,
                    visible_library,
                    lyra_db::libraries::AccessKind::ReadWrite,
                )?;
                let visible = insert_track(db, "Visible Track")?;
                let hidden = insert_track(db, "Hidden Track")?;
                place_track(db, visible_library, visible)?;
                place_track(db, hidden_library, hidden)?;
                lyra_db::favorites::add(
                    db,
                    viewer,
                    hidden,
                    lyra_db::favorites::FavoriteKind::Track,
                    1,
                )?;
                Ok((
                    viewer,
                    lyra_db::lookup::find_id_by_db_id(db, visible)?.unwrap(),
                    lyra_db::lookup::find_id_by_db_id(db, hidden)?.unwrap(),
                ))
            })
            .await?;
        let session = crate::services::testing::create_session(viewer, Default::default()).await?;
        let auth = format!("Bearer {}", session.token);
        let routes = me_favorite_routes();

        assert_eq!(
            send(&routes, "PUT", &format!("/{hidden_id}"), &auth, None).await?,
            (
                StatusCode::NOT_FOUND,
                format!("Error: favorite target not found: {hidden_id}")
            ),
        );
        assert_eq!(
            send(&routes, "GET", &format!("/{hidden_id}"), &auth, None).await?,
            (StatusCode::OK, r#"{"favorited":false}"#.to_string()),
        );
        assert_eq!(
            send(&routes, "PUT", &format!("/{visible_id}"), &auth, None)
                .await?
                .0,
            StatusCode::NO_CONTENT,
        );
        let (status, body) = send(
            &routes,
            "POST",
            "/check",
            &auth,
            Some(serde_json::json!({ "target_ids": [visible_id, hidden_id] })),
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body)?,
            serde_json::json!({ "favorited": { visible_id: true, hidden_id.clone(): false } }),
        );
        assert_eq!(
            send(&routes, "DELETE", &format!("/{hidden_id}"), &auth, None)
                .await?
                .0,
            StatusCode::NOT_FOUND,
            "a hidden target answers like a missing one",
        );
        let hidden_favorited = STATE.db.read(|db| -> anyhow::Result<_> {
            let hidden = lyra_db::lookup::find_node_id_by_id(db, &hidden_id)?.unwrap();
            lyra_db::favorites::has(db, viewer, hidden)
        })?;
        assert!(!hidden_favorited);
        Ok(())
    }

    #[tokio::test]
    async fn check_favorites_enforces_http_cap_before_deduplication() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_library_test_state(std::path::PathBuf::from(".")).await?;

        let user_db_id = STATE
            .db
            .write(|db| {
                lyra_db::users::create(db, &lyra_db::fixtures::test_user("favorites-check-user")?)
            })
            .await?;
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {}", session.token).parse().unwrap(),
        );
        let missing_id = "missing-favorite-target".to_string();

        let Json(exact_cap) = check_favorites(
            headers.clone(),
            Json(CheckRequest {
                target_ids: vec![missing_id.clone(); CHECK_TARGET_CAP],
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(exact_cap.favorited.len(), 1);
        assert_eq!(exact_cap.favorited.get(&missing_id), Some(&false));

        let over_cap = match check_favorites(
            headers,
            Json(CheckRequest {
                target_ids: vec![missing_id; CHECK_TARGET_CAP + 1],
            }),
        )
        .await
        {
            Ok(_) => return Err(anyhow::anyhow!("favorite check accepted 501 IDs")),
            Err(err) => err.into_response(),
        };
        assert_eq!(over_cap.status(), StatusCode::BAD_REQUEST);
        Ok(())
    }
}
