// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::{
    Json,
    extract::{
        Path,
        Query,
    },
    http::HeaderMap,
};
use serde::Deserialize;

use crate::routes::request::bearer_credential;
use crate::{
    routes::{
        AppError,
        deserialize_inc,
        responses::ReleaseResponse,
    },
    services::STATE,
    services::{
        auth::require_authenticated,
        catalog,
        releases,
    },
};
use lyra_db::Permission;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
pub(super) struct SimilarReleasesQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Maximum number of releases to return (default 20, maximum 100).")
    )]
    #[serde(
        default,
        deserialize_with = "crate::routes::deserialize_optional_usize"
    )]
    pub(super) limit: Option<usize>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: artists, tracks, track_artists (requires tracks), track_sources (requires tracks), entries, covers, artist_covers (requires artists or track_artists), genres."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    pub(super) inc: Option<Vec<String>>,
}

pub(super) async fn get_similar_releases(
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<SimilarReleasesQuery>,
) -> Result<Json<Vec<ReleaseResponse>>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let limit = query
        .limit
        .unwrap_or(releases::DEFAULT_SIMILAR_RELEASE_LIMIT);
    if limit == 0 {
        return Err(AppError::bad_request("limit must be > 0".to_string()));
    }
    if limit > releases::MAX_SIMILAR_RELEASE_LIMIT {
        return Err(AppError::bad_request(format!(
            "limit must be <= {}, got {limit}",
            releases::MAX_SIMILAR_RELEASE_LIMIT
        )));
    }
    let inc = super::parse_inc(query.inc)?;
    let include_entry_paths =
        lyra_db::roles::has_permission(&principal.permissions, Permission::ManageLibraries);

    let seed_db_id = STATE.db.read(|db| -> Result<_, AppError> {
        principal.require(db)?;
        let seed_db_id = lyra_db::lookup::find_node_id_by_id(db, &id)?
            .ok_or_else(|| AppError::not_found(format!("Release not found: {id}")))?;
        crate::services::auth::access::require_entity_accessible(
            db,
            &principal,
            seed_db_id,
            || AppError::not_found(format!("Release not found: {id}")),
        )?;
        if lyra_db::releases::get_by_id(db, seed_db_id)?.is_none() {
            return Err(AppError::not_found(format!("Release not found: {id}")));
        }
        Ok(seed_db_id)
    })?;
    let options = releases::SimilarReleaseOptions::for_principal(&principal, limit);
    let found = releases::similar(seed_db_id, &options)
        .await?
        .ok_or_else(|| AppError::not_found(format!("Release not found: {id}")))?;

    let responses = STATE.db.read(|db| -> Result<_, AppError> {
        let viewer = catalog::Viewer::user(db, principal.clone())?;
        if lyra_db::lookup::find_node_id_by_id(db, &id)? != Some(seed_db_id)
            || lyra_db::releases::get_by_id(db, seed_db_id)?.is_none()
            || !crate::services::auth::access::entity_accessible(db, &principal, seed_db_id)?
        {
            return Err(AppError::not_found(format!("Release not found: {id}")));
        }
        let accessible = still_visible(db, &viewer, found)?;
        let details = releases::list_details_for_releases(db, &viewer, inc.service(), accessible)?;
        super::release_responses(
            db,
            &principal,
            &viewer,
            &catalog::releases::ReleaseFilter::default(),
            details,
            inc,
            include_entry_paths,
        )
    })?;
    Ok(Json(responses))
}

/// The current state of the releases of `found` that still exist under their public id and that
/// the viewer sees, read in the same read that hydrates them.
fn still_visible(
    db: &impl DbAccess,
    viewer: &catalog::Viewer,
    found: Vec<lyra_db::Release>,
) -> anyhow::Result<Vec<lyra_db::Release>> {
    let ids = found
        .iter()
        .filter_map(|release| release.db_id.clone().map(agdb::DbId::from))
        .collect::<Vec<_>>();
    let visible = catalog::lookups::visible::<catalog::releases::Releases>(db, viewer, &ids)?;
    let mut kept = Vec::with_capacity(found.len());
    for release in found {
        let Some(release_db_id) = release.db_id.clone().map(agdb::DbId::from) else {
            continue;
        };
        if visible.contains(&release_db_id)
            && lyra_db::lookup::find_node_id_by_id(db, &release.id)? == Some(release_db_id)
            && let Some(current) = lyra_db::releases::get_by_id(db, release_db_id)?
        {
            kept.push(current);
        }
    }
    Ok(kept)
}

#[cfg(feature = "docgen")]
pub(super) fn get_similar_releases_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get similar releases").description(
        "Returns an ordered JSON array of ordinary releases selected by enabled metadata providers. Providers are consulted in configured priority order; their external release references are resolved against the local library, access-filtered, deduplicated, and capped by `limit`. Returns 404 when the seed release is missing or inaccessible, and `[]` when no local matches are available. `limit` defaults to 20 and is capped at 100. Supported `inc` values: `artists`, `tracks`, `track_artists`, `track_sources`, `entries`, `covers`, `artist_covers`, and `genres`; `track_artists` or `track_sources` without `tracks`, or `artist_covers` without `artists` or `track_artists`, fails with 400.",
    )
}
