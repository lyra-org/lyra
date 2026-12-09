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
use axum::{
    Router,
    routing::get,
};
use serde::Deserialize;

use crate::routes::request::bearer_credential;
use crate::{
    routes::responses::{
        ArtistResponse,
        EntryResponse,
        ReleaseResponse,
        TrackChains,
    },
    routes::{
        AppError,
        deserialize_inc,
    },
    services::STATE,
    services::{
        auth::require_authenticated,
        catalog::Viewer,
        entries::{
            EntryDetails,
            EntryIncludes,
            get_details,
            list_details,
        },
    },
};
use lyra_db::Permission;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct EntryQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Comma-separated values: tracks, releases, artists.")
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
}

fn parse_inc(inc: Option<Vec<String>>) -> Result<EntryIncludes, AppError> {
    let values =
        super::parse_inc_values(inc, &[("tracks", &[]), ("releases", &[]), ("artists", &[])])?;
    let mut result = EntryIncludes {
        tracks: false,
        releases: false,
        artists: false,
    };
    for value in values {
        match value.as_str() {
            "tracks" => result.tracks = true,
            "releases" => result.releases = true,
            "artists" => result.artists = true,
            _ => {}
        }
    }
    Ok(result)
}

fn detail_to_entry_response(
    db: &impl DbAccess,
    detail: EntryDetails,
    include_full_path: bool,
) -> anyhow::Result<EntryResponse> {
    let availability = crate::services::catalog::Availability::of(db)?;
    let mut response = EntryResponse::from_entry(detail.entry, include_full_path);
    response.tracks = detail
        .tracks
        .map(|tracks| TrackChains::responses(db, tracks))
        .transpose()?;
    response.releases = detail.releases.map(|v| {
        v.into_iter()
            .map(|release| ReleaseResponse::new(release, &availability))
            .collect()
    });
    response.artists = detail.artists.map(|v| {
        v.into_iter()
            .map(|artist| ArtistResponse::new(artist, &availability))
            .collect()
    });
    Ok(response)
}

async fn get_entries(
    headers: HeaderMap,
    Query(query): Query<EntryQuery>,
) -> Result<Json<Vec<EntryResponse>>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let include_full_path =
        lyra_db::roles::has_permission(&principal.permissions, Permission::ManageLibraries);
    let include = parse_inc(query.inc)?;
    let response = STATE.db.read(|db| -> Result<_, AppError> {
        let viewer = Viewer::user(db, principal)?;
        let details = list_details(db, &viewer, include)?;
        let mut response = Vec::with_capacity(details.len());
        for detail in details {
            response.push(detail_to_entry_response(db, detail, include_full_path)?);
        }
        Ok(response)
    })?;
    Ok(Json(response))
}

async fn get_entry(
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<EntryQuery>,
) -> Result<Json<EntryResponse>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let include_full_path =
        lyra_db::roles::has_permission(&principal.permissions, Permission::ManageLibraries);
    let include = parse_inc(query.inc)?;
    let response = STATE.db.read(|db| -> Result<_, AppError> {
        let viewer = Viewer::user(db, principal)?;
        let detail = get_details(db, &viewer, &id, include)?;
        Ok(detail_to_entry_response(db, detail, include_full_path)?)
    })?;
    Ok(Json(response))
}

#[cfg(feature = "docgen")]
fn list_entries_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List entries").description(
        "Returns entries. `full_path` is included only for authenticated users with ManageLibraries permission. Use `inc` to include tracks, releases, and/or artists.",
    )
}

#[cfg(feature = "docgen")]
fn get_entry_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get entry by ID").description(
        "Returns a single entry. `full_path` is included only for authenticated users with ManageLibraries permission. 404 if not found. Use `inc` to include tracks, releases, and/or artists.",
    )
}

pub fn entry_routes() -> Router {
    Router::new()
        .route("/", get(get_entries))
        .route("/{id}", get(get_entry))
}

#[cfg(feature = "docgen")]
pub(crate) fn entry_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::get_with;

    aide::axum::ApiRouter::new()
        .api_route("/", get_with(get_entries, list_entries_docs))
        .api_route("/{id}", get_with(get_entry, get_entry_docs))
}
