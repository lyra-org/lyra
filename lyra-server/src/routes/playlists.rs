// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use agdb::{
    DbId,
    QueryId,
};
#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::{
    Json,
    extract::Path,
    extract::Query,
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
        patch,
        post,
    },
};
use serde::{
    Deserialize,
    Serialize,
};
use std::{
    collections::HashMap,
    time::{
        SystemTime,
        UNIX_EPOCH,
    },
};

use crate::routes::request::bearer_credential;
use crate::services::catalog::SortSpec;
use crate::services::playlists::SortKey as PlaylistSortKey;
use crate::{
    routes::responses::{
        ArtistResponse,
        CoverResponse,
        PageResponse,
        ReleaseResponse,
        TrackChains,
        TrackResponse,
    },
    routes::{
        AppError,
        covers as route_covers,
        deserialize_inc,
        double_option,
    },
    services::STATE,
    services::{
        auth::{
            Principal,
            require_principal,
        },
        covers::shown::CoverTarget,
        entities::resolve_track_artists,
        playlists,
    },
};
use lyra_db::Playlist;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct CreatePlaylistRequest {
    name: String,
    description: Option<String>,
    is_public: Option<bool>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct UpdatePlaylistRequest {
    name: Option<String>,
    #[serde(default, deserialize_with = "double_option")]
    description: Option<Option<String>>,
    is_public: Option<bool>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct AddPlaylistTracksRequest {
    track_ids: Vec<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "0-based index to insert the tracks at, in order. Positions past the end append; omit to append."
        )
    )]
    #[serde(default)]
    position: Option<u64>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct RemovePlaylistTracksRequest {
    entry_ids: Vec<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct MovePlaylistTrackRequest {
    position: u64,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct CheckPlaylistsRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Track IDs to check. At most 500 submitted entries, counted before duplicate IDs are collapsed."
        )
    )]
    track_ids: Vec<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct CheckPlaylistsResponse {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Dense `{ [submitted_id]: [playlist_id] }` map of the authenticated user's own playlists holding each track, sorted. Duplicate IDs collapse to one key."
        )
    )]
    held: HashMap<String, Vec<String>>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct PlaylistResponse {
    id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    is_public: bool,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Number of entries in the playlist.")
    )]
    track_count: u64,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Summed duration of the playlist's entries in milliseconds. Entries with no known duration, and entries whose track is not accessible to the caller, contribute nothing."
        )
    )]
    total_duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    tracks: Option<Vec<PlaylistTrackResponse>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Present when requested via `inc=covers`; `null` when no current display cover is visible to the caller."
        )
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    cover: Option<Option<CoverResponse>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    owner_id: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Raised by every change to the playlist: its fields, its entries, its manual cover, or the merge or removal of a track it holds. A conditional delete names it as `expected_revision`."
        )
    )]
    revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Playlist creation time as an RFC3339 timestamp.")
    )]
    created_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Playlist update time as an RFC3339 timestamp.")
    )]
    updated_at: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct PlaylistTrackResponse {
    entry_id: String,
    track: TrackResponse,
    #[serde(skip_serializing_if = "Option::is_none")]
    artists: Option<Vec<ArtistResponse>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    release: Option<ReleaseResponse>,
    position: u64,
}

/// The entries an entry write returns, with the playlist's revision after it.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct PlaylistEntriesResponse {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "The playlist's revision after the write.")
    )]
    revision: u64,
    items: Vec<PlaylistTrackResponse>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct DeletePlaylistQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional revision the playlist must be at; deleting one at another revision is a `playlist_revision_conflict` 409. A blank or non-integer value is a 400 rather than no condition."
        )
    )]
    #[serde(default)]
    expected_revision: Option<u64>,
}

/// The 409 of a delete, told apart by `code`.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
enum DeleteConflict {
    PlaylistRevisionConflict(PlaylistRevisionConflict),
}

/// The playlist is at `current_revision`, not the `expected_revision` the request named.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct PlaylistRevisionConflict {
    expected_revision: u64,
    current_revision: u64,
}

fn json_conflict(conflict: impl Serialize) -> AppError {
    match serde_json::to_value(conflict) {
        Ok(body) => AppError::json_conflict(body),
        Err(err) => anyhow::Error::from(err).into(),
    }
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct PlaylistQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: tracks, artists (requires tracks), releases (requires tracks), covers."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct PlaylistListQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: tracks, artists (requires tracks), releases (requires tracks), covers."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional text query matched against playlist names; each of its words must start a word, ignoring case, accents, apostrophes and punctuation; no character is an operator, and a word in a script written without spaces, such as Japanese, matches anywhere in a word."
        )
    )]
    query: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: name, created_at, updated_at, track_count, total_duration, favorited_at, relevance, id."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    sort_by: Option<Vec<String>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Sort direction: ascending or descending.")
    )]
    sort_order: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional user ID. Keeps only that user's playlists: all of them for the authenticated user, the public ones for anyone else."
        )
    )]
    owner_id: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional: `true` keeps only playlists the authenticated user has favorited, `false` only those they have not."
        )
    )]
    #[serde(default, deserialize_with = "super::deserialize_optional_scalar")]
    favorite: Option<bool>,
    #[serde(flatten)]
    page: super::PageQuery,
}

#[derive(Clone, Copy)]
struct PlaylistInc {
    tracks: bool,
    artists: bool,
    releases: bool,
    covers: bool,
}

impl PlaylistInc {
    /// What the entry-mutating handlers echo back: bare tracks, no relations.
    const TRACKS_ONLY: Self = Self {
        tracks: true,
        artists: false,
        releases: false,
        covers: false,
    };
}

fn parse_inc(inc: Option<Vec<String>>) -> Result<PlaylistInc, AppError> {
    let values = super::parse_inc_values(
        inc,
        &[
            ("tracks", &[]),
            ("artists", &["tracks"]),
            ("releases", &["tracks"]),
            ("covers", &[]),
        ],
    )?;
    let mut result = PlaylistInc {
        tracks: false,
        artists: false,
        releases: false,
        covers: false,
    };
    for value in values {
        match value.as_str() {
            "tracks" => result.tracks = true,
            "artists" => result.artists = true,
            "releases" => result.releases = true,
            "covers" => result.covers = true,
            _ => {}
        }
    }

    Ok(result)
}

fn parse_playlist_sort_specs(
    sort_by: Option<Vec<String>>,
    sort_order: Option<String>,
) -> Result<SortSpec<PlaylistSortKey>, AppError> {
    super::parse_route_sort_specs(
        sort_by,
        sort_order,
        PlaylistSortKey::parse,
        "name, created_at, updated_at, track_count, total_duration, favorited_at, relevance, id",
    )
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// The user an `owner_id` filter names.
fn resolve_owner_filter(db: &agdb::DbAny, owner_id: &str) -> Result<DbId, AppError> {
    crate::services::auth::accounts::get_by_public_id(db, owner_id)?
        .and_then(|user| user.db_id)
        .ok_or_else(|| AppError::not_found(format!("User not found: {owner_id}")))
}

/// The response to a playlist write that applied nothing.
fn playlist_error(error: playlists::PlaylistError) -> AppError {
    match error {
        playlists::PlaylistError::RevisionConflict {
            expected_revision,
            current_revision,
        } => json_conflict(DeleteConflict::PlaylistRevisionConflict(
            PlaylistRevisionConflict {
                expected_revision,
                current_revision,
            },
        )),
        playlists::PlaylistError::Internal(err) => err.into(),
    }
}

/// A 400 for an [`playlists::InvalidPlaylistRequest`], and `err` as it maps otherwise.
fn invalid_request(err: anyhow::Error) -> AppError {
    if err.is::<playlists::InvalidPlaylistRequest>() {
        AppError::bad_request(err.to_string())
    } else {
        AppError::from(err)
    }
}

fn resolve_owner_id(db: &agdb::DbAny, owner_db_id: Option<DbId>) -> anyhow::Result<Option<String>> {
    match owner_db_id {
        Some(db_id) => lyra_db::lookup::find_id_by_db_id(db, db_id),
        None => Ok(None),
    }
}

fn playlist_to_response(
    playlist: Playlist,
    tracks: Option<Vec<PlaylistTrackResponse>>,
    cover: Option<Option<CoverResponse>>,
    owner_id: Option<String>,
    summary: playlists::PlaylistSummary,
) -> PlaylistResponse {
    PlaylistResponse {
        id: playlist.id,
        name: playlist.name,
        description: playlist.description,
        is_public: playlist.is_public.unwrap_or(false),
        track_count: summary.track_count,
        total_duration_ms: summary.total_duration_ms,
        tracks,
        cover,
        owner_id,
        revision: playlist.revision,
        created_at: playlist
            .created_at_ms
            .map(crate::services::timestamps::unix_ms_to_rfc3339_u64),
        updated_at: playlist
            .updated_at_ms
            .map(crate::services::timestamps::unix_ms_to_rfc3339_u64),
    }
}

/// Summary for a single playlist, for the handlers that return one.
fn playlist_summary(
    db: &agdb::DbAny,
    principal: &Principal,
    playlist_db_id: DbId,
) -> anyhow::Result<playlists::PlaylistSummary> {
    Ok(playlists::summaries(db, principal, &[playlist_db_id])?
        .get(&playlist_db_id)
        .copied()
        .unwrap_or_default())
}

/// Resolves `id` to a playlist the principal can see, failing with a 404 otherwise, so a write
/// refused for another user's playlist doesn't tell a private one exists.
fn require_visible_playlist(
    db: &impl lyra_db::DbAccess,
    principal: &Principal,
    id: &str,
) -> Result<DbId, AppError> {
    if let Some(playlist_db_id) = lyra_db::lookup::find_node_id_by_id(db, id)?
        && lyra_db::graph::is_kind(db, playlist_db_id, "Playlist")?
        && crate::services::auth::access::playlist_accessible(db, principal, playlist_db_id)?
    {
        return Ok(playlist_db_id);
    }
    Err(AppError::not_found(format!("not found: {id}")))
}

/// Resolves `id` to a playlist the principal owns, under the guard that acts on it: 404 when
/// they can't see it, 403 when it is another user's they can.
fn require_owned_playlist(
    db: &impl lyra_db::DbAccess,
    principal: &Principal,
    id: &str,
) -> Result<DbId, AppError> {
    let playlist_db_id = require_visible_playlist(db, principal, id)?;
    if !crate::services::auth::access::playlist_owned(db, principal, playlist_db_id)? {
        return Err(AppError::forbidden("you do not own this playlist"));
    }
    Ok(playlist_db_id)
}

/// Resolves `id` to a playlist the principal may delete, under the guard that deletes it: 404
/// when they can't see it, 403 when it is another user's they can.
fn require_deletable_playlist(
    db: &impl lyra_db::DbAccess,
    principal: &Principal,
    id: &str,
) -> Result<DbId, AppError> {
    let playlist_db_id = require_visible_playlist(db, principal, id)?;
    if !crate::services::auth::access::playlist_deletable(db, principal, playlist_db_id)? {
        return Err(AppError::forbidden("you may not delete this playlist"));
    }
    Ok(playlist_db_id)
}

fn build_track_response_unchecked(
    db: &agdb::DbAny,
    track: TrackResponse,
    track_db_id: DbId,
    entry_id: String,
    position: u64,
    inc: PlaylistInc,
) -> anyhow::Result<PlaylistTrackResponse> {
    let availability = crate::services::catalog::Availability::of(db)?;
    let artists: Option<Vec<ArtistResponse>> = if inc.artists {
        Some(
            resolve_track_artists(db, track_db_id)?
                .into_iter()
                .map(|artist| ArtistResponse::new(artist, &availability))
                .collect(),
        )
    } else {
        None
    };
    let release: Option<ReleaseResponse> = if inc.releases {
        lyra_db::releases::get_by_track(db, track_db_id)?
            .into_iter()
            .next()
            .map(|release| ReleaseResponse::new(release, &availability))
    } else {
        None
    };
    Ok(PlaylistTrackResponse {
        entry_id,
        track,
        artists,
        release,
        position,
    })
}

fn build_track_response(
    db: &agdb::DbAny,
    principal: &Principal,
    track: TrackResponse,
    track_db_id: DbId,
    entry_id: String,
    position: u64,
    inc: PlaylistInc,
) -> anyhow::Result<PlaylistTrackResponse> {
    if !crate::services::auth::access::entity_accessible(db, principal, track_db_id)? {
        return Ok(PlaylistTrackResponse {
            entry_id,
            track: TrackResponse::unavailable(track.id),
            artists: inc
                .artists
                .then(|| vec![ArtistResponse::unavailable(String::new())]),
            release: inc
                .releases
                .then(|| ReleaseResponse::unavailable(String::new())),
            position,
        });
    }
    build_track_response_unchecked(db, track, track_db_id, entry_id, position, inc)
}

fn build_tracks(
    db: &agdb::DbAny,
    principal: &Principal,
    playlist_db_id: DbId,
    inc: PlaylistInc,
) -> anyhow::Result<Vec<PlaylistTrackResponse>> {
    let mut playlist_tracks = Vec::new();
    let mut tracks = Vec::new();
    for playlist_track in playlists::get_tracks(db, QueryId::Id(playlist_db_id))? {
        if let Some(track) = lyra_db::tracks::get_by_id(db, playlist_track.track_db_id)? {
            playlist_tracks.push(playlist_track);
            tracks.push(track);
        }
    }
    let responses = TrackChains::responses(db, tracks)?;
    let mut items = Vec::with_capacity(responses.len());
    for (playlist_track, track) in playlist_tracks.into_iter().zip(responses) {
        items.push(build_track_response(
            db,
            principal,
            track,
            playlist_track.track_db_id,
            playlist_track.entry_id,
            playlist_track.position,
            inc,
        )?);
    }
    Ok(items)
}

async fn create_playlist(
    headers: HeaderMap,
    Json(request): Json<CreatePlaylistRequest>,
) -> Result<(StatusCode, Json<PlaylistResponse>), AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;

    let name = request.name.trim().to_string();
    if name.is_empty() {
        return Err(AppError::bad_request("playlist name cannot be empty"));
    }

    let now = now_ms();
    let mut db = STATE.db.write().await;
    let user_db_id = principal.require(&db)?;
    let (_, created) = playlists::create(
        &mut db,
        &playlists::CreatePlaylistRequest {
            user_db_id,
            name,
            description: request.description,
            is_public: request.is_public,
            created_at_ms: Some(now),
            updated_at_ms: Some(now),
            track_db_ids: Vec::new(),
        },
    )
    .map_err(|err| AppError::bad_request(err.to_string()))?;

    Ok((
        StatusCode::CREATED,
        Json(playlist_to_response(
            created,
            None,
            None,
            Some(principal.user_public_id),
            playlists::PlaylistSummary::default(),
        )),
    ))
}

async fn check_playlists(
    headers: HeaderMap,
    Json(request): Json<CheckPlaylistsRequest>,
) -> Result<Json<CheckPlaylistsResponse>, AppError> {
    let held = super::targets::dense_lookup(
        &headers,
        request.track_ids,
        "playlist check",
        playlists::holding_playlists,
    )
    .await?
    .into_iter()
    .map(|(track_id, held)| (track_id, held.unwrap_or_default()))
    .collect();
    Ok(Json(CheckPlaylistsResponse { held }))
}

async fn get_playlists(
    headers: HeaderMap,
    Query(query): Query<PlaylistListQuery>,
) -> Result<Json<PageResponse<PlaylistResponse>>, AppError> {
    let PlaylistListQuery {
        inc,
        query,
        sort_by,
        sort_order,
        owner_id,
        favorite,
        page,
    } = query;
    let principal = require_principal(bearer_credential(&headers)).await?;
    let inc = parse_inc(inc)?;
    let search_term = super::parse_text_query(query);
    let page_request = page.resolve();
    let sort = parse_playlist_sort_specs(sort_by, sort_order)?;

    let db = &*STATE.db.read().await;
    let owner = owner_id
        .as_deref()
        .map(|owner_id| resolve_owner_filter(db, owner_id))
        .transpose()?;
    let (playlists, mut summaries) = playlists::list_visible(
        db,
        &principal,
        playlists::PlaylistFilter {
            owner,
            favorite,
            ..playlists::PlaylistFilter::default()
        },
        &sort,
        search_term.as_deref(),
    )
    .map_err(invalid_request)?;
    let page = page_request.slice(playlists);

    let playlist_db_ids = page
        .items
        .iter()
        .filter_map(|playlist| playlist.db_id.clone().map(DbId::from))
        .collect::<Vec<_>>();
    // The sort pass already summarised these unless it sorted on a field that
    // did not need them.
    if !playlist_db_ids.iter().all(|id| summaries.contains_key(id)) {
        summaries = playlists::summaries(db, &principal, &playlist_db_ids)?;
    }
    let mut owners = playlists::owner_ids(db, &playlist_db_ids)?;
    let covers = if inc.covers {
        let targets = page
            .items
            .iter()
            .map(CoverTarget::Playlist)
            .collect::<Vec<_>>();
        route_covers::resolve_principal_covers(db, &principal, &targets)?
    } else {
        HashMap::new()
    };

    let page = page.try_map_items(|playlists| {
        let mut items = Vec::with_capacity(playlists.len());
        for playlist in playlists {
            let playlist_db_id: DbId = playlist
                .db_id
                .clone()
                .ok_or_else(|| anyhow::anyhow!("playlist missing db_id"))?
                .into();
            let tracks = if inc.tracks {
                Some(build_tracks(db, &principal, playlist_db_id, inc)?)
            } else {
                None
            };
            let cover = route_covers::cover_field(&covers, inc.covers, Some(playlist_db_id));
            items.push(playlist_to_response(
                playlist,
                tracks,
                cover,
                owners.remove(&playlist_db_id),
                summaries.get(&playlist_db_id).copied().unwrap_or_default(),
            ));
        }
        Ok::<_, AppError>(items)
    })?;

    Ok(Json(page))
}

async fn get_playlist(
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<PlaylistQuery>,
) -> Result<Json<PlaylistResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;
    let inc = parse_inc(query.inc)?;

    let db = &*STATE.db.read().await;
    let playlist_db_id = lyra_db::lookup::find_node_id_by_id(db, &id)?
        .ok_or_else(|| AppError::not_found(format!("not found: {id}")))?;
    let playlist = lyra_db::playlists::get_by_id(db, playlist_db_id)?
        .ok_or_else(|| AppError::not_found(format!("Playlist not found: {}", id)))?;

    // Check access: owner or public
    let owner_db_id = playlists::get_owner(db, QueryId::Id(playlist_db_id))?;
    if !crate::services::auth::access::playlist_accessible(db, &principal, playlist_db_id)? {
        return Err(AppError::not_found(format!("Playlist not found: {}", id)));
    }

    let tracks = if inc.tracks {
        Some(build_tracks(db, &principal, playlist_db_id, inc)?)
    } else {
        None
    };
    let cover = if inc.covers {
        let covers = route_covers::resolve_principal_covers(
            db,
            &principal,
            &[CoverTarget::Playlist(&playlist)],
        )?;
        route_covers::cover_field(&covers, true, Some(playlist_db_id))
    } else {
        None
    };

    Ok(Json(playlist_to_response(
        playlist,
        tracks,
        cover,
        resolve_owner_id(db, owner_db_id)?,
        playlist_summary(db, &principal, playlist_db_id)?,
    )))
}

async fn update_playlist(
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<UpdatePlaylistRequest>,
) -> Result<Json<PlaylistResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;

    let mut db = STATE.db.write().await;
    let playlist_db_id = require_owned_playlist(&db, &principal, &id)?;
    let playlist = playlists::update(
        &mut db,
        &playlists::UpdatePlaylistRequest {
            playlist_id: QueryId::Id(playlist_db_id),
            name: request.name,
            description: request.description,
            is_public: request.is_public,
            updated_at_ms: Some(now_ms()),
        },
    )
    .map_err(|err| AppError::bad_request(err.to_string()))?
    .ok_or_else(|| AppError::not_found(format!("Playlist not found: {}", id)))?;

    let summary = playlist_summary(&db, &principal, playlist_db_id)?;
    Ok(Json(playlist_to_response(
        playlist,
        None,
        None,
        Some(principal.user_public_id),
        summary,
    )))
}

async fn delete_playlist(
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<DeletePlaylistQuery>,
) -> Result<StatusCode, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;

    let mut db = STATE.db.write().await;
    let playlist_db_id = require_deletable_playlist(&db, &principal, &id)?;
    playlists::delete(
        &mut db,
        QueryId::Id(playlist_db_id),
        query.expected_revision,
    )
    .map_err(playlist_error)?
    .ok_or_else(|| AppError::not_found(format!("Playlist not found: {}", id)))?;

    Ok(StatusCode::NO_CONTENT)
}

async fn add_playlist_tracks(
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<AddPlaylistTracksRequest>,
) -> Result<Json<PlaylistEntriesResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;

    if request.track_ids.is_empty() {
        return Err(AppError::bad_request("track_ids cannot be empty"));
    }
    playlists::check_id_count("track ids", request.track_ids.len()).map_err(invalid_request)?;

    let mut db = STATE.db.write().await;
    let playlist_db_id = require_owned_playlist(&db, &principal, &id)?;

    let mut track_query_ids = Vec::with_capacity(request.track_ids.len());
    for track_id in request.track_ids {
        let track_db_id = lyra_db::lookup::find_node_id_by_id(&*db, &track_id)?
            .ok_or_else(|| AppError::not_found(format!("track not found: {track_id}")))?;
        crate::services::auth::access::require_entity_accessible(
            &*db,
            &principal,
            track_db_id,
            || AppError::not_found(format!("track not found: {track_id}")),
        )?;
        track_query_ids.push(QueryId::Id(track_db_id));
    }

    let results = playlists::add_tracks(
        &mut db,
        QueryId::Id(playlist_db_id),
        &track_query_ids,
        request.position,
    )
    .map_err(|err| {
        let message = err.to_string();
        if message.starts_with("track not found") {
            AppError::not_found(message)
        } else {
            invalid_request(err)
        }
    })?;

    let mut tracks = Vec::with_capacity(results.len());
    for playlist_track in &results {
        tracks.push(
            lyra_db::tracks::get_by_id(&db, playlist_track.track_db_id)?
                .ok_or_else(|| AppError::not_found("playlist track target missing"))?,
        );
    }
    let responses = TrackChains::responses(&db, tracks)?;
    let mut added = Vec::with_capacity(responses.len());
    for (playlist_track, track) in results.into_iter().zip(responses) {
        added.push(build_track_response(
            &db,
            &principal,
            track,
            playlist_track.track_db_id,
            playlist_track.entry_id,
            playlist_track.position,
            PlaylistInc::TRACKS_ONLY,
        )?);
    }

    Ok(Json(PlaylistEntriesResponse {
        revision: lyra_db::playlists::revision(&*db, playlist_db_id)?,
        items: added,
    }))
}

async fn remove_playlist_entries(
    headers: HeaderMap,
    id: String,
    entry_ids: Vec<String>,
) -> Result<Json<PlaylistEntriesResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;

    if entry_ids.is_empty() {
        return Err(AppError::bad_request("entry_ids cannot be empty"));
    }
    playlists::check_id_count("entry ids", entry_ids.len()).map_err(invalid_request)?;

    let mut db = STATE.db.write().await;
    let playlist_db_id = require_owned_playlist(&db, &principal, &id)?;

    let removed_tracks =
        playlists::remove_tracks(&mut db, playlist_db_id, &entry_ids).map_err(|err| {
            let message = err.to_string();
            if message.starts_with("playlist entry not found") {
                AppError::not_found(message)
            } else {
                invalid_request(err)
            }
        })?;

    let mut tracks = Vec::with_capacity(removed_tracks.len());
    for playlist_track in &removed_tracks {
        tracks.push(
            lyra_db::tracks::get_by_id(&db, playlist_track.track_db_id)?.ok_or_else(|| {
                AppError::from(anyhow::anyhow!(
                    "removed playlist entry '{}' references missing track {}",
                    playlist_track.entry_id,
                    playlist_track.track_db_id.0
                ))
            })?,
        );
    }
    let responses = TrackChains::responses(&db, tracks)?;
    let mut removed = Vec::with_capacity(responses.len());
    for (playlist_track, track) in removed_tracks.into_iter().zip(responses) {
        removed.push(build_track_response(
            &db,
            &principal,
            track,
            playlist_track.track_db_id,
            playlist_track.entry_id,
            playlist_track.position,
            PlaylistInc::TRACKS_ONLY,
        )?);
    }

    Ok(Json(PlaylistEntriesResponse {
        revision: lyra_db::playlists::revision(&*db, playlist_db_id)?,
        items: removed,
    }))
}

async fn remove_playlist_tracks(
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<RemovePlaylistTracksRequest>,
) -> Result<Json<PlaylistEntriesResponse>, AppError> {
    remove_playlist_entries(headers, id, request.entry_ids).await
}

async fn delete_playlist_track(
    headers: HeaderMap,
    Path((id, entry_id)): Path<(String, String)>,
) -> Result<Json<PlaylistEntriesResponse>, AppError> {
    remove_playlist_entries(headers, id, vec![entry_id]).await
}

async fn move_playlist_track(
    headers: HeaderMap,
    Path((id, entry_id)): Path<(String, String)>,
    Json(request): Json<MovePlaylistTrackRequest>,
) -> Result<Json<PlaylistEntriesResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;

    let mut db = STATE.db.write().await;
    let playlist_db_id = require_owned_playlist(&db, &principal, &id)?;
    playlists::move_track(&mut db, playlist_db_id, &entry_id, request.position).map_err(|err| {
        let message = err.to_string();
        if message.starts_with("playlist entry not found") {
            AppError::not_found(message)
        } else {
            AppError::from(err)
        }
    })?;

    let items = build_tracks(&db, &principal, playlist_db_id, PlaylistInc::TRACKS_ONLY)?;
    Ok(Json(PlaylistEntriesResponse {
        revision: lyra_db::playlists::revision(&*db, playlist_db_id)?,
        items,
    }))
}

#[cfg(feature = "docgen")]
fn create_playlist_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Create playlist")
        .description("Creates a new playlist owned by the authenticated user.")
        .response::<201, Json<PlaylistResponse>>()
}

#[cfg(feature = "docgen")]
fn check_playlists_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Check which playlists hold tracks").description(
        "Checks up to 500 submitted track IDs, counted before duplicate IDs are collapsed, and \
         returns a dense `{ held: { [submitted_id]: [playlist_id] } }` map naming, for each \
         track, the authenticated user's own playlists that hold it at least once, sorted by ID. \
         Only playlists the user owns, the ones they can add tracks to, count; other users' \
         public playlists do not. Missing, malformed, non-track, and non-visible IDs map to \
         `[]`; an empty input returns an empty map. Requests containing more than 500 \
         submitted IDs return 400.",
    )
}

#[cfg(feature = "docgen")]
fn list_playlists_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List playlists")
        .description("Returns the playlists the authenticated user can see, their own and every public playlist, as `{ items, total, offset }`. `offset` and `limit` page through the list as it is at each request; `limit` defaults to 100 and is capped at 500. `owner_id` keeps one user's playlists; pass the authenticated user's ID for their own. `favorite=true` keeps only playlists the user has favorited and `favorite=false` the rest. `sort_by` supports `name`, `created_at`, `updated_at`, `track_count`, `total_duration`, `favorited_at` (when the user first favorited the playlist; unfavorited playlists sort last in both directions), `relevance` (how well the name matches `query`, which it needs), and `id`. Without `sort_by`, a `query` ranks by relevance and anything else is by name. Track counts and durations are always included. Use `inc` to include tracks, artists, releases, covers; `artists` or `releases` without `tracks` fails with 400.")
}

#[cfg(feature = "docgen")]
fn get_playlist_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get playlist by ID")
        .description("Returns a single playlist. Use `inc=tracks,artists,releases,covers` to include track or cover details; `artists` or `releases` without `tracks` fails with 400. 404 if not found or not accessible.")
}

#[cfg(feature = "docgen")]
fn update_playlist_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Update playlist").description(
        "Updates playlist metadata, raising its `revision`. Only the playlist owner can update: 404 when the playlist is missing or hidden from the user, 403 when it is another user's they can see.",
    )
}

#[cfg(feature = "docgen")]
fn delete_playlist_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Delete playlist")
        .description("Deletes a playlist. Its owner and admins can delete it. With `expected_revision`, it deletes the playlist only at that revision, so a delete undoing a create doesn't discard changes made since, such as on another device; at another revision it deletes nothing and returns a `playlist_revision_conflict` 409 naming the `current_revision`. 404 when the playlist is missing or hidden from the user, and 403 when they can see it but may not delete it, before the revision is compared.")
        .response::<204, ()>()
        .response::<409, Json<DeleteConflict>>()
}

#[cfg(feature = "docgen")]
fn add_tracks_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Add tracks to playlist")
        .description("Adds one or more tracks to the playlist, in order, at `position` or at the end. Only the playlist's owner can add: 404 when the playlist is missing or hidden from the user, 403 when it is another user's they can see. Returns `{ revision, items }`: the playlist's revision after the add and the added items without artists or release details.")
}

#[cfg(feature = "docgen")]
fn remove_tracks_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Remove tracks from playlist")
        .description("Removes one or more tracks by their entry IDs. Only the playlist's owner can remove: 404 when the playlist is missing or hidden from the user, 403 when it is another user's they can see. Returns `{ revision, items }`: the playlist's revision after the removal and the removed items.")
}

#[cfg(feature = "docgen")]
fn delete_track_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Remove track from playlist")
        .description("Removes one playlist track entry by ID. Only the playlist's owner can remove: 404 when the playlist is missing or hidden from the user, 403 when it is another user's they can see. Returns `{ revision, items }`: the playlist's revision after the removal and the removed item.")
}

#[cfg(feature = "docgen")]
fn move_track_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Move track within playlist")
        .description("Moves a playlist track entry to a new position. `position` is a 0-based index into the list after the moved entry is removed. Only the playlist's owner can move: 404 when the playlist is missing or hidden from the user, 403 when it is another user's they can see. Returns `{ revision, items }`: the playlist's revision after the move, which a move to the entry's own position leaves as it was, and the full updated item list without artists or release details.")
}

pub fn playlist_routes() -> Router {
    Router::new()
        .route("/", post(create_playlist))
        .route("/", get(get_playlists))
        .route("/check", post(check_playlists))
        .route("/{id}", get(get_playlist))
        .route("/{id}", patch(update_playlist))
        .route("/{id}", delete(delete_playlist))
        .route("/{id}/tracks", post(add_playlist_tracks))
        .route("/{id}/tracks/remove", post(remove_playlist_tracks))
        .route("/{id}/tracks/{entry_id}", delete(delete_playlist_track))
        .route("/{id}/tracks/{entry_id}", patch(move_playlist_track))
        .merge(route_covers::owner_cover_routes::<
            route_covers::PlaylistCovers,
        >())
}

#[cfg(feature = "docgen")]
pub(crate) fn playlist_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::{
        delete_with,
        get_with,
        patch_with,
        post_with,
    };

    aide::axum::ApiRouter::new()
        .api_route("/", post_with(create_playlist, create_playlist_docs))
        .api_route("/", get_with(get_playlists, list_playlists_docs))
        .api_route("/check", post_with(check_playlists, check_playlists_docs))
        .api_route("/{id}", get_with(get_playlist, get_playlist_docs))
        .api_route("/{id}", patch_with(update_playlist, update_playlist_docs))
        .api_route("/{id}", delete_with(delete_playlist, delete_playlist_docs))
        .api_route(
            "/{id}/tracks",
            post_with(add_playlist_tracks, add_tracks_docs),
        )
        .api_route(
            "/{id}/tracks/remove",
            post_with(remove_playlist_tracks, remove_tracks_docs),
        )
        .api_route(
            "/{id}/tracks/{entry_id}",
            delete_with(delete_playlist_track, delete_track_docs),
        )
        .api_route(
            "/{id}/tracks/{entry_id}",
            patch_with(move_playlist_track, move_track_docs),
        )
        .merge(route_covers::owner_cover_openapi_routes::<
            route_covers::PlaylistCovers,
        >())
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        DbId,
    };

    use super::UpdatePlaylistRequest;

    /// `Some(None)` must be reachable from the wire. A plain
    /// `Option<Option<T>>` derive maps JSON `null` to the outer `None`, making
    /// an explicit clear indistinguishable from an omitted field.
    #[test]
    fn update_playlist_request_distinguishes_null_from_absent_description() {
        let cleared: UpdatePlaylistRequest =
            serde_json::from_str(r#"{"description":null}"#).expect("null body parses");
        assert_eq!(cleared.description, Some(None), "explicit null clears");

        let absent: UpdatePlaylistRequest =
            serde_json::from_str(r#"{"name":"n"}"#).expect("absent body parses");
        assert_eq!(
            absent.description, None,
            "omitted field leaves it untouched"
        );

        let set: UpdatePlaylistRequest =
            serde_json::from_str(r#"{"description":"d"}"#).expect("value body parses");
        assert_eq!(set.description, Some(Some("d".to_string())));
    }

    use anyhow::anyhow;
    use lyra_db::nanoid;

    use lyra_db::fixtures::{
        connect,
        insert_artist,
        insert_release,
        insert_track,
    };
    use lyra_db::test_db::new_test_db;

    use super::*;

    fn create_test_user(db: &mut DbAny) -> anyhow::Result<DbId> {
        lyra_db::test_db::insert_user(db, "playlist-test-user")
    }

    fn seed_playlist(db: &mut DbAny, user_db_id: DbId, name: &str) -> anyhow::Result<DbId> {
        playlists::create(
            db,
            &playlists::CreatePlaylistRequest {
                user_db_id,
                name: name.to_string(),
                description: None,
                is_public: None,
                created_at_ms: None,
                updated_at_ms: None,
                track_db_ids: Vec::new(),
            },
        )
        .map(|(playlist_db_id, _)| playlist_db_id)
    }

    async fn session_headers(user_db_id: DbId) -> anyhow::Result<HeaderMap> {
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            format!("Bearer {}", session.token).parse()?,
        );
        Ok(headers)
    }

    struct RecycleOutcome<T> {
        playlist_db_id: DbId,
        /// The attacker's entries before the request, in order.
        entry_ids: Vec<String>,
        victim: Option<VictimPlaylist>,
        output: T,
    }

    /// The playlist a victim creates in the attacker's recycled `DbId`, with its entry ids.
    struct VictimPlaylist {
        db_id: DbId,
        entry_ids: Vec<String>,
    }

    /// What the attacker's request acts on: their own playlist, a track they may add, and the
    /// first of the playlist's two entries.
    struct AttackerRequest {
        headers: HeaderMap,
        playlist_id: String,
        track_id: String,
        entry_id: String,
    }

    fn seed_entries(db: &mut DbAny, playlist_db_id: DbId, track_db_id: DbId) -> Vec<String> {
        (0..2)
            .map(|_| {
                playlists::add_track(db, QueryId::Id(playlist_db_id), QueryId::Id(track_db_id))
                    .expect("seed playlist entry")
                    .entry_id
            })
            .collect()
    }

    /// Runs `request` as an attacker against their own playlist while, at gap `gap`, the
    /// playlist is deleted and a victim creates one that takes its `DbId`.
    async fn run_against_recycled_playlist<T>(
        gap: Option<usize>,
        request: impl AsyncFnOnce(AttackerRequest) -> T,
    ) -> anyhow::Result<(bool, RecycleOutcome<T>)> {
        crate::plugins::testing::init_default_test_state()?;
        let (attacker, victim, track_db_id, playlist_db_id, entry_ids, request_input) = {
            let mut db = STATE.db.write().await;
            lyra_db::roles::ensure_builtin_roles(&mut db)?;
            let attacker = lyra_db::test_db::insert_user(&mut db, "attacker")?;
            lyra_db::roles::ensure_user_has_role(
                &mut db,
                attacker,
                lyra_db::roles::BUILTIN_ADMIN_ROLE,
            )?;
            let victim = lyra_db::test_db::insert_user(&mut db, "victim")?;
            let track_db_id = insert_track(&mut db, "Shared Track")?;
            let playlist_db_id = seed_playlist(&mut db, attacker, "Attacker's")?;
            let entry_ids = seed_entries(&mut db, playlist_db_id, track_db_id);
            let public_id = |db_id| {
                lyra_db::lookup::find_id_by_db_id(&*db, db_id)?
                    .ok_or_else(|| anyhow!("public id missing for {db_id:?}"))
            };
            let playlist_id = public_id(playlist_db_id)?;
            let track_id = public_id(track_db_id)?;
            (
                attacker,
                victim,
                track_db_id,
                playlist_db_id,
                entry_ids,
                (playlist_id, track_id),
            )
        };
        let (playlist_id, track_id) = request_input;
        let headers = session_headers(attacker).await?;

        let mut victim_playlist = None;
        let (reached, output) = crate::services::testing::run_with_recycle_at(
            gap,
            request(AttackerRequest {
                headers,
                playlist_id,
                track_id,
                entry_id: entry_ids[0].clone(),
            }),
            |db| {
                playlists::delete(db, QueryId::Id(playlist_db_id), None)
                    .expect("delete attacker playlist")
                    .expect("attacker playlist exists");
                let recycled = seed_playlist(db, victim, "Victim's").expect("seed victim playlist");
                assert_eq!(
                    recycled, playlist_db_id,
                    "agdb must reuse the playlist DbId"
                );
                victim_playlist = Some(VictimPlaylist {
                    db_id: recycled,
                    entry_ids: seed_entries(db, recycled, track_db_id),
                });
            },
        )
        .await;
        Ok((
            reached,
            RecycleOutcome {
                playlist_db_id,
                entry_ids,
                victim: victim_playlist,
                output,
            },
        ))
    }

    fn status_of<T>(result: Result<T, AppError>) -> Result<(), StatusCode> {
        result
            .map(|_| ())
            .map_err(|error| axum::response::IntoResponse::into_response(error).status())
    }

    async fn rename(request: AttackerRequest) -> Result<(), StatusCode> {
        status_of(
            update_playlist(
                request.headers,
                Path(request.playlist_id),
                Json(UpdatePlaylistRequest {
                    name: Some("Renamed".to_string()),
                    description: None,
                    is_public: None,
                }),
            )
            .await,
        )
    }

    async fn delete(request: AttackerRequest) -> Result<(), StatusCode> {
        status_of(
            delete_playlist(
                request.headers,
                Path(request.playlist_id),
                Query(DeletePlaylistQuery {
                    expected_revision: None,
                }),
            )
            .await,
        )
    }

    async fn add_track(request: AttackerRequest) -> Result<(), StatusCode> {
        status_of(
            add_playlist_tracks(
                request.headers,
                Path(request.playlist_id),
                Json(AddPlaylistTracksRequest {
                    track_ids: vec![request.track_id],
                    position: None,
                }),
            )
            .await,
        )
    }

    async fn remove_entry(request: AttackerRequest) -> Result<(), StatusCode> {
        status_of(
            remove_playlist_entries(request.headers, request.playlist_id, vec![request.entry_id])
                .await,
        )
    }

    async fn move_entry(request: AttackerRequest) -> Result<(), StatusCode> {
        status_of(
            move_playlist_track(
                request.headers,
                Path((request.playlist_id, request.entry_id)),
                Json(MovePlaylistTrackRequest { position: 1 }),
            )
            .await,
        )
    }

    /// Runs the recycle at every gap `request` has.
    async fn for_each_recycled_gap(
        request: impl AsyncFn(AttackerRequest) -> Result<(), StatusCode>,
        check: impl Fn(usize, &agdb::DbAny, &VictimPlaylist) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        crate::services::testing::for_each_db_gap(
            async |gap| run_against_recycled_playlist(gap, &request).await,
            async |gap, outcome| {
                let victim = outcome
                    .victim
                    .ok_or_else(|| anyhow!("victim playlist not created at gap {gap}"))?;
                check(gap, &*STATE.db.read().await, &victim)
            },
        )
        .await
    }

    fn entry_ids(db: &agdb::DbAny, playlist_db_id: DbId) -> anyhow::Result<Vec<String>> {
        Ok(lyra_db::playlists::get_tracks(db, playlist_db_id)?
            .into_iter()
            .map(|track| track.entry_id)
            .collect())
    }

    /// The victim's playlist keeps exactly the entries it was created with.
    fn victim_entries_untouched(
        gap: usize,
        db: &agdb::DbAny,
        victim: &VictimPlaylist,
    ) -> anyhow::Result<()> {
        assert_eq!(
            entry_ids(db, victim.db_id)?,
            victim.entry_ids,
            "victim entries changed at gap {gap}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn get_playlists_pages_the_visible_playlists_by_offset() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let expected = (0..5).map(|n| format!("List {n}")).collect::<Vec<_>>();
        let user = {
            let mut db = STATE.db.write().await;
            let user = create_test_user(&mut db)?;
            for name in &expected {
                seed_playlist(&mut db, user, name)?;
            }
            let other = lyra_db::test_db::insert_user(&mut db, "playlist-pages-other")?;
            seed_playlist(&mut db, other, "List Hidden")?;
            user
        };
        let headers = session_headers(user).await?;
        let page = async |offset: usize| {
            let uri: axum::http::Uri = format!("/?limit=2&offset={offset}").parse()?;
            let Json(page) = get_playlists(headers.clone(), Query::try_from_uri(&uri)?)
                .await
                .map_err(|error| anyhow!("{error:?}"))?;
            anyhow::Ok(page)
        };

        let mut names = Vec::new();
        for offset in [0, 2, 4] {
            let page = page(offset).await?;
            assert_eq!((page.total, page.offset), (5, offset as u64));
            names.extend(page.items.into_iter().map(|playlist| playlist.name));
        }
        assert_eq!(names, expected);

        let past = page(9).await?;
        assert!(past.items.is_empty());
        assert_eq!((past.total, past.offset), (5, 5));
        Ok(())
    }

    #[tokio::test]
    async fn owner_filter_names_the_default_user_only_while_auth_is_off() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        crate::services::auth::ensure_default_user(&STATE.config()).await?;
        let db = STATE.db.read().await;
        let default_user = lyra_db::users::get_by_username(&db, lyra_db::users::DEFAULT_USERNAME)?
            .ok_or_else(|| anyhow!("default user missing"))?;

        assert!(resolve_owner_filter(&db, &default_user.id).is_err());

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = false;
        crate::services::testing::publish_config(config);
        assert_eq!(
            resolve_owner_filter(&db, &default_user.id).ok(),
            default_user.db_id
        );
        Ok(())
    }

    #[tokio::test]
    async fn update_playlist_never_renames_a_playlist_that_took_a_recycled_id() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let (_, control) = run_against_recycled_playlist(None, rename).await?;
        assert_eq!(control.output, Ok(()));
        let renamed =
            lyra_db::playlists::get_by_id(&*STATE.db.read().await, control.playlist_db_id)?
                .ok_or_else(|| anyhow!("control playlist missing"))?;
        assert_eq!(renamed.name, "Renamed");

        for_each_recycled_gap(rename, |gap, db, victim| {
            let victim_playlist = lyra_db::playlists::get_by_id(db, victim.db_id)?
                .ok_or_else(|| anyhow!("victim playlist missing after gap {gap}"))?;
            assert_eq!(victim_playlist.name, "Victim's", "renamed at gap {gap}");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn delete_playlist_never_deletes_a_playlist_that_took_a_recycled_id() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let (_, control) = run_against_recycled_playlist(None, delete).await?;
        assert_eq!(control.output, Ok(()));
        assert!(
            lyra_db::playlists::get_by_id(&*STATE.db.read().await, control.playlist_db_id)?
                .is_none()
        );

        for_each_recycled_gap(delete, |gap, db, victim| {
            assert!(
                lyra_db::playlists::get_by_id(db, victim.db_id)?.is_some(),
                "deleted at gap {gap}"
            );
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn add_playlist_tracks_never_adds_to_a_playlist_that_took_a_recycled_id()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let (_, control) = run_against_recycled_playlist(None, add_track).await?;
        assert_eq!(control.output, Ok(()));
        assert_eq!(
            entry_ids(&*STATE.db.read().await, control.playlist_db_id)?.len(),
            3
        );

        for_each_recycled_gap(add_track, victim_entries_untouched).await
    }

    #[tokio::test]
    async fn remove_playlist_entries_never_removes_from_a_playlist_that_took_a_recycled_id()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let (_, control) = run_against_recycled_playlist(None, remove_entry).await?;
        assert_eq!(control.output, Ok(()));
        assert_eq!(
            entry_ids(&*STATE.db.read().await, control.playlist_db_id)?,
            control.entry_ids[1..]
        );

        for_each_recycled_gap(remove_entry, victim_entries_untouched).await
    }

    #[tokio::test]
    async fn move_playlist_track_never_moves_within_a_playlist_that_took_a_recycled_id()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let (_, control) = run_against_recycled_playlist(None, move_entry).await?;
        assert_eq!(control.output, Ok(()));
        let moved = [control.entry_ids[1].clone(), control.entry_ids[0].clone()];
        assert_eq!(
            entry_ids(&*STATE.db.read().await, control.playlist_db_id)?,
            moved
        );

        for_each_recycled_gap(move_entry, victim_entries_untouched).await
    }

    #[test]
    fn parse_playlist_sort_specs_rejects_unknown_keys() -> anyhow::Result<()> {
        use crate::services::catalog::Direction::Descending;

        let specs = parse_playlist_sort_specs(
            Some(vec!["track_count,name".to_string()]),
            Some("descending".to_string()),
        )
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(specs.len(), 2);
        assert_eq!(
            specs,
            [
                (PlaylistSortKey::TrackCount, Descending),
                (PlaylistSortKey::Name, Descending),
            ]
        );

        let err = parse_playlist_sort_specs(Some(vec!["bogus".to_string()]), None)
            .expect_err("unknown sort key should be rejected");
        assert!(format!("{err:?}").contains("bogus"));

        Ok(())
    }

    #[test]
    fn parse_inc_requires_tracks_for_track_relations() -> anyhow::Result<()> {
        let inc = parse_inc(Some(vec!["covers".to_string()]))
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert!(inc.covers);
        assert!(!inc.tracks);

        let inc = parse_inc(Some(vec!["tracks,artists,releases".to_string()]))
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert!(inc.tracks && inc.artists && inc.releases);

        for (inc, message) in [
            ("releases", "releases requires tracks"),
            ("covers,artists", "artists requires tracks"),
        ] {
            let Err(err) = parse_inc(Some(vec![inc.to_string()])) else {
                anyhow::bail!("inc={inc} should be rejected");
            };
            assert!(format!("{err:?}").contains(message), "{err:?}");
            let response = axum::response::IntoResponse::into_response(err);
            assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
        }

        Ok(())
    }

    #[test]
    fn build_track_response_uses_release_artist_fallback() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;
        let release_db_id = insert_release(&mut db, "Fallback Release")?;
        let track_db_id = insert_track(&mut db, "Track Missing Direct Artist")?;
        let artist_db_id = insert_artist(&mut db, "Fallback Artist")?;

        lyra_db::fixtures::link_track(&mut db, release_db_id, track_db_id)?;
        connect(&mut db, release_db_id, artist_db_id)?;

        let playlist = Playlist {
            db_id: None,
            id: nanoid(),
            name: "Playlist".to_string(),
            description: None,
            is_public: Some(false),
            created_at_ms: Some(1),
            updated_at_ms: Some(1),
            revision: 1,
        };
        let playlist_db_id = lyra_db::playlists::create(&mut db, &playlist, user_db_id)?;
        let pt =
            db.transaction_mut(|t| lyra_db::playlists::add_track(t, playlist_db_id, track_db_id))?;
        let track = lyra_db::tracks::get_by_id(&db, track_db_id)?
            .ok_or_else(|| anyhow!("track missing after insert"))?;
        let chains = TrackChains::of(&db, [&track])?;

        let response = build_track_response_unchecked(
            &db,
            chains.response(track),
            track_db_id,
            pt.entry_id,
            pt.position,
            PlaylistInc {
                artists: true,
                ..PlaylistInc::TRACKS_ONLY
            },
        )?;

        let artists = response
            .artists
            .ok_or_else(|| anyhow!("playlist track artists missing"))?;
        assert_eq!(artists.len(), 1);
        assert_eq!(artists[0].name, "Fallback Artist");

        Ok(())
    }

    /// A non-admin viewer who sees `visible`'s tracks and not `hidden`'s, beside another user.
    struct RequestWorld {
        viewer: DbId,
        other: DbId,
        visible: [DbId; 3],
        hidden: DbId,
        release: DbId,
        authorization: String,
    }

    impl RequestWorld {
        async fn new() -> anyhow::Result<Self> {
            crate::plugins::testing::init_library_test_state(std::path::PathBuf::from(".")).await?;
            let world = {
                let mut db = STATE.db.write().await;
                lyra_db::roles::ensure_builtin_roles(&mut db)?;
                let viewer = lyra_db::users::create(
                    &mut db,
                    &lyra_db::fixtures::test_user("playlist-requests-viewer")?,
                )?;
                let other = lyra_db::users::create(
                    &mut db,
                    &lyra_db::fixtures::test_user("playlist-requests-other")?,
                )?;
                let visible_library = lyra_db::test_db::insert_library(
                    &mut db,
                    "Visible",
                    "/tmp/lyra-playlist-requests-visible",
                )?;
                let hidden_library = lyra_db::test_db::insert_library(
                    &mut db,
                    "Hidden",
                    "/tmp/lyra-playlist-requests-hidden",
                )?;
                for user in [viewer, other] {
                    lyra_db::libraries::grant_access(
                        &mut *db,
                        user,
                        visible_library,
                        lyra_db::libraries::AccessKind::ReadWrite,
                    )?;
                }
                let mut visible = [DbId(0); 3];
                for (index, track) in visible.iter_mut().enumerate() {
                    *track = insert_track(&mut db, &format!("Visible {index}"))?;
                    connect(&mut db, visible_library, *track)?;
                }
                let hidden = insert_track(&mut db, "Hidden")?;
                connect(&mut db, hidden_library, hidden)?;
                let release = insert_release(&mut db, "Release")?;
                connect(&mut db, visible_library, release)?;
                Self {
                    viewer,
                    other,
                    visible,
                    hidden,
                    release,
                    authorization: String::new(),
                }
            };
            let session =
                crate::services::testing::create_session(world.viewer, Default::default()).await?;
            Ok(Self {
                authorization: format!("Bearer {}", session.token),
                ..world
            })
        }

        async fn public_id(&self, db_id: DbId) -> anyhow::Result<String> {
            lyra_db::lookup::find_id_by_db_id(&*STATE.db.read().await, db_id)?
                .ok_or_else(|| anyhow!("public id missing for {db_id:?}"))
        }

        async fn send(
            &self,
            method: &str,
            uri: &str,
            body: serde_json::Value,
        ) -> anyhow::Result<(StatusCode, serde_json::Value)> {
            use tower::ServiceExt;

            let request = axum::http::Request::builder()
                .method(method)
                .uri(uri)
                .header(axum::http::header::AUTHORIZATION, &self.authorization)
                .header(axum::http::header::CONTENT_TYPE, "application/json")
                .body(axum::body::Body::from(serde_json::to_vec(&body)?))?;
            let response = playlist_routes().oneshot(request).await?;
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
            Ok((
                status,
                serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
            ))
        }

        /// Creates a playlist through the API, returning its public and database ids.
        async fn create(&self) -> anyhow::Result<(String, DbId)> {
            let (status, body) = self
                .send("POST", "/", serde_json::json!({ "name": "Mix" }))
                .await?;
            assert_eq!(status, StatusCode::CREATED, "{body}");
            let id = body["id"]
                .as_str()
                .ok_or_else(|| anyhow!("created playlist has no id: {body}"))?
                .to_string();
            let db_id = lyra_db::lookup::find_node_id_by_id(&*STATE.db.read().await, &id)?
                .ok_or_else(|| anyhow!("created playlist missing"))?;
            Ok((id, db_id))
        }
    }

    fn entry_ids_of(items: &serde_json::Value) -> Vec<String> {
        items
            .as_array()
            .into_iter()
            .flatten()
            .map(|item| item["entry_id"].as_str().unwrap_or_default().to_string())
            .collect()
    }

    #[tokio::test]
    async fn check_lists_the_callers_own_playlists_holding_each_track() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let [a, b, unheld] = world.visible;
        let (first, second, theirs) = {
            let mut db = STATE.db.write().await;
            let first = seed_playlist(&mut db, world.viewer, "First")?;
            let second = seed_playlist(&mut db, world.viewer, "Second")?;
            let theirs = seed_playlist(&mut db, world.other, "Theirs")?;
            let mut public = lyra_db::playlists::get_by_id(&*db, theirs)?.expect("playlist");
            public.is_public = Some(true);
            lyra_db::playlists::update(&mut db, &public)?;
            for (playlist, tracks) in [
                (first, vec![a, b, a, world.hidden]),
                (second, vec![a]),
                (theirs, vec![a, b, unheld]),
            ] {
                lyra_db::playlists::add_tracks(&mut *db, playlist, &tracks)?;
            }
            (first, second, theirs)
        };
        let [first, second, _theirs] = [
            world.public_id(first).await?,
            world.public_id(second).await?,
            world.public_id(theirs).await?,
        ];
        let mut both = vec![first.clone(), second.clone()];
        both.sort();
        let [a, b, unheld, hidden, release] = [
            world.public_id(a).await?,
            world.public_id(b).await?,
            world.public_id(unheld).await?,
            world.public_id(world.hidden).await?,
            world.public_id(world.release).await?,
        ];

        let (status, body) = world
            .send(
                "POST",
                "/check",
                serde_json::json!({
                    "track_ids": [a, a, b, unheld, hidden, release, first, "missing-track", "bad/id"],
                }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            serde_json::json!({
                "held": {
                    a.clone(): both,
                    b.clone(): [first],
                    unheld.clone(): [],
                    hidden.clone(): [],
                    release.clone(): [],
                    first.clone(): [],
                    "missing-track": [],
                    "bad/id": [],
                },
            }),
        );

        let (status, body) = world
            .send("POST", "/check", serde_json::json!({ "track_ids": [] }))
            .await?;
        assert_eq!(
            (status, body),
            (StatusCode::OK, serde_json::json!({ "held": {} }))
        );
        let at_cap = vec![a.clone(); super::super::targets::CHECK_TARGET_CAP];
        let (status, body) = world
            .send("POST", "/check", serde_json::json!({ "track_ids": at_cap }))
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["held"].as_object().map(|held| held.len()), Some(1));
        let past_cap = vec![a; super::super::targets::CHECK_TARGET_CAP + 1];
        let (status, _) = world
            .send(
                "POST",
                "/check",
                serde_json::json!({ "track_ids": past_cap }),
            )
            .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        Ok(())
    }

    #[tokio::test]
    async fn every_playlist_write_answers_with_the_revision_it_leaves() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let tracks = [
            world.public_id(world.visible[0]).await?,
            world.public_id(world.visible[1]).await?,
            world.public_id(world.visible[2]).await?,
        ];
        let (status, created) = world
            .send("POST", "/", serde_json::json!({ "name": "Revised" }))
            .await?;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(created["revision"], 1);
        let playlist = created["id"].as_str().unwrap_or_default().to_string();
        let tracks_uri = format!("/{playlist}/tracks");

        let (status, added) = world
            .send(
                "POST",
                &tracks_uri,
                serde_json::json!({ "track_ids": tracks }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(added["revision"], 2);
        let entries = entry_ids_of(&added["items"]);
        assert_eq!(entries.len(), 3);

        let (status, moved) = world
            .send(
                "PATCH",
                &format!("{tracks_uri}/{}", entries[0]),
                serde_json::json!({ "position": 2 }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(moved["revision"], 3);
        assert_eq!(entry_ids_of(&moved["items"])[2], entries[0]);
        let (status, unmoved) = world
            .send(
                "PATCH",
                &format!("{tracks_uri}/{}", entries[0]),
                serde_json::json!({ "position": 2 }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            unmoved["revision"], 3,
            "a move to where it is changes nothing"
        );

        let (status, deleted) = world
            .send(
                "DELETE",
                &format!("{tracks_uri}/{}", entries[1]),
                serde_json::Value::Null,
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(deleted["revision"], 4);
        assert_eq!(entry_ids_of(&deleted["items"]), [entries[1].clone()]);
        let (status, removed) = world
            .send(
                "POST",
                &format!("{tracks_uri}/remove"),
                serde_json::json!({ "entry_ids": [entries[2]] }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(removed["revision"], 5);
        assert_eq!(entry_ids_of(&removed["items"]), [entries[2].clone()]);

        let (status, updated) = world
            .send(
                "PATCH",
                &format!("/{playlist}"),
                serde_json::json!({ "name": "Renamed" }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(updated["revision"], 6);
        let (status, read) = world
            .send("GET", &format!("/{playlist}"), serde_json::Value::Null)
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(read["revision"], 6);
        let (status, listed) = world.send("GET", "/", serde_json::Value::Null).await?;
        assert_eq!(status, StatusCode::OK);
        let listed = listed["items"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|item| item["id"] == playlist.as_str())
            .cloned()
            .ok_or_else(|| anyhow!("playlist not listed: {listed}"))?;
        assert_eq!(listed["revision"], 6);
        Ok(())
    }

    #[tokio::test]
    async fn a_conditional_delete_deletes_only_the_revision_it_names() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let track = world.public_id(world.visible[0]).await?;
        let (playlist, playlist_db_id) = world.create().await?;
        let (status, _) = world
            .send(
                "POST",
                &format!("/{playlist}/tracks"),
                serde_json::json!({ "track_ids": [track] }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = world
            .send(
                "DELETE",
                &format!("/{playlist}?expected_revision=1"),
                serde_json::Value::Null,
            )
            .await?;
        assert_eq!(
            (status, body),
            (
                StatusCode::CONFLICT,
                serde_json::json!({
                    "code": "playlist_revision_conflict",
                    "expected_revision": 1,
                    "current_revision": 2,
                }),
            )
        );
        assert!(lyra_db::playlists::get_by_id(&*STATE.db.read().await, playlist_db_id)?.is_some());

        let (status, _) = world
            .send(
                "DELETE",
                &format!("/{playlist}?expected_revision=2"),
                serde_json::Value::Null,
            )
            .await?;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(lyra_db::playlists::get_by_id(&*STATE.db.read().await, playlist_db_id)?.is_none());

        let (guarded, guarded_db_id) = world.create().await?;
        for revision in ["", "%20", "abc", "-1", "1.0"] {
            let (status, body) = world
                .send(
                    "DELETE",
                    &format!("/{guarded}?expected_revision={revision}"),
                    serde_json::Value::Null,
                )
                .await?;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{revision:?}: {body}");
        }
        assert!(
            lyra_db::playlists::get_by_id(&*STATE.db.read().await, guarded_db_id)?.is_some(),
            "a malformed condition deletes nothing"
        );

        let (unconditional, _) = world.create().await?;
        let (status, _) = world
            .send(
                "DELETE",
                &format!("/{unconditional}"),
                serde_json::Value::Null,
            )
            .await?;
        assert_eq!(
            status,
            StatusCode::NO_CONTENT,
            "no expected revision deletes any"
        );
        Ok(())
    }

    #[tokio::test]
    async fn playlist_writes_hide_private_playlists_and_refuse_visible_ones() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let (public, private) = {
            let mut db = STATE.db.write().await;
            let public = seed_playlist(&mut db, world.other, "Public")?;
            let mut stored = lyra_db::playlists::get_by_id(&*db, public)?.expect("playlist");
            stored.is_public = Some(true);
            lyra_db::playlists::update(&mut db, &stored)?;
            let private = seed_playlist(&mut db, world.other, "Private")?;
            (public, private)
        };
        let [public, private, track] = [
            world.public_id(public).await?,
            world.public_id(private).await?,
            world.public_id(world.visible[0]).await?,
        ];
        for (playlist, expected) in [
            ("missing-playlist", StatusCode::NOT_FOUND),
            (track.as_str(), StatusCode::NOT_FOUND),
            (private.as_str(), StatusCode::NOT_FOUND),
            (public.as_str(), StatusCode::FORBIDDEN),
        ] {
            for revision in ["0", "2", "99"] {
                let (status, body) = world
                    .send(
                        "DELETE",
                        &format!("/{playlist}?expected_revision={revision}"),
                        serde_json::Value::Null,
                    )
                    .await?;
                assert_eq!(status, expected, "{playlist} at {revision}: {body}");
            }
            for (method, uri, body) in [
                (
                    "PATCH",
                    String::new(),
                    serde_json::json!({ "name": "Renamed" }),
                ),
                (
                    "POST",
                    "/tracks".to_string(),
                    serde_json::json!({ "track_ids": [track] }),
                ),
                (
                    "POST",
                    "/tracks/remove".to_string(),
                    serde_json::json!({ "entry_ids": ["entry"] }),
                ),
                (
                    "DELETE",
                    "/tracks/entry".to_string(),
                    serde_json::Value::Null,
                ),
                (
                    "PATCH",
                    "/tracks/entry".to_string(),
                    serde_json::json!({ "position": 0 }),
                ),
            ] {
                let (status, body) = world
                    .send(method, &format!("/{playlist}{uri}"), body)
                    .await?;
                assert_eq!(status, expected, "{method} {playlist}{uri}: {body}");
            }
        }
        Ok(())
    }
}
