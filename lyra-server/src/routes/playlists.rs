// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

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
    services::catalog::Availability,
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
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional client-generated id of this create, 16-64 characters of `[A-Za-z0-9_-]`. A retry of the create repeats it, which makes the retry safe; every other create gets a new one."
        )
    )]
    #[serde(default)]
    request_id: Option<String>,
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
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional client-generated id of this add, 16-64 characters of `[A-Za-z0-9_-]`. A retry of the add repeats it, which makes the retry safe; every other add gets a new one."
        )
    )]
    #[serde(default)]
    request_id: Option<String>,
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
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "The entry's track. For a track the caller can't see, a placeholder titled `unavailable` with an empty `id`, and placeholders for its `artists` and `release` when they are included."
        )
    )]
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

/// The 409 of a create, told apart by `code`.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
enum CreateConflict {
    PlaylistAlreadyCreated(PlaylistAlreadyCreated),
}

/// The create's `request_id` already created the user's playlist `playlist_id`.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct PlaylistAlreadyCreated {
    playlist_id: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "The playlist's revision after that create.")
    )]
    revision: u64,
}

/// The 409 of an add, told apart by `code`.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
enum AddConflict {
    TracksAlreadyAdded(TracksAlreadyAdded),
}

/// The add's `request_id` already added tracks to the playlist.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct TracksAlreadyAdded {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "The playlist's revision after that add, not its current one, which later writes may have raised."
        )
    )]
    revision: u64,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "The entries of that add the playlist still holds, in playlist order, without artists or release details."
        )
    )]
    entries: Vec<PlaylistTrackResponse>,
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
fn resolve_owner_filter(db: &impl DbAccess, owner_id: &str) -> Result<DbId, AppError> {
    crate::services::auth::accounts::get_by_public_id(db, owner_id)?
        .and_then(|user| user.db_id)
        .ok_or_else(|| AppError::not_found(format!("User not found: {owner_id}")))
}

/// The response to a playlist write that applied nothing.
fn playlist_error(
    db: &impl DbAccess,
    principal: &Principal,
    error: playlists::PlaylistError,
) -> AppError {
    match error {
        playlists::PlaylistError::Invalid(err) => err.into(),
        playlists::PlaylistError::AlreadyCreated {
            playlist_id,
            revision,
        } => json_conflict(CreateConflict::PlaylistAlreadyCreated(
            PlaylistAlreadyCreated {
                playlist_id,
                revision,
            },
        )),
        playlists::PlaylistError::AlreadyAdded { revision, entries } => {
            let items = Availability::of(db).and_then(|availability| {
                entry_responses(
                    db,
                    principal,
                    entries,
                    PlaylistInc::TRACKS_ONLY,
                    availability,
                )
            });
            match items {
                Ok(entries) => json_conflict(AddConflict::TracksAlreadyAdded(TracksAlreadyAdded {
                    revision,
                    entries,
                })),
                Err(err) => err.into(),
            }
        }
        playlists::PlaylistError::RevisionConflict {
            expected_revision,
            current_revision,
        } => json_conflict(DeleteConflict::PlaylistRevisionConflict(
            PlaylistRevisionConflict {
                expected_revision,
                current_revision,
            },
        )),
        playlists::PlaylistError::TrackNotFound(track_id) => {
            AppError::not_found(format!("track not found: {track_id}"))
        }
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

fn resolve_owner_id(
    db: &impl DbAccess,
    owner_db_id: Option<DbId>,
) -> anyhow::Result<Option<String>> {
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
    db: &impl DbAccess,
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

/// Resolves `id` to a playlist the principal owns, in the write that acts on it: 404 when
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

/// Resolves `id` to a playlist the principal may delete, in the write that deletes it: 404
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

fn build_track_response(
    db: &impl DbAccess,
    track: TrackResponse,
    track_db_id: DbId,
    entry_id: String,
    position: u64,
    inc: PlaylistInc,
    availability: &Availability,
) -> anyhow::Result<PlaylistTrackResponse> {
    let artists: Option<Vec<ArtistResponse>> = if inc.artists {
        Some(
            resolve_track_artists(db, track_db_id)?
                .into_iter()
                .map(|artist| ArtistResponse::new(artist, availability))
                .collect(),
        )
    } else {
        None
    };
    let release: Option<ReleaseResponse> = if inc.releases {
        lyra_db::releases::get_by_track(db, track_db_id)?
            .into_iter()
            .next()
            .map(|release| ReleaseResponse::new(release, availability))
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

fn unavailable_track_response(
    entry_id: String,
    position: u64,
    inc: PlaylistInc,
) -> PlaylistTrackResponse {
    PlaylistTrackResponse {
        entry_id,
        track: TrackResponse::unavailable(String::new()),
        artists: inc
            .artists
            .then(|| vec![ArtistResponse::unavailable(String::new())]),
        release: inc
            .releases
            .then(|| ReleaseResponse::unavailable(String::new())),
        position,
    }
}

fn build_tracks(
    db: &impl DbAccess,
    principal: &Principal,
    playlist_db_id: DbId,
    inc: PlaylistInc,
) -> anyhow::Result<Vec<PlaylistTrackResponse>> {
    entry_responses(
        db,
        principal,
        playlists::get_tracks(db, QueryId::Id(playlist_db_id))?,
        inc,
        Availability::of(db)?,
    )
}

/// What a write's response says can play. Read before the write takes its turn, so building an
/// index the last commit made stale holds up no other write.
fn availability_before_write() -> anyhow::Result<Availability> {
    STATE.db.read(|db| Availability::of(db))
}

/// The entries a write left, with the playlist's revision after it.
fn entries_response(
    db: &impl DbAccess,
    principal: &Principal,
    playlist_db_id: DbId,
    entries: Vec<playlists::PlaylistTrackLink>,
    availability: Availability,
) -> Result<Json<PlaylistEntriesResponse>, AppError> {
    Ok(Json(PlaylistEntriesResponse {
        revision: lyra_db::playlists::revision(db, playlist_db_id)?,
        items: entry_responses(
            db,
            principal,
            entries,
            PlaylistInc::TRACKS_ONLY,
            availability,
        )?,
    }))
}

/// The entries as items, leaving out those whose track is gone; the items of tracks hidden from
/// the principal are unavailable.
fn entry_responses(
    db: &impl DbAccess,
    principal: &Principal,
    entries: Vec<playlists::PlaylistTrackLink>,
    inc: PlaylistInc,
    availability: Availability,
) -> anyhow::Result<Vec<PlaylistTrackResponse>> {
    let track_db_ids = entries
        .iter()
        .map(|entry| entry.track_db_id)
        .collect::<Vec<_>>();
    let tracks = lyra_db::tracks::get_by_ids(db, &track_db_ids)?;
    let accessible =
        crate::services::catalog::sight::accessible_entities(db, principal, &track_db_ids)?;
    let chains = TrackChains::with_availability(db, tracks.values(), availability)?;
    let mut items = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(track) = tracks.get(&entry.track_db_id) else {
            continue;
        };
        items.push(if accessible.contains(&entry.track_db_id) {
            build_track_response(
                db,
                chains.response(track.clone()),
                entry.track_db_id,
                entry.entry_id,
                entry.position,
                inc,
                chains.availability(),
            )?
        } else {
            unavailable_track_response(entry.entry_id, entry.position, inc)
        });
    }
    Ok(items)
}

async fn create_playlist(
    headers: HeaderMap,
    Json(request): Json<CreatePlaylistRequest>,
) -> Result<(StatusCode, Json<PlaylistResponse>), AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;

    if request.name.trim().is_empty() {
        return Err(playlists::InvalidPlaylistRequest::EmptyName.into());
    }
    let request_id = request
        .request_id
        .map(playlists::RequestId::parse)
        .transpose()?;

    let now = now_ms();
    let created = STATE
        .db
        .write_outside_catalog(|db| -> Result<_, AppError> {
            let user_db_id = principal.require(db)?;
            let (_, created) = playlists::create(
                db,
                &playlists::CreatePlaylistRequest {
                    user_db_id,
                    name: request.name,
                    description: request.description,
                    is_public: request.is_public,
                    created_at_ms: Some(now),
                    updated_at_ms: Some(now),
                    track_db_ids: Vec::new(),
                    request_id,
                },
            )
            .map_err(|err| playlist_error(db, &principal, err))?;
            Ok(created)
        })
        .await?;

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
        |db, principal, track_db_ids| playlists::holding_playlists(db, principal, track_db_ids),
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

    let page = STATE.db.read(|db| -> Result<_, AppError> {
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
        Ok(page)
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

    let response = STATE.db.read(|db| -> Result<_, AppError> {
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

        Ok(playlist_to_response(
            playlist,
            tracks,
            cover,
            resolve_owner_id(db, owner_db_id)?,
            playlist_summary(db, &principal, playlist_db_id)?,
        ))
    })?;
    Ok(Json(response))
}

async fn update_playlist(
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<UpdatePlaylistRequest>,
) -> Result<Json<PlaylistResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;

    let (playlist, summary) = STATE
        .db
        .write_outside_catalog(|db| -> Result<_, AppError> {
            let playlist_db_id = require_owned_playlist(db, &principal, &id)?;
            let playlist = playlists::update(
                db,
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
            let summary = playlist_summary(db, &principal, playlist_db_id)?;
            Ok((playlist, summary))
        })
        .await?;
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

    STATE
        .db
        .write_outside_catalog(|db| -> Result<_, AppError> {
            let playlist_db_id = require_deletable_playlist(db, &principal, &id)?;
            playlists::delete(db, QueryId::Id(playlist_db_id), query.expected_revision)
                .map_err(|err| playlist_error(db, &principal, err))?
                .ok_or_else(|| AppError::not_found(format!("Playlist not found: {}", id)))
        })
        .await?;

    Ok(StatusCode::NO_CONTENT)
}

async fn add_playlist_tracks(
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<AddPlaylistTracksRequest>,
) -> Result<Json<PlaylistEntriesResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;

    let request_id = request
        .request_id
        .map(playlists::RequestId::parse)
        .transpose()?;
    playlists::check_added_track_count(request.track_ids.len())?;
    let availability = availability_before_write()?;

    STATE
        .db
        .write_outside_catalog(|db| -> Result<_, AppError> {
            let playlist_db_id = require_owned_playlist(db, &principal, &id)?;
            let added = playlists::add_tracks_for_principal(
                db,
                &principal,
                playlist_db_id,
                &request.track_ids,
                request.position,
                request_id.as_ref(),
            )
            .map_err(|err| playlist_error(db, &principal, err))?;

            entries_response(db, &principal, playlist_db_id, added, availability)
        })
        .await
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
    playlists::check_id_count("entry ids", entry_ids.len())?;
    let availability = availability_before_write()?;

    STATE
        .db
        .write_outside_catalog(|db| -> Result<_, AppError> {
            let playlist_db_id = require_owned_playlist(db, &principal, &id)?;

            let removed_tracks =
                playlists::remove_tracks(db, playlist_db_id, &entry_ids).map_err(|err| {
                    let message = err.to_string();
                    if message.starts_with("playlist entry not found") {
                        AppError::not_found(message)
                    } else {
                        invalid_request(err)
                    }
                })?;

            entries_response(db, &principal, playlist_db_id, removed_tracks, availability)
        })
        .await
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
    let availability = availability_before_write()?;

    STATE
        .db
        .write_outside_catalog(|db| -> Result<_, AppError> {
            let playlist_db_id = require_owned_playlist(db, &principal, &id)?;
            playlists::move_track(db, playlist_db_id, &entry_id, request.position).map_err(
                |err| {
                    let message = err.to_string();
                    if message.starts_with("playlist entry not found") {
                        AppError::not_found(message)
                    } else {
                        AppError::from(err)
                    }
                },
            )?;

            let entries = playlists::get_tracks(db, QueryId::Id(playlist_db_id))?;
            entries_response(db, &principal, playlist_db_id, entries, availability)
        })
        .await
}

#[cfg(feature = "docgen")]
fn create_playlist_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Create playlist")
        .description("Creates a new playlist owned by the authenticated user. An optional `request_id` makes the create safe to retry: a create repeating the `request_id` of one of the user's playlists, such as a retry after a lost response, creates nothing and gets a `playlist_already_created` 409 whose `playlist_id` names that playlist and whose `revision` is the one that create left it at. The playlist keeps its `request_id` until it is deleted, which frees it. An empty name or a malformed `request_id` returns 400.")
        .response::<201, Json<PlaylistResponse>>()
        .response::<409, Json<CreateConflict>>()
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
        .description("Adds one or more tracks to the playlist, in order, at `position` or at the end. Only the playlist's owner can add: 404 when the playlist is missing or hidden from the user, 403 when it is another user's they can see. Returns `{ revision, items }`: the playlist's revision after the add and the added items without artists or release details. An optional `request_id` makes the add safe to retry: an add repeating the `request_id` of an earlier add to the same playlist, such as a retry after a lost response, adds nothing and gets a `tracks_already_added` 409 whose `entries` are the items of that add the playlist still holds, in playlist order, a track since hidden from the user showing as unavailable, and whose `revision` is the playlist's after that add, not its current one. A retry's `track_ids` and `position` are not compared with the earlier add's, and it gets the 409 before its tracks are looked up. Once every entry of that add has been removed, its `request_id` adds the tracks again. An empty `track_ids`, more than 10000 track IDs, or a malformed `request_id` returns 400, and a missing or hidden track 404.")
        .response::<409, Json<AddConflict>>()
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
    use agdb::DbId;
    use lyra_db::DbAccessMut;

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
        place_track,
    };
    use lyra_db::test_db::new_test_db;

    use super::*;

    fn create_test_user(db: &mut impl DbAccessMut) -> anyhow::Result<DbId> {
        lyra_db::test_db::insert_user(db, "playlist-test-user")
    }

    fn seed_playlist(
        db: &mut impl DbAccessMut,
        user_db_id: DbId,
        name: &str,
    ) -> anyhow::Result<DbId> {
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
                request_id: None,
            },
        )
        .map(|(playlist_db_id, _)| playlist_db_id)
        .map_err(anyhow::Error::from)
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

    fn seed_entries(
        db: &mut impl DbAccessMut,
        playlist_db_id: DbId,
        track_db_id: DbId,
    ) -> Vec<String> {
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
        let (attacker, victim, track_db_id, playlist_db_id, entry_ids, request_input) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let attacker = lyra_db::test_db::insert_user(db, "attacker")?;
                lyra_db::roles::ensure_user_has_role(
                    db,
                    attacker,
                    lyra_db::roles::BUILTIN_ADMIN_ROLE,
                )?;
                let victim = lyra_db::test_db::insert_user(db, "victim")?;
                let track_db_id = insert_track(db, "Shared Track")?;
                let playlist_db_id = seed_playlist(db, attacker, "Attacker's")?;
                let entry_ids = seed_entries(db, playlist_db_id, track_db_id);
                let public_id = |db_id| {
                    lyra_db::lookup::find_id_by_db_id(db, db_id)?
                        .ok_or_else(|| anyhow!("public id missing for {db_id:?}"))
                };
                let playlist_id = public_id(playlist_db_id)?;
                let track_id = public_id(track_db_id)?;
                Ok((
                    attacker,
                    victim,
                    track_db_id,
                    playlist_db_id,
                    entry_ids,
                    (playlist_id, track_id),
                ))
            })
            .await?;
        let (playlist_id, track_id) = request_input;
        let headers = session_headers(attacker).await?;

        let victim_playlist = std::sync::Arc::new(std::sync::Mutex::new(None));
        let (reached, output) = crate::services::testing::run_with_recycle_at(
            gap,
            request(AttackerRequest {
                headers,
                playlist_id,
                track_id,
                entry_id: entry_ids[0].clone(),
            }),
            {
                let victim_playlist = std::sync::Arc::clone(&victim_playlist);
                move |db| {
                    playlists::delete(db, QueryId::Id(playlist_db_id), None)
                        .expect("delete attacker playlist")
                        .expect("attacker playlist exists");
                    let recycled =
                        seed_playlist(db, victim, "Victim's").expect("seed victim playlist");
                    assert_eq!(
                        recycled, playlist_db_id,
                        "agdb must reuse the playlist DbId"
                    );
                    *victim_playlist.lock().expect("victim playlist") = Some(VictimPlaylist {
                        db_id: recycled,
                        entry_ids: seed_entries(db, recycled, track_db_id),
                    });
                }
            },
        )
        .await;
        Ok((
            reached,
            RecycleOutcome {
                playlist_db_id,
                entry_ids,
                victim: victim_playlist.lock().expect("victim playlist").take(),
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
                    request_id: None,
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
        check: impl Fn(usize, &lyra_db::DbRead<'_, '_>, &VictimPlaylist) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        crate::services::testing::for_each_db_gap(
            async |gap| run_against_recycled_playlist(gap, &request).await,
            async |gap, outcome| {
                let victim = outcome
                    .victim
                    .ok_or_else(|| anyhow!("victim playlist not created at gap {gap}"))?;
                STATE.db.read(|db| check(gap, db, &victim))
            },
        )
        .await
    }

    fn entry_ids(db: &impl DbAccess, playlist_db_id: DbId) -> anyhow::Result<Vec<String>> {
        Ok(lyra_db::playlists::get_tracks(db, playlist_db_id)?
            .into_iter()
            .map(|track| track.entry_id)
            .collect())
    }

    /// The victim's playlist keeps exactly the entries it was created with.
    fn victim_entries_untouched(
        gap: usize,
        db: &impl DbAccess,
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
        let user = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let user = create_test_user(db)?;
                for name in &expected {
                    seed_playlist(db, user, name)?;
                }
                let other = lyra_db::test_db::insert_user(db, "playlist-pages-other")?;
                seed_playlist(db, other, "List Hidden")?;
                Ok(user)
            })
            .await?;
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
        let default_user = STATE
            .db
            .read(|db| lyra_db::users::get_by_username(db, lyra_db::users::DEFAULT_USERNAME))?
            .ok_or_else(|| anyhow!("default user missing"))?;

        assert!(
            STATE
                .db
                .read(|db| resolve_owner_filter(db, &default_user.id))
                .is_err()
        );

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = false;
        crate::services::testing::publish_config(config);
        assert_eq!(
            STATE
                .db
                .read(|db| resolve_owner_filter(db, &default_user.id))
                .ok(),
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
        let renamed = STATE
            .db
            .read(|db| lyra_db::playlists::get_by_id(db, control.playlist_db_id))?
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
            STATE
                .db
                .read(|db| lyra_db::playlists::get_by_id(db, control.playlist_db_id))?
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
            STATE
                .db
                .read(|db| entry_ids(db, control.playlist_db_id))?
                .len(),
            3
        );

        for_each_recycled_gap(add_track, |gap, db, victim| {
            victim_entries_untouched(gap, db, victim)
        })
        .await
    }

    #[tokio::test]
    async fn remove_playlist_entries_never_removes_from_a_playlist_that_took_a_recycled_id()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let (_, control) = run_against_recycled_playlist(None, remove_entry).await?;
        assert_eq!(control.output, Ok(()));
        assert_eq!(
            STATE.db.read(|db| entry_ids(db, control.playlist_db_id))?,
            control.entry_ids[1..]
        );

        for_each_recycled_gap(remove_entry, |gap, db, victim| {
            victim_entries_untouched(gap, db, victim)
        })
        .await
    }

    #[tokio::test]
    async fn move_playlist_track_never_moves_within_a_playlist_that_took_a_recycled_id()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let (_, control) = run_against_recycled_playlist(None, move_entry).await?;
        assert_eq!(control.output, Ok(()));
        let moved = [control.entry_ids[1].clone(), control.entry_ids[0].clone()];
        assert_eq!(
            STATE.db.read(|db| entry_ids(db, control.playlist_db_id))?,
            moved
        );

        for_each_recycled_gap(move_entry, |gap, db, victim| {
            victim_entries_untouched(gap, db, victim)
        })
        .await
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
            created_request_id: None,
        };
        let playlist_db_id = lyra_db::playlists::create(&mut db, &playlist, user_db_id, &[])?;
        let pt =
            db.transaction_mut(|t| lyra_db::playlists::add_track(t, playlist_db_id, track_db_id))?;
        let track = lyra_db::tracks::get_by_id(&db, track_db_id)?
            .ok_or_else(|| anyhow!("track missing after insert"))?;
        let chains = TrackChains::of(&db, [&track])?;

        let response = build_track_response(
            &db,
            chains.response(track),
            track_db_id,
            pt.entry_id,
            pt.position,
            PlaylistInc {
                artists: true,
                ..PlaylistInc::TRACKS_ONLY
            },
            chains.availability(),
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
        visible_library: DbId,
        visible: [DbId; 3],
        hidden: DbId,
        release: DbId,
        authorization: String,
    }

    impl RequestWorld {
        async fn new() -> anyhow::Result<Self> {
            crate::plugins::testing::init_library_test_state(std::path::PathBuf::from(".")).await?;
            let world = STATE
                .db
                .write(|db| -> anyhow::Result<_> {
                    lyra_db::roles::ensure_builtin_roles(db)?;
                    let viewer = lyra_db::users::create(
                        db,
                        &lyra_db::fixtures::test_user("playlist-requests-viewer")?,
                    )?;
                    let other = lyra_db::users::create(
                        db,
                        &lyra_db::fixtures::test_user("playlist-requests-other")?,
                    )?;
                    let visible_library = lyra_db::test_db::insert_library(
                        db,
                        "Visible",
                        "/tmp/lyra-playlist-requests-visible",
                    )?;
                    let hidden_library = lyra_db::test_db::insert_library(
                        db,
                        "Hidden",
                        "/tmp/lyra-playlist-requests-hidden",
                    )?;
                    for user in [viewer, other] {
                        lyra_db::libraries::grant_access(
                            db,
                            user,
                            visible_library,
                            lyra_db::libraries::AccessKind::ReadWrite,
                        )?;
                    }
                    let mut visible = [DbId(0); 3];
                    for (index, track) in visible.iter_mut().enumerate() {
                        *track = insert_track(db, &format!("Visible {index}"))?;
                        place_track(db, visible_library, *track)?;
                    }
                    let hidden = insert_track(db, "Hidden")?;
                    place_track(db, hidden_library, hidden)?;
                    let release = insert_release(db, "Release")?;
                    connect(db, visible_library, release)?;
                    Ok(Self {
                        viewer,
                        other,
                        visible_library,
                        visible,
                        hidden,
                        release,
                        authorization: String::new(),
                    })
                })
                .await?;
            let session =
                crate::services::testing::create_session(world.viewer, Default::default()).await?;
            Ok(Self {
                authorization: format!("Bearer {}", session.token),
                ..world
            })
        }

        async fn public_id(&self, db_id: DbId) -> anyhow::Result<String> {
            STATE
                .db
                .read(|db| lyra_db::lookup::find_id_by_db_id(db, db_id))?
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
        async fn create(&self, request_id: Option<&str>) -> anyhow::Result<(String, DbId)> {
            let (status, body) = self
                .send(
                    "POST",
                    "/",
                    serde_json::json!({ "name": "Requested", "request_id": request_id }),
                )
                .await?;
            assert_eq!(status, StatusCode::CREATED, "{body}");
            let id = body["id"]
                .as_str()
                .ok_or_else(|| anyhow!("created playlist has no id: {body}"))?
                .to_string();
            let db_id = STATE
                .db
                .read(|db| lyra_db::lookup::find_node_id_by_id(db, &id))?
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
    async fn another_users_public_playlist_hides_the_ids_of_tracks_the_viewer_cannot_see()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let theirs = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let theirs = seed_playlist(db, world.other, "Theirs")?;
                let mut public = lyra_db::playlists::get_by_id(db, theirs)?.expect("playlist");
                public.is_public = Some(true);
                lyra_db::playlists::update(db, &public)?;
                lyra_db::playlists::add_tracks(
                    db,
                    theirs,
                    &[world.visible[0], world.hidden],
                    None,
                )?;
                Ok(theirs)
            })
            .await?;
        let [theirs, visible, hidden] = [
            world.public_id(theirs).await?,
            world.public_id(world.visible[0]).await?,
            world.public_id(world.hidden).await?,
        ];

        let (status, read) = world
            .send(
                "GET",
                &format!("/{theirs}?inc=tracks,artists,releases"),
                serde_json::Value::Null,
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        let (status, listed) = world
            .send("GET", "/?inc=tracks", serde_json::Value::Null)
            .await?;
        assert_eq!(status, StatusCode::OK);
        let listed = listed["items"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|item| item["id"] == theirs.as_str())
            .cloned()
            .ok_or_else(|| anyhow!("playlist not listed: {listed}"))?;

        for playlist in [&read, &listed] {
            let tracks = &playlist["tracks"];
            assert_eq!(entry_ids_of(tracks).len(), 2);
            assert!(entry_ids_of(tracks).iter().all(|id| !id.is_empty()));
            assert_eq!(tracks[0]["track"]["id"], visible.as_str());
            assert_eq!(tracks[1]["track"]["id"], "");
            assert_eq!(tracks[1]["track"]["title"], "unavailable");
            assert_eq!(tracks[0]["track"]["available"], true);
            assert_eq!(tracks[1]["track"]["available"], false);
            assert!(
                !playlist.to_string().contains(&hidden),
                "the hidden track's id leaks: {playlist}"
            );
        }
        let hidden_row = &read["tracks"][1];
        assert_eq!(hidden_row["artists"][0]["available"], false);
        assert_eq!(hidden_row["release"]["available"], false);
        Ok(())
    }

    #[tokio::test]
    async fn check_lists_the_callers_own_playlists_holding_each_track() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let [a, b, unheld] = world.visible;
        let (first, second, theirs) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let first = seed_playlist(db, world.viewer, "First")?;
                let second = seed_playlist(db, world.viewer, "Second")?;
                let theirs = seed_playlist(db, world.other, "Theirs")?;
                let mut public = lyra_db::playlists::get_by_id(db, theirs)?.expect("playlist");
                public.is_public = Some(true);
                lyra_db::playlists::update(db, &public)?;
                for (playlist, tracks) in [
                    (first, vec![a, b, a, world.hidden]),
                    (second, vec![a]),
                    (theirs, vec![a, b, unheld]),
                ] {
                    lyra_db::playlists::add_tracks(db, playlist, &tracks, None)?;
                }
                Ok((first, second, theirs))
            })
            .await?;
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

    /// An index build costs the whole catalog, so a playlist write must neither need one nor leave
    /// one to the next reader.
    #[tokio::test]
    async fn playlist_writes_keep_the_catalog_index() -> anyhow::Result<()> {
        use crate::services::catalog::index;

        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let mut track_ids = Vec::new();
        for track in world.visible {
            track_ids.push(world.public_id(track).await?);
        }
        let kept = STATE.db.read(|db| index::snapshot(db))?;
        let assert_kept = |write: &str| {
            let current = STATE.db.read(|db| index::current(db));
            assert!(
                current.is_some_and(|current| std::sync::Arc::ptr_eq(&current, &kept)),
                "{write} made the index stale"
            );
        };

        let (playlist, _) = world.create(None).await?;
        assert_kept("create");
        let tracks_uri = format!("/{playlist}/tracks");
        let (status, added) = world
            .send(
                "POST",
                &tracks_uri,
                serde_json::json!({ "track_ids": track_ids }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_kept("add");
        let entries = entry_ids_of(&added["items"]);
        for (item, track_id) in added["items"]
            .as_array()
            .into_iter()
            .flatten()
            .zip(&track_ids)
        {
            assert_eq!(item["track"]["id"], track_id.as_str());
            assert_eq!(item["track"]["available"], true);
        }

        for (method, uri, body, write) in [
            (
                "PATCH",
                format!("{tracks_uri}/{}", entries[0]),
                serde_json::json!({ "position": 2 }),
                "move",
            ),
            (
                "POST",
                format!("{tracks_uri}/remove"),
                serde_json::json!({ "entry_ids": [entries[1]] }),
                "remove",
            ),
            (
                "PATCH",
                format!("/{playlist}"),
                serde_json::json!({ "name": "Renamed" }),
                "update",
            ),
            (
                "DELETE",
                format!("/{playlist}"),
                serde_json::Value::Null,
                "delete",
            ),
        ] {
            let (status, body) = world.send(method, &uri, body).await?;
            assert!(status.is_success(), "{write}: {status} {body}");
            assert_kept(write);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_repeated_create_request_names_the_playlist_it_created() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let request_id = "create-request-0001";
        let (created, _) = world.create(Some(request_id)).await?;
        world.create(None).await?;
        world.create(None).await?;

        let retry = serde_json::json!({ "name": "Something else", "request_id": request_id });
        let already_created = (
            StatusCode::CONFLICT,
            serde_json::json!({
                "code": "playlist_already_created",
                "playlist_id": created,
                "revision": 1,
            }),
        );
        assert_eq!(
            world.send("POST", "/", retry.clone()).await?,
            already_created
        );
        assert_eq!(
            STATE
                .db
                .read(|db| lyra_db::playlists::owned_ids(db, world.viewer))?
                .len(),
            3,
            "the retry created nothing"
        );

        // Another user's request id is theirs alone.
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                playlists::create(
                    db,
                    &playlists::CreatePlaylistRequest {
                        user_db_id: world.other,
                        name: "Theirs".to_string(),
                        description: None,
                        is_public: Some(true),
                        created_at_ms: None,
                        updated_at_ms: None,
                        track_db_ids: Vec::new(),
                        request_id: Some(playlists::RequestId::parse(
                            "theirs-request-01".to_string(),
                        )?),
                    },
                )?;
                Ok(())
            })
            .await?;
        world.create(Some("theirs-request-01")).await?;

        // An update keeps the request, still answered with the revision the create left; a
        // delete frees it.
        let (status, renamed) = world
            .send(
                "PATCH",
                &format!("/{created}"),
                serde_json::json!({ "name": "Renamed", "description": "d" }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(renamed["revision"], 2);
        assert_eq!(
            world.send("POST", "/", retry.clone()).await?,
            already_created
        );
        let (status, _) = world
            .send("DELETE", &format!("/{created}"), serde_json::Value::Null)
            .await?;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (recreated, _) = world.create(Some(request_id)).await?;
        assert_ne!(recreated, created);

        for request_id in ["short", "has a space in it!", &"x".repeat(65)] {
            let (status, _) = world
                .send(
                    "POST",
                    "/",
                    serde_json::json!({ "name": "Bad", "request_id": request_id }),
                )
                .await?;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{request_id}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn an_add_does_not_tell_a_hidden_track_from_a_missing_one() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let visible = world.public_id(world.visible[0]).await?;
        let hidden = world.public_id(world.hidden).await?;
        let (_, playlist) = world.create(None).await?;

        let libraries =
            std::collections::HashSet::from([world.public_id(world.visible_library).await?]);
        let gone = lyra_db::nanoid();
        for candidate in [hidden, lyra_db::nanoid()] {
            let track_ids = [visible.clone(), candidate.clone(), gone.clone()];
            let added = STATE
                .db
                .write(|db| {
                    let viewer =
                        Principal::for_user(db, world.viewer, Vec::new(), libraries.clone());
                    anyhow::Ok(playlists::add_tracks_for_principal(
                        db, &viewer, playlist, &track_ids, None, None,
                    ))
                })
                .await?;
            let Err(playlists::PlaylistError::TrackNotFound(named)) = added else {
                panic!("the add must be refused");
            };
            assert_eq!(named, candidate, "a later id tells nothing of this one");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_repeated_add_request_returns_the_entries_it_still_holds() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let [a, b, c] = world.visible;
        let (fading, fading_release) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let fading = insert_track(db, "Fading")?;
                let release = place_track(db, world.visible_library, fading)?;
                Ok((fading, release))
            })
            .await?;
        let (playlist, playlist_db_id) = world.create(None).await?;
        let (elsewhere, _) = world.create(None).await?;
        let [a, b, c, fading_id, hidden] = [
            world.public_id(a).await?,
            world.public_id(b).await?,
            world.public_id(c).await?,
            world.public_id(fading).await?,
            world.public_id(world.hidden).await?,
        ];
        let tracks_uri = format!("/{playlist}/tracks");
        let add = |track_ids: &[&String], request_id: &str| serde_json::json!({ "track_ids": track_ids, "request_id": request_id });
        let (status, _) = world
            .send("POST", &tracks_uri, add(&[&b], "earlier-request-01"))
            .await?;
        assert_eq!(status, StatusCode::OK);

        let request_id = "add-request-000001";
        let (status, added) = world
            .send(
                "POST",
                &tracks_uri,
                add(&[&a, &c, &a, &fading_id], request_id),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(added["revision"], 3);
        let added = &added["items"];
        let added_entries = entry_ids_of(added);
        assert_eq!(added_entries.len(), 4);

        // The retry's payload is not compared, and the same request on another playlist adds.
        let (status, body) = world
            .send("POST", &tracks_uri, add(&[&hidden], request_id))
            .await?;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            body,
            serde_json::json!({ "code": "tracks_already_added", "revision": 3, "entries": added })
        );
        let (status, _) = world
            .send(
                "POST",
                &format!("/{elsewhere}/tracks"),
                add(&[&a], request_id),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);

        // A removed entry, a deleted track and one made hidden leave the rest, renumbered, and
        // the retry still answers with the revision the add left.
        let (status, removed) = world
            .send(
                "POST",
                &format!("{tracks_uri}/remove"),
                serde_json::json!({ "entry_ids": [added_entries[0]] }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(removed["revision"], 4);
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::metadata::cascade_remove_entities(db, &[world.visible[2]])?;
                assert_eq!(
                    lyra_db::playlists::revision(db, playlist_db_id)?,
                    5,
                    "deleting a held track changes the playlist"
                );
                assert!(lyra_db::graph::remove_edges_between(
                    db,
                    world.visible_library,
                    fading_release
                )?);
                Ok(())
            })
            .await?;
        let (status, body) = world
            .send("POST", &tracks_uri, add(&[&a, &c, &a], request_id))
            .await?;
        assert_eq!(
            status,
            StatusCode::CONFLICT,
            "a deleted track still gets the 409"
        );
        assert_eq!(
            body["revision"], 3,
            "the revision the add left, not the current one"
        );
        assert_eq!(
            STATE
                .db
                .read(|db| lyra_db::playlists::revision(db, playlist_db_id))?,
            5,
            "the retry changes nothing"
        );
        let entries = &body["entries"];
        assert_eq!(entry_ids_of(entries)[0], added_entries[2]);
        let mut renumbered = added[2].clone();
        renumbered["position"] = 1.into();
        assert_eq!(entries[0], renumbered);
        assert_eq!(entries[1]["position"], 2);
        assert_eq!(entries[1]["track"]["id"], "");
        assert_eq!(entries[1]["track"]["title"], "unavailable");
        assert_eq!(entries[1]["track"]["available"], false);
        assert_eq!(entries.as_array().map(Vec::len), Some(2));

        // Once every entry is gone the request adds again.
        let (status, _) = world
            .send(
                "POST",
                &format!("{tracks_uri}/remove"),
                serde_json::json!({ "entry_ids": entry_ids_of(entries) }),
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        let (status, readded) = world
            .send("POST", &tracks_uri, add(&[&b], request_id))
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(readded["revision"], 7);
        assert_eq!(entry_ids_of(&readded["items"]).len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn add_requests_fail_format_checks_before_the_playlist_is_found() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let world = RequestWorld::new().await?;
        let (playlist, _) = world.create(None).await?;
        let track = world.public_id(world.visible[0]).await?;
        for (uri, body, expected) in [
            (
                "/missing-playlist/tracks".to_string(),
                serde_json::json!({ "track_ids": [track], "request_id": "bad" }),
                StatusCode::BAD_REQUEST,
            ),
            (
                "/missing-playlist/tracks".to_string(),
                serde_json::json!({ "track_ids": [] }),
                StatusCode::BAD_REQUEST,
            ),
            (
                "/missing-playlist/tracks".to_string(),
                serde_json::json!({ "track_ids": [track] }),
                StatusCode::NOT_FOUND,
            ),
            (
                format!("/{playlist}/tracks"),
                serde_json::json!({ "track_ids": ["missing-track"], "request_id": "add-request-000002" }),
                StatusCode::NOT_FOUND,
            ),
        ] {
            assert_eq!(
                world.send("POST", &uri, body.clone()).await?.0,
                expected,
                "{body}"
            );
        }
        assert_eq!(
            world
                .send(
                    "POST",
                    &format!("/{playlist}/tracks"),
                    serde_json::json!({ "track_ids": [track], "request_id": "add-request-000002" }),
                )
                .await?
                .0,
            StatusCode::OK,
            "a refused add leaves its request unused"
        );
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
        let (playlist, playlist_db_id) = world.create(None).await?;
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
        assert!(
            STATE
                .db
                .read(|db| lyra_db::playlists::get_by_id(db, playlist_db_id))?
                .is_some()
        );

        let (status, _) = world
            .send(
                "DELETE",
                &format!("/{playlist}?expected_revision=2"),
                serde_json::Value::Null,
            )
            .await?;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(
            STATE
                .db
                .read(|db| lyra_db::playlists::get_by_id(db, playlist_db_id))?
                .is_none()
        );

        let (guarded, guarded_db_id) = world.create(None).await?;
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
            STATE
                .db
                .read(|db| lyra_db::playlists::get_by_id(db, guarded_db_id))?
                .is_some(),
            "a malformed condition deletes nothing"
        );

        let (unconditional, _) = world.create(None).await?;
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
        let (public, private) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let public = seed_playlist(db, world.other, "Public")?;
                let mut stored = lyra_db::playlists::get_by_id(db, public)?.expect("playlist");
                stored.is_public = Some(true);
                lyra_db::playlists::update(db, &stored)?;
                let private = seed_playlist(db, world.other, "Private")?;
                Ok((public, private))
            })
            .await?;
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
