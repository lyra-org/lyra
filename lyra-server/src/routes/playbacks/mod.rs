// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

mod progress;
mod queue;
#[cfg(test)]
mod tests;

#[cfg(test)]
use agdb::DbId;
#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::{
    Json,
    Router,
    extract::{
        Path,
        Query,
    },
    http::{
        HeaderMap,
        StatusCode,
    },
    routing::{
        get,
        post,
    },
};
use lyra_db::nanoid;
use serde::{
    Deserialize,
    Serialize,
};

use crate::routes::request::bearer_credential;
use crate::{
    routes::{
        self,
        AppError,
        deserialize_inc,
        responses::PageResponse,
    },
    services::STATE,
    services::{
        auth::{
            Principal,
            require_auth,
            require_principal,
        },
        playback_sessions::{
            self as sessions,
            PlaybackMutation,
            dispatch_evicted_updates,
            dispatch_playback_update,
        },
        playbacks::{
            self,
            PlaybackError,
            QueueSnapshot,
        },
        remote::{
            connections::{
                self as remote_connections,
                Connection,
                UserConnection,
            },
            handoffs as remote_handoffs,
            registry as remote_registry,
        },
    },
};
use lyra_db::PlaybackState;

#[cfg(feature = "docgen")]
use crate::services::listens::PLAY_ID_DESCRIPTION;
#[cfg(feature = "docgen")]
use crate::services::playback_sessions::{
    COUNTS_AS_LISTEN_DESCRIPTION,
    RATE_DESCRIPTION,
    live_window_description,
    reported_context_expiry_description,
};

#[cfg(feature = "docgen")]
const POSITION_MS_DESCRIPTION: &str = "Position in the current track. A position past the duration, this report's or else the stored one, reads as the end.";

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct PlaybackCreateRequest {
    #[serde(flatten)]
    queue: QueueSnapshot,
    #[cfg_attr(feature = "docgen", schemars(description = PLAY_ID_DESCRIPTION))]
    play_id: String,
    #[serde(default)]
    #[cfg_attr(feature = "docgen", schemars(description = POSITION_MS_DESCRIPTION))]
    position_ms: Option<u64>,
    duration_ms: Option<u64>,
    state: Option<PlaybackState>,
    #[cfg_attr(feature = "docgen", schemars(description = RATE_DESCRIPTION))]
    rate: Option<f64>,
    #[cfg_attr(feature = "docgen", schemars(description = COUNTS_AS_LISTEN_DESCRIPTION))]
    counts_as_listen: Option<bool>,
    connection_session_key: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize, Default)]
struct PlaybackQuery {
    #[serde(default)]
    active: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
    #[serde(flatten)]
    page: routes::PageQuery,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize, Default)]
struct PlaybackDetailQuery {
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct CurrentPlaybackResponse {
    track_id: String,
    play_id: String,
    position_ms: u64,
    duration_ms: Option<u64>,
    state: PlaybackState,
    /// Playback speed as a multiple of normal speed.
    rate: f64,
    /// Whether the play may count as a listen, as the report that started it declared.
    counts_as_listen: bool,
    played_ms: u64,
    updated_at: String,
    /// The position now: `position_ms` advanced while playing, at its rate, by the time since it was
    /// reported, within the duration.
    effective_position_ms: u64,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct PlaybackResponse {
    id: String,
    user_id: String,
    queue_revision: Option<u64>,
    current: Option<CurrentPlaybackResponse>,
    /// The client of the current track's play, given even when `current` is left out because its
    /// track is hidden from the caller or gone.
    client_name: Option<String>,
    /// The plugin that reported that play; null for Lyra's own clients.
    plugin_id: Option<String>,
    created_at: String,
    updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    controller: Option<Option<Connection>>,
}

/// A 409 of the playback endpoints, told apart by `code`.
#[derive(Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
enum PlaybackConflict {
    QueueRevisionConflict(QueueRevisionConflict),
    PlayConflict(PlayConflict),
    PlaybackAlreadyCreated(PlaybackAlreadyCreated),
    PlaybackLimitReached,
    QueueUnavailable,
    QueueRevisionExhausted,
    HandoffRefused(HandoffRefused),
    HandoffFailed,
}

impl From<PlaybackConflict> for AppError {
    fn from(conflict: PlaybackConflict) -> Self {
        Self::json_conflict(
            serde_json::to_value(conflict).expect("playback conflict must serialize"),
        )
    }
}

/// The queue is at `current_revision`, not the `expected_revision` the request named.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct QueueRevisionConflict {
    expected_revision: u64,
    current_revision: u64,
}

/// The play already has a track session other than the current one, such as one a later play
/// replaced.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct PlayConflict {
    play_id: String,
}

/// The play already created a playback, which `playback_id` names.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct PlaybackAlreadyCreated {
    play_id: String,
    playback_id: String,
}

/// The report's `handoff_token` can't be claimed, for the reason `message` gives.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct HandoffRefused {
    message: String,
}

/// The 409 bodies of a create, told apart by `code`.
#[cfg(feature = "docgen")]
#[derive(schemars::JsonSchema)]
#[serde(tag = "code", rename_all = "snake_case")]
#[expect(dead_code, reason = "describes the response schema only")]
enum PlaybackCreateConflict {
    PlayConflict(PlayConflict),
    PlaybackAlreadyCreated(PlaybackAlreadyCreated),
    PlaybackLimitReached,
}

/// The 409 bodies of a queue read, told apart by `code`.
#[cfg(feature = "docgen")]
#[derive(schemars::JsonSchema)]
#[serde(tag = "code", rename_all = "snake_case")]
#[expect(dead_code, reason = "describes the response schema only")]
enum QueueGetConflict {
    QueueRevisionConflict(QueueRevisionConflict),
    QueueUnavailable,
}

/// The 409 bodies of a queue replacement, told apart by `code`.
#[cfg(feature = "docgen")]
#[derive(schemars::JsonSchema)]
#[serde(tag = "code", rename_all = "snake_case")]
#[expect(dead_code, reason = "describes the response schema only")]
#[expect(clippy::enum_variant_names, reason = "the variants spell the codes")]
enum QueueReplaceConflict {
    QueueRevisionConflict(QueueRevisionConflict),
    QueueUnavailable,
    QueueRevisionExhausted,
}

/// The 409 bodies of a progress report, told apart by `code`.
#[cfg(feature = "docgen")]
#[derive(schemars::JsonSchema)]
#[serde(tag = "code", rename_all = "snake_case")]
#[expect(dead_code, reason = "describes the response schema only")]
enum PlaybackProgressConflict {
    QueueRevisionConflict(QueueRevisionConflict),
    QueueUnavailable,
    PlayConflict(PlayConflict),
    HandoffRefused(HandoffRefused),
    HandoffFailed,
}

#[derive(Clone, Copy, Default)]
struct PlaybackInc {
    controller: bool,
}

fn parse_inc(inc: Option<Vec<String>>) -> Result<PlaybackInc, AppError> {
    let values = routes::parse_inc_values(inc, &[("controller", &[])])?;
    Ok(PlaybackInc {
        controller: values.iter().any(|value| value == "controller"),
    })
}

fn now_ms() -> Result<u64, AppError> {
    Ok(sessions::now_ms()?)
}

fn require_play_id(play_id: &str) -> Result<(), AppError> {
    if crate::services::listens::is_play_id(play_id) {
        Ok(())
    } else {
        Err(AppError::bad_request(format!(
            "malformed play_id: {play_id}"
        )))
    }
}

fn connection_session_key(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

fn reporting_connection(
    principal: &Principal,
    session_key: Option<&str>,
) -> Option<playbacks::ReportingConnection> {
    connection_session_key(session_key).map(|session_key| playbacks::ReportingConnection {
        user_public_id: principal.user_public_id.clone(),
        session_key: session_key.to_string(),
    })
}

#[cfg(test)]
fn resolve_id(db: &impl lyra_db::DbAccess, db_id: DbId) -> anyhow::Result<String> {
    lyra_db::lookup::find_id_by_db_id(db, db_id)?
        .ok_or_else(|| anyhow::anyhow!("entity missing id for DbId {}", db_id.0))
}

fn current_to_response(
    current: &playbacks::CurrentSession,
    server_now_ms: u64,
) -> CurrentPlaybackResponse {
    let playback = &current.playback;
    CurrentPlaybackResponse {
        track_id: current.track_public_id.clone(),
        play_id: playback.play_id.clone(),
        position_ms: playback.position_ms,
        duration_ms: playback.duration_ms,
        state: playback.state,
        rate: sessions::rate_multiple(playback.rate_permille),
        counts_as_listen: playback.counts_as_listen,
        played_ms: playback.played_ms,
        updated_at: crate::services::timestamps::unix_ms_to_rfc3339_u64(playback.updated_at_ms),
        effective_position_ms: sessions::current_position_ms(playback, server_now_ms),
    }
}

fn playback_to_response(
    playback: &lyra_db::playbacks::Playback,
    current_session: Option<&playbacks::CurrentSession>,
    current_client: Option<&playbacks::PlayClient>,
    user_public_id: &str,
    current_ms: u64,
    inc: PlaybackInc,
    connections: &[UserConnection],
) -> PlaybackResponse {
    let controller = inc.controller.then(|| {
        remote_connections::controller(connections, &playback.id).map(UserConnection::resource)
    });
    let client = current_session
        .map(|current| playbacks::PlayClient::from(&current.playback))
        .or_else(|| current_client.cloned())
        .unwrap_or_default();
    PlaybackResponse {
        id: playback.id.clone(),
        user_id: user_public_id.to_string(),
        queue_revision: playback.queue().map(|queue| queue.revision),
        current: current_session.map(|current| current_to_response(current, current_ms)),
        client_name: client.client_name,
        plugin_id: client.plugin_id,
        created_at: crate::services::timestamps::unix_ms_to_rfc3339_u64(playback.created_at_ms),
        updated_at: crate::services::timestamps::unix_ms_to_rfc3339_u64(playback.updated_at_ms),
        controller,
    }
}

#[cfg(test)]
fn playback_is_active(
    current_session: Option<&playbacks::CurrentSession>,
    current_ms: u64,
) -> bool {
    current_session.is_some_and(|current| current.playback.is_live(current_ms))
}

fn map_playback_error(error: PlaybackError) -> AppError {
    match error {
        PlaybackError::InvalidQueue(message) => AppError::bad_request(message),
        PlaybackError::NotFound => AppError::not_found("playback not found"),
        PlaybackError::QueueUnavailable => PlaybackConflict::QueueUnavailable.into(),
        PlaybackError::RevisionConflict {
            expected_revision,
            current_revision,
        } => revision_conflict(expected_revision, current_revision),
        PlaybackError::RevisionExhausted => PlaybackConflict::QueueRevisionExhausted.into(),
        PlaybackError::LimitReached => PlaybackConflict::PlaybackLimitReached.into(),
        PlaybackError::Session(sessions::PlaybackServiceError::PlayConflict(play_id)) => {
            PlaybackConflict::PlayConflict(PlayConflict { play_id }).into()
        }
        PlaybackError::AlreadyCreated {
            play_id,
            playback_id,
        } => PlaybackConflict::PlaybackAlreadyCreated(PlaybackAlreadyCreated {
            play_id,
            playback_id,
        })
        .into(),
        PlaybackError::Session(error) => error.into(),
        PlaybackError::Database(error) => anyhow::Error::from(error).into(),
        PlaybackError::Internal(error) => error.into(),
    }
}

fn revision_conflict(expected_revision: u64, current_revision: u64) -> AppError {
    PlaybackConflict::QueueRevisionConflict(QueueRevisionConflict {
        expected_revision,
        current_revision,
    })
    .into()
}

fn require_queue_revision(playback: &lyra_db::playbacks::Playback) -> Result<u64, AppError> {
    playback
        .queue()
        .map(|queue| queue.revision)
        .ok_or_else(|| map_playback_error(PlaybackError::QueueUnavailable))
}

fn require_revision(expected_revision: u64, current_revision: u64) -> Result<(), AppError> {
    if expected_revision == current_revision {
        Ok(())
    } else {
        Err(revision_conflict(expected_revision, current_revision))
    }
}

fn resolve_visible_playback(
    db: &impl DbAccess,
    principal: &Principal,
    id: &str,
    current_ms: u64,
) -> Result<playbacks::PlaybackDetail, AppError> {
    let playback_db_id = lyra_db::lookup::find_node_id_by_id(db, id)?
        .ok_or_else(|| AppError::not_found(format!("playback not found: {id}")))?;
    playbacks::get_visible_detail(db, playback_db_id, principal, current_ms)
        .map_err(map_playback_error)?
        .ok_or_else(|| AppError::not_found(format!("playback not found: {id}")))
}

fn resolve_owned_playback_projection(
    db: &impl DbAccess,
    principal: &Principal,
    id: &str,
    current_ms: u64,
) -> Result<lyra_db::playbacks::PlaybackListProjection, AppError> {
    let playback_db_id = lyra_db::lookup::find_node_id_by_id(db, id)?
        .ok_or_else(|| AppError::not_found(format!("playback not found: {id}")))?;
    playbacks::get_owned_projection(db, playback_db_id, principal.require(db)?, current_ms)
        .map_err(map_playback_error)?
        .ok_or_else(|| AppError::not_found(format!("playback not found: {id}")))
}

async fn list_playbacks(
    headers: HeaderMap,
    Query(query): Query<PlaybackQuery>,
) -> Result<Json<PageResponse<PlaybackResponse>>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;
    let inc = parse_inc(query.inc)?;
    let active_only = query.active.unwrap_or(false);
    let page_request = query.page.resolve();
    let current_ms = now_ms()?;
    let snapshots = if inc.controller {
        Some(remote_registry::list_user_connections(&principal.user_public_id).await)
    } else {
        None
    };
    let (connections, page) = STATE.db.read(|db| -> Result<_, AppError> {
        let connections = snapshots
            .map(|snapshots| remote_connections::join(db, &principal, snapshots, current_ms))
            .transpose()
            .map_err(map_playback_error)?
            .unwrap_or_default();
        let mut projections =
            playbacks::list_visible_projections(db, &principal, active_only, current_ms)
                .map_err(map_playback_error)?;
        projections.sort_by(|left, right| {
            right
                .updated_at_ms
                .cmp(&left.updated_at_ms)
                .then_with(|| left.id.cmp(&right.id))
        });
        let page = page_request
            .slice(projections)
            .try_map_items(|projections| {
                let mut records = Vec::with_capacity(projections.len());
                for projection in projections {
                    if let Some(record) =
                        playbacks::get_visible_detail(db, projection.db_id, &principal, current_ms)?
                    {
                        records.push(record);
                    }
                }
                Ok::<_, playbacks::PlaybackError>(records)
            })
            .map_err(map_playback_error)?;
        Ok((connections, page))
    })?;
    Ok(Json(page.map(|record| {
        playback_to_response(
            &record.playback,
            record.current_session.as_ref(),
            record.current_client.as_ref(),
            &principal.user_public_id,
            current_ms,
            inc,
            &connections,
        )
    })))
}

async fn create_playback(
    headers: HeaderMap,
    Json(request): Json<PlaybackCreateRequest>,
) -> Result<(StatusCode, Json<PlaybackResponse>), AppError> {
    let auth = require_auth(bearer_credential(&headers)).await?;
    require_play_id(&request.play_id)?;
    let rate_permille = request.rate.map(sessions::rate_permille).transpose()?;
    let current_ms = now_ms()?;
    let mut writer = STATE.db.writer().await;
    let report = writer.write_outside_catalog(|db| -> Result<_, AppError> {
        auth.principal.require(db)?;
        playbacks::create_playback(
            db,
            &auth.principal,
            playbacks::CreatePlaybackRequest {
                id: nanoid(),
                play_id: request.play_id,
                client_name: auth.client_name,
                queue: request.queue,
                mutation: PlaybackMutation {
                    position_ms: request.position_ms,
                    duration_ms: request.duration_ms,
                    state: request.state.or(Some(PlaybackState::Playing)),
                    rate_permille,
                    counts_as_listen: request.counts_as_listen,
                },
                now_ms: current_ms,
                reporting_connection: reporting_connection(
                    &auth.principal,
                    request.connection_session_key.as_deref(),
                ),
            },
        )
        .map_err(map_playback_error)
    })?;
    let update = report.finish(&mut writer);
    drop(writer);
    let response = playback_to_response(
        &update.playback,
        Some(&playbacks::CurrentSession::from(&update.session)),
        None,
        &auth.principal.user_public_id,
        current_ms,
        PlaybackInc::default(),
        &[],
    );
    dispatch_playback_update(&update.session, update.event);
    dispatch_evicted_updates(update.evicted_playbacks);
    Ok((StatusCode::CREATED, Json(response)))
}

async fn get_playback(
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<PlaybackDetailQuery>,
) -> Result<Json<PlaybackResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;
    let inc = parse_inc(query.inc)?;
    let current_ms = now_ms()?;
    let snapshots = if inc.controller {
        Some(remote_registry::list_user_connections(&principal.user_public_id).await)
    } else {
        None
    };
    let (record, connections) = STATE.db.read(|db| -> Result<_, AppError> {
        let record = resolve_visible_playback(db, &principal, &id, current_ms)?;
        let connections = snapshots
            .map(|snapshots| remote_connections::join(db, &principal, snapshots, current_ms))
            .transpose()
            .map_err(map_playback_error)?
            .unwrap_or_default();
        Ok((record, connections))
    })?;
    Ok(Json(playback_to_response(
        &record.playback,
        record.current_session.as_ref(),
        record.current_client.as_ref(),
        &principal.user_public_id,
        current_ms,
        inc,
        &connections,
    )))
}

async fn delete_playback(
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;
    let current_ms = now_ms()?;
    let mut writer = STATE.db.writer().await;
    let deleted = writer.write_outside_catalog(|db| -> Result<_, AppError> {
        let record = resolve_owned_playback_projection(db, &principal, &id, current_ms)?;
        playbacks::delete(db, record.db_id).map_err(map_playback_error)
    })?;
    if let Some(deleted) = deleted {
        deleted.finish().await;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(feature = "docgen")]
fn create_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Create playback").description(
        "Creates a durable user-owned playback with the complete initial queue at revision 1. The playback keeps the `play_id` it was created with for its whole life, and a create repeating that `play_id`, such as a retry after a lost response, gets a `playback_already_created` 409 whose `playback_id` names the playback, before the queue or the playback limit is checked. A `play_id` that otherwise already has a track session gets a `play_conflict` 409, and a user with as many playbacks as they may keep a `playback_limit_reached` 409.",
    )
    .response::<409, Json<PlaybackCreateConflict>>()
}

#[cfg(feature = "docgen")]
fn list_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List playbacks").description(
        concat!(
            "Returns `{ items, total, offset }` for the authenticated user's playback contexts, including plugin-reported playback, ordered by most recently updated. `active=true` keeps only playbacks whose current session is live. ",
            live_window_description!(),
            " ",
            reported_context_expiry_description!(),
            " Of queue-backed playbacks, a user keeps the 100 most recently updated inactive ones, and older inactive ones are removed. `client_name` and `plugin_id` name the client and plugin of the current track's play. A queue-backed playback whose current track the caller can no longer see is listed without `current`, though still with those; `GET /queue` gives what of its queue is playable. A null `queue_revision` means there is no server-managed queue. `inc=controller` includes the WebSocket connection driving each playback as `controller`, or `null` when none is. `offset` and `limit` page through the list as it is at each request; `limit` defaults to 100 and is capped at 500."
        ),
    )
}

#[cfg(feature = "docgen")]
fn detail_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get playback").description("Returns a playback context using the same representation as the collection. A stopped current session may remain visible until the context expires or is deleted.")
}

#[cfg(feature = "docgen")]
fn delete_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Delete playback").description(
        "Deletes the durable playback aggregate. Listens recorded from its plays are kept.",
    )
}

pub(super) fn me_playback_routes() -> Router {
    Router::new()
        .route("/", get(list_playbacks).post(create_playback))
        .route("/{id}", get(get_playback).delete(delete_playback))
        .route(
            "/{id}/queue",
            get(queue::get_queue).put(queue::replace_queue),
        )
        .route("/{id}/progress", post(progress::report_progress))
}

#[cfg(feature = "docgen")]
pub(super) fn me_playback_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::{
        get_with,
        post_with,
    };

    aide::axum::ApiRouter::new()
        .api_route(
            "/",
            get_with(list_playbacks, list_docs).post_with(create_playback, create_docs),
        )
        .api_route(
            "/{id}",
            get_with(get_playback, detail_docs).delete_with(delete_playback, delete_docs),
        )
        .api_route(
            "/{id}/queue",
            get_with(queue::get_queue, queue::get_queue_docs)
                .put_with(queue::replace_queue, queue::replace_queue_docs),
        )
        .api_route(
            "/{id}/progress",
            post_with(progress::report_progress, progress::progress_docs),
        )
}
