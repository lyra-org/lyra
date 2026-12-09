// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

use super::*;
use crate::routes::request::bearer_credential;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
pub(super) struct QueueGetQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Require this exact queue revision, or receive 409.")
    )]
    pub(super) revision: Option<u64>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
pub(super) struct QueueReplaceRequest {
    pub(super) expected_revision: u64,
    #[serde(flatten)]
    pub(super) snapshot: QueueSnapshot,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize)]
pub(super) struct QueueResponse {
    pub(super) revision: u64,
    #[serde(flatten)]
    pub(super) snapshot: QueueSnapshot,
    /// Where to resume the current track: the current track session's position now when it plays
    /// that track, else 0, as it is once the track completed.
    pub(super) position_ms: u64,
    /// Whether the stored queue holds tracks missing or hidden from the caller, which this one
    /// leaves out. Progress reports go by the stored queue, so replace it with this one at
    /// `revision` before reporting.
    pub(super) pruned: bool,
}

impl From<playbacks::PlayableQueue> for QueueResponse {
    fn from(queue: playbacks::PlayableQueue) -> Self {
        Self {
            revision: queue.revision,
            snapshot: queue.snapshot,
            position_ms: queue.position_ms,
            pruned: queue.pruned,
        }
    }
}

fn playable_queue(
    db: &impl DbAccess,
    user_db_id: agdb::DbId,
    playback: &lyra_db::playbacks::Playback,
    id: &str,
    current_ms: u64,
) -> Result<QueueResponse, AppError> {
    playbacks::playable_queue(
        db,
        user_db_id,
        crate::services::auth::access::PlaylistView::Role,
        playback,
        current_ms,
    )
    .map_err(map_playback_error)?
    .map(QueueResponse::from)
    .ok_or_else(|| AppError::not_found(format!("playback not found: {id}")))
}

pub(super) async fn get_queue(
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<QueueGetQuery>,
) -> Result<Json<QueueResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;
    let current_ms = now_ms()?;
    let queue = STATE.db.read(|db| -> Result<_, AppError> {
        let user_db_id = principal.require(db)?;
        let record = resolve_visible_playback(db, &principal, &id, current_ms)?;
        if let Some(revision) = query.revision {
            require_revision(revision, require_queue_revision(&record.playback)?)?;
        }
        playable_queue(db, user_db_id, &record.playback, &id, current_ms)
    })?;
    Ok(Json(queue))
}

pub(super) async fn replace_queue(
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<QueueReplaceRequest>,
) -> Result<Json<QueueResponse>, AppError> {
    let principal = require_principal(bearer_credential(&headers)).await?;
    let current_ms = now_ms()?;
    let mut writer = STATE.db.writer().await;
    let (updated, response) = writer.write_outside_catalog(|db| -> Result<_, AppError> {
        let user_db_id = principal.require(db)?;
        let record = resolve_owned_playback_projection(db, &principal, &id, current_ms)?;
        require_revision(
            request.expected_revision,
            record
                .queue_revision
                .ok_or_else(|| map_playback_error(PlaybackError::QueueUnavailable))?,
        )?;
        let queue = playbacks::validate_queue(db, &principal, request.snapshot)
            .map_err(map_playback_error)?;
        let updated = playbacks::replace_queue(
            db,
            record.db_id,
            user_db_id,
            request.expected_revision,
            queue,
            current_ms,
        )
        .map_err(map_playback_error)?;
        let response = playable_queue(db, user_db_id, &updated.playback, &id, current_ms)?;
        Ok((updated, response))
    })?;
    updated.announce_recorded_listen();
    remote_handoffs::fail_for_playback_revision(&id, require_queue_revision(&updated.playback)?)
        .await;
    if let Some(detached) = updated.detached_session.as_ref() {
        crate::services::playbacks::bindings::clear_session(
            detached.playback_session_id,
            &detached.playback_session_public_id,
        );
    }
    let detached_update = updated
        .detached_session
        .as_ref()
        .and_then(|detached| detached.update.clone());
    drop(writer);
    if let Some(detached_update) = detached_update {
        dispatch_playback_update(&detached_update.playback, detached_update.event);
    }
    Ok(Json(response))
}

#[cfg(feature = "docgen")]
pub(super) fn get_queue_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get playback queue").description(
        "Returns the latest queue as the caller can play it, with `position_ms` to resume its current track from. Tracks missing or hidden from the caller are left out, of `unshuffled_track_ids` too; when that drops the current track, the next track kept becomes current, else the last one before it, from its start. A queue left with no track is not found. The revision is the stored queue's, which progress reports go by: when `pruned` is true, replace the queue with the one returned at its `revision` before reporting progress, and report a current track it changed under a new `play_id`. A handoff needs no such replacement: handing off a queue that holds tracks the user can't play stores this queue as its next revision first, and hands that revision off. A track hidden after the handoff starts can still leave its target a `pruned` queue, which it cannot complete the handoff with, as replacing the queue fails it. Pass `revision` to require an exact revision for handoff; another revision gets a `queue_revision_conflict` 409. A playback without a server-managed queue gets a `queue_unavailable` 409.",
    )
    .response::<409, Json<QueueGetConflict>>()
}

#[cfg(feature = "docgen")]
pub(super) fn replace_queue_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Replace playback queue").description(
        "Atomically replaces the full queue when `expected_revision` matches and increments the server-controlled revision. A queue without `unshuffled_track_ids` is unshuffled, and one without `source` plays from none. Returns the queue as `GET` does. Another `expected_revision` gets a `queue_revision_conflict` 409, a playback without a server-managed queue a `queue_unavailable` 409, and a queue whose revision can go no higher a `queue_revision_exhausted` 409.",
    )
    .response::<409, Json<QueueReplaceConflict>>()
}
