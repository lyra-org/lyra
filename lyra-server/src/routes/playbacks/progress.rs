// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use super::*;
use crate::routes::request::bearer_credential;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
pub(super) struct PlaybackProgressRequest {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Exact queue revision installed by the reporting client.")
    )]
    pub(super) queue_revision: u64,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Current track ID; when present it must match the queue item.")
    )]
    pub(super) track_id: Option<String>,
    #[cfg_attr(feature = "docgen", schemars(description = PLAY_ID_DESCRIPTION))]
    pub(super) play_id: String,
    #[cfg_attr(feature = "docgen", schemars(description = POSITION_MS_DESCRIPTION))]
    pub(super) position_ms: Option<u64>,
    pub(super) duration_ms: Option<u64>,
    pub(super) state: Option<PlaybackState>,
    #[cfg_attr(feature = "docgen", schemars(description = RATE_DESCRIPTION))]
    pub(super) rate: Option<f64>,
    #[cfg_attr(feature = "docgen", schemars(description = COUNTS_AS_LISTEN_DESCRIPTION))]
    pub(super) counts_as_listen: Option<bool>,
    pub(super) connection_session_key: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Opaque token from a forwarded handoff_queue command. Exact progress from the designated target completes the handoff."
        )
    )]
    pub(super) handoff_token: Option<String>,
}

pub(super) async fn report_progress(
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<PlaybackProgressRequest>,
) -> Result<Json<PlaybackResponse>, AppError> {
    let auth = require_auth(bearer_credential(&headers)).await?;
    require_play_id(&request.play_id)?;
    let rate_permille = request.rate.map(sessions::rate_permille).transpose()?;
    let principal = &auth.principal;
    let current_ms = now_ms()?;
    let connection_session_key =
        connection_session_key(request.connection_session_key.as_deref()).map(str::to_string);
    if request.handoff_token.is_some() && connection_session_key.is_none() {
        return Err(AppError::bad_request(
            "connection_session_key is required with handoff_token",
        ));
    }
    // Held from the reads through the write, so nothing commits while the handoff is claimed.
    let mut writer = STATE.db.writer().await;
    let (user_db_id, record, current_track_db_id) = STATE.db.read(|db| -> Result<_, AppError> {
        let user_db_id = principal.require(db)?;
        let record = resolve_visible_playback(db, principal, &id, current_ms)?;
        require_revision(
            request.queue_revision,
            require_queue_revision(&record.playback)?,
        )?;
        if request.handoff_token.is_some()
            && request
                .state
                .or_else(|| {
                    record
                        .current_session
                        .as_ref()
                        .map(|current| current.playback.state)
                })
                .unwrap_or(PlaybackState::Playing)
                .is_terminal()
        {
            return Err(AppError::bad_request(
                "handoff progress must leave the current track session active",
            ));
        }

        let queue = playbacks::queue_from_playback(&record.playback).map_err(map_playback_error)?;
        let current_track_public_id = queue.current_track_id();
        let current_track_missing = || AppError::not_found("queue current track not found");
        let current_track_db_id = lyra_db::lookup::find_node_id_by_id(db, current_track_public_id)?
            .filter(|db_id| {
                lyra_db::tracks::get_by_id(db, *db_id)
                    .ok()
                    .flatten()
                    .is_some()
            })
            .ok_or_else(current_track_missing)?;
        crate::services::auth::access::require_entity_accessible(
            db,
            principal,
            current_track_db_id,
            current_track_missing,
        )?;
        if let Some(track_id) = request.track_id.as_deref()
            && track_id != current_track_public_id
        {
            return Err(AppError::bad_request(format!(
                "track_id {track_id} does not match queue current track {current_track_public_id}"
            )));
        }
        Ok((user_db_id, record, current_track_db_id))
    })?;

    let progress_claim = if let Some(handoff_token) = request.handoff_token.as_deref() {
        Some(
            remote_handoffs::claim_progress(
                handoff_token,
                &principal.user_public_id,
                connection_session_key
                    .as_deref()
                    .expect("handoff progress requires a connection session key"),
                &id,
                request.queue_revision,
            )
            .await
            .map_err(|message| PlaybackConflict::HandoffRefused(HandoffRefused { message }))?,
        )
    } else {
        None
    };

    let mutation = PlaybackMutation {
        position_ms: request.position_ms,
        duration_ms: request.duration_ms,
        state: request.state,
        rate_permille,
        counts_as_listen: request.counts_as_listen,
    };
    let update = writer
        .write_outside_catalog(|db| {
            playbacks::report_progress(
                db,
                playbacks::ReportProgressRequest {
                    playback_db_id: record.playback_db_id,
                    play_id: request.play_id,
                    user_db_id,
                    client_name: auth.client_name,
                    queue_revision: request.queue_revision,
                    current_track_db_id,
                    mutation,
                    now_ms: current_ms,
                    require_full_queue_access: request.handoff_token.is_some(),
                    // A handoff binds its target only once the handoff completes.
                    reporting_connection: if progress_claim.is_none() {
                        reporting_connection(principal, connection_session_key.as_deref())
                    } else {
                        None
                    },
                },
            )
            .map_err(map_playback_error)
        })
        .map(|report| report.finish(&mut writer));
    drop(writer);
    let update = match update {
        Ok(update) => update,
        Err(error) => {
            if let Some(progress_claim) = progress_claim {
                progress_claim.abort("handoff progress update failed").await;
            }
            return Err(error);
        }
    };
    let committed_progress = progress_claim.map(|claim| {
        claim.commit(remote_handoffs::AppliedProgress {
            user_public_id: principal.user_public_id.clone(),
            playback_db_id: record.playback_db_id,
            playback_public_id: update.playback.id.clone(),
            queue_revision: request.queue_revision,
            expected_session: update.session.playback.clone(),
        })
    });

    let response = playback_to_response(
        &update.playback,
        Some(&playbacks::CurrentSession::from(&update.session)),
        None,
        &principal.user_public_id,
        current_ms,
        PlaybackInc::default(),
        &[],
    );
    if let Some(displaced) = update
        .displaced_session
        .and_then(|displaced| displaced.update)
    {
        dispatch_playback_update(&displaced.playback, displaced.event);
    }
    sessions::dispatch_evicted_updates(update.evicted_playbacks);
    if let Some(committed_progress) = committed_progress
        && !committed_progress.finish().await
    {
        return Err(PlaybackConflict::HandoffFailed.into());
    }
    dispatch_playback_update(&update.session, update.event);
    Ok(Json(response))
}

#[cfg(feature = "docgen")]
pub(super) fn progress_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Report playback progress").description(
        "Reports track-scoped state against an exact queue revision of the stored queue, which may hold tracks `GET /api/me/playbacks/{id}/queue` leaves out; replace the queue with that answer first when it is `pruned`, as a stored current track that is gone or the caller can't see gets a 404, and a `track_id` other than the stored current track a 400. A `play_id` other than the current track session's starts a new session and pauses the replaced one at its last reported position; a `play_id` whose session was replaced gets a `play_conflict` 409 for as long as the server keeps that session (a few minutes after it goes idle), and so does the `play_id` of a queue a plugin saved, since resuming one starts a new play; a stale `queue_revision` gets a `queue_revision_conflict` 409. A target handling handoff_queue continues the command's `play_id`, or starts a new play when it gives none, and completes the handoff by including its opaque handoff_token and connection_session_key here after applying the queue. A playback without a server-managed queue gets a `queue_unavailable` 409. A handoff_token this report can't claim gets a `handoff_refused` 409, whose `message` says why, before anything changes. A `handoff_failed` 409 comes after the report was saved, so the report may still have taken effect: moved the position, started a track session and paused the one it replaced, or recorded a listen. The server then pauses the reported play only while it is still playing as the playback's current session at the same queue revision, unchanged since the report and driven by no connection.",
    )
    .response::<409, Json<PlaybackProgressConflict>>()
}
