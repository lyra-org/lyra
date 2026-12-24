// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::{
    DbAccess,
    Writer,
};

use std::collections::{
    HashMap,
    HashSet,
};

use agdb::DbId;
use serde::{
    Deserialize,
    Serialize,
};

use crate::services::{
    auth::{
        Principal,
        access,
    },
    catalog::sight,
    playback_sessions,
};

mod active;
pub(crate) mod bindings;
mod removal;
mod reported;
mod reporting;
mod saved;
pub(crate) mod socket_claims;
pub(crate) mod source;

pub(crate) use active::list_active;
pub(crate) use removal::{
    delete,
    sweep_retained,
};
pub(crate) use reported::{
    ReportOutcome,
    ReportedPlaybackRequest,
    expire_all_lapsed,
    pause_after_socket_close,
    report_reported_playback,
};
pub(crate) use reporting::{
    WrittenReport,
    cleanup_evicted_playbacks,
    pause_disconnected_connection,
};
pub(crate) use saved::{
    SaveQueueRequest,
    latest_playable,
    remove_saved_queue,
    save_queue,
};

pub(crate) const QUEUE_ITEM_HARD_CAP: usize = 1_000;
pub(crate) use lyra_db::playbacks::{
    QueueSource,
    RepeatMode,
};

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueueSnapshot {
    /// The tracks in play order, with repeats; already shuffled when `unshuffled_track_ids` is set.
    pub(crate) track_ids: Vec<String>,
    /// 0-based index of the current track in `track_ids`.
    pub(crate) current_index: u64,
    pub(crate) repeat_mode: RepeatMode,
    /// The order of `track_ids` before shuffling, set exactly while the queue is shuffled and null
    /// otherwise. It holds the ids of `track_ids`, each as many times, in the order turning shuffle
    /// off returns to. The server never shuffles a queue; clients send both orders.
    #[serde(default)]
    pub(crate) unshuffled_track_ids: Option<Vec<String>>,
    /// What the queue plays from, for clients to show. `playlist`, `release`, `artist`, `genre` and
    /// `label` name an entity by its public `id`, which a write needs to exist and be visible to
    /// the caller; `favorites`, `search` and `mix` take no `id`. A write without one stores none.
    /// A read gives null once the entity is gone or hidden from the caller, without setting
    /// `pruned`.
    #[serde(default)]
    pub(crate) source: Option<QueueSource>,
}

impl QueueSnapshot {
    #[cfg(test)]
    pub(crate) fn single(track_id: String) -> Self {
        Self {
            track_ids: vec![track_id],
            current_index: 0,
            repeat_mode: RepeatMode::None,
            unshuffled_track_ids: None,
            source: None,
        }
    }

    pub(crate) fn current_track_id(&self) -> &str {
        &self.track_ids[self.current_index as usize]
    }
}

pub(crate) fn queue_from_playback(
    playback: &lyra_db::playbacks::Playback,
) -> Result<QueueSnapshot, PlaybackError> {
    let stored = playback.queue().ok_or(PlaybackError::QueueUnavailable)?;
    let queue = QueueSnapshot {
        track_ids: stored.track_ids.clone(),
        current_index: stored.current_index,
        repeat_mode: stored.repeat_mode,
        unshuffled_track_ids: stored.unshuffled_track_ids.clone(),
        source: stored.source.clone(),
    };
    let current_index = usize::try_from(queue.current_index).ok();
    if queue.track_ids.is_empty()
        || queue.track_ids.len() > QUEUE_ITEM_HARD_CAP
        || current_index.is_none_or(|index| index >= queue.track_ids.len())
        || !stored.has_valid_unshuffled_order()
    {
        return Err(PlaybackError::Internal(anyhow::anyhow!(
            "playback {} has invalid stored queue shape",
            playback.id
        )));
    }
    Ok(queue)
}

#[derive(Clone, Debug)]
pub(crate) struct PlaybackDetail {
    pub(crate) playback_db_id: DbId,
    pub(crate) playback: lyra_db::playbacks::Playback,
    pub(crate) current_session: Option<CurrentSession>,
    /// The client of the current session, kept when its track is hidden from the reader or gone
    /// and `current_session` with it.
    pub(crate) current_client: Option<PlayClient>,
}

/// The client that started a play, and the plugin that reported it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PlayClient {
    pub(crate) client_name: Option<String>,
    pub(crate) plugin_id: Option<String>,
}

impl From<&lyra_db::PlaybackSession> for PlayClient {
    fn from(session: &lyra_db::PlaybackSession) -> Self {
        Self {
            client_name: session.client_name.clone(),
            plugin_id: session.plugin_id.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CurrentSession {
    pub(crate) track_db_id: DbId,
    pub(crate) track_public_id: String,
    pub(crate) playback: lyra_db::PlaybackSession,
}

impl From<&playback_sessions::PlaybackRecord> for CurrentSession {
    fn from(record: &playback_sessions::PlaybackRecord) -> Self {
        Self {
            track_db_id: record.track_db_id,
            track_public_id: record.track_public_id.clone(),
            playback: record.playback.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ValidatedQueue {
    pub(crate) snapshot: QueueSnapshot,
    pub(crate) current_track_db_id: DbId,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum PlaybackError {
    #[error("{0}")]
    InvalidQueue(String),
    #[error("playback not found")]
    NotFound,
    #[error("playback has no server-managed queue")]
    QueueUnavailable,
    #[error("queue revision conflict: expected {expected_revision}, current {current_revision}")]
    RevisionConflict {
        expected_revision: u64,
        current_revision: u64,
    },
    #[error("queue revision exhausted")]
    RevisionExhausted,
    #[error("playback limit reached")]
    LimitReached,
    /// The user already has a playback created with this play.
    #[error("play {play_id} already created playback {playback_id}")]
    AlreadyCreated {
        play_id: String,
        playback_id: String,
    },
    #[error(transparent)]
    Session(#[from] playback_sessions::PlaybackServiceError),
    #[error(transparent)]
    Database(#[from] agdb::DbError),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

pub(crate) struct PlaybackUpdate {
    pub(crate) playback: lyra_db::playbacks::Playback,
    pub(crate) session: playback_sessions::PlaybackRecord,
    /// The previous play's session, paused because a new play replaced it.
    pub(crate) displaced_session: Option<DetachedSession>,
    pub(crate) event: String,
}

/// The connection of Lyra's own client that reports a playback, which then drives it.
pub(crate) struct ReportingConnection {
    pub(crate) user_public_id: String,
    pub(crate) session_key: String,
}

impl ReportingConnection {
    fn bind(&self, playback_id: &str, session: &playback_sessions::PlaybackRecord, now_ms: u64) {
        bindings::bind_current(
            &bindings::ConnectionKey::new(&self.user_public_id, &self.session_key),
            playback_id,
            session.playback_session_id,
            &session.playback,
            now_ms,
        );
    }
}

pub(crate) struct CreatePlaybackRequest {
    pub(crate) id: String,
    pub(crate) play_id: String,
    pub(crate) client_name: Option<String>,
    pub(crate) queue: QueueSnapshot,
    pub(crate) mutation: playback_sessions::PlaybackMutation,
    pub(crate) now_ms: u64,
    pub(crate) reporting_connection: Option<ReportingConnection>,
}

pub(crate) struct ReportProgressRequest {
    pub(crate) playback_db_id: DbId,
    pub(crate) play_id: String,
    pub(crate) user_db_id: DbId,
    pub(crate) client_name: Option<String>,
    pub(crate) queue_revision: u64,
    pub(crate) current_track_db_id: DbId,
    pub(crate) mutation: playback_sessions::PlaybackMutation,
    pub(crate) now_ms: u64,
    pub(crate) require_full_queue_access: bool,
    pub(crate) reporting_connection: Option<ReportingConnection>,
}

pub(crate) struct CompensateProgressRequest {
    pub(crate) playback_db_id: DbId,
    pub(crate) playback_public_id: String,
    pub(crate) user_db_id: DbId,
    pub(crate) queue_revision: u64,
    pub(crate) expected_session: lyra_db::PlaybackSession,
    pub(crate) now_ms: u64,
}

/// Fails with [`PlaybackError::AlreadyCreated`] when the user has a playback created with
/// `play_id`.
fn require_play_creates_no_playback(
    db: &impl lyra_db::DbAccess,
    user_db_id: DbId,
    play_id: &str,
) -> Result<(), PlaybackError> {
    let Some(playback_db_id) =
        lyra_db::playbacks::find_created_by_play_id(db, user_db_id, play_id)?
    else {
        return Ok(());
    };
    let playback = lyra_db::playbacks::get_by_id(db, playback_db_id)?
        .ok_or_else(|| anyhow::anyhow!("playback created by play {play_id} vanished"))?;
    Err(PlaybackError::AlreadyCreated {
        play_id: play_id.to_string(),
        playback_id: playback.id,
    })
}

/// Creates `principal`'s playback of the queue, which it must see. A user who
/// has a playback created with the same play gets [`PlaybackError::AlreadyCreated`], before the
/// queue or the playback limit is checked.
pub(crate) fn create_playback(
    db: &mut impl lyra_db::OutsideCatalogMut,
    principal: &Principal,
    request: CreatePlaybackRequest,
) -> Result<WrittenReport, PlaybackError> {
    let CreatePlaybackRequest {
        id,
        play_id,
        client_name,
        queue,
        mutation,
        now_ms,
        reporting_connection,
    } = request;
    let transition = {
        let user_db_id = principal.require(db).map_err(anyhow::Error::from)?;
        require_play_creates_no_playback(db, user_db_id, &play_id)?;
        let ValidatedQueue {
            snapshot,
            current_track_db_id,
        } = validate_queue(db, principal, queue)?;
        if lyra_db::playbacks::count_for_user_up_to_limit(db, user_db_id)?
            >= lyra_db::playbacks::MAX_PLAYBACKS_PER_USER
        {
            return Err(PlaybackError::LimitReached);
        }
        let mut playback = lyra_db::playbacks::Playback {
            db_id: None,
            id,
            source: lyra_db::playbacks::PlaybackSource::Queue(lyra_db::playbacks::Queue {
                revision: 1,
                track_ids: snapshot.track_ids,
                current_index: snapshot.current_index,
                repeat_mode: snapshot.repeat_mode,
                unshuffled_track_ids: snapshot.unshuffled_track_ids,
                source: snapshot.source,
            }),
            created_play_id: Some(play_id.clone()),
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        };
        let session = playback_sessions::start_playback(
            db,
            playback_sessions::StartPlaybackRequest {
                play_id,
                track_db_id: current_track_db_id,
                user_db_id,
                client_name,
                plugin_id: None,
                mutation,
                now_ms,
                active_event: playback_sessions::ActiveEvent::Started,
            },
        )?;
        let playback_db_id = lyra_db::playbacks::insert(
            db,
            &playback,
            user_db_id,
            session.playback.playback_session_id,
        )?;
        playback.db_id = Some(playback_db_id);
        reporting::Transition {
            playback,
            session,
            displaced_session: None,
        }
    };
    Ok(WrittenReport::new(transition, reporting_connection, now_ms))
}

pub(crate) fn report_progress(
    db: &mut impl lyra_db::OutsideCatalogMut,
    request: ReportProgressRequest,
) -> Result<WrittenReport, PlaybackError> {
    let ReportProgressRequest {
        playback_db_id,
        play_id,
        user_db_id,
        client_name,
        queue_revision,
        current_track_db_id,
        mutation,
        now_ms,
        require_full_queue_access,
        reporting_connection,
    } = request;

    let transition = {
        if lyra_db::playbacks::get_owner_id(db, playback_db_id)? != Some(user_db_id) {
            return Err(PlaybackError::NotFound);
        }
        let mut playback =
            lyra_db::playbacks::get_by_id(db, playback_db_id)?.ok_or(PlaybackError::NotFound)?;
        let current_revision = playback
            .queue()
            .ok_or(PlaybackError::QueueUnavailable)?
            .revision;
        if current_revision != queue_revision {
            return Err(PlaybackError::RevisionConflict {
                expected_revision: queue_revision,
                current_revision,
            });
        }
        let queue = queue_from_playback(&playback)?;
        if require_full_queue_access
            && !tracks_accessible_to_user(db, user_db_id, &queue.track_ids)?
        {
            return Err(PlaybackError::NotFound);
        }
        if lyra_db::lookup::find_node_id_by_id(db, queue.current_track_id())?
            != Some(current_track_db_id)
        {
            return Err(PlaybackError::Internal(anyhow::anyhow!(
                "playback {} current queue track changed during progress",
                playback.id
            )));
        }

        let current = match lyra_db::playbacks::get_current_session_id(db, playback_db_id)? {
            Some(session_id) => lyra_db::playback_sessions::get_by_id(db, session_id)?
                .map(|session| (session_id, session)),
            None => None,
        };
        let (session, displaced_session) = match current {
            Some((_, current))
                if current.play_id == play_id && saved::is_saved_session(&current) =>
            {
                return Err(PlaybackError::Session(
                    playback_sessions::PlaybackServiceError::PlayConflict(play_id),
                ));
            }
            Some((session_id, current)) if saved::is_saved_session(&current) => {
                lyra_db::playback_sessions::delete(db, session_id)?;
                let session = start_progress_session(
                    db,
                    &play_id,
                    current_track_db_id,
                    user_db_id,
                    client_name,
                    mutation,
                    now_ms,
                )?;
                lyra_db::playbacks::link_current_session(
                    db,
                    playback_db_id,
                    session.playback.playback_session_id,
                    now_ms,
                )?;
                (session, None)
            }
            Some((_, current)) if current.play_id == play_id => {
                let session = playback_sessions::report_playback(
                    db,
                    playback_sessions::ReportPlaybackRequest {
                        user_db_id,
                        mutation,
                        now_ms,
                        active_event: playback_sessions::ActiveEvent::Progress,
                    },
                    current,
                )?;
                if session.playback.track_db_id != current_track_db_id {
                    return Err(PlaybackError::Internal(anyhow::anyhow!(
                        "playback {} current session does not match its queue",
                        playback.id
                    )));
                }
                lyra_db::playbacks::touch(db, playback_db_id, now_ms)?;
                (session, None)
            }
            current => {
                let displaced_session = match current {
                    Some((session_id, current)) => Some(DetachedSession {
                        playback_session_id: session_id,
                        playback_session_public_id: current.id.clone(),
                        update: playback_sessions::pause_playback(db, current, user_db_id, now_ms)?,
                    }),
                    None => None,
                };
                let session = start_progress_session(
                    db,
                    &play_id,
                    current_track_db_id,
                    user_db_id,
                    client_name,
                    mutation,
                    now_ms,
                )?;
                lyra_db::playbacks::link_current_session(
                    db,
                    playback_db_id,
                    session.playback.playback_session_id,
                    now_ms,
                )?;
                (session, displaced_session)
            }
        };

        playback.updated_at_ms = now_ms;
        reporting::Transition {
            playback,
            session,
            displaced_session,
        }
    };
    Ok(WrittenReport::new(transition, reporting_connection, now_ms))
}

/// Starts the session of a play a progress report begins, playing unless it says otherwise.
fn start_progress_session(
    t: &mut impl lyra_db::OutsideCatalogMut,
    play_id: &str,
    track_db_id: DbId,
    user_db_id: DbId,
    client_name: Option<String>,
    mutation: playback_sessions::PlaybackMutation,
    now_ms: u64,
) -> Result<playback_sessions::TransactionPlaybackUpdate, PlaybackError> {
    if mutation
        .state
        .is_some_and(lyra_db::PlaybackState::is_terminal)
    {
        return Err(PlaybackError::Session(
            playback_sessions::PlaybackServiceError::BadRequest(
                "cannot create a current track session with terminal state".to_string(),
            ),
        ));
    }
    Ok(playback_sessions::start_playback(
        t,
        playback_sessions::StartPlaybackRequest {
            play_id: play_id.to_string(),
            track_db_id,
            user_db_id,
            client_name,
            plugin_id: None,
            mutation: playback_sessions::PlaybackMutation {
                state: mutation.state.or(Some(lyra_db::PlaybackState::Playing)),
                ..mutation
            },
            now_ms,
            active_event: playback_sessions::ActiveEvent::Started,
        },
    )?)
}

pub(crate) fn compensate_failed_handoff_progress(
    db: &mut impl lyra_db::OutsideCatalogMut,
    request: CompensateProgressRequest,
) -> Result<Option<WrittenReport>, PlaybackError> {
    let CompensateProgressRequest {
        playback_db_id,
        playback_public_id,
        user_db_id,
        queue_revision,
        expected_session,
        now_ms,
    } = request;
    let playback_session_id = expected_session.db_id.ok_or_else(|| {
        PlaybackError::Internal(anyhow::anyhow!(
            "handoff compensation session is missing its database ID"
        ))
    })?;
    let Some(compensated) = bindings::with_no_current_binding_for_session(
        playback_session_id,
        &expected_session.id,
        || {
            let Some(mut playback) = current_handoff_playback(
                db,
                playback_db_id,
                &playback_public_id,
                queue_revision,
                user_db_id,
                &expected_session,
            )?
            else {
                return Ok::<_, PlaybackError>(None);
            };
            if !matches!(
                expected_session.state,
                lyra_db::PlaybackState::Playing | lyra_db::PlaybackState::Buffering
            ) {
                return Ok(None);
            }
            let Some(session) = playback_sessions::pause_playback(
                db,
                expected_session.clone(),
                user_db_id,
                now_ms,
            )?
            else {
                return Ok(None);
            };
            playback.updated_at_ms = session.playback.playback.updated_at_ms;
            lyra_db::playbacks::touch(db, playback_db_id, playback.updated_at_ms)?;
            Ok(Some(reporting::Transition {
                playback,
                session,
                displaced_session: None,
            }))
        },
    ) else {
        return Ok(None);
    };
    Ok(compensated?.map(|transition| WrittenReport::new(transition, None, now_ms)))
}

pub(crate) fn current_handoff_playback(
    db: &impl lyra_db::DbAccess,
    playback_db_id: DbId,
    playback_public_id: &str,
    queue_revision: u64,
    user_db_id: DbId,
    expected_session: &lyra_db::PlaybackSession,
) -> Result<Option<lyra_db::playbacks::Playback>, PlaybackError> {
    let Some(playback_session_id) = expected_session.db_id else {
        return Ok(None);
    };
    if lyra_db::playbacks::get_owner_id(db, playback_db_id)? != Some(user_db_id) {
        return Ok(None);
    }
    let Some(playback) = lyra_db::playbacks::get_by_id(db, playback_db_id)? else {
        return Ok(None);
    };
    if playback.id != playback_public_id
        || playback.queue().map(|queue| queue.revision) != Some(queue_revision)
        || lyra_db::playbacks::get_current_session_id(db, playback_db_id)?
            != Some(playback_session_id)
    {
        return Ok(None);
    }
    if lyra_db::playback_sessions::get_by_id(db, playback_session_id)?.as_ref()
        != Some(expected_session)
    {
        return Ok(None);
    }
    Ok(Some(playback))
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum HandoffValidationError {
    #[error("playback not found")]
    NotFound,
    #[error("playback is owned by another user")]
    WrongOwner,
    #[error("playback has no server-managed queue")]
    QueueUnavailable,
    #[error("queue revision conflict: expected {expected_revision}, current {current_revision}")]
    RevisionConflict {
        expected_revision: u64,
        current_revision: u64,
    },
    #[error("playback queue is no longer accessible")]
    Inaccessible,
    /// A stopped or completed play isn't handed off; resuming it starts a new play.
    #[error("playback is not playing")]
    NotPlaying,
    #[error(transparent)]
    Database(#[from] agdb::DbError),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

fn get_current_session(
    db: &impl lyra_db::DbAccess,
    playback_session_id: DbId,
) -> Result<Option<CurrentSession>, PlaybackError> {
    let Some(playback) = lyra_db::playback_sessions::get_by_id(db, playback_session_id)? else {
        return Ok(None);
    };
    let Some(track_db_id) = lyra_db::playback_sessions::get_track_id(db, playback_session_id)?
    else {
        return Ok(None);
    };
    if lyra_db::tracks::get_by_id(db, track_db_id)?.is_none() {
        return Ok(None);
    }
    let Some(track_public_id) = lyra_db::lookup::find_id_by_db_id(db, track_db_id)? else {
        return Ok(None);
    };
    Ok(Some(CurrentSession {
        track_db_id,
        track_public_id,
        playback,
    }))
}

fn detail_from_playback(
    db: &impl DbAccess,
    playback: lyra_db::playbacks::Playback,
) -> Result<PlaybackDetail, PlaybackError> {
    let playback_db_id = playback
        .db_id
        .ok_or_else(|| anyhow::anyhow!("persisted playback missing db_id"))?;
    let (current_session, current_client) =
        match lyra_db::playbacks::get_current_session_id(db, playback_db_id)? {
            Some(session_id) => (
                get_current_session(db, session_id)?,
                lyra_db::playback_sessions::get_by_id(db, session_id)?
                    .as_ref()
                    .map(PlayClient::from),
            ),
            None => (None, None),
        };
    Ok(PlaybackDetail {
        playback_db_id,
        playback,
        current_session,
        current_client,
    })
}

pub(crate) fn get_owned_detail(
    db: &impl DbAccess,
    playback_db_id: DbId,
    user_db_id: DbId,
    now_ms: u64,
) -> Result<Option<PlaybackDetail>, PlaybackError> {
    if lyra_db::playbacks::get_owner_id(db, playback_db_id)? != Some(user_db_id) {
        return Ok(None);
    }
    let Some(playback) = lyra_db::playbacks::get_by_id(db, playback_db_id)? else {
        return Ok(None);
    };
    if playback.is_reported()
        && lyra_db::playbacks::is_reported_lapsed(
            db,
            playback_db_id,
            playback.updated_at_ms,
            now_ms,
        )?
    {
        return Ok(None);
    }
    detail_from_playback(db, playback).map(Some)
}

pub(crate) fn get_visible_detail(
    db: &impl DbAccess,
    playback_db_id: DbId,
    principal: &Principal,
    now_ms: u64,
) -> Result<Option<PlaybackDetail>, PlaybackError> {
    let user_db_id = principal.require(db).map_err(anyhow::Error::from)?;
    let Some(mut detail) = get_owned_detail(db, playback_db_id, user_db_id, now_ms)? else {
        return Ok(None);
    };
    let is_admin = lyra_db::roles::has_admin_role(db, user_db_id)?;
    let accessible_library_ids = lyra_db::libraries::accessible_library_ids(db, user_db_id)?;
    if let Some(current) = detail.current_session.as_ref()
        && !track_accessible_in_scope(db, current.track_db_id, is_admin, &accessible_library_ids)?
    {
        // The queue of the caller's own playback still decides what is playable.
        if detail.playback.is_reported() {
            return Ok(None);
        }
        detail.current_session = None;
    }
    Ok(Some(detail))
}

pub(crate) fn get_owned_projection(
    db: &impl DbAccess,
    playback_db_id: DbId,
    user_db_id: DbId,
    now_ms: u64,
) -> Result<Option<lyra_db::playbacks::PlaybackListProjection>, PlaybackError> {
    if lyra_db::playbacks::get_owner_id(db, playback_db_id)? != Some(user_db_id) {
        return Ok(None);
    }
    let Some(projection) = lyra_db::playbacks::get_projection_by_id(db, playback_db_id)? else {
        return Ok(None);
    };
    if projection.reported
        && lyra_db::playbacks::is_reported_lapsed(
            db,
            playback_db_id,
            projection.updated_at_ms,
            now_ms,
        )?
    {
        return Ok(None);
    }
    Ok(Some(projection))
}

pub(crate) fn list_visible_projections(
    db: &impl DbAccess,
    principal: &Principal,
    active_only: bool,
    now_ms: u64,
) -> Result<Vec<lyra_db::playbacks::PlaybackListProjection>, PlaybackError> {
    Ok(
        list_visible_projections_with_current(db, principal, active_only, now_ms)?
            .into_iter()
            .map(|(projection, _)| projection)
            .collect(),
    )
}

/// [`list_visible_projections`], each with the database id of its current track session.
pub(crate) fn list_visible_projections_with_current(
    db: &impl DbAccess,
    principal: &Principal,
    active_only: bool,
    now_ms: u64,
) -> Result<Vec<(lyra_db::playbacks::PlaybackListProjection, Option<DbId>)>, PlaybackError> {
    let user_db_id = principal.require(db).map_err(anyhow::Error::from)?;
    list_projections_with_current(db, user_db_id, user_db_id, active_only, now_ms)
}

/// The owner's playbacks, each with the database id of its current track session. A current track
/// the viewer can't see leaves out the playback, except the viewer's own queue-backed playback,
/// which is kept without its current session.
pub(crate) fn list_projections_with_current(
    db: &impl DbAccess,
    owner_db_id: DbId,
    viewer_db_id: DbId,
    active_only: bool,
    now_ms: u64,
) -> Result<Vec<(lyra_db::playbacks::PlaybackListProjection, Option<DbId>)>, PlaybackError> {
    let projections = lyra_db::playbacks::list_projections_for_user(db, owner_db_id)?;
    let projection_ids = projections
        .iter()
        .map(|projection| projection.db_id)
        .collect::<Vec<_>>();
    let current_ids = lyra_db::playbacks::current_session_ids(db, &projection_ids)?;
    let session_ids = current_ids.values().copied().collect::<Vec<_>>();
    let sessions =
        lyra_db::playback_sessions::get_list_projections_by_ids(db, session_ids.clone())?;
    let track_ids = lyra_db::playback_sessions::track_ids_for_sessions(db, &session_ids)?;
    let is_admin = lyra_db::roles::has_admin_role(db, viewer_db_id)?;
    let accessible_track_ids = if is_admin {
        HashSet::new()
    } else {
        let current_track_ids = track_ids.values().copied().collect::<Vec<_>>();
        let libraries = lyra_db::libraries::accessible_library_ids(db, viewer_db_id)?;
        crate::services::catalog::sight::entities_in_libraries(db, &libraries, &current_track_ids)?
    };
    let mut visible = Vec::with_capacity(projections.len());
    for projection in projections {
        let current = current_ids.get(&projection.db_id).and_then(|session_id| {
            sessions
                .get(session_id)
                .map(|session| (*session_id, session))
        });
        if projection.reported
            && lyra_db::playbacks::reported_lapsed(
                projection.updated_at_ms,
                current.map(|(_, session)| session),
                now_ms,
            )
        {
            continue;
        }
        let accessible = match current {
            Some((session_id, _)) => match track_ids.get(&session_id) {
                Some(track_db_id) => is_admin || accessible_track_ids.contains(track_db_id),
                None => true,
            },
            None => true,
        };
        let current = if accessible {
            current
        } else if owner_db_id == viewer_db_id && !projection.reported {
            None
        } else {
            continue;
        };
        if active_only
            && !current.is_some_and(|(session_id, current)| {
                track_ids.contains_key(&session_id) && current.is_live(now_ms)
            })
        {
            continue;
        }
        visible.push((projection, current.map(|(session_id, _)| session_id)));
    }
    Ok(visible)
}

pub(crate) fn validate_queue(
    db: &impl lyra_db::DbAccess,
    principal: &Principal,
    snapshot: QueueSnapshot,
) -> Result<ValidatedQueue, PlaybackError> {
    if snapshot.track_ids.is_empty() {
        return Err(PlaybackError::InvalidQueue(
            "track_ids cannot be empty".to_string(),
        ));
    }
    if snapshot.track_ids.len() > QUEUE_ITEM_HARD_CAP {
        return Err(PlaybackError::InvalidQueue(format!(
            "track_ids cap exceeded: {} > {QUEUE_ITEM_HARD_CAP}",
            snapshot.track_ids.len()
        )));
    }
    let current_index = usize::try_from(snapshot.current_index).map_err(|_| {
        PlaybackError::InvalidQueue(format!(
            "current_index {} is outside track_ids length {}",
            snapshot.current_index,
            snapshot.track_ids.len()
        ))
    })?;
    if current_index >= snapshot.track_ids.len() {
        return Err(PlaybackError::InvalidQueue(format!(
            "current_index {} is outside track_ids length {}",
            snapshot.current_index,
            snapshot.track_ids.len()
        )));
    }
    if let Some(unshuffled_track_ids) = &snapshot.unshuffled_track_ids
        && !lyra_db::playbacks::same_tracks(&snapshot.track_ids, unshuffled_track_ids)
    {
        return Err(PlaybackError::InvalidQueue(
            "unshuffled_track_ids must hold the ids of track_ids, each as many times".to_string(),
        ));
    }
    if let Some(source) = &snapshot.source {
        source::validate(db, principal, source)?;
    }

    if let Some(index) = snapshot
        .track_ids
        .iter()
        .position(|public_id| public_id.trim().is_empty())
    {
        return Err(PlaybackError::InvalidQueue(format!(
            "track_ids[{index}] cannot be blank"
        )));
    }
    let mut tracks = HashMap::new();
    for public_id in &snapshot.track_ids {
        if !tracks.contains_key(public_id.as_str())
            && let Some(track_db_id) = existing_track_db_id(db, public_id)?
        {
            tracks.insert(public_id.as_str(), track_db_id);
        }
    }
    let track_db_ids = tracks.values().copied().collect::<Vec<_>>();
    let visible = sight::accessible_entities(db, principal, &track_db_ids)?;
    // The first of either sort: naming a later missing track would tell that a hidden one exists.
    tracks.retain(|_, track_db_id| visible.contains(track_db_id));
    if let Some(public_id) = snapshot
        .track_ids
        .iter()
        .find(|public_id| !tracks.contains_key(public_id.as_str()))
    {
        return Err(PlaybackError::InvalidQueue(format!(
            "track not found: {public_id}"
        )));
    }

    let current_track_db_id = tracks[snapshot.track_ids[current_index].as_str()];
    Ok(ValidatedQueue {
        snapshot,
        current_track_db_id,
    })
}

/// Whether every one of these tracks exists and is visible to the user.
pub(crate) fn tracks_accessible_to_user(
    db: &impl lyra_db::DbAccess,
    user_db_id: DbId,
    track_ids: &[String],
) -> Result<bool, PlaybackError> {
    let is_admin = lyra_db::roles::has_admin_role(db, user_db_id)?;
    let accessible_library_ids = lyra_db::libraries::accessible_library_ids(db, user_db_id)?;
    for public_id in track_ids {
        if !track_id_accessible(db, public_id, is_admin, &accessible_library_ids)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The ids among `track_ids` of tracks that exist and are visible to the user, in order and with
/// repeats.
pub(crate) fn accessible_track_ids(
    db: &impl lyra_db::DbAccess,
    user_db_id: DbId,
    track_ids: &[String],
) -> Result<Vec<String>, PlaybackError> {
    let is_admin = lyra_db::roles::has_admin_role(db, user_db_id)?;
    let accessible_library_ids = lyra_db::libraries::accessible_library_ids(db, user_db_id)?;
    let mut accessible = Vec::with_capacity(track_ids.len());
    for public_id in track_ids {
        if track_id_accessible(db, public_id, is_admin, &accessible_library_ids)? {
            accessible.push(public_id.clone());
        }
    }
    Ok(accessible)
}

/// Whether the principal and every one of the users `user_ids` names can see every one of these
/// tracks, each through any of the libraries holding it. A user or track that doesn't exist makes
/// it false; no tracks are seen by anyone.
pub(crate) fn tracks_shareable(
    db: &impl lyra_db::DbAccess,
    principal_db_id: DbId,
    user_ids: &[String],
    track_ids: &[String],
) -> Result<bool, PlaybackError> {
    let mut user_db_ids = HashSet::with_capacity(user_ids.len() + 1);
    user_db_ids.insert(principal_db_id);
    for user_id in user_ids {
        let Some(user_db_id) = crate::services::auth::accounts::get_by_public_id(db, user_id)?
            .and_then(|user| user.db_id)
        else {
            return Ok(false);
        };
        user_db_ids.insert(user_db_id);
    }
    let mut restricted = Vec::with_capacity(user_db_ids.len());
    for user_db_id in user_db_ids {
        if !lyra_db::roles::has_admin_role(db, user_db_id)? {
            restricted.push(lyra_db::libraries::accessible_library_ids(db, user_db_id)?);
        }
    }

    let mut checked = HashSet::with_capacity(track_ids.len());
    for public_id in track_ids {
        if !checked.insert(public_id.as_str()) {
            continue;
        }
        let Some(track_db_id) = existing_track_db_id(db, public_id)? else {
            return Ok(false);
        };
        if restricted.is_empty() {
            continue;
        }
        let libraries = lyra_db::libraries::get_for_entity(db, track_db_id)?;
        if !restricted
            .iter()
            .all(|accessible_library_ids| libraries_in_scope(&libraries, accessible_library_ids))
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn existing_track_db_id(
    db: &impl lyra_db::DbAccess,
    public_id: &str,
) -> Result<Option<DbId>, PlaybackError> {
    let Some(track_db_id) = lyra_db::lookup::find_node_id_by_id(db, public_id)? else {
        return Ok(None);
    };
    Ok(lyra_db::tracks::get_by_id(db, track_db_id)?.map(|_| track_db_id))
}

fn track_id_accessible(
    db: &impl lyra_db::DbAccess,
    public_id: &str,
    is_admin: bool,
    accessible_library_ids: &HashSet<String>,
) -> Result<bool, PlaybackError> {
    let Some(track_db_id) = existing_track_db_id(db, public_id)? else {
        return Ok(false);
    };
    track_accessible_in_scope(db, track_db_id, is_admin, accessible_library_ids)
}

fn track_accessible_in_scope(
    db: &impl lyra_db::DbAccess,
    track_db_id: DbId,
    is_admin: bool,
    accessible_library_ids: &HashSet<String>,
) -> Result<bool, PlaybackError> {
    if is_admin {
        return Ok(true);
    }
    Ok(libraries_in_scope(
        &lyra_db::libraries::get_for_entity(db, track_db_id)?,
        accessible_library_ids,
    ))
}

/// Whether any of the libraries holding a track is among `accessible_library_ids`.
fn libraries_in_scope(
    libraries: &[lyra_db::Library],
    accessible_library_ids: &HashSet<String>,
) -> bool {
    libraries
        .iter()
        .any(|library| accessible_library_ids.contains(&library.id))
}

/// A queue as its reader can play it: its tracks the reader can see, with the position to resume
/// its current track from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PlayableQueue {
    pub(crate) revision: u64,
    pub(crate) snapshot: QueueSnapshot,
    pub(crate) position_ms: u64,
    /// Whether tracks were left out, so the snapshot differs from the stored queue.
    pub(crate) pruned: bool,
}

/// The playback's queue without the tracks missing or hidden from the user. When its current track
/// is dropped, the next track kept becomes current, else the last one before it, from its start.
/// The position is the current session's when that session plays the current track, and 0 once it
/// completed. The source is left out when the user doesn't see it, playlists through `playlists`.
/// `None` when no track is kept.
pub(crate) fn playable_queue(
    db: &impl lyra_db::DbAccess,
    user_db_id: DbId,
    playlists: access::PlaylistView,
    playback: &lyra_db::playbacks::Playback,
    now_ms: u64,
) -> Result<Option<PlayableQueue>, PlaybackError> {
    let playback_db_id = playback
        .db_id
        .ok_or_else(|| anyhow::anyhow!("persisted playback missing db_id"))?;
    let revision = playback
        .queue()
        .ok_or(PlaybackError::QueueUnavailable)?
        .revision;
    let queue = queue_from_playback(playback)?;
    let is_admin = lyra_db::roles::has_admin_role(db, user_db_id)?;
    let accessible_library_ids = lyra_db::libraries::accessible_library_ids(db, user_db_id)?;
    let mut playable = HashMap::<&str, Option<DbId>>::new();
    for public_id in &queue.track_ids {
        if playable.contains_key(public_id.as_str()) {
            continue;
        }
        let track_db_id = match lyra_db::lookup::find_node_id_by_id(db, public_id)? {
            Some(track_db_id)
                if lyra_db::tracks::get_by_id(db, track_db_id)?.is_some()
                    && track_accessible_in_scope(
                        db,
                        track_db_id,
                        is_admin,
                        &accessible_library_ids,
                    )? =>
            {
                Some(track_db_id)
            }
            _ => None,
        };
        playable.insert(public_id, track_db_id);
    }
    let stored_index = queue.current_index as usize;
    let kept = queue
        .track_ids
        .iter()
        .enumerate()
        .filter(|(_, id)| playable[id.as_str()].is_some())
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let Some(&current) = kept
        .iter()
        .find(|index| **index >= stored_index)
        .or_else(|| kept.last())
    else {
        return Ok(None);
    };
    let position_ms = if current == stored_index {
        let current_track_db_id = playable[queue.track_ids[current].as_str()];
        match lyra_db::playbacks::get_current_session_id(db, playback_db_id)? {
            Some(session_id)
                if lyra_db::playback_sessions::get_track_id(db, session_id)?
                    == current_track_db_id =>
            {
                lyra_db::playback_sessions::get_by_id(db, session_id)?
                    .filter(|session| session.state != lyra_db::PlaybackState::Completed)
                    .map_or(0, |session| {
                        playback_sessions::current_position_ms(&session, now_ms)
                    })
            }
            _ => 0,
        }
    } else {
        0
    };
    Ok(Some(PlayableQueue {
        revision,
        snapshot: QueueSnapshot {
            current_index: kept.iter().position(|index| *index == current).unwrap_or(0) as u64,
            track_ids: kept
                .iter()
                .map(|index| queue.track_ids[*index].clone())
                .collect(),
            repeat_mode: queue.repeat_mode,
            unshuffled_track_ids: queue.unshuffled_track_ids.map(|ids| {
                ids.into_iter()
                    .filter(|id| playable.get(id.as_str()).is_some_and(Option::is_some))
                    .collect()
            }),
            source: source::readable(db, user_db_id, playlists, queue.source)?,
        },
        position_ms,
        pruned: kept.len() != queue.track_ids.len(),
    }))
}

/// What handing a playback off takes, checked with nothing changed yet.
pub(crate) struct HandoffPlan {
    playback_db_id: DbId,
    user_db_id: DbId,
    revision: u64,
    /// The current play, which the target continues unless the playable queue drops its track.
    pub(crate) play_id: Option<String>,
    /// The playable queue to store first, when the stored one holds tracks the user can't play.
    playable: Option<ValidatedQueue>,
    now_ms: u64,
}

/// The queue a handoff hands over, as [`HandoffPlan::commit`] left it.
pub(crate) struct HandoffQueue {
    /// The revision the target reads and reports at.
    pub(crate) revision: u64,
    /// The current play, which the target continues; `None` when the target starts one.
    pub(crate) play_id: Option<String>,
    /// The playable queue stored in place of one holding tracks the user can't play.
    pub(crate) pruned: Option<ReplaceQueueUpdate>,
}

/// Checks that the playback can be handed off at `expected_revision`, changing nothing. A queue
/// holding tracks missing or hidden from the user is planned to be replaced, as its next revision,
/// by the one [`playable_queue`] gives, so the target reads a queue it can complete the handoff
/// with; a queue left with no track can't be handed off.
pub(crate) fn plan_handoff_queue(
    db: &impl lyra_db::DbAccess,
    user_db_id: DbId,
    playback_id: &str,
    expected_revision: u64,
    now_ms: u64,
) -> Result<HandoffPlan, HandoffValidationError> {
    let playback_db_id = lyra_db::lookup::find_node_id_by_id(db, playback_id)?
        .ok_or(HandoffValidationError::NotFound)?;
    let Some(playback) = lyra_db::playbacks::get_by_id(db, playback_db_id)? else {
        return Err(HandoffValidationError::NotFound);
    };
    if lyra_db::playbacks::get_owner_id(db, playback_db_id)? != Some(user_db_id) {
        return Err(HandoffValidationError::WrongOwner);
    }
    let current_revision = playback
        .queue()
        .ok_or(HandoffValidationError::QueueUnavailable)?
        .revision;
    if current_revision != expected_revision {
        return Err(HandoffValidationError::RevisionConflict {
            expected_revision,
            current_revision,
        });
    }
    let current = match lyra_db::playbacks::get_current_session_id(db, playback_db_id)? {
        Some(session_id) => lyra_db::playback_sessions::get_by_id(db, session_id)?,
        None => None,
    };
    if current
        .as_ref()
        .is_some_and(|session| session.state.is_terminal())
    {
        return Err(HandoffValidationError::NotPlaying);
    }
    let playable = playable_queue(
        db,
        user_db_id,
        access::PlaylistView::Role,
        &playback,
        now_ms,
    )
    .map_err(|error| HandoffValidationError::Internal(anyhow::anyhow!(error)))?
    .ok_or(HandoffValidationError::Inaccessible)?;
    let playable = if playable.pruned {
        let current_track_id =
            &playable.snapshot.track_ids[playable.snapshot.current_index as usize];
        let current_track_db_id = lyra_db::lookup::find_node_id_by_id(db, current_track_id)?
            .ok_or_else(|| anyhow::anyhow!("playable track {current_track_id} has no node"))?;
        Some(ValidatedQueue {
            snapshot: playable.snapshot,
            current_track_db_id,
        })
    } else {
        None
    };
    Ok(HandoffPlan {
        playback_db_id,
        user_db_id,
        revision: current_revision,
        play_id: current.map(|session| session.play_id),
        playable,
        now_ms,
    })
}

impl HandoffPlan {
    /// Stores the planned playable queue with `writer`, the turn the plan was checked under. When
    /// it drops the current track, that track's play is paused and detached as any queue
    /// replacement leaves it, and the target starts a new play.
    pub(crate) fn commit(self, writer: &mut Writer) -> Result<HandoffQueue, PlaybackError> {
        let handoff = writer.write_outside_catalog(|db| {
            let Some(playable) = self.playable else {
                return Ok(HandoffQueue {
                    revision: self.revision,
                    play_id: self.play_id,
                    pruned: None,
                });
            };
            let replaced = replace_queue(
                db,
                self.playback_db_id,
                self.user_db_id,
                self.revision,
                playable,
                self.now_ms,
            )?;
            Ok::<_, PlaybackError>(HandoffQueue {
                revision: replaced
                    .playback
                    .queue()
                    .ok_or(PlaybackError::QueueUnavailable)?
                    .revision,
                play_id: self.play_id.filter(|_| replaced.detached_session.is_none()),
                pruned: Some(replaced),
            })
        })?;
        if let Some(replaced) = &handoff.pruned {
            replaced.announce_recorded_listen();
        }
        Ok(handoff)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DetachedSession {
    pub(crate) playback_session_id: DbId,
    pub(crate) playback_session_public_id: String,
    pub(crate) update: Option<playback_sessions::TransactionPlaybackUpdate>,
}

impl DetachedSession {
    /// Announces the listen pausing the session recorded, if any; call right after commit.
    pub(crate) fn announce_recorded_listen(&self) {
        if let Some(update) = &self.update {
            update.announce_recorded_listen();
        }
    }
}

pub(crate) struct ReplaceQueueUpdate {
    pub(crate) playback: lyra_db::playbacks::Playback,
    pub(crate) detached_session: Option<DetachedSession>,
}

impl ReplaceQueueUpdate {
    /// Announces the listen detaching the current session recorded, if any; call right after
    /// commit.
    pub(crate) fn announce_recorded_listen(&self) {
        if let Some(detached) = &self.detached_session {
            detached.announce_recorded_listen();
        }
    }
}

fn replace_error(error: lyra_db::playbacks::ReplaceQueueError) -> PlaybackError {
    match error {
        lyra_db::playbacks::ReplaceQueueError::NotFound => PlaybackError::NotFound,
        lyra_db::playbacks::ReplaceQueueError::QueueUnavailable => PlaybackError::QueueUnavailable,
        lyra_db::playbacks::ReplaceQueueError::RevisionConflict {
            expected_revision,
            current_revision,
        } => PlaybackError::RevisionConflict {
            expected_revision,
            current_revision,
        },
        lyra_db::playbacks::ReplaceQueueError::RevisionExhausted => {
            PlaybackError::RevisionExhausted
        }
        lyra_db::playbacks::ReplaceQueueError::Database(error) => {
            PlaybackError::Internal(error.into())
        }
        lyra_db::playbacks::ReplaceQueueError::Internal(error) => PlaybackError::Internal(error),
    }
}

pub(crate) fn replace_queue(
    db: &mut impl lyra_db::OutsideCatalogMut,
    playback_db_id: DbId,
    user_db_id: DbId,
    expected_revision: u64,
    queue: ValidatedQueue,
    now_ms: u64,
) -> Result<ReplaceQueueUpdate, PlaybackError> {
    let ValidatedQueue {
        snapshot,
        current_track_db_id,
    } = queue;
    let (playback, detached_session) = {
        if lyra_db::playbacks::get_owner_id(db, playback_db_id)? != Some(user_db_id) {
            return Err(PlaybackError::NotFound);
        }
        let raw_session_id = lyra_db::playbacks::get_current_session_id(db, playback_db_id)?;
        let clear_current_session = match raw_session_id {
            Some(session_id) => {
                lyra_db::playback_sessions::get_track_id(db, session_id)?
                    != Some(current_track_db_id)
                    || lyra_db::playback_sessions::get_user_id(db, session_id)? != Some(user_db_id)
            }
            None => false,
        };
        let detached_session = if clear_current_session {
            match raw_session_id {
                Some(session_id) => match lyra_db::playback_sessions::get_by_id(db, session_id)? {
                    Some(session) if saved::is_saved_session(&session) => {
                        lyra_db::playback_sessions::delete(db, session_id)?;
                        None
                    }
                    Some(session) => {
                        let update = if lyra_db::playback_sessions::get_user_id(db, session_id)?
                            != Some(user_db_id)
                        {
                            None
                        } else if lyra_db::playback_sessions::get_track_id(db, session_id)?
                            .is_some()
                        {
                            playback_sessions::pause_playback(
                                db,
                                session.clone(),
                                user_db_id,
                                now_ms,
                            )?
                        } else {
                            playback_sessions::pause_trackless_playback(
                                db,
                                session.clone(),
                                user_db_id,
                                now_ms,
                            )?;
                            None
                        };
                        Some(DetachedSession {
                            playback_session_id: session_id,
                            playback_session_public_id: session.id,
                            update,
                        })
                    }
                    None => None,
                },
                None => None,
            }
        } else {
            None
        };
        let playback = lyra_db::playbacks::replace_queue(
            db,
            playback_db_id,
            lyra_db::playbacks::QueueReplacement {
                expected_revision,
                track_ids: snapshot.track_ids.clone(),
                current_index: snapshot.current_index,
                repeat_mode: snapshot.repeat_mode,
                unshuffled_track_ids: snapshot.unshuffled_track_ids.clone(),
                source: snapshot.source.clone(),
                updated_at_ms: now_ms,
                clear_current_session,
            },
        )
        .map_err(replace_error)?;
        (playback, detached_session)
    };
    Ok(ReplaceQueueUpdate {
        playback,
        detached_session,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use agdb::QueryBuilder;
    use lyra_db::DbAccessMut;
    use lyra_db::fixtures::{
        insert_track,
        test_user,
    };
    use lyra_db::test_db::new_test_db;
    use std::sync::atomic::{
        AtomicUsize,
        Ordering,
    };

    /// A test database shared as the server shares its own. Read or written directly, each write
    /// is its own commit, as on a database no [`lyra_db::DbAsync`] shares.
    pub(super) struct SharedTestDb(lyra_db::DbAsync);

    impl SharedTestDb {
        pub(super) fn new() -> anyhow::Result<Self> {
            Ok(Self(lyra_db::DbAsync::new(new_test_db()?)))
        }

        /// The turn to write, which no other write of a test holds.
        pub(super) fn writer(&self) -> Writer {
            self.0
                .try_writer()
                .expect("a test writes one write at a time")
        }

        /// Runs `write` as one write keeping the turn, then `finish` with what it wrote and the
        /// turn.
        pub(super) fn write_then<T, U>(
            &self,
            write: impl FnOnce(&mut lyra_db::DbWrite<'_, '_>) -> Result<T, PlaybackError>,
            finish: impl FnOnce(T, &Writer) -> U,
        ) -> Result<U, PlaybackError> {
            let mut writer = self.writer();
            let written = writer.write(write)?;
            Ok(finish(written, &writer))
        }
    }

    impl lyra_db::DbAccess for SharedTestDb {
        fn exec_wrapped(
            &self,
            query: &mut dyn lyra_db::WrappedQuery,
        ) -> Result<agdb::QueryResult, agdb::DbError> {
            self.0.read(|db| db.exec_wrapped(query))
        }
    }

    impl DbAccessMut for SharedTestDb {
        fn exec_mut<T: agdb::QueryMut>(
            &mut self,
            query: T,
        ) -> Result<agdb::QueryResult, agdb::DbError> {
            self.writer().write(|db| db.exec_mut(query))
        }
    }

    fn create(
        db: &SharedTestDb,
        principal: &Principal,
        request: CreatePlaybackRequest,
    ) -> Result<PlaybackUpdate, PlaybackError> {
        db.write_then(
            |db| create_playback(db, principal, request),
            WrittenReport::finish,
        )
    }

    fn report(
        db: &SharedTestDb,
        request: ReportProgressRequest,
    ) -> Result<PlaybackUpdate, PlaybackError> {
        db.write_then(|db| report_progress(db, request), WrittenReport::finish)
    }

    struct CountingDb<'a> {
        db: &'a dyn lyra_db::DbAccess,
        reads: AtomicUsize,
    }

    impl CountingDb<'_> {
        fn new(db: &dyn lyra_db::DbAccess) -> CountingDb<'_> {
            CountingDb {
                db,
                reads: AtomicUsize::new(0),
            }
        }

        fn reads(&self) -> usize {
            self.reads.load(Ordering::Relaxed)
        }
    }

    impl lyra_db::DbAccess for CountingDb<'_> {
        fn exec_wrapped(
            &self,
            query: &mut dyn lyra_db::WrappedQuery,
        ) -> Result<agdb::QueryResult, agdb::DbError> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.db.exec_wrapped(query)
        }
    }

    fn setup() -> anyhow::Result<(SharedTestDb, DbId, DbId, DbId, String, String)> {
        let mut db = SharedTestDb::new()?;
        let user_db_id = lyra_db::users::create(&mut db, &test_user("durable-playback")?)?;
        let first_track_db_id = insert_track(&mut db, "First")?;
        let second_track_db_id = insert_track(&mut db, "Second")?;
        let first_track_id = lyra_db::lookup::find_id_by_db_id(&db, first_track_db_id)?
            .expect("first track must have a public ID");
        let second_track_id = lyra_db::lookup::find_id_by_db_id(&db, second_track_db_id)?
            .expect("second track must have a public ID");
        Ok((
            db,
            user_db_id,
            first_track_db_id,
            second_track_db_id,
            first_track_id,
            second_track_id,
        ))
    }

    fn make_admin(db: &mut impl DbAccessMut, user_db_id: DbId) -> anyhow::Result<()> {
        lyra_db::roles::ensure_builtin_roles(db)?;
        lyra_db::roles::ensure_user_has_role(db, user_db_id, lyra_db::roles::BUILTIN_ADMIN_ROLE)
    }

    /// A listener granted one library, with two of its tracks and one track of a library they
    /// aren't granted.
    struct ScopedListener {
        db: SharedTestDb,
        user_db_id: DbId,
        visible_library_id: String,
        tracks: [(DbId, String); 2],
        hidden: (DbId, String),
    }

    fn scoped_listener() -> anyhow::Result<ScopedListener> {
        let mut db = SharedTestDb::new()?;
        let user_db_id = lyra_db::users::create(&mut db, &test_user("listener")?)?;
        let visible = lyra_db::test_db::insert_library(&mut db, "Visible", "/tmp/lyra-visible")?;
        let hidden = lyra_db::test_db::insert_library(&mut db, "Hidden", "/tmp/lyra-hidden")?;
        lyra_db::libraries::grant_access(
            &mut db,
            user_db_id,
            visible,
            lyra_db::libraries::AccessKind::ReadWrite,
        )?;
        let mut track = |library: DbId, title: &str| -> anyhow::Result<(DbId, String)> {
            let track_db_id = insert_track(&mut db, title)?;
            lyra_db::fixtures::place_track(&mut db, library, track_db_id)?;
            let public_id = lyra_db::lookup::find_id_by_db_id(&db, track_db_id)?
                .expect("track must have a public ID");
            Ok((track_db_id, public_id))
        };
        let tracks = [track(visible, "One")?, track(visible, "Two")?];
        let hidden = track(hidden, "Hidden")?;
        let visible_library_id = lyra_db::lookup::find_id_by_db_id(&db, visible)?.unwrap();
        Ok(ScopedListener {
            db,
            user_db_id,
            visible_library_id,
            tracks,
            hidden,
        })
    }

    /// Stores a queue-backed playback of `track_ids` whose current session plays `session_track`.
    pub(super) fn store_queue_playback(
        db: &mut impl DbAccessMut,
        user_db_id: DbId,
        track_ids: &[&str],
        current_index: u64,
        session_track: DbId,
        state: lyra_db::PlaybackState,
        position_ms: u64,
    ) -> anyhow::Result<lyra_db::playbacks::Playback> {
        let mut session = lyra_db::PlaybackSession {
            db_id: None,
            id: lyra_db::nanoid(),
            play_id: lyra_db::nanoid(),
            client_name: None,
            plugin_id: None,
            position_ms,
            duration_ms: None,
            played_ms: 0,
            last_position_ms: position_ms,
            last_position_at_ms: 1,
            latency_allowance_used_ms: 0,
            rate_permille: playback_sessions::NORMAL_RATE_PERMILLE,
            counts_as_listen: true,
            state,
            updated_at_ms: 1,
            live_until_ms: 0,
            created_at_ms: 1,
        };
        let playback = lyra_db::playbacks::Playback {
            db_id: None,
            id: lyra_db::nanoid(),
            source: lyra_db::playbacks::PlaybackSource::Queue(lyra_db::playbacks::Queue {
                revision: 3,
                track_ids: track_ids.iter().map(ToString::to_string).collect(),
                current_index,
                repeat_mode: RepeatMode::All,
                unshuffled_track_ids: None,
                source: None,
            }),
            created_at_ms: 1,
            updated_at_ms: 1,
            created_play_id: None,
        };
        let session_db_id =
            playback_sessions::insert_session(db, &mut session, session_track, user_db_id)?;
        let playback_db_id = lyra_db::playbacks::insert(db, &playback, user_db_id, session_db_id)?;
        Ok(lyra_db::playbacks::get_by_id(db, playback_db_id)?.expect("stored playback"))
    }

    #[test]
    fn repeated_queue_tracks_share_validation_queries() -> anyhow::Result<()> {
        let (db, user_db_id, first_track_db_id, _, first_track_id, _) = setup()?;
        let principal = Principal::from_parts(
            user_db_id,
            "user".to_string(),
            "user".to_string(),
            vec![lyra_db::Permission::Admin],
            None,
            HashSet::new(),
        );
        let single_db = CountingDb::new(&db);
        let single = validate_queue(
            &single_db,
            &principal,
            QueueSnapshot::single(first_track_id.clone()),
        )?;
        assert_eq!(single.current_track_db_id, first_track_db_id);

        let repeated_db = CountingDb::new(&db);
        let repeated = validate_queue(
            &repeated_db,
            &principal,
            QueueSnapshot {
                track_ids: vec![first_track_id; QUEUE_ITEM_HARD_CAP],
                current_index: (QUEUE_ITEM_HARD_CAP - 1) as u64,
                repeat_mode: RepeatMode::None,
                unshuffled_track_ids: None,
                source: None,
            },
        )?;
        assert_eq!(repeated.current_track_db_id, first_track_db_id);
        assert_eq!(
            repeated_db.reads(),
            single_db.reads(),
            "duplicate public IDs must reuse their validated track"
        );
        Ok(())
    }

    #[test]
    fn a_queue_with_a_hidden_track_is_refused_as_if_the_track_were_missing() -> anyhow::Result<()> {
        let listener = scoped_listener()?;
        let principal = Principal::from_parts(
            listener.user_db_id,
            "listener".to_string(),
            "listener".to_string(),
            Vec::new(),
            None,
            HashSet::from([listener.visible_library_id.clone()]),
        );
        let [(_, first), (second_db_id, second)] = &listener.tracks;
        let validate = |track_ids: &[&String]| {
            validate_queue(
                &listener.db,
                &principal,
                QueueSnapshot {
                    track_ids: track_ids.iter().map(ToString::to_string).collect(),
                    current_index: 1,
                    repeat_mode: RepeatMode::None,
                    unshuffled_track_ids: None,
                    source: None,
                },
            )
        };

        assert_eq!(
            validate(&[first, second])?.current_track_db_id,
            *second_db_id
        );
        for missing in [&listener.hidden.1, &lyra_db::nanoid()] {
            let Err(PlaybackError::InvalidQueue(message)) = validate(&[first, second, missing])
            else {
                panic!("the queue must be refused");
            };
            assert_eq!(message, format!("track not found: {missing}"));
        }

        let gone = lyra_db::nanoid();
        let blank = String::new();
        for candidate in [&listener.hidden.1, &lyra_db::nanoid()] {
            for (later, expected) in [
                (&gone, format!("track not found: {candidate}")),
                (&blank, "track_ids[2] cannot be blank".to_string()),
            ] {
                let Err(PlaybackError::InvalidQueue(message)) =
                    validate(&[first, candidate, later])
                else {
                    panic!("the queue must be refused");
                };
                assert_eq!(message, expected, "a later id tells nothing of this one");
            }
        }
        Ok(())
    }

    #[test]
    fn unshuffled_orders_must_hold_the_queues_tracks() -> anyhow::Result<()> {
        let (db, user_db_id, _, _, one, two) = setup()?;
        let principal = Principal::from_parts(
            user_db_id,
            "user".to_string(),
            "user".to_string(),
            vec![lyra_db::Permission::Admin],
            None,
            HashSet::new(),
        );
        let validate = |unshuffled: Option<&[&String]>| {
            validate_queue(
                &db,
                &principal,
                QueueSnapshot {
                    track_ids: vec![two.clone(), one.clone(), one.clone()],
                    current_index: 0,
                    repeat_mode: RepeatMode::None,
                    unshuffled_track_ids: unshuffled
                        .map(|ids| ids.iter().map(ToString::to_string).collect()),
                    source: None,
                },
            )
            .map(|validated| validated.snapshot.unshuffled_track_ids)
        };
        let invalid = |result: Result<_, PlaybackError>| {
            matches!(result, Err(PlaybackError::InvalidQueue(_)))
        };

        assert_eq!(
            validate(Some(&[&one, &one, &two]))?,
            Some(vec![one.clone(), one.clone(), two.clone()])
        );
        assert_eq!(validate(None)?, None);
        assert!(
            invalid(validate(Some(&[&one, &two, &two]))),
            "each id as many times"
        );
        assert!(invalid(validate(Some(&[&one, &two]))));
        assert!(invalid(validate(Some(&[&one, &one, &two, &two]))));
        assert!(invalid(validate(Some(&[]))));
        Ok(())
    }

    #[test]
    fn initial_reported_position_is_not_counted_as_observed_activity() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let (db, user_db_id, _, _, first_track_id, _) = setup()?;
        let principal = crate::services::testing::admin_principal(&db, user_db_id);
        let update = create(
            &db,
            &principal,
            CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: lyra_db::nanoid(),
                client_name: None,
                queue: QueueSnapshot::single(first_track_id),
                mutation: playback_sessions::PlaybackMutation {
                    position_ms: Some(30_000),
                    duration_ms: Some(100_000),
                    state: Some(lyra_db::PlaybackState::Playing),
                    ..playback_sessions::PlaybackMutation::default()
                },
                now_ms: 30_000,
                reporting_connection: None,
            },
        )?;
        assert_eq!(update.session.playback.played_ms, 0);
        assert!(
            lyra_db::listens::find_by_play_id(&db, user_db_id, &update.session.playback.play_id)?
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn a_play_creates_one_playback_whatever_a_repeat_asks_for() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let (db, user_db_id, _, _, track_id, _) = setup()?;
        let principal = crate::services::testing::admin_principal(&db, user_db_id);
        let play_id = lyra_db::nanoid();
        let request = |queue| CreatePlaybackRequest {
            id: lyra_db::nanoid(),
            play_id: play_id.clone(),
            client_name: None,
            queue,
            mutation: playback_sessions::PlaybackMutation::default(),
            now_ms: 1,
            reporting_connection: None,
        };
        let created = create(
            &db,
            &principal,
            request(QueueSnapshot::single(track_id.clone())),
        )?;

        for queue in [
            QueueSnapshot::single(track_id),
            QueueSnapshot {
                track_ids: Vec::new(),
                ..QueueSnapshot::single(String::new())
            },
        ] {
            match create(&db, &principal, request(queue)) {
                Err(PlaybackError::AlreadyCreated {
                    play_id: repeated,
                    playback_id,
                }) => assert_eq!(
                    (repeated, playback_id),
                    (play_id.clone(), created.playback.id.clone())
                ),
                other => panic!("a repeat creates nothing: {:?}", other.err()),
            }
        }
        assert_eq!(
            lyra_db::playbacks::count_for_user_up_to_limit(&db, user_db_id)?,
            1
        );
        Ok(())
    }

    #[test]
    fn a_play_continued_without_the_flag_keeps_counting_as_declared() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let (db, user_db_id, track_db_id, _, track_id, _) = setup()?;
        // A realistic time; listens need starts after 2010.
        let t0 = 1_800_000_000_000;
        let play_id = lyra_db::nanoid();
        let principal = crate::services::testing::admin_principal(&db, user_db_id);
        let created = create(
            &db,
            &principal,
            CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: play_id.clone(),
                client_name: None,
                queue: QueueSnapshot::single(track_id),
                mutation: playback_sessions::PlaybackMutation {
                    position_ms: Some(0),
                    state: Some(lyra_db::PlaybackState::Playing),
                    counts_as_listen: Some(false),
                    ..playback_sessions::PlaybackMutation::default()
                },
                now_ms: t0,
                reporting_connection: None,
            },
        )?;
        let playback_db_id = created.playback.db_id.expect("persisted playback");
        let progress = |counts_as_listen: Option<bool>, now_ms: u64| ReportProgressRequest {
            playback_db_id,
            play_id: play_id.clone(),
            user_db_id,
            client_name: None,
            queue_revision: 1,
            current_track_db_id: track_db_id,
            mutation: playback_sessions::PlaybackMutation {
                position_ms: Some(now_ms - t0),
                counts_as_listen,
                ..playback_sessions::PlaybackMutation::default()
            },
            now_ms,
            require_full_queue_access: false,
            reporting_connection: None,
        };

        // As a handoff target continues the play it was handed, without the flag.
        let continued = report(&db, progress(None, t0 + 60_000))?;
        assert_eq!(
            continued.session.playback_session_id,
            created.session.playback_session_id
        );
        assert!(!continued.session.playback.counts_as_listen);
        assert_eq!(continued.session.playback.played_ms, 60_000);
        assert!(lyra_db::listens::find_by_play_id(&db, user_db_id, &play_id)?.is_none());

        assert!(matches!(
            report(&db, progress(Some(true), t0 + 70_000)),
            Err(PlaybackError::Session(
                playback_sessions::PlaybackServiceError::CountsAsListenConflict { .. }
            ))
        ));
        Ok(())
    }

    #[test]
    fn a_stopped_play_is_not_handed_off() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let (mut db, user_db_id, track_db_id, _, track_id, _) = setup()?;
        make_admin(&mut db, user_db_id)?;
        let play_id = lyra_db::nanoid();
        let principal = crate::services::testing::admin_principal(&db, user_db_id);
        let created = create(
            &db,
            &principal,
            CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: play_id.clone(),
                client_name: None,
                queue: QueueSnapshot::single(track_id),
                mutation: playback_sessions::PlaybackMutation::default(),
                now_ms: 1,
                reporting_connection: None,
            },
        )?;
        let playback_id = created.playback.id.clone();
        assert_eq!(
            plan_handoff_queue(&db, user_db_id, &playback_id, 1, 1)?.play_id,
            Some(play_id.clone()),
            "a live play is continued"
        );

        report(
            &db,
            ReportProgressRequest {
                playback_db_id: created.playback.db_id.expect("persisted playback"),
                play_id,
                user_db_id,
                client_name: None,
                queue_revision: 1,
                current_track_db_id: track_db_id,
                mutation: playback_sessions::PlaybackMutation {
                    state: Some(lyra_db::PlaybackState::Stopped),
                    ..playback_sessions::PlaybackMutation::default()
                },
                now_ms: 2,
                require_full_queue_access: false,
                reporting_connection: None,
            },
        )?;
        assert!(matches!(
            plan_handoff_queue(&db, user_db_id, &playback_id, 1, 3),
            Err(HandoffValidationError::NotPlaying)
        ));
        Ok(())
    }

    #[test]
    fn the_playable_queue_drops_tracks_the_reader_cant_play() -> anyhow::Result<()> {
        let ScopedListener {
            mut db,
            user_db_id,
            tracks: [(one_db_id, one), (two_db_id, two)],
            hidden: (hidden_db_id, hidden),
            ..
        } = scoped_listener()?;
        let paused = lyra_db::PlaybackState::Paused;
        let view = |db: &SharedTestDb, playback: &lyra_db::playbacks::Playback| {
            playable_queue(db, user_db_id, access::PlaylistView::Role, playback, 10)
                .map(|queue| queue.map(|queue| (queue.snapshot, queue.position_ms, queue.pruned)))
        };
        let snapshot = |track_ids: &[&String], current_index: u64| QueueSnapshot {
            track_ids: track_ids.iter().map(|id| id.to_string()).collect(),
            current_index,
            repeat_mode: RepeatMode::All,
            unshuffled_track_ids: None,
            source: None,
        };

        let kept = store_queue_playback(
            &mut db,
            user_db_id,
            &[&one, &hidden, &two],
            2,
            two_db_id,
            paused,
            4_000,
        )?;
        assert_eq!(
            playable_queue(&db, user_db_id, access::PlaylistView::Role, &kept, 10)?
                .map(|queue| queue.revision),
            Some(3),
            "the revision is the stored queue's"
        );
        assert_eq!(
            view(&db, &kept)?,
            Some((snapshot(&[&one, &two], 1), 4_000, true)),
            "a kept current track keeps its position"
        );

        let next = store_queue_playback(
            &mut db,
            user_db_id,
            &[&one, &hidden, &two],
            1,
            hidden_db_id,
            paused,
            4_000,
        )?;
        assert_eq!(
            view(&db, &next)?,
            Some((snapshot(&[&one, &two], 1), 0, true)),
            "a dropped current track hands over to the next one, from its start"
        );

        let back = store_queue_playback(
            &mut db,
            user_db_id,
            &[&one, &hidden],
            1,
            hidden_db_id,
            paused,
            4_000,
        )?;
        assert_eq!(
            view(&db, &back)?,
            Some((snapshot(&[&one], 0), 0, true)),
            "else to the last one before it"
        );

        let completed = store_queue_playback(
            &mut db,
            user_db_id,
            &[&one],
            0,
            one_db_id,
            lyra_db::PlaybackState::Completed,
            4_000,
        )?;
        assert_eq!(
            view(&db, &completed)?,
            Some((snapshot(&[&one], 0), 0, false))
        );

        let elsewhere = store_queue_playback(
            &mut db,
            user_db_id,
            &[&one, &two],
            0,
            two_db_id,
            paused,
            4_000,
        )?;
        assert_eq!(
            view(&db, &elsewhere)?,
            Some((snapshot(&[&one, &two], 0), 0, false)),
            "a session of another track gives no position"
        );

        let none = store_queue_playback(
            &mut db,
            user_db_id,
            &[&hidden, "missing"],
            0,
            hidden_db_id,
            paused,
            4_000,
        )?;
        assert_eq!(view(&db, &none)?, None, "nothing left to play");
        Ok(())
    }

    #[test]
    fn a_handoff_stores_the_queue_its_target_can_play() -> anyhow::Result<()> {
        let ScopedListener {
            mut db,
            user_db_id,
            tracks: [(_, one), (two_db_id, two)],
            hidden: (hidden_db_id, hidden),
            ..
        } = scoped_listener()?;
        let playing = lyra_db::PlaybackState::Playing;
        let stored_queue = |db: &SharedTestDb, playback: &lyra_db::playbacks::Playback| {
            let playback = lyra_db::playbacks::get_by_id(db, playback.db_id.unwrap())?
                .expect("stored playback");
            let queue = playback.queue().expect("queue-backed").clone();
            anyhow::Ok((queue.revision, queue.track_ids, queue.current_index))
        };
        let current_session = |db: &SharedTestDb, playback: &lyra_db::playbacks::Playback| {
            lyra_db::playbacks::get_current_session_id(db, playback.db_id.unwrap())
        };

        let whole =
            store_queue_playback(&mut db, user_db_id, &[&one, &two], 1, two_db_id, playing, 0)?;
        let handoff =
            plan_handoff_queue(&db, user_db_id, &whole.id, 3, 10)?.commit(&mut db.writer())?;
        assert_eq!(
            handoff.revision, 3,
            "a playable queue is handed off as it is"
        );
        assert!(handoff.pruned.is_none());
        assert!(handoff.play_id.is_some());

        let kept = store_queue_playback(
            &mut db,
            user_db_id,
            &[&one, &hidden, &two],
            2,
            two_db_id,
            playing,
            0,
        )?;
        let session_id = current_session(&db, &kept)?;
        let play_id = lyra_db::playback_sessions::get_by_id(&db, session_id.unwrap())?
            .unwrap()
            .play_id;
        let handoff =
            plan_handoff_queue(&db, user_db_id, &kept.id, 3, 10)?.commit(&mut db.writer())?;
        assert_eq!(
            handoff.revision, 4,
            "the playable queue is the next revision"
        );
        assert_eq!(
            handoff.play_id,
            Some(play_id),
            "the kept current play continues"
        );
        assert!(
            handoff
                .pruned
                .as_ref()
                .is_some_and(|pruned| pruned.detached_session.is_none())
        );
        assert_eq!(
            stored_queue(&db, &kept)?,
            (4, vec![one.clone(), two.clone()], 1)
        );
        assert_eq!(current_session(&db, &kept)?, session_id);
        let read = playable_queue(
            &db,
            user_db_id,
            access::PlaylistView::Role,
            &lyra_db::playbacks::get_by_id(&db, kept.db_id.unwrap())?.unwrap(),
            10,
        )?
        .expect("a playable queue");
        assert!(
            !read.pruned,
            "the target reads the queue it can complete with"
        );

        let dropped = store_queue_playback(
            &mut db,
            user_db_id,
            &[&one, &hidden, &two],
            1,
            hidden_db_id,
            playing,
            0,
        )?;
        let session_id = current_session(&db, &dropped)?.expect("a current session");
        let handoff =
            plan_handoff_queue(&db, user_db_id, &dropped.id, 3, 10)?.commit(&mut db.writer())?;
        assert_eq!(handoff.revision, 4);
        assert_eq!(handoff.play_id, None, "the target starts a new play");
        let detached = handoff
            .pruned
            .and_then(|pruned| pruned.detached_session)
            .expect("the dropped track's play is detached");
        assert_eq!(detached.playback_session_id, session_id);
        assert_eq!(
            stored_queue(&db, &dropped)?,
            (4, vec![one.clone(), two.clone()], 1)
        );
        assert_eq!(current_session(&db, &dropped)?, None);
        assert_eq!(
            lyra_db::playback_sessions::get_by_id(&db, session_id)?.map(|session| session.state),
            Some(lyra_db::PlaybackState::Paused),
            "as a queue replacement leaves a replaced current track's play"
        );

        let nothing =
            store_queue_playback(&mut db, user_db_id, &[&hidden], 0, hidden_db_id, playing, 0)?;
        assert!(matches!(
            plan_handoff_queue(&db, user_db_id, &nothing.id, 3, 10),
            Err(HandoffValidationError::Inaccessible)
        ));
        assert_eq!(
            stored_queue(&db, &nothing)?,
            (3, vec![hidden.clone()], 0),
            "a refused handoff changes nothing"
        );
        Ok(())
    }

    #[test]
    fn replacing_the_queue_of_a_deleted_current_track_pauses_its_play() -> anyhow::Result<()> {
        let ScopedListener {
            mut db,
            user_db_id,
            tracks: [(one_db_id, one), (two_db_id, two)],
            ..
        } = scoped_listener()?;
        let playback = store_queue_playback(
            &mut db,
            user_db_id,
            &[&one, &two],
            1,
            two_db_id,
            lyra_db::PlaybackState::Playing,
            4_000,
        )?;
        let playback_db_id = playback.db_id.expect("persisted playback");
        let session_id = lyra_db::playbacks::get_current_session_id(&db, playback_db_id)?
            .expect("a current session");
        db.exec_mut(QueryBuilder::remove().ids(two_db_id).query())?;

        let replaced = replace_queue(
            &mut db,
            playback_db_id,
            user_db_id,
            3,
            ValidatedQueue {
                snapshot: QueueSnapshot::single(one),
                current_track_db_id: one_db_id,
            },
            10,
        )?;

        let detached = replaced.detached_session.expect("the play is detached");
        assert_eq!(detached.playback_session_id, session_id);
        assert!(
            detached.update.is_none(),
            "a play of no track announces nothing"
        );
        let session = lyra_db::playback_sessions::get_by_id(&db, session_id)?.expect("session");
        assert_eq!(session.state, lyra_db::PlaybackState::Paused);
        assert_eq!(session.position_ms, 4_000, "it keeps its last position");
        assert!(!session.is_live(11), "nobody can resume it");
        Ok(())
    }

    #[test]
    fn the_playable_queue_drops_the_same_tracks_from_the_unshuffled_order() -> anyhow::Result<()> {
        let ScopedListener {
            mut db,
            user_db_id,
            tracks: [(_, one), (two_db_id, two)],
            hidden: (_, hidden),
            ..
        } = scoped_listener()?;
        let stored = store_queue_playback(
            &mut db,
            user_db_id,
            &[&two, &hidden, &one],
            0,
            two_db_id,
            lyra_db::PlaybackState::Paused,
            0,
        )?;
        let playback_db_id = stored.db_id.expect("persisted playback");
        let ids = |ids: &[&String]| ids.iter().map(ToString::to_string).collect::<Vec<_>>();
        db.writer().write(|t| {
            lyra_db::playbacks::replace_queue(
                t,
                playback_db_id,
                lyra_db::playbacks::QueueReplacement {
                    expected_revision: 3,
                    track_ids: ids(&[&two, &hidden, &one, &hidden]),
                    current_index: 0,
                    repeat_mode: RepeatMode::None,
                    unshuffled_track_ids: Some(ids(&[&hidden, &one, &hidden, &two])),
                    updated_at_ms: 2,
                    clear_current_session: false,
                    source: None,
                },
            )
        })?;

        let playback =
            lyra_db::playbacks::get_by_id(&db, playback_db_id)?.expect("stored playback");
        let queue = playable_queue(&db, user_db_id, access::PlaylistView::Role, &playback, 10)?
            .expect("playable queue");
        assert!(queue.pruned);
        assert_eq!(queue.snapshot.track_ids, ids(&[&two, &one]));
        assert_eq!(
            queue.snapshot.unshuffled_track_ids,
            Some(ids(&[&one, &two]))
        );
        Ok(())
    }

    #[test]
    fn own_queue_playbacks_stay_visible_without_a_hidden_current_track() -> anyhow::Result<()> {
        let ScopedListener {
            mut db,
            user_db_id,
            visible_library_id,
            tracks: [(_, one), _],
            hidden: (hidden_db_id, hidden),
        } = scoped_listener()?;
        let playback = store_queue_playback(
            &mut db,
            user_db_id,
            &[&one, &hidden],
            1,
            hidden_db_id,
            lyra_db::PlaybackState::Paused,
            4_000,
        )?;
        let playback_db_id = playback.db_id.expect("persisted playback");
        let principal = Principal::for_user(
            &db,
            user_db_id,
            Vec::new(),
            HashSet::from([visible_library_id]),
        );

        let detail = get_visible_detail(&db, playback_db_id, &principal, 10)?
            .expect("the owner still sees the playback");
        assert!(detail.current_session.is_none());
        assert!(
            detail.current_client.is_some(),
            "the client stays known without its track"
        );
        let listed = list_visible_projections_with_current(&db, &principal, false, 10)?;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].0.db_id, playback_db_id);
        assert_eq!(listed[0].1, None);
        Ok(())
    }

    #[tokio::test]
    async fn a_revoked_library_hides_the_current_track_from_the_next_listing() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let (user_db_id, libraries, playback_db_id) = crate::services::STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let user = lyra_db::test_db::insert_user(db, "listener")?;
                let track = lyra_db::fixtures::insert_track(db, "Shared")?;
                let mut libraries = Vec::new();
                for name in ["First", "Second"] {
                    let library =
                        lyra_db::test_db::insert_library(db, name, &format!("/revoked/{name}"))?;
                    lyra_db::fixtures::place_track(db, library, track)?;
                    libraries.push(library);
                }
                let id = lyra_db::lookup::find_id_by_db_id(db, track)?.expect("track id");
                let playback = store_queue_playback(
                    db,
                    user,
                    &[&id],
                    0,
                    track,
                    lyra_db::PlaybackState::Paused,
                    0,
                )?;
                Ok((user, libraries, playback.db_id.expect("stored playback")))
            })
            .await?;
        let current_shown = |indexed: bool| {
            crate::services::STATE.db.read(|db| -> anyhow::Result<_> {
                if indexed {
                    crate::services::catalog::Availability::of(db)?;
                }
                let listed = list_projections_with_current(db, user_db_id, user_db_id, false, 10)?;
                assert_eq!(listed.len(), 1);
                assert_eq!(listed[0].0.db_id, playback_db_id);
                Ok(listed[0].1.is_some())
            })
        };
        let set_access = async |library, granted| {
            crate::services::STATE
                .db
                .write(|db| -> anyhow::Result<()> {
                    if granted {
                        lyra_db::libraries::grant_access(
                            db,
                            user_db_id,
                            library,
                            lyra_db::libraries::AccessKind::ReadWrite,
                        )
                    } else {
                        lyra_db::libraries::revoke_access(db, user_db_id, library).map(drop)
                    }
                })
                .await
        };

        // Each without a current catalog index, as right after the write, and then with one.
        for (library, granted, shown) in [
            (None, false, false),
            (Some(libraries[0]), true, true),
            (Some(libraries[1]), true, true),
            (Some(libraries[0]), false, true),
            (Some(libraries[1]), false, false),
        ] {
            if let Some(library) = library {
                set_access(library, granted).await?;
            }
            assert_eq!(current_shown(false)?, shown);
            assert_eq!(current_shown(true)?, shown);
        }
        Ok(())
    }

    #[test]
    fn replacing_queue_heals_unresolvable_current_session_edge() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let (
            mut db,
            user_db_id,
            first_track_db_id,
            second_track_db_id,
            first_track_id,
            second_track_id,
        ) = setup()?;
        let principal = crate::services::testing::admin_principal(&db, user_db_id);
        let created = create(
            &db,
            &principal,
            CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: lyra_db::nanoid(),
                client_name: None,
                queue: QueueSnapshot::single(first_track_id),
                mutation: playback_sessions::PlaybackMutation::default(),
                now_ms: 1,
                reporting_connection: None,
            },
        )?;
        let playback_db_id = created.playback.db_id.expect("persisted playback");
        let session_id = created.session.playback_session_id;
        db.exec_mut(QueryBuilder::remove().ids(first_track_db_id).query())?;

        let replaced = replace_queue(
            &mut db,
            playback_db_id,
            user_db_id,
            1,
            ValidatedQueue {
                snapshot: QueueSnapshot::single(second_track_id),
                current_track_db_id: second_track_db_id,
            },
            2,
        )?;

        assert_eq!(
            replaced
                .detached_session
                .as_ref()
                .map(|session| session.playback_session_id),
            Some(session_id)
        );
        assert_eq!(
            lyra_db::playbacks::get_current_session_id(&db, playback_db_id)?,
            None
        );
        assert!(lyra_db::playback_sessions::get_by_id(&db, session_id)?.is_some());
        Ok(())
    }

    #[test]
    fn replacing_queue_pauses_displaced_session_at_last_reported_position() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let (mut db, user_db_id, _, second_track_db_id, first_track_id, second_track_id) = setup()?;
        let principal = crate::services::testing::admin_principal(&db, user_db_id);
        let created = create(
            &db,
            &principal,
            CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: lyra_db::nanoid(),
                client_name: None,
                queue: QueueSnapshot::single(first_track_id),
                mutation: playback_sessions::PlaybackMutation {
                    position_ms: Some(1_000),
                    duration_ms: Some(100_000),
                    state: Some(lyra_db::PlaybackState::Playing),
                    ..playback_sessions::PlaybackMutation::default()
                },
                now_ms: 1_000,
                reporting_connection: None,
            },
        )?;
        let replaced = replace_queue(
            &mut db,
            created.playback.db_id.expect("persisted playback"),
            user_db_id,
            1,
            ValidatedQueue {
                snapshot: QueueSnapshot::single(second_track_id),
                current_track_db_id: second_track_db_id,
            },
            6_000,
        )?;
        let paused = &replaced
            .detached_session
            .expect("session must be detached")
            .update
            .expect("playing session must be paused")
            .playback
            .playback;
        assert_eq!(paused.state, lyra_db::PlaybackState::Paused);
        assert_eq!(paused.position_ms, 1_000);
        assert_eq!(paused.played_ms, 0);
        Ok(())
    }
}
