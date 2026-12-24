// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The steps every playback report shares, whether one of Lyra's own clients or a plugin makes
//! it, and what follows when a reporter goes away.

use lyra_db::Writer;

use std::collections::HashSet;

use agdb::DbId;
use lyra_db::PlaybackSession;

use super::{
    DetachedSession,
    PlaybackError,
    PlaybackUpdate,
    ReportingConnection,
    bindings::{
        self,
        ConnectionKey,
    },
};
use crate::services::playback_sessions::{
    self,
    EvictedPlaybackRecord,
    PlaybackRecord,
    TransactionPlaybackUpdate,
};

/// What a report's transaction changed.
pub(super) struct Transition {
    pub(super) playback: lyra_db::playbacks::Playback,
    pub(super) session: TransactionPlaybackUpdate,
    pub(super) displaced_session: Option<DetachedSession>,
}

/// A report written in its caller's transaction, finished once that commits.
#[must_use = "a written report is finished once its transaction commits"]
pub(crate) struct WrittenReport {
    transition: Transition,
    reporting_connection: Option<ReportingConnection>,
    now_ms: u64,
}

impl WrittenReport {
    pub(super) fn new(
        transition: Transition,
        reporting_connection: Option<ReportingConnection>,
        now_ms: u64,
    ) -> Self {
        Self {
            transition,
            reporting_connection,
            now_ms,
        }
    }

    /// Finishes the committed report while still holding the turn that wrote it: announces the
    /// listens it recorded, moves the live window of the connections bound to its play, binds the
    /// reporting connection and unbinds the sessions it ended or displaced. Stale sessions are left
    /// to the maintenance sweep: looking for them goes through every session on the server.
    pub(crate) fn finish(self, _turn: &Writer) -> PlaybackUpdate {
        let Self {
            transition:
                Transition {
                    playback,
                    session,
                    displaced_session,
                },
            reporting_connection,
            now_ms,
        } = self;
        session.announce_recorded_listen();
        if let Some(displaced) = &displaced_session {
            displaced.announce_recorded_listen();
        }

        // Whichever connection reported, those bound to the play follow its live window.
        bindings::follow_live_window(
            session.playback.playback_session_id,
            &session.playback.playback,
        );
        let ended = session.playback.playback.state.is_terminal();
        // Bound before the displaced session is cleared, so the reporter moves straight from the
        // replaced track session to its successor.
        if let Some(connection) = &reporting_connection
            && !ended
        {
            connection.bind(&playback.id, &session.playback, now_ms);
        }
        if ended {
            bindings::clear_session(
                session.playback.playback_session_id,
                &session.playback.playback_session_public_id,
            );
        }
        if let Some(displaced) = &displaced_session {
            bindings::clear_session(
                displaced.playback_session_id,
                &displaced.playback_session_public_id,
            );
        }
        bindings::cleanup_stale(now_ms);
        PlaybackUpdate {
            playback,
            event: session.event,
            session: session.playback,
            displaced_session,
        }
    }
}

/// Removes stale track sessions nothing holds: no playback, as its current or recent previous
/// session, and no connection whose bound play is still live.
pub(crate) fn cleanup_evicted_playbacks(
    writer: &mut Writer,
    now_ms: u64,
) -> Result<Vec<EvictedPlaybackRecord>, PlaybackError> {
    bindings::cleanup_stale(now_ms);
    let (evicted, records) = writer.write_outside_catalog(|db| {
        let evicted = lyra_db::playback_sessions::evict_stale(db, now_ms, |playback_session_id| {
            bindings::holds_session(playback_session_id, now_ms)
        })?;
        let records = playback_sessions::evicted_records(db, evicted.clone())?;
        Ok::<_, PlaybackError>((evicted, records))
    })?;
    bindings::clear_sessions(&evicted);
    Ok(records)
}

/// The stored session and its track, while the track still exists.
pub(super) fn stored_session(
    db: &impl lyra_db::DbAccess,
    playback_session_id: DbId,
) -> anyhow::Result<Option<(PlaybackSession, DbId)>> {
    let Some(session) = lyra_db::playback_sessions::get_by_id(db, playback_session_id)? else {
        return Ok(None);
    };
    Ok(
        lyra_db::playback_sessions::get_track_id(db, playback_session_id)?
            .map(|track_db_id| (session, track_db_id)),
    )
}

/// Pauses each playing or buffering session where it had reached at its time, as a reporter that
/// went away leaves it, crediting nothing since its last report; returns the sessions it paused.
pub(super) fn pause_left_sessions(
    db: &mut impl lyra_db::OutsideCatalogMut,
    user_db_id: DbId,
    sessions: impl IntoIterator<Item = (PlaybackSession, u64)>,
) -> Result<Vec<PlaybackRecord>, PlaybackError> {
    let mut paused = Vec::new();
    for (session, pause_at_ms) in sessions {
        let update = playback_sessions::pause_left_playback(db, session, user_db_id, pause_at_ms)?;
        paused.extend(update.map(|update| update.playback));
    }
    Ok(paused)
}

/// Pauses the playback a closed connection of Lyra's own clients drove, and unbinds it, unless a
/// report rebound its session key since it closed with the binding epoch `binding_epoch_at_close`.
/// A track session another of the user's open connections, by their session keys
/// `open_session_keys`, still drives as its current one keeps playing, and plugin sessions sharing
/// the session key are left alone. Does nothing once the user is gone;
/// deleting a user clears its bindings.
pub(crate) fn pause_disconnected_connection(
    writer: &mut Writer,
    user_public_id: &str,
    session_key: &str,
    binding_epoch_at_close: Option<u64>,
    open_session_keys: &HashSet<String>,
    now_ms: u64,
) -> Result<Vec<PlaybackRecord>, PlaybackError> {
    let key = ConnectionKey::new(user_public_id, session_key);
    // `None` once the user is gone, and `Some(None)` once a report rebound the key.
    let paused = writer.write_outside_catalog(|db| {
        let Some(user_db_id) = lyra_db::users::find_db_id_by_public_id(db, user_public_id)? else {
            return Ok(None);
        };
        let Some(binding) = bindings::get(&key)
            .filter(|binding| Some(binding.current_binding_epoch) == binding_epoch_at_close)
        else {
            return Ok(Some(None));
        };
        let bound = |id: Option<DbId>, public_id: Option<&str>| -> anyhow::Result<_> {
            let Some(id) = id else {
                return Ok(None);
            };
            Ok(stored_session(db, id)?
                .map(|(session, _)| session)
                .filter(|session| Some(session.id.as_str()) == public_id)
                .filter(|session| {
                    !bindings::driven_elsewhere(&key, open_session_keys, id, &session.id, now_ms)
                }))
        };
        let current = bound(
            binding.current_playback_session_id,
            binding.current_playback_session_public_id.as_deref(),
        )?;
        let previous = bound(
            binding.previous_playback_session_id,
            binding.previous_playback_session_public_id.as_deref(),
        )?
        .filter(|_| binding.previous_playback_session_id != binding.current_playback_session_id);
        let left = current.map(|session| (session, now_ms)).into_iter().chain(
            previous.map(|session| (session, binding.previous_demoted_at_ms.unwrap_or(now_ms))),
        );
        Ok::<_, PlaybackError>(Some(Some(pause_left_sessions(db, user_db_id, left)?)))
    })?;
    let Some(paused) = paused else {
        return Ok(Vec::new());
    };
    if paused.is_some() {
        bindings::clear(&key);
    }
    bindings::cleanup_stale(now_ms);
    Ok(paused.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use lyra_db::PlaybackState;
    use lyra_db::fixtures::{
        insert_track,
        test_user,
    };

    use super::*;
    use crate::services::playback_sessions::{
        ActiveEvent,
        PlaybackMutation,
    };
    use crate::services::playbacks::{
        CreatePlaybackRequest,
        QueueSnapshot,
        ReportOutcome,
        ReportedPlaybackRequest,
        create_playback,
        report_reported_playback,
        reported::WrittenReportedPlayback,
        tests::SharedTestDb,
    };

    fn playing(position_ms: u64) -> PlaybackMutation {
        PlaybackMutation {
            position_ms: Some(position_ms),
            duration_ms: Some(200_000),
            state: Some(PlaybackState::Playing),
            ..PlaybackMutation::default()
        }
    }

    fn create(
        db: &SharedTestDb,
        principal: &crate::services::auth::Principal,
        request: CreatePlaybackRequest,
    ) -> Result<PlaybackUpdate, PlaybackError> {
        db.write_then(
            |db| create_playback(db, principal, request),
            WrittenReport::finish,
        )
    }

    fn report_progress(
        db: &SharedTestDb,
        request: crate::services::playbacks::ReportProgressRequest,
    ) -> Result<PlaybackUpdate, PlaybackError> {
        db.write_then(
            |db| crate::services::playbacks::report_progress(db, request),
            WrittenReport::finish,
        )
    }

    /// Creates a playback of a new track, driven by the user's connection with `session_key`.
    fn drive(
        db: &mut SharedTestDb,
        user_db_id: DbId,
        session_key: &str,
        position_ms: u64,
        now_ms: u64,
    ) -> anyhow::Result<PlaybackRecord> {
        let track_db_id = insert_track(db, "Track")?;
        let user_public_id = lyra_db::lookup::find_id_by_db_id(db, user_db_id)?.expect("user id");
        let principal = crate::services::testing::admin_principal(&*db, user_db_id);
        Ok(create(
            db,
            &principal,
            CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: lyra_db::nanoid(),
                client_name: None,
                queue: QueueSnapshot::single(
                    lyra_db::lookup::find_id_by_db_id(db, track_db_id)?.expect("track id"),
                ),
                mutation: playing(position_ms),
                now_ms,
                reporting_connection: Some(ReportingConnection {
                    user_public_id,
                    session_key: session_key.to_string(),
                }),
            },
        )?
        .session)
    }

    fn binding_epoch(user_public_id: &str, session_key: &str) -> Option<u64> {
        bindings::get(&ConnectionKey::new(user_public_id, session_key))
            .map(|binding| binding.current_binding_epoch)
    }

    #[test]
    fn a_closed_connection_pauses_only_its_own_playback() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let mut db = SharedTestDb::new()?;
        let user = test_user("alice")?;
        let user_public_id = user.id.clone();
        let user_db_id = lyra_db::users::create(&mut db, &user)?;
        let track_db_id = insert_track(&mut db, "Reported")?;
        let ReportOutcome::Applied(reported) = db.write_then(
            |db| {
                report_reported_playback(
                    db,
                    ReportedPlaybackRequest {
                        plugin_id: "demo",
                        user_db_id,
                        session_key: "device:1",
                        track_db_id,
                        play_id: None,
                        client_name: None,
                        mutation: playing(10_000),
                        now_ms: 1_000,
                        active_event: ActiveEvent::Started,
                    },
                )
            },
            WrittenReportedPlayback::finish,
        )?
        else {
            anyhow::bail!("the plugin's report is applied");
        };
        let native = drive(&mut db, user_db_id, "device:1", 20_000, 2_000)?;
        let epoch = binding_epoch(&user_public_id, "device:1");

        let paused = pause_disconnected_connection(
            &mut db.writer(),
            &user_public_id,
            "device:1",
            epoch,
            &HashSet::new(),
            4_000,
        )?;

        assert_eq!(paused.len(), 1);
        assert_eq!(paused[0].playback_session_id, native.playback_session_id);
        assert_eq!(paused[0].playback.state, PlaybackState::Paused);
        assert_eq!(
            paused[0].playback.position_ms, 22_000,
            "it pauses where it had reached at the close"
        );
        assert_eq!(paused[0].playback.played_ms, 0, "the close credits nothing");
        assert_eq!(paused[0].playback.latency_allowance_used_ms, 0);
        assert_eq!(paused[0].playback.updated_at_ms, 4_000);
        assert!(bindings::get(&ConnectionKey::new(&user_public_id, "device:1")).is_none());
        let plugin_session =
            lyra_db::playback_sessions::get_by_id(&db, reported.session.playback_session_id)?
                .expect("the plugin's session");
        assert_eq!(
            plugin_session.state,
            PlaybackState::Playing,
            "a plugin session sharing the session key is not the connection's"
        );
        Ok(())
    }

    /// Creates a playback reported under `device:1` and reports its play under `device:2` too,
    /// binding both keys to its track session; returns that session.
    fn drive_from_two_keys(
        db: &mut SharedTestDb,
        user_public_id: &str,
        user_db_id: DbId,
    ) -> anyhow::Result<DbId> {
        let track_db_id = insert_track(db, "Track")?;
        let track_id = lyra_db::lookup::find_id_by_db_id(db, track_db_id)?.expect("track id");
        let principal = crate::services::testing::admin_principal(db, user_db_id);
        let reporting = |session_key: &str| {
            Some(ReportingConnection {
                user_public_id: user_public_id.to_string(),
                session_key: session_key.to_string(),
            })
        };
        let play_id = lyra_db::nanoid();
        let created = create(
            db,
            &principal,
            CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: play_id.clone(),
                client_name: None,
                queue: QueueSnapshot::single(track_id),
                mutation: playing(10_000),
                now_ms: 1_000,
                reporting_connection: reporting("device:1"),
            },
        )?;
        report_progress(
            db,
            crate::services::playbacks::ReportProgressRequest {
                playback_db_id: created.playback.db_id.expect("stored playback"),
                play_id,
                user_db_id,
                client_name: None,
                queue_revision: created.playback.queue().expect("queue-backed").revision,
                current_track_db_id: track_db_id,
                mutation: playing(11_000),
                now_ms: 2_000,
                require_full_queue_access: false,
                reporting_connection: reporting("device:2"),
            },
        )?;
        Ok(created.session.playback_session_id)
    }

    #[test]
    fn a_closed_connection_leaves_a_play_another_open_connection_drives() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let mut db = SharedTestDb::new()?;
        let user = test_user("alice")?;
        let user_public_id = user.id.clone();
        let user_db_id = lyra_db::users::create(&mut db, &user)?;
        let session_id = drive_from_two_keys(&mut db, &user_public_id, user_db_id)?;

        let epoch = binding_epoch(&user_public_id, "device:1");
        let paused = pause_disconnected_connection(
            &mut db.writer(),
            &user_public_id,
            "device:1",
            epoch,
            &HashSet::from(["device:2".to_string()]),
            3_000,
        )?;
        assert!(paused.is_empty(), "device:2 still drives the play");
        let session = lyra_db::playback_sessions::get_by_id(&db, session_id)?.expect("session");
        assert_eq!(session.state, PlaybackState::Playing);
        assert!(session.is_live(3_001));
        assert!(bindings::get(&ConnectionKey::new(&user_public_id, "device:1")).is_none());

        let epoch = binding_epoch(&user_public_id, "device:2");
        let paused = pause_disconnected_connection(
            &mut db.writer(),
            &user_public_id,
            "device:2",
            epoch,
            &HashSet::new(),
            4_000,
        )?;
        assert_eq!(paused.len(), 1, "the last connection driving it leaves it");
        assert_eq!(paused[0].playback_session_id, session_id);
        Ok(())
    }

    #[test]
    fn a_key_with_no_open_connection_keeps_no_play_from_pausing() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let mut db = SharedTestDb::new()?;
        let user = test_user("alice")?;
        let user_public_id = user.id.clone();
        let user_db_id = lyra_db::users::create(&mut db, &user)?;
        let session_id = drive_from_two_keys(&mut db, &user_public_id, user_db_id)?;

        let epoch = binding_epoch(&user_public_id, "device:1");
        let paused = pause_disconnected_connection(
            &mut db.writer(),
            &user_public_id,
            "device:1",
            epoch,
            &HashSet::from(["device:3".to_string()]),
            3_000,
        )?;
        assert_eq!(
            paused.len(),
            1,
            "device:2 was only named by reports, with no socket to drive the play"
        );
        assert_eq!(paused[0].playback_session_id, session_id);
        Ok(())
    }

    #[test]
    fn a_closed_connection_pauses_its_previous_playback_when_it_was_replaced() -> anyhow::Result<()>
    {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let mut db = SharedTestDb::new()?;
        let user = test_user("alice")?;
        let user_public_id = user.id.clone();
        let user_db_id = lyra_db::users::create(&mut db, &user)?;
        let first = drive(&mut db, user_db_id, "device:1", 10_000, 1_000)?;
        let second = drive(&mut db, user_db_id, "device:1", 20_000, 2_000)?;
        let epoch = binding_epoch(&user_public_id, "device:1");

        let paused = pause_disconnected_connection(
            &mut db.writer(),
            &user_public_id,
            "device:1",
            epoch,
            &HashSet::new(),
            5_000,
        )?;

        let paused_at = |session: &PlaybackRecord| {
            paused
                .iter()
                .find(|paused| paused.playback_session_id == session.playback_session_id)
                .map(|paused| {
                    (
                        paused.playback.state,
                        paused.playback.position_ms,
                        paused.playback.updated_at_ms,
                    )
                })
        };
        assert_eq!(
            paused_at(&first),
            Some((PlaybackState::Paused, 11_000, 2_000)),
            "the replaced playback pauses where it had reached when it was replaced"
        );
        let first_session = lyra_db::playback_sessions::get_by_id(&db, first.playback_session_id)?
            .expect("the replaced session stays");
        assert_eq!(
            first_session.live_until_ms, 1_999,
            "it stopped being live then"
        );
        assert_eq!(
            paused_at(&second),
            Some((PlaybackState::Paused, 23_000, 5_000))
        );
        Ok(())
    }

    #[test]
    fn a_play_paused_by_a_closed_connection_is_live_again_only_once_reported() -> anyhow::Result<()>
    {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let mut db = SharedTestDb::new()?;
        let user = test_user("alice")?;
        let user_public_id = user.id.clone();
        let user_db_id = lyra_db::users::create(&mut db, &user)?;
        let owner = lyra_db::users::get_by_id(&db, user_db_id)?.expect("user");
        let principal = crate::services::testing::admin_principal(&db, user_db_id);
        let track_db_id = insert_track(&mut db, "Track")?;
        let track_id = lyra_db::lookup::find_id_by_db_id(&db, track_db_id)?.expect("track id");
        let created = create(
            &db,
            &principal,
            CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: lyra_db::nanoid(),
                client_name: None,
                queue: QueueSnapshot::single(track_id),
                mutation: playing(20_000),
                now_ms: 1_000,
                reporting_connection: Some(ReportingConnection {
                    user_public_id: user_public_id.clone(),
                    session_key: "device:1".to_string(),
                }),
            },
        )?;
        let active = |db: &SharedTestDb, now_ms| -> anyhow::Result<usize> {
            Ok(super::super::active::list_active(
                db,
                &principal,
                std::slice::from_ref(&owner),
                false,
                now_ms,
            )?
            .len())
        };
        assert_eq!(active(&db, 3_000)?, 1);
        let epoch = binding_epoch(&user_public_id, "device:1");

        let paused = pause_disconnected_connection(
            &mut db.writer(),
            &user_public_id,
            "device:1",
            epoch,
            &HashSet::new(),
            4_000,
        )?;

        assert_eq!(paused.len(), 1);
        let session =
            lyra_db::playback_sessions::get_by_id(&db, created.session.playback_session_id)?
                .expect("the paused session stays");
        assert_eq!(session.state, PlaybackState::Paused);
        assert_eq!(
            session.live_until_ms, 3_999,
            "nobody is left to resume it, so its window ends at the pause"
        );
        assert_eq!(
            active(&db, 4_000)?,
            0,
            "the closed client's play is not active"
        );

        let playback_db_id = created.playback.db_id.expect("stored playback");
        report_progress(
            &db,
            crate::services::playbacks::ReportProgressRequest {
                playback_db_id,
                play_id: session.play_id,
                user_db_id,
                client_name: None,
                queue_revision: created.playback.queue().expect("queue-backed").revision,
                current_track_db_id: track_db_id,
                mutation: playing(22_000),
                now_ms: 10_000,
                require_full_queue_access: false,
                reporting_connection: None,
            },
        )?;
        assert_eq!(
            active(&db, 10_001)?,
            1,
            "a report of the play gives it a window by its state again"
        );
        Ok(())
    }

    #[test]
    fn a_report_from_elsewhere_keeps_the_connection_bound_while_its_play_is_live()
    -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let mut db = SharedTestDb::new()?;
        let user = test_user("alice")?;
        let user_public_id = user.id.clone();
        let user_db_id = lyra_db::users::create(&mut db, &user)?;
        let track_db_id = insert_track(&mut db, "Track")?;
        let track_id = lyra_db::lookup::find_id_by_db_id(&db, track_db_id)?.expect("track id");
        let play_id = lyra_db::nanoid();
        // 190 s into a 200 s track, the binding's window ends 10 s plus the grace later.
        let principal = crate::services::testing::admin_principal(&db, user_db_id);
        let created = create(
            &db,
            &principal,
            CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: play_id.clone(),
                client_name: None,
                queue: QueueSnapshot::single(track_id),
                mutation: playing(190_000),
                now_ms: 1_000,
                reporting_connection: Some(ReportingConnection {
                    user_public_id: user_public_id.clone(),
                    session_key: "device:1".to_string(),
                }),
            },
        )?;
        let first_window = created.session.playback.live_until_ms;
        // A seek back to the start, reported without the connection.
        let seeked = report_progress(
            &db,
            crate::services::playbacks::ReportProgressRequest {
                playback_db_id: created.playback.db_id.expect("stored playback"),
                play_id,
                user_db_id,
                client_name: None,
                queue_revision: created.playback.queue().expect("queue-backed").revision,
                current_track_db_id: track_db_id,
                mutation: playing(0),
                now_ms: 2_000,
                require_full_queue_access: false,
                reporting_connection: None,
            },
        )?;
        assert!(seeked.session.playback.live_until_ms > first_window + 1);

        let after_first_window = first_window + 1;
        cleanup_evicted_playbacks(&mut db.writer(), after_first_window)?;
        let epoch = binding_epoch(&user_public_id, "device:1");
        assert!(epoch.is_some(), "the binding follows the play's window");

        let paused = pause_disconnected_connection(
            &mut db.writer(),
            &user_public_id,
            "device:1",
            epoch,
            &HashSet::new(),
            after_first_window,
        )?;
        assert_eq!(paused.len(), 1, "the closed connection pauses its play");
        assert_eq!(paused[0].playback.state, PlaybackState::Paused);
        Ok(())
    }

    /// Going through every session on the server costs far more than a report does.
    #[test]
    fn a_report_leaves_stale_sessions_to_the_cleanup() -> anyhow::Result<()> {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state()?;
        let mut db = SharedTestDb::new()?;
        let user = test_user("alice")?;
        let user_public_id = user.id.clone();
        let user_db_id = lyra_db::users::create(&mut db, &user)?;
        let replaced = drive(&mut db, user_db_id, "device:1", 0, 1_000)?;
        let kept = drive(&mut db, user_db_id, "device:2", 0, 1_000)?;
        let held = lyra_db::playbacks::list_projections_for_user(&db, user_db_id)?;
        let left = held
            .iter()
            .find(|playback| {
                lyra_db::playbacks::get_current_session_id(&db, playback.db_id)
                    .is_ok_and(|session| session == Some(replaced.playback_session_id))
            })
            .expect("the first playback");
        db.writer()
            .write_outside_catalog(|db| lyra_db::playbacks::delete(db, left.db_id))?;
        let exists = |db: &SharedTestDb, session: DbId| {
            lyra_db::playback_sessions::get_by_id(db, session).map(|found| found.is_some())
        };

        let long_after = 24 * 60 * 60 * 1_000;
        let reported = drive(&mut db, user_db_id, "device:3", 0, long_after)?;
        assert!(exists(&db, replaced.playback_session_id)?);
        assert!(
            binding_epoch(&user_public_id, "device:1").is_none(),
            "a report still drops the bindings of ended plays"
        );

        let evicted = cleanup_evicted_playbacks(&mut db.writer(), long_after)?;
        assert_eq!(evicted.len(), 1);
        assert!(!exists(&db, replaced.playback_session_id)?);
        for held in [kept, reported] {
            assert!(
                exists(&db, held.playback_session_id)?,
                "a playback holds it"
            );
        }
        Ok(())
    }
}
