// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Remote control of a user's connections, by another connection or on the user's behalf.

use super::constants::{
    MAX_PLAY_TRACK_IDS,
    PlayPlacement,
    RemoteAction,
};
use super::handoffs;
use super::messages::{
    ForwardedCommand,
    OutgoingMessage,
};
use super::registry::{
    self,
    ConnectionId,
    ConnectionSnapshot,
};
use crate::services::STATE;
use crate::services::auth::Principal;
use crate::services::playback_sessions as playbacks;
use crate::services::playbacks::{
    self as queues,
    QueueSource,
    bindings,
    source::SourceError,
};

/// Who sends a remote control command.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Controller<'a> {
    /// A connection, which may not target itself and is named as the command's source.
    Connection(ConnectionId),
    /// The user with this public id, acting without a connection.
    User(&'a str),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum RemoteCommand {
    Play,
    /// `track_ids` holds 1 to [`MAX_PLAY_TRACK_IDS`] ids, and `start_index` indexes it. A
    /// `source` goes only with [`PlayPlacement::Now`].
    PlayTracks {
        track_ids: Vec<String>,
        placement: PlayPlacement,
        start_index: Option<u64>,
        start_position_ms: Option<u64>,
        source: Option<QueueSource>,
    },
    Pause,
    Unpause,
    Stop,
    Seek {
        position_ms: u64,
    },
    NextTrack,
    PreviousTrack,
    /// The level is clamped to `0.0..=1.0`.
    SetVolume {
        level: f32,
    },
    HandoffQueue {
        playback_id: String,
        queue_revision: u64,
    },
}

impl RemoteCommand {
    pub(crate) fn action(&self) -> RemoteAction {
        match self {
            Self::Play => RemoteAction::Play,
            Self::PlayTracks { .. } => RemoteAction::PlayTracks,
            Self::Pause => RemoteAction::Pause,
            Self::Unpause => RemoteAction::Unpause,
            Self::Stop => RemoteAction::Stop,
            Self::Seek { .. } => RemoteAction::Seek,
            Self::NextTrack => RemoteAction::NextTrack,
            Self::PreviousTrack => RemoteAction::PreviousTrack,
            Self::SetVolume { .. } => RemoteAction::SetVolume,
            Self::HandoffQueue { .. } => RemoteAction::HandoffQueue,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ControlError {
    #[error("level must be a number")]
    InvalidLevel,
    #[error("{0}")]
    InvalidPlayTracks(String),
    #[error("a track is missing or not visible to the target's user")]
    TrackUnavailable,
    #[error("the source is missing or not visible to the target's user")]
    SourceUnavailable,
    #[error("source connection not found")]
    SourceNotFound,
    #[error("target connection not found")]
    TargetNotFound,
    #[error("cannot target self")]
    SelfTarget,
    #[error("not authorized to control target")]
    NotAuthorized,
    #[error("target does not support command: {}", .0.as_str())]
    Unsupported(RemoteAction),
    #[error("user not found")]
    UserNotFound,
    #[error("could not queue message for target connection")]
    TargetBusy,
    #[error("{0}")]
    Handoff(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// Sends `command` to the controller's connection with the public id `target`, and returns once
/// the target has the command queued, or for a handoff once the target applied it.
pub(crate) async fn send(
    controller: Controller<'_>,
    target: &str,
    command: RemoteCommand,
) -> Result<(), ControlError> {
    if let RemoteCommand::SetVolume { level } = command
        && level.is_nan()
    {
        return Err(ControlError::InvalidLevel);
    }
    if let RemoteCommand::PlayTracks {
        track_ids,
        placement,
        start_index,
        source,
        ..
    } = &command
    {
        check_play_tracks_shape(track_ids, *placement, *start_index, source.as_ref())?;
    }
    let (source, target) = resolve(controller, target).await?;
    let action = command.action();
    if !target.supported_commands.contains(&action) {
        return Err(ControlError::Unsupported(action));
    }

    let from = source.as_ref().map(|source| source.public_id.clone());
    let forwarded = match command {
        RemoteCommand::HandoffQueue {
            playback_id,
            queue_revision,
        } => {
            return handoffs::dispatch_and_wait(
                source.as_ref(),
                &target,
                &playback_id,
                queue_revision,
            )
            .await;
        }
        RemoteCommand::Play => ForwardedCommand::Play { from },
        RemoteCommand::PlayTracks {
            track_ids,
            placement,
            start_index,
            start_position_ms,
            source,
        } => ForwardedCommand::PlayTracks {
            from,
            track_ids,
            placement,
            start_index,
            start_position_ms,
            source,
        },
        RemoteCommand::Pause => ForwardedCommand::Pause { from },
        RemoteCommand::Unpause => ForwardedCommand::Unpause { from },
        RemoteCommand::Stop => ForwardedCommand::Stop { from },
        RemoteCommand::Seek { position_ms } => ForwardedCommand::Seek { from, position_ms },
        RemoteCommand::NextTrack => ForwardedCommand::NextTrack { from },
        RemoteCommand::PreviousTrack => ForwardedCommand::PreviousTrack { from },
        RemoteCommand::SetVolume { level } => ForwardedCommand::SetVolume {
            from,
            level: level.clamp(0.0, 1.0),
        },
    };

    // Held through the send, so a user deleted meanwhile commands nothing. Handoffs verify their
    // owner under their own guard.
    let db = STATE.db.read().await;
    let target_user_db_id = lyra_db::users::find_db_id_by_public_id(&*db, &target.user_public_id)?
        .ok_or(ControlError::UserNotFound)?;
    // Only after `resolve`, so a controller that may not command the target learns nothing about
    // the tracks it named.
    if let ForwardedCommand::PlayTracks {
        track_ids, source, ..
    } = &forwarded
    {
        if !queues::tracks_accessible_to_user(&*db, target_user_db_id, track_ids)
            .map_err(anyhow::Error::from)?
        {
            return Err(ControlError::TrackUnavailable);
        }
        if let Some(source) = source {
            let target_principal =
                Principal::load(&*db, target_user_db_id)?.ok_or(ControlError::UserNotFound)?;
            queues::source::validate(&*db, &target_principal, source).map_err(
                |error| match error {
                    SourceError::NotFound(..) => ControlError::SourceUnavailable,
                    SourceError::Internal(error) => ControlError::Internal(error),
                },
            )?;
        }
    }
    registry::send_to_connection(target.connection_id, OutgoingMessage::Command(forwarded)).await?;
    drop(db);

    if let Ok(now_ms) = playbacks::now_ms() {
        bindings::mark_command_dispatched(
            &bindings::ConnectionKey::new(&target.user_public_id, &target.session_key),
            now_ms,
        );
    }
    Ok(())
}

fn check_play_tracks_shape(
    track_ids: &[String],
    placement: PlayPlacement,
    start_index: Option<u64>,
    source: Option<&QueueSource>,
) -> Result<(), ControlError> {
    if track_ids.is_empty() {
        return Err(ControlError::InvalidPlayTracks(
            "track_ids cannot be empty".to_string(),
        ));
    }
    if track_ids.len() > MAX_PLAY_TRACK_IDS {
        return Err(ControlError::InvalidPlayTracks(format!(
            "play_tracks takes at most {MAX_PLAY_TRACK_IDS} track ids, got {}",
            track_ids.len()
        )));
    }
    if let Some(start_index) = start_index
        && start_index >= track_ids.len() as u64
    {
        return Err(ControlError::InvalidPlayTracks(format!(
            "start_index {start_index} is outside track_ids length {}",
            track_ids.len()
        )));
    }
    if source.is_some() && placement != PlayPlacement::Now {
        return Err(ControlError::InvalidPlayTracks(
            "a source goes only with placement now, as added tracks keep the queue's".to_string(),
        ));
    }
    Ok(())
}

/// The controlling connection, if any, and the target it may control.
async fn resolve(
    controller: Controller<'_>,
    target: &str,
) -> Result<(Option<ConnectionSnapshot>, ConnectionSnapshot), ControlError> {
    let (source, target, user_public_id) = match controller {
        Controller::Connection(connection_id) => {
            let (source, target) = registry::get_connection_and_target(connection_id, target).await;
            let source = source.ok_or(ControlError::SourceNotFound)?;
            let target = target.ok_or(ControlError::TargetNotFound)?;
            if target.connection_id == source.connection_id {
                return Err(ControlError::SelfTarget);
            }
            let user_public_id = source.user_public_id.clone();
            (Some(source), target, user_public_id)
        }
        Controller::User(user_public_id) => {
            let target = registry::resolve_public_id(target)
                .await
                .ok_or(ControlError::TargetNotFound)?;
            (None, target, user_public_id.to_string())
        }
    };
    if target.user_public_id != user_public_id {
        return Err(ControlError::NotAuthorized);
    }
    Ok((source, target))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::services::remote::testing as fixture;

    async fn declare(connection: &registry::RegisterResult, commands: &[RemoteAction]) {
        assert!(
            registry::set_supported_commands(
                connection.connection_id,
                commands.iter().copied().collect::<HashSet<_>>(),
            )
            .await
        );
    }

    #[tokio::test]
    async fn connections_control_only_their_users_other_connections() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let alice = fixture::user("alice").await?;
        let bob = fixture::user("bob").await?;
        let remote = fixture::connect(&alice, "remote").await?;
        let mut speaker = fixture::connect(&alice, "speaker").await?;
        let bobs = fixture::connect(&bob, "speaker").await?;
        for connection in [&remote, &speaker, &bobs] {
            declare(connection, &[RemoteAction::Pause]).await;
        }
        let pause = |target: &str| {
            let target = target.to_string();
            async move {
                send(
                    Controller::Connection(remote.connection_id),
                    &target,
                    RemoteCommand::Pause,
                )
                .await
            }
        };

        pause(&speaker.public_id).await?;
        let OutgoingMessage::Command(ForwardedCommand::Pause { from }) =
            speaker.command_rx.try_recv()?
        else {
            anyhow::bail!("speaker should receive the pause");
        };
        assert_eq!(from.as_deref(), Some(remote.public_id.as_str()));

        assert!(matches!(
            pause(&remote.public_id).await,
            Err(ControlError::SelfTarget)
        ));
        assert!(matches!(
            pause(&bobs.public_id).await,
            Err(ControlError::NotAuthorized)
        ));
        assert!(matches!(
            pause("missing").await,
            Err(ControlError::TargetNotFound)
        ));

        for connection in [remote, speaker, bobs] {
            registry::unregister(connection.connection_id).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn users_control_their_connections_without_a_source() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let alice = fixture::user("alice").await?;
        let bob = fixture::user("bob").await?;
        let mut speaker = fixture::connect(&alice, "speaker").await?;
        let bobs = fixture::connect(&bob, "speaker").await?;
        for connection in [&speaker, &bobs] {
            declare(connection, &[RemoteAction::SetVolume]).await;
        }
        let alice_controls = Controller::User(&alice.principal.user_public_id);

        send(
            alice_controls,
            &speaker.public_id,
            RemoteCommand::SetVolume { level: 2.0 },
        )
        .await?;
        let OutgoingMessage::Command(ForwardedCommand::SetVolume { from, level }) =
            speaker.command_rx.try_recv()?
        else {
            anyhow::bail!("speaker should receive the volume");
        };
        assert_eq!((from, level), (None, 1.0));

        let nan = send(
            alice_controls,
            &speaker.public_id,
            RemoteCommand::SetVolume { level: f32::NAN },
        )
        .await;
        assert!(matches!(nan, Err(ControlError::InvalidLevel)));
        assert!(speaker.command_rx.try_recv().is_err());
        let foreign = send(
            alice_controls,
            &bobs.public_id,
            RemoteCommand::SetVolume { level: 0.5 },
        )
        .await;
        assert!(matches!(foreign, Err(ControlError::NotAuthorized)));

        for connection in [speaker, bobs] {
            registry::unregister(connection.connection_id).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn targets_accept_only_declared_commands() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let alice = fixture::user("alice").await?;
        let mut speaker = fixture::connect(&alice, "speaker").await?;
        declare(&speaker, &[RemoteAction::Pause]).await;

        let error = send(
            Controller::User(&alice.principal.user_public_id),
            &speaker.public_id,
            RemoteCommand::Stop,
        )
        .await
        .expect_err("stop was not declared");
        assert!(matches!(
            error,
            ControlError::Unsupported(RemoteAction::Stop)
        ));
        assert_eq!(error.to_string(), "target does not support command: stop");
        assert!(speaker.command_rx.try_recv().is_err());

        registry::unregister(speaker.connection_id).await;
        Ok(())
    }

    fn play_tracks(track_ids: &[&str]) -> RemoteCommand {
        RemoteCommand::PlayTracks {
            track_ids: track_ids.iter().map(ToString::to_string).collect(),
            placement: PlayPlacement::Next,
            start_index: None,
            start_position_ms: None,
            source: None,
        }
    }

    fn play_now(track_ids: &[&str], source: Option<QueueSource>) -> RemoteCommand {
        RemoteCommand::PlayTracks {
            track_ids: track_ids.iter().map(ToString::to_string).collect(),
            placement: PlayPlacement::Now,
            start_index: None,
            start_position_ms: None,
            source,
        }
    }

    #[tokio::test]
    async fn play_tracks_needs_its_source_visible_to_the_target_user() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let listener = fixture::listener("listener").await?;
        let admin = fixture::user("admin").await?;
        let mut speaker = fixture::connect(&listener, "speaker").await?;
        let mut admins = fixture::connect(&admin, "speaker").await?;
        declare(&speaker, &[RemoteAction::PlayTracks]).await;
        declare(&admins, &[RemoteAction::PlayTracks]).await;
        let track = fixture::track("Track").await?;
        let release = {
            let mut db = STATE.db.write().await;
            let release_db_id = lyra_db::fixtures::insert_release(&mut db, "Hidden")?;
            lyra_db::lookup::find_id_by_db_id(&*db, release_db_id)?.expect("release id")
        };

        let error = send(
            Controller::User(&admin.principal.user_public_id),
            &admins.public_id,
            play_now(
                &[&track],
                Some(QueueSource::Playlist {
                    id: release.clone(),
                }),
            ),
        )
        .await
        .expect_err("a release is no playlist");
        assert!(matches!(error, ControlError::SourceUnavailable));
        assert!(admins.command_rx.try_recv().is_err());
        send(
            Controller::User(&admin.principal.user_public_id),
            &admins.public_id,
            play_now(
                &[&track],
                Some(QueueSource::Release {
                    id: release.clone(),
                }),
            ),
        )
        .await?;
        let Ok(OutgoingMessage::Command(ForwardedCommand::PlayTracks { source, .. })) =
            admins.command_rx.try_recv()
        else {
            anyhow::bail!("the admin's speaker should receive the tracks");
        };
        assert_eq!(
            source,
            Some(QueueSource::Release {
                id: release.clone(),
            })
        );

        {
            let mut db = STATE.db.write().await;
            let library = lyra_db::test_db::insert_library(&mut db, "Open", "/tmp/lyra-open")?;
            let track_db_id = lyra_db::lookup::find_node_id_by_id(&*db, &track)?.expect("track");
            lyra_db::fixtures::connect(&mut db, library, track_db_id)?;
            lyra_db::libraries::grant_access(
                &mut db,
                listener.db_id,
                library,
                lyra_db::libraries::AccessKind::ReadWrite,
            )?;
        }
        let listener_controls = Controller::User(&listener.principal.user_public_id);
        let error = send(
            listener_controls,
            &speaker.public_id,
            play_now(
                &[&track],
                Some(QueueSource::Release {
                    id: release.clone(),
                }),
            ),
        )
        .await
        .expect_err("the listener can't see the release");
        assert!(matches!(error, ControlError::SourceUnavailable));
        assert_eq!(
            error.to_string(),
            "the source is missing or not visible to the target's user"
        );
        assert!(speaker.command_rx.try_recv().is_err());
        send(
            listener_controls,
            &speaker.public_id,
            play_now(&[&track], None),
        )
        .await?;
        assert!(speaker.command_rx.try_recv().is_ok());

        for connection in [speaker, admins] {
            registry::unregister(connection.connection_id).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn play_tracks_forwards_only_to_a_target_that_declared_it() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let alice = fixture::user("alice").await?;
        let remote = fixture::connect(&alice, "remote").await?;
        let mut speaker = fixture::connect(&alice, "speaker").await?;
        let track = fixture::track("Track").await?;
        declare(&speaker, &[RemoteAction::Pause]).await;

        let source = Controller::Connection(remote.connection_id);
        let undeclared = send(source, &speaker.public_id, play_tracks(&[&track])).await;
        assert!(matches!(
            undeclared,
            Err(ControlError::Unsupported(RemoteAction::PlayTracks))
        ));
        assert!(speaker.command_rx.try_recv().is_err());

        declare(&speaker, &[RemoteAction::PlayTracks]).await;
        send(
            source,
            &speaker.public_id,
            RemoteCommand::PlayTracks {
                track_ids: vec![track.clone(), track.clone()],
                placement: PlayPlacement::Now,
                start_index: Some(1),
                start_position_ms: Some(2500),
                source: Some(QueueSource::Search {}),
            },
        )
        .await?;
        let OutgoingMessage::Command(ForwardedCommand::PlayTracks {
            from,
            track_ids,
            placement,
            start_index,
            start_position_ms,
            source,
        }) = speaker.command_rx.try_recv()?
        else {
            anyhow::bail!("speaker should receive the tracks");
        };
        assert_eq!(from.as_deref(), Some(remote.public_id.as_str()));
        assert_eq!(track_ids, [track.clone(), track]);
        assert_eq!(placement, PlayPlacement::Now);
        assert_eq!((start_index, start_position_ms), (Some(1), Some(2500)));
        assert_eq!(source, Some(QueueSource::Search {}));

        for connection in [remote, speaker] {
            registry::unregister(connection.connection_id).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn play_tracks_rejects_malformed_commands() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let alice = fixture::user("alice").await?;
        let mut speaker = fixture::connect(&alice, "speaker").await?;
        let track = fixture::track("Track").await?;
        declare(&speaker, &[RemoteAction::PlayTracks]).await;
        let controller = Controller::User(&alice.principal.user_public_id);

        let too_many = vec![track.as_str(); MAX_PLAY_TRACK_IDS + 1];
        for (command, expected) in [
            (play_tracks(&[]), "track_ids cannot be empty".to_string()),
            (
                play_tracks(&too_many),
                format!(
                    "play_tracks takes at most {MAX_PLAY_TRACK_IDS} track ids, got {}",
                    MAX_PLAY_TRACK_IDS + 1
                ),
            ),
            (
                RemoteCommand::PlayTracks {
                    track_ids: vec![track.clone()],
                    placement: PlayPlacement::Now,
                    start_index: Some(1),
                    start_position_ms: None,
                    source: None,
                },
                "start_index 1 is outside track_ids length 1".to_string(),
            ),
            (
                RemoteCommand::PlayTracks {
                    track_ids: vec![track.clone()],
                    placement: PlayPlacement::Last,
                    start_index: None,
                    start_position_ms: None,
                    source: Some(QueueSource::Favorites {}),
                },
                "a source goes only with placement now, as added tracks keep the queue's"
                    .to_string(),
            ),
        ] {
            let error = send(controller, &speaker.public_id, command)
                .await
                .expect_err("the command is malformed");
            assert!(matches!(error, ControlError::InvalidPlayTracks(_)));
            assert_eq!(error.to_string(), expected);
        }

        let at_the_limit = vec![track.as_str(); MAX_PLAY_TRACK_IDS];
        send(controller, &speaker.public_id, play_tracks(&at_the_limit)).await?;
        assert!(speaker.command_rx.try_recv().is_ok());
        assert!(speaker.command_rx.try_recv().is_err());

        registry::unregister(speaker.connection_id).await;
        Ok(())
    }

    #[tokio::test]
    async fn play_tracks_needs_every_track_visible_to_the_target_user() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let listener = fixture::listener("listener").await?;
        let admin = fixture::user("admin").await?;
        let mut speaker = fixture::connect(&listener, "speaker").await?;
        let mut admins = fixture::connect(&admin, "speaker").await?;
        declare(&speaker, &[RemoteAction::PlayTracks]).await;
        declare(&admins, &[RemoteAction::PlayTracks]).await;
        let hidden = fixture::track("Hidden").await?;

        let controller = Controller::User(&listener.principal.user_public_id);
        for id in [hidden.as_str(), "missing"] {
            let error = send(controller, &speaker.public_id, play_tracks(&[id]))
                .await
                .expect_err("the listener can't play it");
            assert!(matches!(error, ControlError::TrackUnavailable));
            assert_eq!(
                error.to_string(),
                "a track is missing or not visible to the target's user"
            );
        }
        assert!(speaker.command_rx.try_recv().is_err());

        send(
            Controller::User(&admin.principal.user_public_id),
            &admins.public_id,
            play_tracks(&[&hidden]),
        )
        .await?;
        assert!(admins.command_rx.try_recv().is_ok());

        for connection in [speaker, admins] {
            registry::unregister(connection.connection_id).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn play_tracks_tells_a_foreign_controller_nothing_about_the_tracks() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let listener = fixture::listener("listener").await?;
        let admin = fixture::user("admin").await?;
        let mut speaker = fixture::connect(&listener, "speaker").await?;
        let mut admins = fixture::connect(&admin, "speaker").await?;
        declare(&speaker, &[RemoteAction::PlayTracks]).await;
        declare(&admins, &[RemoteAction::PlayTracks]).await;
        let track = fixture::track("Track").await?;

        for (controller, target) in [
            (&admin.principal.user_public_id, &speaker.public_id),
            (&listener.principal.user_public_id, &admins.public_id),
        ] {
            for id in [track.as_str(), "missing"] {
                let error = send(Controller::User(controller), target, play_tracks(&[id]))
                    .await
                    .expect_err("another user's connection");
                assert!(matches!(error, ControlError::NotAuthorized));
            }
        }
        assert!(speaker.command_rx.try_recv().is_err());
        assert!(admins.command_rx.try_recv().is_err());

        for connection in [speaker, admins] {
            registry::unregister(connection.connection_id).await;
        }
        Ok(())
    }

    /// A playback of a kept and a missing track, `current_index` current, driven by the user's
    /// `remote` connection; returns its id, its current play and the kept track.
    async fn playing_with_a_missing_track(
        alice: &fixture::TestUser,
        current_index: u64,
    ) -> anyhow::Result<(String, String, String)> {
        let mut db = STATE.db.write().await;
        let mut track = |title: &str| -> anyhow::Result<(agdb::DbId, String)> {
            let track_db_id = lyra_db::fixtures::insert_track(&mut db, title)?;
            Ok((
                track_db_id,
                lyra_db::lookup::find_id_by_db_id(&*db, track_db_id)?.expect("public id"),
            ))
        };
        let (_, kept) = track("Kept")?;
        let (missing_db_id, missing) = track("Missing")?;
        let play_id = lyra_db::nanoid();
        let created = crate::services::playbacks::create_playback(
            &mut db,
            &alice.principal,
            crate::services::playbacks::CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: play_id.clone(),
                client_name: None,
                queue: crate::services::playbacks::QueueSnapshot {
                    track_ids: vec![kept.clone(), missing],
                    current_index,
                    ..crate::services::playbacks::QueueSnapshot::single(kept.clone())
                },
                mutation: crate::services::playback_sessions::PlaybackMutation {
                    position_ms: Some(0),
                    duration_ms: Some(100_000),
                    state: Some(lyra_db::PlaybackState::Playing),
                    ..Default::default()
                },
                now_ms: crate::services::playback_sessions::now_ms()?,
                reporting_connection: Some(crate::services::playbacks::ReportingConnection {
                    user_public_id: alice.principal.user_public_id.clone(),
                    session_key: "remote".to_string(),
                }),
            },
        )?;
        db.exec_mut(agdb::QueryBuilder::remove().ids(missing_db_id).query())?;
        Ok((created.playback.id, play_id, kept))
    }

    /// The stored queue's revision and tracks.
    async fn stored_queue(playback_id: &str) -> anyhow::Result<(u64, Vec<String>)> {
        let db = STATE.db.read().await;
        let playback_db_id =
            lyra_db::lookup::find_node_id_by_id(&*db, playback_id)?.expect("playback");
        let queue = lyra_db::playbacks::get_by_id(&*db, playback_db_id)?
            .expect("playback")
            .queue()
            .expect("queue-backed")
            .clone();
        Ok((queue.revision, queue.track_ids))
    }

    /// Hands the playback, driven by `remote`, off to `speaker` from revision 1 and returns the
    /// revision and play the speaker is given, failing the handoff afterwards.
    async fn hand_off(
        remote: &registry::RegisterResult,
        speaker: &mut registry::RegisterResult,
        playback_id: &str,
    ) -> anyhow::Result<(u64, Option<String>)> {
        let handoff = tokio::spawn({
            let target = speaker.public_id.clone();
            let playback_id = playback_id.to_string();
            let source = remote.connection_id;
            async move {
                send(
                    Controller::Connection(source),
                    &target,
                    RemoteCommand::HandoffQueue {
                        playback_id,
                        queue_revision: 1,
                    },
                )
                .await
            }
        });
        let Some(OutgoingMessage::Command(ForwardedCommand::HandoffQueue {
            queue_revision,
            play_id,
            ..
        })) = speaker.command_rx.recv().await
        else {
            anyhow::bail!("speaker should receive the handoff");
        };
        assert_eq!(handoffs::fail_for_playback(playback_id).await, 1);
        assert!(handoff.await?.is_err());
        Ok((queue_revision, play_id))
    }

    #[tokio::test]
    async fn a_handoff_of_a_queue_with_missing_tracks_hands_off_the_playable_queue()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let alice = fixture::user("alice").await?;
        let remote = fixture::connect(&alice, "remote").await?;
        let mut speaker = fixture::connect(&alice, "speaker").await?;
        declare(&speaker, &[RemoteAction::HandoffQueue]).await;
        let remote_session = || {
            bindings::get(&fixture::connection_key(&alice, "remote"))
                .and_then(|binding| binding.current_playback_session_id)
        };

        let (playback_id, play_id, kept) = playing_with_a_missing_track(&alice, 0).await?;
        assert!(remote_session().is_some());
        assert_eq!(
            hand_off(&remote, &mut speaker, &playback_id).await?,
            (2, Some(play_id)),
            "the speaker reads the playable queue and continues the play"
        );
        assert_eq!(stored_queue(&playback_id).await?, (2, vec![kept]));

        let (playback_id, _, kept) = playing_with_a_missing_track(&alice, 1).await?;
        assert!(remote_session().is_some());
        assert_eq!(
            hand_off(&remote, &mut speaker, &playback_id).await?,
            (2, None),
            "with its current track gone, the speaker starts a new play"
        );
        assert_eq!(stored_queue(&playback_id).await?, (2, vec![kept]));
        assert_eq!(
            remote_session(),
            None,
            "the dropped track's play is no longer the remote's"
        );

        for connection in [remote, speaker] {
            registry::unregister(connection.connection_id).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_refused_handoff_leaves_the_queue_and_its_play_as_they_were() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let alice = fixture::user("alice").await?;
        let remote = fixture::connect(&alice, "remote").await?;
        let mut speaker = fixture::connect(&alice, "speaker").await?;
        let speaker_id = speaker.public_id.clone();
        declare(&speaker, &[RemoteAction::HandoffQueue, RemoteAction::Pause]).await;
        let (playback_id, _, _) = playing_with_a_missing_track(&alice, 1).await?;
        let remote_binding = || {
            bindings::get(&fixture::connection_key(&alice, "remote"))
                .map(|binding| binding.current_binding_epoch)
        };
        let bound = remote_binding();
        assert!(bound.is_some());
        let hand_off = || {
            send(
                Controller::Connection(remote.connection_id),
                &speaker_id,
                RemoteCommand::HandoffQueue {
                    playback_id: playback_id.clone(),
                    queue_revision: 1,
                },
            )
        };

        // The speaker's command channel is full.
        while send(
            Controller::Connection(remote.connection_id),
            &speaker_id,
            RemoteCommand::Pause,
        )
        .await
        .is_ok()
        {}
        let refused = hand_off().await;
        assert!(
            matches!(&refused, Err(ControlError::Handoff(message)) if message == "could not queue message for target connection"),
            "{refused:?}"
        );
        assert_eq!(
            stored_queue(&playback_id).await?.0,
            1,
            "the queue is unchanged"
        );
        assert_eq!(remote_binding(), bound, "the remote still drives its play");

        // The speaker withdrew handoff_queue after `send` resolved it as the target.
        while speaker.command_rx.try_recv().is_ok() {}
        declare(&speaker, &[RemoteAction::Pause]).await;
        let withdrawn = registry::dispatch_handoff(
            Some(remote.connection_id),
            speaker.connection_id,
            alice.principal.user_public_id.clone(),
            playback_id.clone(),
            || -> Result<registry::CommittedHandoff<()>, String> {
                unreachable!("a target without handoff_queue commits nothing")
            },
        );
        let refused = withdrawn.await;
        assert!(
            matches!(
                &refused,
                Err(ControlError::Unsupported(RemoteAction::HandoffQueue))
            ),
            "{:?}",
            refused.err()
        );
        declare(&speaker, &[RemoteAction::HandoffQueue, RemoteAction::Pause]).await;
        assert_eq!(
            stored_queue(&playback_id).await?.0,
            1,
            "the queue is unchanged"
        );
        assert_eq!(remote_binding(), bound, "the remote still drives its play");

        // The speaker holds as many pending handoffs as it may.
        for index in 0..4 {
            handoffs::begin(
                None,
                speaker.connection_id,
                alice.principal.user_public_id.clone(),
                format!("other-{index}"),
                1,
            )
            .await
            .map_err(|error| anyhow::anyhow!(error))?;
        }
        let refused = hand_off().await;
        assert!(
            matches!(&refused, Err(ControlError::Handoff(message)) if message == "too many pending handoffs for target"),
            "{refused:?}"
        );
        assert_eq!(
            stored_queue(&playback_id).await?.0,
            1,
            "the queue is unchanged"
        );
        assert_eq!(remote_binding(), bound, "the remote still drives its play");

        for index in 0..4 {
            handoffs::fail_for_playback(&format!("other-{index}")).await;
        }
        for connection in [remote, speaker] {
            registry::unregister(connection.connection_id).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn handoffs_wait_for_the_handoff_to_finish() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        fixture::init().await?;
        let alice = fixture::user("alice").await?;
        let remote = fixture::connect(&alice, "remote").await?;
        let mut speaker = fixture::connect(&alice, "speaker").await?;
        declare(&speaker, &[RemoteAction::HandoffQueue]).await;
        let (playback_id, _) = fixture::drive_new_playback(&alice, "remote").await?;

        let handoff = tokio::spawn({
            let target = speaker.public_id.clone();
            let playback_id = playback_id.clone();
            let source = remote.connection_id;
            async move {
                send(
                    Controller::Connection(source),
                    &target,
                    RemoteCommand::HandoffQueue {
                        playback_id,
                        queue_revision: 1,
                    },
                )
                .await
            }
        });
        let Some(OutgoingMessage::Command(ForwardedCommand::HandoffQueue {
            from,
            playback_id: handed_off,
            queue_revision,
            ..
        })) = speaker.command_rx.recv().await
        else {
            anyhow::bail!("speaker should receive the handoff");
        };
        assert_eq!(from.as_deref(), Some(remote.public_id.as_str()));
        assert_eq!(
            (handed_off.as_str(), queue_revision),
            (playback_id.as_str(), 1)
        );
        assert!(!handoff.is_finished(), "the handoff waits for the target");

        assert_eq!(handoffs::fail_for_playback(&playback_id).await, 1);
        let result = handoff.await?;
        assert!(
            matches!(&result, Err(ControlError::Handoff(message)) if message == "playback deleted during handoff"),
            "{result:?}"
        );

        for connection in [remote, speaker] {
            registry::unregister(connection.connection_id).await;
        }
        Ok(())
    }
}
