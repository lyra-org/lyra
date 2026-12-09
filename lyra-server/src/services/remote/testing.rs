// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Users, connections and playbacks for remote control tests.

use agdb::DbId;
use tokio::sync::{
    broadcast,
    watch,
};

use super::messages::EventMessage;
use super::registry;
use crate::services::STATE;
use crate::services::auth::Principal;
use crate::services::playback_sessions::{
    self,
    PlaybackMutation,
};
use crate::services::playbacks::{
    self,
    QueueSnapshot,
    bindings,
};
use crate::services::testing;
use lyra_db::PlaybackState;

/// Every event a socket's receiver holds, failing when it lagged or closed, so an empty list means
/// none were sent.
pub(crate) fn received_events(
    receiver: &mut broadcast::Receiver<EventMessage>,
) -> Vec<EventMessage> {
    let mut events = Vec::new();
    loop {
        match receiver.try_recv() {
            Ok(event) => events.push(event),
            Err(broadcast::error::TryRecvError::Empty) => return events,
            Err(error) => panic!("events were lost: {error}"),
        }
    }
}

pub(crate) struct TestUser {
    pub(crate) db_id: DbId,
    pub(crate) principal: Principal,
}

/// A fresh library state with no connections registered.
pub(crate) async fn init() -> anyhow::Result<()> {
    testing::init_library_test_state(std::path::PathBuf::from(".")).await?;
    for connection in registry::list_connections().await {
        registry::unregister(connection.connection_id).await;
    }
    Ok(())
}

/// An admin, so every track is visible to it.
pub(crate) async fn user(name: &str) -> anyhow::Result<TestUser> {
    let user = lyra_db::fixtures::test_user(&format!("{name}-{}", lyra_db::nanoid()))?;
    let db_id = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let db_id = lyra_db::users::create(db, &user)?;
            lyra_db::roles::ensure_builtin_roles(db)?;
            lyra_db::roles::ensure_user_has_role(db, db_id, lyra_db::roles::BUILTIN_ADMIN_ROLE)?;
            Ok(db_id)
        })
        .await?;
    Ok(TestUser {
        db_id,
        principal: testing::user_principal(db_id).await?,
    })
}

/// A user with no libraries, so it sees no track an admin's fixture inserted.
pub(crate) async fn listener(name: &str) -> anyhow::Result<TestUser> {
    let user = lyra_db::fixtures::test_user(&format!("{name}-{}", lyra_db::nanoid()))?;
    let db_id = STATE
        .db
        .write(|db| -> anyhow::Result<_> { lyra_db::users::create(db, &user) })
        .await?;
    Ok(TestUser {
        db_id,
        principal: testing::user_principal(db_id).await?,
    })
}

/// A track in no library, seen only by admins, and its public id.
pub(crate) async fn track(title: &str) -> anyhow::Result<String> {
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let track_db_id = lyra_db::fixtures::insert_track(db, title)?;
            Ok(lyra_db::lookup::find_id_by_db_id(db, track_db_id)?.expect("track has a public id"))
        })
        .await
}

pub(crate) async fn connect(
    user: &TestUser,
    session_key: &str,
) -> anyhow::Result<registry::RegisterResult> {
    registry::register(
        user.principal.user_public_id.clone(),
        Some(format!("{session_key} client")),
        session_key.to_string(),
        watch::channel(None).0,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error.to_string()))
}

pub(crate) fn connection_key<'a>(
    user: &'a TestUser,
    session_key: &'a str,
) -> bindings::ConnectionKey<'a> {
    bindings::ConnectionKey::new(&user.principal.user_public_id, session_key)
}

fn reporting(user: &TestUser, session_key: &str) -> Option<playbacks::ReportingConnection> {
    Some(playbacks::ReportingConnection {
        user_public_id: user.principal.user_public_id.clone(),
        session_key: session_key.to_string(),
    })
}

fn play_id() -> String {
    format!("connection-play-{}", &lyra_db::nanoid()[..8])
}

/// Creates a playback for the user, reported by the connection with the session key, and returns
/// its id and current track session.
pub(crate) async fn drive_new_playback(
    user: &TestUser,
    session_key: &str,
) -> anyhow::Result<(String, DbId)> {
    let now_ms = playback_sessions::now_ms()?;
    let mut writer = STATE.db.writer().await;
    let report = writer.write(|db| -> anyhow::Result<_> {
        let track_db_id = lyra_db::fixtures::insert_track(db, "Track")?;
        let track_id =
            lyra_db::lookup::find_id_by_db_id(db, track_db_id)?.expect("track has a public id");
        Ok(playbacks::create_playback(
            db,
            &user.principal,
            playbacks::CreatePlaybackRequest {
                id: lyra_db::nanoid(),
                play_id: play_id(),
                client_name: None,
                queue: QueueSnapshot::single(track_id),
                mutation: PlaybackMutation {
                    position_ms: Some(0),
                    duration_ms: Some(100_000),
                    state: Some(PlaybackState::Playing),
                    ..PlaybackMutation::default()
                },
                now_ms,
                reporting_connection: reporting(user, session_key),
            },
        )?)
    })?;
    let update = report.finish(&mut writer);
    Ok((update.playback.id, update.session.playback_session_id))
}

/// Reports a new play of the playback's current track from the connection with the session key,
/// which moves it to a new track session of the same playback. Returns that session.
pub(crate) async fn play_again(
    user: &TestUser,
    session_key: &str,
    playback_id: &str,
) -> anyhow::Result<DbId> {
    report(
        user,
        session_key,
        playback_id,
        play_id(),
        PlaybackState::Playing,
    )
    .await
}

/// Reports the playback's current track session stopped from the connection with the session key.
pub(crate) async fn stop(
    user: &TestUser,
    session_key: &str,
    playback_id: &str,
) -> anyhow::Result<()> {
    let current_play_id = STATE.db.read(|db| -> anyhow::Result<_> {
        let playback_db_id =
            lyra_db::lookup::find_node_id_by_id(db, playback_id)?.expect("playback exists");
        let session_id = lyra_db::playbacks::get_current_session_id(db, playback_db_id)?
            .expect("playback has a current session");
        Ok(lyra_db::playback_sessions::get_by_id(db, session_id)?
            .expect("current session exists")
            .play_id)
    })?;
    report(
        user,
        session_key,
        playback_id,
        current_play_id,
        PlaybackState::Stopped,
    )
    .await?;
    Ok(())
}

async fn report(
    user: &TestUser,
    session_key: &str,
    playback_id: &str,
    play_id: String,
    state: PlaybackState,
) -> anyhow::Result<DbId> {
    let now_ms = playback_sessions::now_ms()?;
    let mut writer = STATE.db.writer().await;
    let report = writer.write(|db| -> anyhow::Result<_> {
        let playback_db_id =
            lyra_db::lookup::find_node_id_by_id(db, playback_id)?.expect("playback exists");
        let playback = lyra_db::playbacks::get_by_id(db, playback_db_id)?.expect("playback exists");
        let queue = playbacks::queue_from_playback(&playback)?;
        let current_track_db_id =
            lyra_db::lookup::find_node_id_by_id(db, queue.current_track_id())?
                .expect("current track exists");
        Ok(playbacks::report_progress(
            db,
            playbacks::ReportProgressRequest {
                playback_db_id,
                play_id,
                user_db_id: user.db_id,
                client_name: None,
                queue_revision: playback.queue().expect("queue").revision,
                current_track_db_id,
                mutation: PlaybackMutation {
                    position_ms: Some(0),
                    duration_ms: Some(100_000),
                    state: Some(state),
                    ..PlaybackMutation::default()
                },
                now_ms,
                require_full_queue_access: false,
                reporting_connection: reporting(user, session_key),
            },
        )?)
    })?;
    Ok(report.finish(&mut writer).session.playback_session_id)
}
