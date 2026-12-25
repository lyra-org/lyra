// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Storing when sessions were last seen and API keys last used, without a request ever waiting
//! for its turn to write. A touch is stored at once when no write holds the turn. Otherwise it
//! waits here, and one task stores all that wait once the turn is free.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        Mutex as StdMutex,
        MutexGuard,
    },
    time::Duration,
};

use agdb::DbId;
use lyra_db::Writer;

use super::{
    api_keys,
    sessions,
};
use crate::services::{
    STATE,
    state::GenerationState,
};

/// How many sessions, and how many keys, can wait. One past that isn't stored, and its next
/// request touches it again.
const MAX_WAITING: usize = 1024;

/// How long shutdown waits for its turn to store what waits.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// The touches waiting for a turn to write, the latest of each session and key.
#[derive(Default)]
pub(crate) struct Touches(StdMutex<Waiting>);

#[derive(Default)]
struct Waiting {
    /// By public id.
    sessions: HashMap<String, i64>,
    api_keys: HashMap<DbId, KeyUse>,
    /// Whether a task waits for the turn to store them.
    task_waits: bool,
}

struct KeyUse {
    /// Tells the key from a later one given its id.
    key_hash: String,
    at_ms: i64,
}

impl Touches {
    fn lock(&self) -> MutexGuard<'_, Waiting> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

pub(super) fn session_seen(session_public_id: &str, at_ms: i64) {
    store(|waiting| {
        if waiting.sessions.len() < MAX_WAITING || waiting.sessions.contains_key(session_public_id)
        {
            waiting
                .sessions
                .insert(session_public_id.to_string(), at_ms);
        }
    });
}

pub(super) fn api_key_used(api_key_id: DbId, key_hash: String, at_ms: i64) {
    store(|waiting| {
        if waiting.api_keys.len() < MAX_WAITING || waiting.api_keys.contains_key(&api_key_id) {
            waiting
                .api_keys
                .insert(api_key_id, KeyUse { key_hash, at_ms });
        }
    });
}

fn store(add: impl FnOnce(&mut Waiting)) {
    let generation = STATE.generation();
    let db = STATE.db.get();
    add(&mut generation.auth_caches.touches.lock());
    if let Some(writer) = db.try_writer() {
        flush(&generation, writer);
        return;
    }
    if std::mem::replace(&mut generation.auth_caches.touches.lock().task_waits, true) {
        return;
    }
    tokio::spawn(async move {
        let writer = db.writer().await;
        flush(&generation, writer);
    });
}

/// Stores the touches that wait, before the server stops.
pub(crate) async fn drain() {
    let db = STATE.db.get();
    match tokio::time::timeout(DRAIN_TIMEOUT, db.writer()).await {
        Ok(writer) => flush(&STATE.generation(), writer),
        Err(_) => tracing::warn!("a write outlasted shutdown, some last-seen times are not stored"),
    }
}

/// Stores the touches that wait in one write, but those of a session or key revoked meanwhile.
fn flush(generation: &Arc<GenerationState>, mut writer: Writer) {
    let Waiting {
        sessions, api_keys, ..
    } = std::mem::take(&mut *generation.auth_caches.touches.lock());
    if sessions.is_empty() && api_keys.is_empty() {
        return;
    }
    let mut stored_sessions = Vec::with_capacity(sessions.len());
    let mut stored_keys = Vec::with_capacity(api_keys.len());
    let stored = writer.write_outside_catalog(|db| -> anyhow::Result<()> {
        for (public_id, &at_ms) in &sessions {
            if let Some((session_id, _)) = lyra_db::users::find_session_by_public_id(db, public_id)?
            {
                lyra_db::users::update_session_last_seen(db, session_id, at_ms)?;
                stored_sessions.push((public_id, at_ms));
            }
        }
        for (&api_key_id, KeyUse { key_hash, at_ms }) in &api_keys {
            let current = lyra_db::api_keys::find_by_key_hash(db, key_hash)?
                .and_then(|api_key| api_key.db_id)
                .map(DbId::from);
            if current == Some(api_key_id) {
                lyra_db::api_keys::update_last_used_at(db, api_key_id, *at_ms)?;
                stored_keys.push((api_key_id, *at_ms));
            }
        }
        Ok(())
    });
    if let Err(error) = stored {
        tracing::warn!(
            error = %format_args!("{error:#}"),
            sessions = sessions.len(),
            api_keys = api_keys.len(),
            "last-seen times could not be stored"
        );
        return;
    }
    // Recorded with the turn still held, so that revoking one, which forgets it, comes after.
    for (public_id, at_ms) in stored_sessions {
        sessions::record_persisted_last_seen(generation, public_id, at_ms);
    }
    for (api_key_id, at_ms) in stored_keys {
        api_keys::record_persisted_last_used(generation, api_key_id, at_ms);
    }
    drop(writer);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::{
        auth::resolve_auth_from_bearer,
        testing,
    };

    struct Credentials {
        session: String,
        api_key: String,
    }

    /// Alice's session, last seen at 1, and her API key, neither touched yet.
    async fn untouched_credentials() -> anyhow::Result<Credentials> {
        testing::init_library_test_state(std::path::PathBuf::from(".")).await?;
        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        testing::publish_config(config);
        let alice = STATE
            .db
            .write(|db| lyra_db::users::create(db, &lyra_db::fixtures::test_user("alice")?))
            .await?;
        let session = testing::create_session(alice, Default::default())
            .await?
            .token;
        STATE
            .generation()
            .auth_caches
            .session_last_seen
            .lock()
            .expect("last seen cache")
            .clear();
        let token_hash = super::super::hash_secret(&session);
        STATE
            .db
            .write(|db| -> anyhow::Result<()> {
                let (_, _, id) = lyra_db::users::find_by_session_token_hash(db, &token_hash)?
                    .expect("the session exists");
                lyra_db::users::update_session_last_seen(db, id, 1)
            })
            .await?;
        let alice = testing::user_principal(alice).await?;
        let api_key = api_keys::create_api_key(&alice, "laptop").await?.key;
        Ok(Credentials { session, api_key })
    }

    async fn resolve(token: &str) {
        let resolved = tokio::time::timeout(
            Duration::from_secs(10),
            resolve_auth_from_bearer(Some(token)),
        )
        .await
        .expect("a request waits for no other write");
        assert!(resolved.expect("the credential is valid").is_some());
    }

    /// When the session was last seen and the key last used, as stored.
    fn stored(credentials: &Credentials) -> anyhow::Result<(i64, Option<i64>)> {
        let session = super::super::hash_secret(&credentials.session);
        let api_key = super::super::hash_secret(&credentials.api_key);
        STATE.db.read(|db| {
            Ok((
                lyra_db::users::find_by_session_token_hash(db, &session)?
                    .map_or(0, |(_, session, _)| session.last_seen_at_ms),
                lyra_db::api_keys::find_by_key_hash(db, &api_key)?
                    .and_then(|api_key| api_key.last_used_at_ms),
            ))
        })
    }

    #[tokio::test]
    async fn a_request_stores_its_touch_when_no_write_runs() -> anyhow::Result<()> {
        let _guard = testing::runtime_test_lock().await;
        let credentials = untouched_credentials().await?;
        let before = lyra_db::users::now_ms();
        resolve(&credentials.session).await;
        resolve(&credentials.api_key).await;
        let (seen, used) = stored(&credentials)?;
        assert!(seen >= before);
        assert!(used >= Some(before));
        Ok(())
    }

    #[tokio::test]
    async fn requests_during_a_write_leave_their_touch_to_be_stored_after_it() -> anyhow::Result<()>
    {
        let _guard = testing::runtime_test_lock().await;
        let credentials = untouched_credentials().await?;
        let before = lyra_db::users::now_ms();
        let writer = STATE.db.get().writer().await;
        for _ in 0..3 {
            resolve(&credentials.session).await;
            resolve(&credentials.api_key).await;
        }
        assert_eq!(stored(&credentials)?, (1, None));

        // The task storing them takes its place in line, before the writer below.
        tokio::task::yield_now().await;
        drop(writer);
        drop(STATE.db.get().writer().await);
        let (seen, used) = stored(&credentials)?;
        assert!(seen >= before);
        assert!(used >= Some(before));
        assert!(!sessions::should_persist_last_seen(
            &STATE
                .db
                .read(|db| lyra_db::users::find_by_session_token_hash(
                    db,
                    &super::super::hash_secret(&credentials.session)
                ))?
                .expect("the session exists")
                .1
                .id,
            seen
        ));
        Ok(())
    }

    #[tokio::test]
    async fn shutdown_stores_the_touches_that_wait() -> anyhow::Result<()> {
        let _guard = testing::runtime_test_lock().await;
        let credentials = untouched_credentials().await?;
        let writer = STATE.db.get().writer().await;
        resolve(&credentials.session).await;
        resolve(&credentials.api_key).await;
        let drained = testing::spawn_once_waiting(drain()).await?;
        drop(writer);
        drained.await?;
        let (seen, used) = stored(&credentials)?;
        assert!(seen > 1);
        assert!(used.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn a_credential_revoked_while_its_touch_waits_stays_gone() -> anyhow::Result<()> {
        let _guard = testing::runtime_test_lock().await;
        let credentials = untouched_credentials().await?;
        let mut writer = STATE.db.get().writer().await;
        resolve(&credentials.session).await;
        resolve(&credentials.api_key).await;
        writer.write(|db| -> anyhow::Result<()> {
            let session = super::super::hash_secret(&credentials.session);
            lyra_db::users::revoke_session_by_token_hash(db, &session)?;
            let api_key = super::super::hash_secret(&credentials.api_key);
            let api_key = lyra_db::api_keys::find_by_key_hash(db, &api_key)?
                .and_then(|api_key| api_key.db_id)
                .expect("the key exists");
            lyra_db::api_keys::delete_by_id(db, api_key.into())?;
            Ok(())
        })?;
        drop(writer);
        drain().await;
        assert_eq!(stored(&credentials)?, (0, None));
        let caches = &STATE.generation().auth_caches;
        assert!(caches.session_last_seen.lock().expect("cache").is_empty());
        assert!(caches.api_key_last_used.lock().expect("cache").is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn no_more_touches_wait_than_the_cap() -> anyhow::Result<()> {
        let _guard = testing::runtime_test_lock().await;
        testing::init_library_test_state(std::path::PathBuf::from(".")).await?;
        let _writer = STATE.db.get().writer().await;
        for number in 0..MAX_WAITING as i64 + 10 {
            session_seen(&number.to_string(), 1);
            api_key_used(DbId(number + 1), number.to_string(), 1);
        }
        session_seen("0", 2);
        let generation = STATE.generation();
        let waiting = generation.auth_caches.touches.lock();
        assert_eq!(waiting.sessions.len(), MAX_WAITING);
        assert_eq!(waiting.api_keys.len(), MAX_WAITING);
        assert_eq!(
            waiting.sessions["0"], 2,
            "a waiting session keeps its latest"
        );
        Ok(())
    }
}
