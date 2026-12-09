// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::HashMap,
    sync::Arc,
};

use agdb::DbId;
use tokio::sync::{
    Notify,
    oneshot,
};

use super::{
    control::ControlError,
    registry::{
        self,
        ConnectionId,
        ConnectionSnapshot,
    },
};
use crate::{
    services::STATE,
    services::{
        playback_sessions,
        playbacks::{
            self,
            bindings,
        },
    },
};

const HANDOFF_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
const MAX_PENDING_HANDOFFS: usize = 256;
const MAX_PENDING_HANDOFFS_PER_TARGET: usize = 4;

pub(super) type HandoffCompletion = oneshot::Receiver<Result<(), String>>;

enum HandoffPhase {
    AwaitingProgress,
    Applying { failure: Option<String> },
}

struct PendingHandoff {
    source_id: Option<ConnectionId>,
    source_binding: Option<ExpectedSourceBinding>,
    target_id: ConnectionId,
    user_public_id: String,
    playback_id: String,
    queue_revision: u64,
    phase: HandoffPhase,
    timeout_cancel: Arc<Notify>,
    completion_tx: oneshot::Sender<Result<(), String>>,
}

#[derive(Clone, Debug)]
pub(super) struct ExpectedSourceBinding {
    pub(super) user_public_id: String,
    pub(super) session_key: String,
    pub(super) snapshot: bindings::CurrentBindingSnapshot,
}

pub(super) struct ProgressReady {
    pub(super) source_binding: Option<ExpectedSourceBinding>,
    pub(super) target_id: ConnectionId,
}

pub(super) struct PendingHandoffs {
    entries: HashMap<String, PendingHandoff>,
}

impl PendingHandoffs {
    pub(super) fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }

    /// Whether another handoff to the target fits.
    pub(super) fn admit(&self, target_id: ConnectionId) -> Result<(), String> {
        if self.entries.len() >= MAX_PENDING_HANDOFFS {
            return Err("too many pending handoffs".to_string());
        }
        if self
            .entries
            .values()
            .filter(|pending| pending.target_id == target_id)
            .count()
            >= MAX_PENDING_HANDOFFS_PER_TARGET
        {
            return Err("too many pending handoffs for target".to_string());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn begin(
        &mut self,
        source_id: Option<ConnectionId>,
        source_binding: Option<ExpectedSourceBinding>,
        target_id: ConnectionId,
        user_public_id: String,
        playback_id: String,
        queue_revision: u64,
    ) -> Result<(String, HandoffCompletion, Arc<Notify>), String> {
        self.admit(target_id)?;
        Ok(self.insert(
            source_id,
            source_binding,
            target_id,
            user_public_id,
            playback_id,
            queue_revision,
        ))
    }

    /// Adds a pending handoff [`PendingHandoffs::admit`] let in.
    pub(super) fn insert(
        &mut self,
        source_id: Option<ConnectionId>,
        source_binding: Option<ExpectedSourceBinding>,
        target_id: ConnectionId,
        user_public_id: String,
        playback_id: String,
        queue_revision: u64,
    ) -> (String, HandoffCompletion, Arc<Notify>) {
        let token = loop {
            let token = lyra_db::nanoid();
            if !self.entries.contains_key(&token) {
                break token;
            }
        };
        let (completion_tx, completion_rx) = oneshot::channel();
        let timeout_cancel = Arc::new(Notify::new());
        self.entries.insert(
            token.clone(),
            PendingHandoff {
                source_id,
                source_binding,
                target_id,
                user_public_id,
                playback_id,
                queue_revision,
                phase: HandoffPhase::AwaitingProgress,
                timeout_cancel: timeout_cancel.clone(),
                completion_tx,
            },
        );
        (token, completion_rx, timeout_cancel)
    }

    #[cfg(test)]
    pub(super) fn pending_target(&self, token: &str) -> Result<ConnectionId, String> {
        let pending = self
            .entries
            .get(token)
            .ok_or_else(|| "handoff is not pending".to_string())?;
        if !matches!(pending.phase, HandoffPhase::AwaitingProgress) {
            return Err("handoff is no longer awaiting progress".to_string());
        }
        Ok(pending.target_id)
    }

    pub(super) fn validate_progress_reference(
        &self,
        token: &str,
        user_public_id: &str,
        playback_id: &str,
        queue_revision: u64,
    ) -> Result<ConnectionId, String> {
        let pending = self
            .entries
            .get(token)
            .ok_or_else(|| "handoff is not pending".to_string())?;
        if pending.user_public_id != user_public_id
            || pending.playback_id != playback_id
            || pending.queue_revision != queue_revision
        {
            return Err("handoff progress does not match the pending reference".to_string());
        }
        if !matches!(pending.phase, HandoffPhase::AwaitingProgress) {
            return Err("handoff is not awaiting progress".to_string());
        }
        Ok(pending.target_id)
    }

    pub(super) fn claim_progress(&mut self, token: &str) -> Result<(), String> {
        let pending = self
            .entries
            .get_mut(token)
            .ok_or_else(|| "handoff is not pending".to_string())?;
        if !matches!(pending.phase, HandoffPhase::AwaitingProgress) {
            return Err("handoff is not awaiting progress".to_string());
        }
        pending.phase = HandoffPhase::Applying { failure: None };
        Ok(())
    }

    pub(super) fn progress_result(&self, token: &str) -> Option<Result<ProgressReady, String>> {
        let pending = self.entries.get(token)?;
        let HandoffPhase::Applying { failure } = &pending.phase else {
            return None;
        };
        Some(match failure {
            Some(error) => Err(error.clone()),
            None => Ok(ProgressReady {
                source_binding: pending.source_binding.clone(),
                target_id: pending.target_id,
            }),
        })
    }

    pub(super) fn finish_progress(&mut self, token: &str) -> bool {
        let result = {
            let Some(pending) = self.entries.get_mut(token) else {
                return false;
            };
            let HandoffPhase::Applying { failure } = &mut pending.phase else {
                return false;
            };
            failure.take().map_or(Ok(()), Err)
        };
        self.remove_with_result(token, result);
        true
    }

    pub(super) fn abort_progress(&mut self, token: &str, error: String) -> bool {
        let error = {
            let Some(pending) = self.entries.get_mut(token) else {
                return false;
            };
            let HandoffPhase::Applying { failure } = &mut pending.phase else {
                return false;
            };
            failure.take().unwrap_or(error)
        };
        self.remove_with_result(token, Err(error));
        true
    }

    pub(super) fn fail(&mut self, token: &str, error: impl Into<String>) -> bool {
        let error = error.into();
        let remove = {
            let Some(pending) = self.entries.get_mut(token) else {
                return false;
            };
            match &mut pending.phase {
                HandoffPhase::AwaitingProgress => true,
                HandoffPhase::Applying { failure } => {
                    if failure.is_none() {
                        *failure = Some(error.clone());
                    }
                    pending.timeout_cancel.notify_one();
                    false
                }
            }
        };
        if remove {
            self.remove_with_result(token, Err(error));
        }
        true
    }

    pub(super) fn fail_for_connection(&mut self, connection_id: ConnectionId) -> usize {
        let tokens = self
            .entries
            .iter()
            .filter(|(_, pending)| {
                pending.source_id == Some(connection_id) || pending.target_id == connection_id
            })
            .map(|(token, _)| token.clone())
            .collect::<Vec<_>>();
        for token in &tokens {
            self.fail(token, "handoff connection disconnected");
        }
        tokens.len()
    }

    pub(super) fn fail_for_playback_revision(
        &mut self,
        playback_id: &str,
        current_revision: u64,
    ) -> usize {
        let tokens = self
            .entries
            .iter()
            .filter(|(_, pending)| {
                pending.playback_id == playback_id && pending.queue_revision != current_revision
            })
            .map(|(token, _)| token.clone())
            .collect::<Vec<_>>();
        for token in &tokens {
            self.fail(
                token,
                format!("queue revision changed to {current_revision} during handoff"),
            );
        }
        tokens.len()
    }

    pub(super) fn fail_for_playback(&mut self, playback_id: &str) -> usize {
        let tokens = self
            .entries
            .iter()
            .filter(|(_, pending)| pending.playback_id == playback_id)
            .map(|(token, _)| token.clone())
            .collect::<Vec<_>>();
        for token in &tokens {
            self.fail(token, "playback deleted during handoff");
        }
        tokens.len()
    }

    fn remove_with_result(&mut self, token: &str, result: Result<(), String>) {
        if let Some(pending) = self.entries.remove(token) {
            pending.timeout_cancel.notify_one();
            let _ = pending.completion_tx.send(result);
        }
    }
}

/// Begins a handoff whose command the test sends itself.
#[cfg(test)]
pub(crate) async fn begin(
    source_id: Option<ConnectionId>,
    target_id: ConnectionId,
    user_public_id: String,
    playback_id: String,
    queue_revision: u64,
) -> Result<(String, oneshot::Receiver<Result<(), String>>), String> {
    let (token, completion_rx, timeout_cancel) = registry::insert_handoff(
        source_id,
        target_id,
        user_public_id,
        playback_id,
        queue_revision,
    )
    .await?;
    expire_after_timeout(token.clone(), timeout_cancel);
    Ok((token, completion_rx))
}

/// Fails the pending handoff once [`HANDOFF_TIMEOUT`] passes, unless it settles first.
fn expire_after_timeout(token: String, timeout_cancel: Arc<Notify>) {
    tokio::spawn(async move {
        tokio::select! {
            () = tokio::time::sleep(HANDOFF_TIMEOUT) => {
                registry::fail_handoff(&token, "handoff timed out").await;
            }
            () = timeout_cancel.notified() => {}
        }
    });
}

pub(crate) struct ProgressClaim {
    token: Option<String>,
}

impl ProgressClaim {
    pub(crate) fn commit(mut self, applied: AppliedProgress) -> CommittedProgress {
        CommittedProgress {
            token: self.token.take(),
            applied: Some(applied),
        }
    }

    pub(crate) async fn abort(mut self, error: impl Into<String>) -> bool {
        let aborted = registry::abort_handoff_progress(
            self.token
                .as_deref()
                .expect("active progress claim must retain its token"),
            error.into(),
        )
        .await;
        self.token.take();
        aborted
    }
}

pub(crate) struct CommittedProgress {
    token: Option<String>,
    applied: Option<AppliedProgress>,
}

#[derive(Clone, Debug)]
pub(crate) struct AppliedProgress {
    pub(crate) user_public_id: String,
    pub(crate) playback_db_id: DbId,
    pub(crate) playback_public_id: String,
    pub(crate) queue_revision: u64,
    pub(crate) expected_session: lyra_db::PlaybackSession,
}

impl CommittedProgress {
    pub(crate) async fn finish(mut self) -> bool {
        let token = self
            .token
            .take()
            .expect("committed progress must retain its token");
        let applied = self
            .applied
            .take()
            .expect("committed progress must retain its applied session");
        tokio::spawn(async move { finish_committed_progress(&token, &applied).await })
            .await
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub(crate) async fn finish_after_db_lock(mut self, db_locked: oneshot::Sender<()>) -> bool {
        let token = self
            .token
            .take()
            .expect("committed progress must retain its token");
        let applied = self
            .applied
            .take()
            .expect("committed progress must retain its applied session");
        tokio::spawn(async move {
            finish_committed_progress_observed(&token, &applied, || {
                let _ = db_locked.send(());
            })
            .await
        })
        .await
        .unwrap_or(false)
    }
}

/// The handoff owner's `DbId` under the caller's guard, or `None` once the owner is gone.
fn owner_db_id(
    db: &impl lyra_db::DbAccess,
    user_public_id: &str,
) -> Result<Option<DbId>, playbacks::PlaybackError> {
    lyra_db::users::find_db_id_by_public_id(db, user_public_id)
        .map_err(playbacks::PlaybackError::Internal)
}

async fn finish_committed_progress(token: &str, applied: &AppliedProgress) -> bool {
    finish_committed_progress_observed(token, applied, || {}).await
}

async fn finish_committed_progress_observed(
    token: &str,
    applied: &AppliedProgress,
    after_db_lock: impl FnOnce(),
) -> bool {
    let finish = {
        // Durable playback mutations write before invalidating the registry. Holding the turn
        // to write through binding makes that order total: either the handoff finishes first or
        // its reference is stale.
        let turn = STATE.db.writer().await;
        let current = STATE.db.read(|db| {
            let Some(user_db_id) = owner_db_id(db, &applied.user_public_id)? else {
                return Ok(None);
            };
            playbacks::current_handoff_playback(
                db,
                applied.playback_db_id,
                &applied.playback_public_id,
                applied.queue_revision,
                user_db_id,
                &applied.expected_session,
            )
        });
        let invalid_reference = match current {
            Ok(Some(_)) => None,
            Ok(None) => Some("playback changed while applying handoff progress".to_string()),
            Err(error) => {
                tracing::error!(%error, "failed to validate committed handoff progress");
                Some("failed to validate committed handoff progress".to_string())
            }
        };
        after_db_lock();
        let finish = registry::finish_handoff_progress(token, applied, invalid_reference).await;
        drop(turn);
        finish
    };
    match finish {
        registry::FinishProgress::Completed => true,
        registry::FinishProgress::Failed | registry::FinishProgress::Missing => {
            let now_ms = playback_sessions::now_ms()
                .unwrap_or(applied.expected_session.updated_at_ms)
                .max(applied.expected_session.updated_at_ms);
            let mut writer = STATE.db.writer().await;
            let update = writer
                .write_outside_catalog(|db| match owner_db_id(db, &applied.user_public_id) {
                    Ok(Some(user_db_id)) => playbacks::compensate_failed_handoff_progress(
                        db,
                        playbacks::CompensateProgressRequest {
                            playback_db_id: applied.playback_db_id,
                            playback_public_id: applied.playback_public_id.clone(),
                            queue_revision: applied.queue_revision,
                            user_db_id,
                            expected_session: applied.expected_session.clone(),
                            now_ms,
                        },
                    ),
                    Ok(None) => Ok(None),
                    Err(error) => Err(error),
                })
                .map(|report| report.map(|report| report.finish(&mut writer)));
            drop(writer);
            match update {
                Ok(Some(update)) => {
                    playback_sessions::dispatch_playback_update(&update.session, update.event);
                    playback_sessions::dispatch_evicted_updates(update.evicted_playbacks);
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::error!(%error, "failed to pause playback after handoff target disappeared");
                }
            }
            false
        }
    }
}

impl Drop for ProgressClaim {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                registry::abort_handoff_progress(
                    &token,
                    "handoff progress request cancelled".to_string(),
                )
                .await;
            });
        }
    }
}

impl Drop for CommittedProgress {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let applied = self
                .applied
                .take()
                .expect("committed progress must retain its applied session");
            runtime.spawn(async move {
                finish_committed_progress(&token, &applied).await;
            });
        }
    }
}

pub(crate) async fn claim_progress(
    token: &str,
    user_public_id: &str,
    session_key: &str,
    playback_id: &str,
    queue_revision: u64,
) -> Result<ProgressClaim, String> {
    registry::claim_handoff_progress(
        token,
        user_public_id,
        session_key,
        playback_id,
        queue_revision,
    )
    .await?;
    Ok(ProgressClaim {
        token: Some(token.to_string()),
    })
}

pub(crate) async fn fail_for_playback_revision(playback_id: &str, current_revision: u64) -> usize {
    registry::fail_handoffs_for_playback_revision(playback_id, current_revision).await
}

pub(crate) async fn fail_for_playback(playback_id: &str) -> usize {
    registry::fail_handoffs_for_playback(playback_id).await
}

#[cfg(test)]
pub(crate) async fn hold_registry_write_lock_for_test() -> impl Drop {
    registry::hold_write_lock_for_test().await
}

/// Hands the playback off to `target` at `queue_revision`, the sender's, and waits for the target
/// to complete it. A queue holding tracks the user can't play is stored as the target can play it
/// first, as [`playbacks::plan_handoff_queue`] plans, and handed off at that next revision. A
/// refused handoff changes nothing; once its command is queued, a stored playable queue stays
/// whether or not the target completes the handoff. A track hidden after this, before the target
/// reads the queue, still fails the handoff.
pub(crate) async fn dispatch_and_wait(
    source: Option<&ConnectionSnapshot>,
    target: &ConnectionSnapshot,
    playback_id: &str,
    queue_revision: u64,
) -> Result<(), ControlError> {
    let now_ms =
        playback_sessions::now_ms().map_err(|error| ControlError::Handoff(error.to_string()))?;
    // Held from the check through queueing the command, so no queue change lands in between.
    let mut writer = STATE.db.writer().await;
    let plan = STATE
        .db
        .read(|db| match owner_db_id(db, &target.user_public_id) {
            Ok(Some(user_db_id)) => {
                playbacks::plan_handoff_queue(db, user_db_id, playback_id, queue_revision, now_ms)
                    .map_err(|error| error.to_string())
            }
            Ok(None) => Err("user not found".to_string()),
            Err(error) => Err(error.to_string()),
        })
        .map_err(ControlError::Handoff)?;
    let (handoff_token, completion_rx, timeout_cancel, detached_update) =
        registry::dispatch_handoff(
            source.map(|source| source.connection_id),
            target.connection_id,
            target.user_public_id.clone(),
            playback_id.to_string(),
            || {
                let handoff = plan
                    .commit(&mut writer)
                    .map_err(|error| error.to_string())?;
                let detached = handoff
                    .pruned
                    .and_then(|pruned| pruned.detached_session)
                    .and_then(|detached| {
                        bindings::clear_session(
                            detached.playback_session_id,
                            &detached.playback_session_public_id,
                        );
                        detached.update
                    });
                Ok(registry::CommittedHandoff {
                    queue_revision: handoff.revision,
                    play_id: handoff.play_id,
                    after: detached,
                })
            },
        )
        .await?;
    drop(writer);
    if let Some(update) = detached_update {
        playback_sessions::dispatch_playback_update(&update.playback, update.event);
    }
    expire_after_timeout(handoff_token, timeout_cancel);
    match completion_rx.await {
        Ok(result) => result,
        Err(_) => Err("handoff completion channel closed".to_string()),
    }
    .map_err(ControlError::Handoff)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn durable_applied_progress() -> anyhow::Result<AppliedProgress> {
        let mut writer = STATE.db.writer().await;
        let (user_public_id, report) = writer.write(|db| -> anyhow::Result<_> {
            let user = lyra_db::fixtures::test_user("handoff-user")?;
            let user_public_id = user.id.clone();
            let user_db_id = lyra_db::users::create(db, &user)?;
            let track_db_id = lyra_db::fixtures::insert_track(db, "Handoff Track")?;
            let track_public_id = lyra_db::lookup::find_id_by_db_id(db, track_db_id)?
                .expect("test track must have a public ID");
            let principal = crate::services::testing::admin_principal(db, user_db_id);
            let report = playbacks::create_playback(
                db,
                &principal,
                playbacks::CreatePlaybackRequest {
                    id: "playback".to_string(),
                    play_id: lyra_db::nanoid(),
                    client_name: None,
                    queue: playbacks::QueueSnapshot::single(track_public_id),
                    mutation: playback_sessions::PlaybackMutation::default(),
                    now_ms: 1,
                    reporting_connection: None,
                },
            )?;
            Ok((user_public_id, report))
        })?;
        let update = report.finish(&mut writer);
        drop(writer);
        let queue_revision = update.playback.queue().unwrap().revision;
        Ok(AppliedProgress {
            user_public_id,
            playback_db_id: update
                .playback
                .db_id
                .expect("persisted playback must have a database ID"),
            playback_public_id: update.playback.id,
            queue_revision,
            expected_session: update.session.playback,
        })
    }

    fn pending_handoff(
        store: &mut PendingHandoffs,
    ) -> (String, oneshot::Receiver<Result<(), String>>) {
        let (token, completion_rx, _) = store
            .begin(None, None, 2, "user".to_string(), "playback".to_string(), 4)
            .unwrap();
        (token, completion_rx)
    }

    fn synthetic_applied_progress() -> AppliedProgress {
        AppliedProgress {
            user_public_id: "user".to_string(),
            playback_db_id: DbId(20),
            playback_public_id: "playback".to_string(),
            queue_revision: 4,
            expected_session: lyra_db::PlaybackSession {
                db_id: Some(DbId(10)),
                id: "playback-session".to_string(),
                client_name: None,
                plugin_id: None,
                position_ms: 0,
                duration_ms: None,
                played_ms: 0,
                last_position_ms: 0,
                state: lyra_db::PlaybackState::Playing,
                play_id: lyra_db::nanoid(),
                latency_allowance_used_ms: 0,
                rate_permille: 1000,
                counts_as_listen: true,
                last_position_at_ms: 2,
                updated_at_ms: 2,
                live_until_ms: 2 + 5 * 60 * 1000,
                created_at_ms: 1,
            },
        }
    }

    #[test]
    fn exact_progress_completes_handoff() {
        let mut store = PendingHandoffs::new();
        let (token, mut completion_rx) = pending_handoff(&mut store);
        assert_eq!(
            store
                .validate_progress_reference(&token, "user", "playback", 4)
                .unwrap(),
            2
        );
        store.claim_progress(&token).unwrap();
        assert!(store.finish_progress(&token));
        assert!(matches!(completion_rx.try_recv(), Ok(Ok(()))));
        assert!(store.pending_target(&token).is_err());
    }

    #[test]
    fn failure_during_progress_is_deferred_until_progress_finishes() {
        let mut store = PendingHandoffs::new();
        let (token, mut completion_rx) = pending_handoff(&mut store);
        store.claim_progress(&token).unwrap();
        assert!(store.fail(&token, "handoff timed out"));
        assert!(matches!(
            completion_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(store.finish_progress(&token));
        assert_eq!(
            completion_rx.try_recv().unwrap().unwrap_err(),
            "handoff timed out"
        );
    }

    #[test]
    fn disconnect_and_revision_change_resolve_waiters() {
        let mut store = PendingHandoffs::new();
        let (disconnect_token, mut disconnect_rx) = pending_handoff(&mut store);
        assert_eq!(store.fail_for_connection(2), 1);
        assert!(disconnect_rx.try_recv().unwrap().is_err());
        assert!(store.pending_target(&disconnect_token).is_err());

        let (revision_token, mut revision_rx) = pending_handoff(&mut store);
        assert_eq!(store.fail_for_playback_revision("playback", 5), 1);
        assert!(revision_rx.try_recv().unwrap().is_err());
        assert!(store.pending_target(&revision_token).is_err());
    }

    #[tokio::test]
    async fn dropped_progress_claim_aborts_handoff() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        for connection in registry::list_connections().await {
            registry::unregister(connection.connection_id).await;
        }
        let registered = registry::register(
            "user".to_string(),
            None,
            "target-session".to_string(),
            tokio::sync::watch::channel(None).0,
        )
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        let (token, completion_rx) = begin(
            None,
            registered.connection_id,
            "user".to_string(),
            "playback".to_string(),
            4,
        )
        .await
        .map_err(anyhow::Error::msg)?;

        let claim = claim_progress(&token, "user", "target-session", "playback", 4)
            .await
            .map_err(anyhow::Error::msg)?;
        drop(claim);

        let result = tokio::time::timeout(std::time::Duration::from_millis(100), completion_rx)
            .await
            .expect("dropped progress claim should resolve promptly")
            .expect("completion sender should remain live");
        assert_eq!(result.unwrap_err(), "handoff progress request cancelled");
        registry::unregister(registered.connection_id).await;
        drop(registered.command_rx);
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_committed_progress_still_completes() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        for connection in registry::list_connections().await {
            registry::unregister(connection.connection_id).await;
        }
        let applied = durable_applied_progress().await?;
        let registered = registry::register(
            applied.user_public_id.clone(),
            None,
            "target-session".to_string(),
            tokio::sync::watch::channel(None).0,
        )
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        let (token, completion_rx) = begin(
            None,
            registered.connection_id,
            applied.user_public_id.clone(),
            applied.playback_public_id.clone(),
            applied.queue_revision,
        )
        .await
        .map_err(anyhow::Error::msg)?;
        let committed = claim_progress(
            &token,
            &applied.user_public_id,
            "target-session",
            &applied.playback_public_id,
            applied.queue_revision,
        )
        .await
        .map_err(anyhow::Error::msg)?
        .commit(applied.clone());

        let registry_guard = registry::hold_write_lock_for_test().await;
        let (db_locked_tx, db_locked_rx) = oneshot::channel();
        let finish_task =
            tokio::spawn(async move { committed.finish_after_db_lock(db_locked_tx).await });
        db_locked_rx
            .await
            .expect("committed progress must finish durable revalidation");
        finish_task.abort();
        assert!(finish_task.await.unwrap_err().is_cancelled());
        drop(registry_guard);

        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), completion_rx)
                .await
                .expect("committed progress should finish after cancellation")
                .expect("completion sender should remain live")
                .is_ok()
        );
        let target_scope = crate::services::playbacks::bindings::ConnectionKey::new(
            &applied.user_public_id,
            "target-session",
        );
        assert_eq!(
            crate::services::playbacks::bindings::get(&target_scope)
                .and_then(|scope| scope.current_playback_session_id),
            applied.expected_session.db_id
        );
        crate::services::playbacks::bindings::clear(&target_scope);
        registry::unregister(registered.connection_id).await;
        drop(registered.command_rx);
        Ok(())
    }

    #[tokio::test]
    async fn a_completed_handoff_keeps_the_sources_binding_to_another_playback()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        for connection in registry::list_connections().await {
            registry::unregister(connection.connection_id).await;
        }
        let applied = durable_applied_progress().await?;
        let register = async |session_key: &str| {
            registry::register(
                applied.user_public_id.clone(),
                None,
                session_key.to_string(),
                tokio::sync::watch::channel(None).0,
            )
            .await
            .map_err(|error| anyhow::anyhow!(error.to_string()))
        };
        let source = register("source-session").await?;
        let target = register("target-session").await?;
        let source_scope = crate::services::playbacks::bindings::ConnectionKey::new(
            &applied.user_public_id,
            "source-session",
        );
        // The source drives another playback than the one it hands off.
        let other_session_id = DbId(
            applied
                .expected_session
                .db_id
                .expect("persisted playback session")
                .0
                + 10_000,
        );
        crate::services::playbacks::bindings::bind_current(
            &source_scope,
            "other-playback",
            other_session_id,
            &lyra_db::PlaybackSession {
                id: "other-session".to_string(),
                ..applied.expected_session.clone()
            },
            1,
        );
        let bound_epoch = crate::services::playbacks::bindings::get(&source_scope)
            .map(|binding| binding.current_binding_epoch);
        let (token, completion_rx) = begin(
            Some(source.connection_id),
            target.connection_id,
            applied.user_public_id.clone(),
            applied.playback_public_id.clone(),
            applied.queue_revision,
        )
        .await
        .map_err(anyhow::Error::msg)?;
        let committed = claim_progress(
            &token,
            &applied.user_public_id,
            "target-session",
            &applied.playback_public_id,
            applied.queue_revision,
        )
        .await
        .map_err(anyhow::Error::msg)?
        .commit(applied.clone());

        assert!(committed.finish().await);
        assert!(completion_rx.await?.is_ok());
        assert_eq!(
            crate::services::playbacks::bindings::get(&source_scope)
                .map(|binding| binding.current_binding_epoch),
            bound_epoch,
            "the source still drives its other playback"
        );
        let target_scope = crate::services::playbacks::bindings::ConnectionKey::new(
            &applied.user_public_id,
            "target-session",
        );
        crate::services::playbacks::bindings::clear(&target_scope);
        crate::services::playbacks::bindings::clear(&source_scope);
        registry::unregister(source.connection_id).await;
        registry::unregister(target.connection_id).await;
        Ok(())
    }

    #[tokio::test]
    async fn successful_progress_moves_native_scope_from_source_to_target() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        for connection in registry::list_connections().await {
            registry::unregister(connection.connection_id).await;
        }
        let applied = durable_applied_progress().await?;
        let playback_session_id = applied
            .expected_session
            .db_id
            .expect("persisted playback session must have a database ID");
        let source = registry::register(
            applied.user_public_id.clone(),
            None,
            "source-session".to_string(),
            tokio::sync::watch::channel(None).0,
        )
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        let target = registry::register(
            applied.user_public_id.clone(),
            None,
            "target-session".to_string(),
            tokio::sync::watch::channel(None).0,
        )
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        let source_scope = crate::services::playbacks::bindings::ConnectionKey::new(
            &applied.user_public_id,
            "source-session",
        );
        crate::services::playbacks::bindings::bind_current(
            &source_scope,
            &applied.playback_public_id,
            playback_session_id,
            &applied.expected_session,
            1,
        );
        let (token, completion_rx) = begin(
            Some(source.connection_id),
            target.connection_id,
            applied.user_public_id.clone(),
            applied.playback_public_id.clone(),
            applied.queue_revision,
        )
        .await
        .map_err(anyhow::Error::msg)?;
        let newer_source_playback_id = DbId(playback_session_id.0 + 10_000);
        crate::services::playbacks::bindings::bind_current(
            &source_scope,
            &applied.playback_public_id,
            newer_source_playback_id,
            &lyra_db::PlaybackSession {
                id: "newer-source-playback".to_string(),
                ..applied.expected_session.clone()
            },
            2,
        );
        let committed = claim_progress(
            &token,
            &applied.user_public_id,
            "target-session",
            &applied.playback_public_id,
            applied.queue_revision,
        )
        .await
        .map_err(anyhow::Error::msg)?
        .commit(applied.clone());

        assert!(committed.finish().await);
        assert!(completion_rx.await?.is_ok());
        let source_after = crate::services::playbacks::bindings::get(&source_scope)
            .expect("newer source binding must survive handoff completion");
        assert_eq!(
            source_after.current_playback_session_id,
            Some(newer_source_playback_id)
        );
        assert_eq!(
            source_after.previous_playback_session_id,
            Some(playback_session_id)
        );
        let target_scope = crate::services::playbacks::bindings::ConnectionKey::new(
            &applied.user_public_id,
            "target-session",
        );
        assert_eq!(
            crate::services::playbacks::bindings::get(&target_scope)
                .and_then(|scope| scope.current_playback_session_id),
            Some(playback_session_id)
        );
        crate::services::playbacks::bindings::clear(&target_scope);
        crate::services::playbacks::bindings::clear(&source_scope);
        registry::unregister(source.connection_id).await;
        registry::unregister(target.connection_id).await;
        drop(source.command_rx);
        drop(target.command_rx);
        Ok(())
    }

    #[tokio::test]
    async fn committed_progress_requires_exact_durable_session() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        for connection in registry::list_connections().await {
            registry::unregister(connection.connection_id).await;
        }
        let durable = durable_applied_progress().await?;
        let target = registry::register(
            durable.user_public_id.clone(),
            None,
            "target-session".to_string(),
            tokio::sync::watch::channel(None).0,
        )
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        let (token, completion_rx) = begin(
            None,
            target.connection_id,
            durable.user_public_id.clone(),
            durable.playback_public_id.clone(),
            durable.queue_revision,
        )
        .await
        .map_err(anyhow::Error::msg)?;
        let mut stale = durable.clone();
        stale.expected_session.position_ms += 1;
        let committed = claim_progress(
            &token,
            &stale.user_public_id,
            "target-session",
            &stale.playback_public_id,
            stale.queue_revision,
        )
        .await
        .map_err(anyhow::Error::msg)?
        .commit(stale);

        assert!(!committed.finish().await);
        assert_eq!(
            completion_rx.await?.unwrap_err(),
            "playback changed while applying handoff progress"
        );
        assert!(
            STATE
                .db
                .read(|db| -> anyhow::Result<_> {
                    Ok(playbacks::current_handoff_playback(
                        db,
                        durable.playback_db_id,
                        &durable.playback_public_id,
                        durable.queue_revision,
                        lyra_db::users::find_db_id_by_public_id(db, &durable.user_public_id)?
                            .expect("durable user exists"),
                        &durable.expected_session,
                    )?)
                })?
                .is_some()
        );
        let target_scope = crate::services::playbacks::bindings::ConnectionKey::new(
            &durable.user_public_id,
            "target-session",
        );
        assert!(crate::services::playbacks::bindings::get(&target_scope).is_none());
        registry::unregister(target.connection_id).await;
        drop(target.command_rx);
        Ok(())
    }

    #[tokio::test]
    async fn disconnected_target_cannot_be_bound_after_progress_claim() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        for connection in registry::list_connections().await {
            registry::unregister(connection.connection_id).await;
        }
        let target = registry::register(
            "user".to_string(),
            None,
            "target-session".to_string(),
            tokio::sync::watch::channel(None).0,
        )
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        let (token, completion_rx) = begin(
            None,
            target.connection_id,
            "user".to_string(),
            "playback".to_string(),
            4,
        )
        .await
        .map_err(anyhow::Error::msg)?;
        let _claim = claim_progress(&token, "user", "target-session", "playback", 4)
            .await
            .map_err(anyhow::Error::msg)?;
        registry::unregister(target.connection_id).await;
        let applied = synthetic_applied_progress();

        assert!(matches!(
            registry::finish_handoff_progress(&token, &applied, None).await,
            registry::FinishProgress::Failed
        ));
        assert!(completion_rx.await?.is_err());
        let target_scope =
            crate::services::playbacks::bindings::ConnectionKey::new("user", "target-session");
        assert!(crate::services::playbacks::bindings::get(&target_scope).is_none());
        drop(target.command_rx);
        Ok(())
    }
}
