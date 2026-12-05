// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Per user, the channels that carry news to the user's sockets.

use std::{
    collections::HashMap,
    sync::Mutex,
};

use tokio::sync::{
    broadcast,
    watch,
};

use super::messages::EventMessage;

/// How many events a user's slowest socket may fall behind before it lags.
pub(crate) const EVENT_CAPACITY: usize = 64;

/// Generation-owned per-user channels.
#[derive(Default)]
pub(crate) struct UserChannels {
    /// Per user, the events for every one of the user's sockets, which each filters for itself.
    events: Mutex<HashMap<String, broadcast::Sender<EventMessage>>>,
    /// Per user, a notice that the user's connections may look different: one registered,
    /// declared capabilities or closed, or a connection's binding changed. Notices coalesce.
    connection_changes: Mutex<HashMap<String, watch::Sender<()>>>,
}

pub(crate) fn subscribe_events(user_public_id: &str) -> broadcast::Receiver<EventMessage> {
    let generation = crate::services::STATE.generation();
    let mut events = generation
        .user_channels
        .events
        .lock()
        .expect("user event channel mutex poisoned");
    events
        .entry(user_public_id.to_string())
        .or_insert_with(|| broadcast::channel(EVENT_CAPACITY).0)
        .subscribe()
}

pub(crate) fn unsubscribe_events(user_public_id: &str) {
    let generation = crate::services::STATE.generation();
    let mut events = generation
        .user_channels
        .events
        .lock()
        .expect("user event channel mutex poisoned");
    if events
        .get(user_public_id)
        .is_some_and(|sender| sender.receiver_count() == 0)
    {
        events.remove(user_public_id);
    }
}

/// Sends `event` to the user's sockets, unthrottled: a socket that falls behind learns it lagged.
pub(crate) fn publish_event(user_public_id: &str, event: EventMessage) {
    let generation = crate::services::STATE.generation();
    let mut events = generation
        .user_channels
        .events
        .lock()
        .expect("user event channel mutex poisoned");
    let remove_idle = events
        .get(user_public_id)
        .is_some_and(|sender| sender.send(event).is_err());
    if remove_idle {
        events.remove(user_public_id);
    }
}

/// Waits for the next change to the user's connections after this call.
pub(crate) fn watch_connection_changes(user_public_id: &str) -> watch::Receiver<()> {
    let generation = crate::services::STATE.generation();
    let mut watchers = generation
        .user_channels
        .connection_changes
        .lock()
        .expect("connection change mutex poisoned");
    watchers
        .entry(user_public_id.to_string())
        .or_insert_with(|| watch::channel(()).0)
        .subscribe()
}

pub(crate) fn notify_connection_change(user_public_id: &str) {
    let generation = crate::services::STATE.generation();
    let mut watchers = generation
        .user_channels
        .connection_changes
        .lock()
        .expect("connection change mutex poisoned");
    let remove_idle = watchers
        .get(user_public_id)
        .is_some_and(|sender| sender.send(()).is_err());
    if remove_idle {
        watchers.remove(user_public_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::remote::messages::ConnectionClosed;

    fn event(id: &str) -> EventMessage {
        EventMessage::ConnectionClosed(ConnectionClosed { id: id.to_string() })
    }

    #[test]
    fn event_lag_is_isolated_by_user() {
        let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
        crate::services::testing::init_default_test_state().expect("init test state");

        let mut flooded = subscribe_events("flooded");
        let mut unrelated = subscribe_events("unrelated");
        for index in 0..=EVENT_CAPACITY {
            publish_event("flooded", event(&format!("flood-{index}")));
        }

        assert!(matches!(
            flooded.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(1))
        ));
        assert!(matches!(
            unrelated.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));

        publish_event("unrelated", event("unrelated-event"));
        assert_eq!(
            unrelated.try_recv().expect("unrelated event"),
            event("unrelated-event")
        );
    }
}
