// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::services::playback_sessions::PlaybackUpdatePayload;
use crate::services::playbacks::QueueSource;
use crate::services::remote::connections::Connection;
use crate::services::remote::constants::{
    PlayPlacement,
    RemoteAction,
};
#[cfg(feature = "docgen")]
use asyncapi_rust::{
    AsyncApi,
    ToAsyncApiMessage,
};
use lyra_db::{
    bookmarks::Bookmark,
    entities::MetadataEntityType,
    favorites::FavoriteKind,
};
use serde::{
    Deserialize,
    Serialize,
};

/// Typed command envelope — each action carries its own payload shape.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "docgen", derive(ToAsyncApiMessage))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub(crate) enum ClientCommand {
    #[cfg_attr(
        feature = "docgen",
        asyncapi(summary = "Declare which remote control commands this connection supports")
    )]
    DeclareCapabilities {
        id: String,
        commands: Vec<RemoteAction>,
    },
    #[cfg_attr(feature = "docgen", asyncapi(summary = "Start playback on target"))]
    Play(RemoteControlCommand),
    #[cfg_attr(
        feature = "docgen",
        asyncapi(summary = "Ask target to play specific tracks")
    )]
    PlayTracks(PlayTracksCommand),
    #[cfg_attr(feature = "docgen", asyncapi(summary = "Pause playback on target"))]
    Pause(RemoteControlCommand),
    #[cfg_attr(feature = "docgen", asyncapi(summary = "Resume playback on target"))]
    Unpause(RemoteControlCommand),
    #[cfg_attr(feature = "docgen", asyncapi(summary = "Stop playback on target"))]
    Stop(RemoteControlCommand),
    #[cfg_attr(feature = "docgen", asyncapi(summary = "Seek to position on target"))]
    Seek(SeekCommand),
    #[cfg_attr(feature = "docgen", asyncapi(summary = "Skip to next track on target"))]
    NextTrack(RemoteControlCommand),
    #[cfg_attr(
        feature = "docgen",
        asyncapi(summary = "Go to previous track on target")
    )]
    PreviousTrack(RemoteControlCommand),
    #[cfg_attr(feature = "docgen", asyncapi(summary = "Set volume level on target"))]
    SetVolume(SetVolumeCommand),
    #[cfg_attr(
        feature = "docgen",
        asyncapi(summary = "Ask target to fetch and apply an exact durable playback queue")
    )]
    HandoffQueue(HandoffQueueCommand),
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct RemoteControlCommand {
    pub(crate) id: String,
    pub(crate) target: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct PlayTracksCommand {
    pub(crate) id: String,
    pub(crate) target: String,
    /// Public track ids, in order and with repeats, each visible to the target's user. Holds at
    /// least one id.
    pub(crate) track_ids: Vec<String>,
    pub(crate) placement: PlayPlacement,
    /// 0-based index in `track_ids` of the track to start from; the first one by default.
    pub(crate) start_index: Option<u64>,
    /// Where to start that track; its beginning by default.
    pub(crate) start_position_ms: Option<u64>,
    /// What the tracks play from, as a playback queue's `source` names it, visible to the target's
    /// user. Only with placement `now`: tracks added to a queue keep its source.
    #[serde(default)]
    pub(crate) source: Option<QueueSource>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct SeekCommand {
    pub(crate) id: String,
    pub(crate) target: String,
    pub(crate) position_ms: u64,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct SetVolumeCommand {
    pub(crate) id: String,
    pub(crate) target: String,
    pub(crate) level: f32,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct HandoffQueueCommand {
    pub(crate) id: String,
    pub(crate) target: String,
    pub(crate) playback_id: String,
    /// The sender's exact queue revision. A queue holding tracks the user can't play is first
    /// stored as the user can play it, as the next revision, which the target is handed instead.
    pub(crate) queue_revision: u64,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "docgen", derive(ToAsyncApiMessage))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum OutgoingMessage {
    #[cfg_attr(feature = "docgen", asyncapi(summary = "Response to a client command"))]
    Response(ResponseMessage),
    #[cfg_attr(
        feature = "docgen",
        asyncapi(summary = "Server-initiated event, told apart by `event`")
    )]
    Event(EventMessage),
    #[cfg_attr(
        feature = "docgen",
        asyncapi(summary = "Remote control command forwarded from another connection")
    )]
    Command(ForwardedCommand),
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ForwardedCommand {
    Play {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
    },
    PlayTracks {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
        /// Public track ids, in order and with repeats.
        track_ids: Vec<String>,
        placement: PlayPlacement,
        /// 0-based index in `track_ids` of the track to start from; the first one when absent.
        #[serde(skip_serializing_if = "Option::is_none")]
        start_index: Option<u64>,
        /// Where to start that track; its beginning when absent.
        #[serde(skip_serializing_if = "Option::is_none")]
        start_position_ms: Option<u64>,
        /// What the tracks play from, which the queue the target plays them in takes as its
        /// `source`. Only with placement `now`; with `next` or `last` the target's queue keeps its
        /// source, and a queue the target starts for them has none.
        #[serde(skip_serializing_if = "Option::is_none")]
        source: Option<QueueSource>,
    },
    Pause {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
    },
    Unpause {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
    },
    Stop {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
    },
    Seek {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
        position_ms: u64,
    },
    NextTrack {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
    },
    PreviousTrack {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
    },
    SetVolume {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
        level: f32,
    },
    HandoffQueue {
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
        playback_id: String,
        /// The revision to read the queue at and report progress against.
        queue_revision: u64,
        /// The current track's play, which the target continues by reporting progress with it.
        /// Absent when there is none to continue, as when the handoff's queue dropped the track the
        /// sender played, and the target starts a new play.
        #[serde(skip_serializing_if = "Option::is_none")]
        play_id: Option<String>,
        /// Opaque correlation token whose exact progress report completes the handoff.
        handoff_token: String,
    },
}

/// Response to a client command, correlated by `id`.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct ResponseMessage {
    pub(crate) id: String,
    pub(crate) status: ResponseStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ResponseStatus {
    Ok,
    Error,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", content = "data", rename_all = "snake_case")]
pub(crate) enum EventMessage {
    /// A playback the connection may see changed state.
    PlaybackStateChanged(PlaybackUpdatePayload),
    /// Events were dropped; refetch state over REST. Caller state cached per ID, such as
    /// favorites, ratings and bookmarks, is stale: drop it, and the answers of checks sent before
    /// this event.
    SyncRequired(SyncRequired),
    /// Sent first on every connection, describing the connection itself. A new connection is
    /// never sent `sync_required` for what happened before it, so a client drops caller state it
    /// cached per ID, such as favorites, ratings and bookmarks, on every `connected`, and the
    /// answers of checks sent before it.
    Connected(Connection),
    /// One of the user's connections opened, declared its capabilities, started or stopped
    /// driving a playback, or had its remote control degrade or recover.
    ConnectionUpdated(Connection),
    /// One of the user's connections closed.
    ConnectionClosed(ConnectionClosed),
    /// The user favorited or unfavorited a target, from any client, plugins included. Only the
    /// user's own changes are sent; a merge or deletion of the target sends none. For the
    /// target, this event wins over the answer of a `POST /api/me/favorites/check` in flight
    /// when it arrives.
    FavoriteChanged(FavoriteChanged),
    /// The user rated a target or cleared its rating, from any client, plugins included. Only the
    /// user's own changes are sent; a merge or deletion of the target sends none. For the
    /// target, this event wins over the answer of a `POST /api/me/ratings/check` in flight when
    /// it arrives.
    RatingChanged(RatingChanged),
    /// The user set or removed their bookmark of a track, from any client, plugins included. Only
    /// the user's own changes are sent; a merge or deletion of the track sends none. For the
    /// track, this event wins over the answer of a `POST /api/me/bookmarks/check` in flight when
    /// it arrives.
    BookmarkChanged(BookmarkChanged),
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct SyncRequired {}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct ConnectionClosed {
    pub(crate) id: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct FavoriteChanged {
    pub(crate) target_id: String,
    pub(crate) target_type: FavoriteKind,
    /// Whether the user favorites the target now, as `POST /api/me/favorites/check` answers.
    pub(crate) favorited: bool,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct RatingChanged {
    pub(crate) target_id: String,
    pub(crate) target_type: MetadataEntityType,
    /// The user's 1-5 rating now, or null once cleared, as `POST /api/me/ratings/check` answers.
    pub(crate) rating: Option<u8>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct BookmarkChanged {
    pub(crate) track_id: String,
    /// The user's bookmark now, or null once removed, as `POST /api/me/bookmarks/check` answers.
    pub(crate) bookmark: Option<Bookmark>,
}

impl ResponseMessage {
    pub(crate) fn ok(id: String) -> Self {
        Self {
            id,
            status: ResponseStatus::Ok,
            error: None,
        }
    }

    pub(crate) fn error(id: String, error: impl Into<String>) -> Self {
        Self {
            id,
            status: ResponseStatus::Error,
            error: Some(error.into()),
        }
    }
}

/// AsyncAPI specification for the WebSocket remote control protocol.
#[cfg(feature = "docgen")]
#[allow(clippy::duplicated_attributes)]
#[derive(AsyncApi)]
#[asyncapi(
    title = "Lyra WebSocket Remote Control",
    // The derive requires a literal; `lyra_server::asyncapi_spec` sets the package version.
    version = "0.0.0",
    description = "WebSocket protocol for native playback session reporting and remote control between connections. Connect to `/ws?ticket=<ticket>&session_key=<key>` with a ticket from `POST /api/me/connections/tickets`."
)]
#[asyncapi_server(
    name = "default",
    host = "localhost:3000",
    protocol = "ws",
    pathname = "/ws",
    description = "Lyra server"
)]
#[asyncapi_channel(name = "remote_control", address = "/ws")]
#[asyncapi_operation(name = "clientMessage", action = "send", channel = "remote_control")]
#[asyncapi_operation(name = "serverMessage", action = "receive", channel = "remote_control")]
#[asyncapi_messages(ClientCommand, OutgoingMessage)]
pub(crate) struct WsApiSpec;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_keep_the_event_and_data_envelope() {
        let closed = OutgoingMessage::Event(EventMessage::ConnectionClosed(ConnectionClosed {
            id: "conn".to_string(),
        }));
        assert_eq!(
            serde_json::to_value(&closed).unwrap(),
            serde_json::json!({
                "type": "event",
                "event": "connection_closed",
                "data": { "id": "conn" },
            })
        );
        let sync = OutgoingMessage::Event(EventMessage::SyncRequired(SyncRequired {}));
        assert_eq!(
            serde_json::to_value(&sync).unwrap(),
            serde_json::json!({ "type": "event", "event": "sync_required", "data": {} })
        );
    }

    #[test]
    fn caller_state_events_carry_the_check_responses_values() {
        let favorite = OutgoingMessage::Event(EventMessage::FavoriteChanged(FavoriteChanged {
            target_id: "release".to_string(),
            target_type: FavoriteKind::Release,
            favorited: false,
        }));
        assert_eq!(
            serde_json::to_value(&favorite).unwrap(),
            serde_json::json!({
                "type": "event",
                "event": "favorite_changed",
                "data": { "target_id": "release", "target_type": "release", "favorited": false },
            })
        );
        let cleared = OutgoingMessage::Event(EventMessage::RatingChanged(RatingChanged {
            target_id: "artist".to_string(),
            target_type: MetadataEntityType::Artist,
            rating: None,
        }));
        assert_eq!(
            serde_json::to_value(&cleared).unwrap(),
            serde_json::json!({
                "type": "event",
                "event": "rating_changed",
                "data": { "target_id": "artist", "target_type": "artist", "rating": null },
            })
        );
        let bookmarked = OutgoingMessage::Event(EventMessage::BookmarkChanged(BookmarkChanged {
            track_id: "track".to_string(),
            bookmark: Some(Bookmark {
                position_ms: 42_000,
                comment: None,
                created_at_ms: 100,
                updated_at_ms: 200,
            }),
        }));
        assert_eq!(
            serde_json::to_value(&bookmarked).unwrap(),
            serde_json::json!({
                "type": "event",
                "event": "bookmark_changed",
                "data": {
                    "track_id": "track",
                    "bookmark": {
                        "position_ms": 42_000,
                        "comment": null,
                        "created_at_ms": 100,
                        "updated_at_ms": 200,
                    },
                },
            })
        );
        let removed = OutgoingMessage::Event(EventMessage::BookmarkChanged(BookmarkChanged {
            track_id: "track".to_string(),
            bookmark: None,
        }));
        assert_eq!(
            serde_json::to_value(&removed).unwrap(),
            serde_json::json!({
                "type": "event",
                "event": "bookmark_changed",
                "data": { "track_id": "track", "bookmark": null },
            })
        );
    }

    #[test]
    fn play_tracks_carries_its_placement_and_omits_unset_fields() {
        let ClientCommand::PlayTracks(command) = serde_json::from_str(
            r#"{"action":"play_tracks","id":"abc","target":"2","track_ids":["t"],"placement":"next"}"#,
        )
        .unwrap() else {
            panic!("expected a play_tracks command");
        };
        assert_eq!(command.placement, PlayPlacement::Next);
        assert_eq!(
            (command.start_index, command.start_position_ms),
            (None, None)
        );

        let forwarded = OutgoingMessage::Command(ForwardedCommand::PlayTracks {
            from: Some("source".to_string()),
            track_ids: vec!["t".to_string()],
            placement: PlayPlacement::Now,
            start_index: None,
            start_position_ms: Some(1000),
            source: None,
        });
        assert_eq!(
            serde_json::to_value(&forwarded).unwrap(),
            serde_json::json!({
                "type": "command",
                "action": "play_tracks",
                "from": "source",
                "track_ids": ["t"],
                "placement": "now",
                "start_position_ms": 1000,
            })
        );
    }
}
