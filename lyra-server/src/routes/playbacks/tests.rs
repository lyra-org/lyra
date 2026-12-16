// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use super::*;
use super::{
    progress::{
        PlaybackProgressRequest,
        report_progress,
    },
    queue::{
        QueueReplaceRequest,
        replace_queue,
    },
};
use crate::routes::request::bearer_credential;
use crate::services::remote::handoffs;
use axum::{
    body::to_bytes,
    http::header::{
        AUTHORIZATION,
        CONTENT_TYPE,
    },
    response::{
        IntoResponse,
        Response,
    },
};
use lyra_db::DbAccessMut;
use tokio::sync::oneshot;

const TEST_PLAY_ID: &str = "route-test-play-0001";
const NEXT_TEST_PLAY_ID: &str = "route-test-play-0002";

struct RouteFixture {
    headers: HeaderMap,
    user_db_id: DbId,
    user_public_id: String,
    first_track_id: String,
    second_track_id: String,
}

#[tokio::test]
async fn reported_reads_share_the_supplied_expiry_cutoff() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let principal = require_principal(bearer_credential(&fixture.headers))
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let observed_at = 1_000;
    let mut writer = STATE.db.writer().await;
    let report = writer.write(|db| -> anyhow::Result<_> {
        let track_db_id =
            lyra_db::lookup::find_node_id_by_id(db, &fixture.first_track_id)?.unwrap();
        Ok(crate::services::playbacks::report_reported_playback(
            db,
            crate::services::playbacks::ReportedPlaybackRequest {
                plugin_id: "external",
                user_db_id: fixture.user_db_id,
                session_key: "player",
                track_db_id,
                play_id: None,
                client_name: None,
                mutation: PlaybackMutation {
                    state: Some(PlaybackState::Playing),
                    ..Default::default()
                },
                now_ms: observed_at,
                active_event: sessions::ActiveEvent::Started,
            },
        )?)
    })?;
    report.finish(&mut writer);
    drop(writer);
    STATE.db.read(|db| -> anyhow::Result<_> {
        let playback = lyra_db::playbacks::get_reported(
            db,
            fixture.user_db_id,
            "external",
            "player",
            observed_at,
        )?
        .unwrap();
        let id = playback.db_id.unwrap();
        let session_id = lyra_db::playbacks::get_current_session_id(db, id)?.unwrap();
        let cutoff = lyra_db::playback_sessions::get_by_id(db, session_id)?
            .unwrap()
            .live_until_ms;
        for (current_ms, visible) in [(cutoff, true), (cutoff + 1, false)] {
            assert_eq!(
                !playbacks::list_visible_projections(db, &principal, false, current_ms)?.is_empty(),
                visible,
            );
            assert_eq!(
                playbacks::get_visible_detail(db, id, &principal, current_ms)?.is_some(),
                visible,
            );
            assert_eq!(
                playbacks::get_owned_projection(db, id, fixture.user_db_id, current_ms)?.is_some(),
                visible,
            );
        }
        Ok(())
    })
}

async fn setup_admin_with_tracks() -> anyhow::Result<RouteFixture> {
    crate::plugins::testing::init_library_test_state(std::path::PathBuf::from(".")).await?;
    for connection in remote_registry::list_connections().await {
        remote_registry::unregister(connection.connection_id).await;
    }
    let (user_db_id, user_public_id, first_track_id, second_track_id) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            lyra_db::roles::ensure_builtin_roles(db)?;
            let user = lyra_db::fixtures::test_user(&format!("playback-route-{}", nanoid()))?;
            let user_public_id = user.id.clone();
            let user_db_id = lyra_db::users::create(db, &user)?;
            lyra_db::roles::ensure_user_has_role(
                db,
                user_db_id,
                lyra_db::roles::BUILTIN_ADMIN_ROLE,
            )?;
            let first_track_db_id = lyra_db::fixtures::insert_track(db, "First")?;
            let second_track_db_id = lyra_db::fixtures::insert_track(db, "Second")?;
            Ok((
                user_db_id,
                user_public_id,
                resolve_id(db, first_track_db_id)?,
                resolve_id(db, second_track_db_id)?,
            ))
        })
        .await?;
    let session = crate::services::testing::create_session(user_db_id, Default::default()).await?;
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, format!("Bearer {}", session.token).parse()?);
    Ok(RouteFixture {
        headers,
        user_db_id,
        user_public_id,
        first_track_id,
        second_track_id,
    })
}

async fn assert_queue_revision_conflict(
    response: Response,
    expected_revision: u64,
    current_revision: u64,
) {
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        response.headers().get(CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let body = to_bytes(response.into_body(), 64 * 1024)
        .await
        .expect("conflict body should be readable");
    let body: serde_json::Value =
        serde_json::from_slice(&body).expect("conflict body should be JSON");
    assert_eq!(body["code"], "queue_revision_conflict");
    assert_eq!(body["expected_revision"], expected_revision);
    assert_eq!(body["current_revision"], current_revision);
}

#[test]
fn active_filter_requires_a_live_current_session() {
    let current_ms = 1_000_000;
    let playback = lyra_db::playbacks::Playback {
        db_id: Some(DbId(1)),
        id: "playback".to_string(),
        source: lyra_db::playbacks::PlaybackSource::Queue(lyra_db::playbacks::Queue {
            revision: 1,
            track_ids: vec!["track".to_string()],
            current_index: 0,
            repeat_mode: playbacks::RepeatMode::None,
            unshuffled_track_ids: None,
            source: None,
        }),
        created_at_ms: 1,
        updated_at_ms: 1,
        created_play_id: None,
    };
    let current = playbacks::CurrentSession {
        track_db_id: DbId(3),
        track_public_id: "track".to_string(),
        playback: lyra_db::PlaybackSession {
            db_id: Some(DbId(2)),
            id: "internal".to_string(),
            client_name: None,
            plugin_id: None,
            position_ms: 0,
            duration_ms: None,
            played_ms: 0,
            last_position_ms: 0,
            state: PlaybackState::Playing,
            play_id: lyra_db::nanoid(),
            latency_allowance_used_ms: 0,
            rate_permille: 1000,
            counts_as_listen: true,
            last_position_at_ms: current_ms,
            updated_at_ms: current_ms,
            live_until_ms: current_ms,
            created_at_ms: 1,
        },
    };
    let record = playbacks::PlaybackDetail {
        playback_db_id: DbId(1),
        playback,
        current_session: Some(current.clone()),
        current_client: None,
    };
    assert!(playback_is_active(
        record.current_session.as_ref(),
        current_ms
    ));

    let mut terminal = record.clone();
    terminal.current_session.as_mut().unwrap().playback.state = PlaybackState::Stopped;
    assert!(!playback_is_active(
        terminal.current_session.as_ref(),
        current_ms
    ));

    let mut stale = record;
    stale
        .current_session
        .as_mut()
        .unwrap()
        .playback
        .live_until_ms = current_ms - 1;
    assert!(!playback_is_active(
        stale.current_session.as_ref(),
        current_ms
    ));
}

#[tokio::test]
async fn response_keeps_initiating_and_controlling_client_names_distinct() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let mut fixture = setup_admin_with_tracks().await?;
    let session = crate::services::testing::create_session(
        fixture.user_db_id,
        crate::services::auth::sessions::SessionMetadata {
            client_name: Some("Initiating Client".to_string()),
            ..Default::default()
        },
    )
    .await?;
    fixture
        .headers
        .insert(AUTHORIZATION, format!("Bearer {}", session.token).parse()?);
    let registered = remote_registry::register(
        fixture.user_public_id.clone(),
        Some("Controlling Client".to_string()),
        "controller-session".to_string(),
        tokio::sync::watch::channel(None).0,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let target_id = registered.connection_id;

    let (_, Json(created)) = create_playback(
        fixture.headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id),
            position_ms: Some(0),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: Some("controller-session".to_string()),
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(created.client_name.as_deref(), Some("Initiating Client"));

    let Json(detail) = get_playback(
        fixture.headers,
        Path(created.id.clone()),
        Query(PlaybackDetailQuery {
            inc: Some(vec!["controller".to_string()]),
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let json = serde_json::to_value(detail)?;
    assert_eq!(json["client_name"], "Initiating Client");
    assert!(json["current"].get("client_name").is_none());
    assert_eq!(json["controller"]["client_name"], "Controlling Client");
    assert_eq!(json["controller"]["id"], registered.public_id.as_str());
    assert_eq!(json["controller"]["playback_id"], created.id.as_str());
    assert!(json["controller"].get("session_key").is_none());

    remote_registry::unregister(target_id).await;
    drop(registered.command_rx);
    Ok(())
}

#[tokio::test]
async fn list_playbacks_pages_by_offset() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    for index in 0..5 {
        let (status, _) = create_playback(
            fixture.headers.clone(),
            Json(PlaybackCreateRequest {
                play_id: format!("route-test-page-{index:04}"),
                queue: QueueSnapshot::single(fixture.first_track_id.clone()),
                position_ms: Some(0),
                duration_ms: Some(100_000),
                state: Some(PlaybackState::Paused),
                rate: None,
                counts_as_listen: None,
                connection_session_key: None,
            }),
        )
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        assert_eq!(status, StatusCode::CREATED);
    }
    let page = async |limit: u64, offset: u64| {
        let query = PlaybackQuery {
            page: routes::PageQuery {
                limit: Some(limit),
                offset: Some(offset),
            },
            ..PlaybackQuery::default()
        };
        let Json(page) = list_playbacks(fixture.headers.clone(), Query(query))
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        anyhow::Ok((
            page.items
                .into_iter()
                .map(|playback| playback.id)
                .collect::<Vec<_>>(),
            page.total,
            page.offset,
        ))
    };

    let (whole, total, _) = page(100, 0).await?;
    assert_eq!((whole.len(), total), (5, 5));
    let mut paged = Vec::new();
    for offset in [0, 2, 4] {
        let (ids, total, at) = page(2, offset).await?;
        assert_eq!((total, at), (5, offset));
        paged.extend(ids);
    }
    assert_eq!(paged, whole);

    assert_eq!(page(2, 9).await?, (Vec::new(), 5, 5));
    Ok(())
}

#[tokio::test]
async fn create_replace_queue_and_advance_current_track() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let headers = fixture.headers;
    let first_track_id = fixture.first_track_id;
    let second_track_id = fixture.second_track_id;

    let (status, Json(created)) = create_playback(
        headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot {
                track_ids: vec![first_track_id.clone(), second_track_id.clone()],
                current_index: 0,
                repeat_mode: playbacks::RepeatMode::All,
                unshuffled_track_ids: None,
                source: None,
            },
            position_ms: Some(0),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created.queue_revision, Some(1));
    assert_eq!(created.current.as_ref().unwrap().track_id, first_track_id);
    assert_eq!(
        created.updated_at,
        created.current.as_ref().unwrap().updated_at
    );

    let Json(replaced) = replace_queue(
        headers.clone(),
        Path(created.id.clone()),
        Json(QueueReplaceRequest {
            expected_revision: 1,
            snapshot: QueueSnapshot {
                track_ids: vec![first_track_id, second_track_id.clone()],
                current_index: 1,
                repeat_mode: playbacks::RepeatMode::All,
                unshuffled_track_ids: None,
                source: None,
            },
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(replaced.revision, 2);

    let stale = replace_queue(
        headers.clone(),
        Path(created.id.clone()),
        Json(QueueReplaceRequest {
            expected_revision: 1,
            snapshot: QueueSnapshot::single("missing-track".to_string()),
        }),
    )
    .await
    .expect_err("stale CAS must fail")
    .into_response();
    assert_queue_revision_conflict(stale, 1, 2).await;

    let Json(progressed) = report_progress(
        headers,
        Path(created.id),
        Json(PlaybackProgressRequest {
            play_id: NEXT_TEST_PLAY_ID.to_string(),
            queue_revision: 2,
            track_id: Some(second_track_id.clone()),
            position_ms: Some(500),
            duration_ms: Some(90_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
            handoff_token: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(progressed.queue_revision, Some(2));
    assert_eq!(
        progressed.current.as_ref().unwrap().track_id,
        second_track_id
    );
    assert_eq!(
        progressed.updated_at,
        progressed.current.as_ref().unwrap().updated_at
    );
    Ok(())
}

#[tokio::test]
async fn a_queue_is_shuffled_while_it_has_an_unshuffled_order() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let headers = fixture.headers;
    let (one, two) = (fixture.first_track_id, fixture.second_track_id);
    let (_, Json(created)) = create_playback(
        headers.clone(),
        Json(serde_json::from_value(serde_json::json!({
            "play_id": TEST_PLAY_ID,
            "track_ids": [two, one, one],
            "current_index": 0,
            "repeat_mode": "none",
            "unshuffled_track_ids": [one, two, one],
        }))?),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let stored = || async {
        STATE.db.read(|db| {
            let playback_db_id = lyra_db::lookup::find_node_id_by_id(db, &created.id)?.unwrap();
            anyhow::Ok(
                lyra_db::playbacks::get_by_id(db, playback_db_id)?
                    .unwrap()
                    .queue()
                    .unwrap()
                    .unshuffled_track_ids
                    .clone(),
            )
        })
    };
    let Json(queue) = queue::get_queue(
        headers.clone(),
        Path(created.id.clone()),
        Query(queue::QueueGetQuery { revision: None }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(
        serde_json::to_value(&queue)?["unshuffled_track_ids"],
        serde_json::json!([one, two, one])
    );

    let replace = |revision: u64, body: serde_json::Value| {
        let mut body = body;
        body["expected_revision"] = revision.into();
        body["current_index"] = 0.into();
        body["repeat_mode"] = "none".into();
        let headers = headers.clone();
        let id = created.id.clone();
        async move {
            replace_queue(headers, Path(id), Json(serde_json::from_value(body)?))
                .await
                .map(|Json(queue)| queue)
                .map_err(|error| anyhow::anyhow!("{}", error.into_response().status()))
        }
    };
    let rejected = |result: anyhow::Result<queue::QueueResponse>| {
        result.is_err_and(|error| error.to_string() == StatusCode::BAD_REQUEST.to_string())
    };
    assert!(
        rejected(
            replace(
                1,
                serde_json::json!({
                    "track_ids": [two, one, one],
                    "unshuffled_track_ids": [one, two, two],
                })
            )
            .await
        ),
        "it holds each id as many times"
    );
    assert!(
        rejected(
            replace(
                1,
                serde_json::json!({
                    "track_ids": [two, one, one],
                    "unshuffled_track_ids": [one, two],
                })
            )
            .await
        ),
        "it holds every id"
    );
    assert_eq!(
        stored().await?,
        Some(vec![one.clone(), two.clone(), one.clone()])
    );

    let omitted = replace(1, serde_json::json!({ "track_ids": [two, one, one] })).await?;
    assert_eq!(omitted.snapshot.unshuffled_track_ids, None);
    assert_eq!(
        serde_json::to_value(&omitted)?["unshuffled_track_ids"],
        serde_json::Value::Null,
        "an unshuffled queue reads as null"
    );
    assert_eq!(stored().await?, None, "omitting it unshuffles the queue");

    let shuffled = replace(
        2,
        serde_json::json!({
            "track_ids": [two, one],
            "unshuffled_track_ids": [one, two],
        }),
    )
    .await?;
    assert_eq!(
        shuffled.snapshot.unshuffled_track_ids,
        Some(vec![one.clone(), two.clone()])
    );
    replace(
        3,
        serde_json::json!({ "track_ids": [one, two], "unshuffled_track_ids": null }),
    )
    .await?;
    assert_eq!(stored().await?, None, "null unshuffles the queue");
    Ok(())
}

#[tokio::test]
async fn a_queue_keeps_the_source_it_plays_from() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let headers = fixture.headers;
    let track = fixture.first_track_id;
    let (playlist, entities) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let release = lyra_db::fixtures::insert_release(db, "Release")?;
            let artist = lyra_db::fixtures::insert_artist(db, "Artist")?;
            lyra_db::genres::sync_release_genres(db, release, &["Rock".to_string()])?;
            lyra_db::labels::sync_release_labels(
                db,
                release,
                &[lyra_db::labels::LabelInput {
                    name: "Label".to_string(),
                    catalog_number: None,
                    external_id: None,
                }],
            )?;
            let playlist = lyra_db::playlists::create(
                db,
                &lyra_db::Playlist {
                    db_id: None,
                    id: nanoid(),
                    name: "Mix".to_string(),
                    description: None,
                    is_public: None,
                    created_at_ms: None,
                    updated_at_ms: None,
                    revision: 1,
                    created_request_id: None,
                },
                fixture.user_db_id,
                &[],
            )?;
            let genre = lyra_db::genres::find_by_name(db, "Rock")?.unwrap();
            let label = lyra_db::labels::find_by_name(db, "Label")?.unwrap();
            let empty_genre = lyra_db::genres::resolve_by_name(db, "Empty")?;
            let empty_label = lyra_db::labels::resolve(
                db,
                &lyra_db::labels::ResolveLabel {
                    name: "Empty",
                    external_id: None,
                },
            )?;
            let entities = [
                ("playlist", playlist),
                ("release", release),
                ("artist", artist),
                ("genre", genre),
                ("label", label),
                ("genre", empty_genre),
                ("label", empty_label),
            ]
            .into_iter()
            .map(|(kind, db_id)| Ok((kind, resolve_id(db, db_id)?)))
            .collect::<anyhow::Result<Vec<_>>>()?;
            Ok((playlist, entities))
        })
        .await?;
    let create = |source: serde_json::Value| {
        let headers = headers.clone();
        let track = track.clone();
        async move {
            let request = serde_json::from_value(serde_json::json!({
                "play_id": nanoid(),
                "track_ids": [track],
                "current_index": 0,
                "repeat_mode": "none",
                "source": source,
            }))?;
            create_playback(headers, Json(request))
                .await
                .map(|(_, Json(created))| created.id)
                .map_err(|error| anyhow::anyhow!("{}", error.into_response().status()))
        }
    };
    let queue = |id: String| {
        let headers = headers.clone();
        async move {
            let Json(queue) = queue::get_queue(
                headers,
                Path(id),
                Query(queue::QueueGetQuery { revision: None }),
            )
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
            anyhow::Ok(serde_json::to_value(&queue)?)
        }
    };

    let (entities, empty) = entities.split_at(5);
    for (kind, id) in entities {
        let source = serde_json::json!({ "kind": kind, "id": id });
        let created = create(source.clone()).await?;
        assert_eq!(queue(created).await?["source"], source, "{kind}");
    }
    for kind in ["favorites", "search", "mix"] {
        let created = create(serde_json::json!({ "kind": kind })).await?;
        assert_eq!(
            queue(created).await?["source"],
            serde_json::json!({ "kind": kind })
        );
    }
    let bad_request = StatusCode::BAD_REQUEST.to_string();
    let release = &entities[1].1;
    for (source, why) in [
        (
            serde_json::json!({ "kind": "playlist", "id": release }),
            "the id names an entity of another kind",
        ),
        (
            serde_json::json!({ "kind": "release", "id": "missing" }),
            "the id names nothing",
        ),
        (
            serde_json::json!({ "kind": "genre", "id": empty[0].1 }),
            "the genre is on no release",
        ),
        (
            serde_json::json!({ "kind": "label", "id": empty[1].1 }),
            "the label is on no release",
        ),
    ] {
        let error = create(source).await.expect_err(why);
        assert_eq!(error.to_string(), bad_request, "{why}");
    }
    for (source, expected) in [
        (
            serde_json::json!({ "kind": "radio" }),
            "unknown variant `radio`",
        ),
        (
            serde_json::json!({ "kind": "release" }),
            "missing field `id`",
        ),
        (
            serde_json::json!({ "kind": "search", "id": release }),
            "unknown field `id`",
        ),
    ] {
        let error = create(source).await.expect_err(expected);
        assert!(error.to_string().contains(expected), "{error}");
    }

    let playlist_id = entities[0].1.clone();
    let created = create(serde_json::json!({ "kind": "playlist", "id": playlist_id })).await?;
    let replace = |revision: u64, source: Option<serde_json::Value>| {
        let mut body = serde_json::json!({
            "expected_revision": revision,
            "track_ids": [track],
            "current_index": 0,
            "repeat_mode": "none",
        });
        if let Some(source) = source {
            body["source"] = source;
        }
        let headers = headers.clone();
        let id = created.clone();
        async move {
            let Json(queue) = replace_queue(headers, Path(id), Json(serde_json::from_value(body)?))
                .await
                .map_err(|error| anyhow::anyhow!("{error:?}"))?;
            anyhow::Ok(serde_json::to_value(&queue)?)
        }
    };
    let mix = serde_json::json!({ "kind": "mix" });
    assert_eq!(replace(1, Some(mix.clone())).await?["source"], mix);
    assert_eq!(
        replace(2, None).await?["source"],
        serde_json::Value::Null,
        "a replacement without one has none"
    );
    let playlist_source = serde_json::json!({ "kind": "playlist", "id": playlist_id });
    replace(3, Some(playlist_source.clone())).await?;
    assert_eq!(
        replace(4, Some(serde_json::Value::Null)).await?["source"],
        serde_json::Value::Null,
        "nor does one with null"
    );
    assert_eq!(replace(5, Some(playlist_source)).await?["revision"], 6);

    STATE
        .db
        .write(|db| lyra_db::playlists::delete(db, playlist))
        .await?;
    let read = queue(created.clone()).await?;
    assert_eq!(
        read["source"],
        serde_json::Value::Null,
        "a deleted playlist"
    );
    assert_eq!(read["pruned"], false);
    assert_eq!(read["revision"], 6);
    STATE.db.read(|db| -> anyhow::Result<_> {
        let playback_db_id = lyra_db::lookup::find_node_id_by_id(db, &created)?.unwrap();
        assert!(
            lyra_db::playbacks::get_by_id(db, playback_db_id)?
                .unwrap()
                .queue()
                .unwrap()
                .source
                .is_none(),
            "the playlist took the source with it"
        );
        Ok(())
    })?;
    let error = replace(
        6,
        Some(serde_json::json!({ "kind": "playlist", "id": playlist_id })),
    )
    .await
    .expect_err("the playlist is gone");
    assert!(error.to_string().contains("playlist not found"), "{error}");
    Ok(())
}

#[tokio::test]
async fn the_queue_gives_the_position_to_resume_its_current_track_from() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let headers = fixture.headers;
    let (_, Json(created)) = create_playback(
        headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot {
                track_ids: vec![
                    fixture.first_track_id.clone(),
                    fixture.second_track_id.clone(),
                ],
                current_index: 1,
                repeat_mode: playbacks::RepeatMode::None,
                unshuffled_track_ids: None,
                source: None,
            },
            position_ms: Some(1_500),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Paused),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let get = |revision| {
        queue::get_queue(
            headers.clone(),
            Path(created.id.clone()),
            Query(queue::QueueGetQuery { revision }),
        )
    };
    let Json(queue) = get(None)
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(queue.revision, 1);
    assert_eq!(queue.snapshot.current_index, 1);
    assert_eq!(queue.position_ms, 1_500);
    assert!(!queue.pruned, "a fully playable queue is the stored one");

    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let first = lyra_db::lookup::find_node_id_by_id(db, &fixture.first_track_id)?.unwrap();
            db.exec_mut(agdb::QueryBuilder::remove().ids(first).query())?;
            Ok(())
        })
        .await?;
    let Json(queue) = get(Some(1))
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(queue.revision, 1, "a dropped track leaves the revision");
    assert_eq!(queue.snapshot.track_ids, vec![fixture.second_track_id]);
    assert_eq!(queue.snapshot.current_index, 0);
    assert_eq!(queue.position_ms, 1_500);
    assert!(
        queue.pruned,
        "dropping a track other than the current one still prunes"
    );
    Ok(())
}

#[tokio::test]
async fn replacing_a_pruned_queue_lets_progress_follow_it() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let headers = fixture.headers;
    let second_track_id = fixture.second_track_id;
    let (_, Json(created)) = create_playback(
        headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot {
                track_ids: vec![fixture.first_track_id.clone(), second_track_id.clone()],
                current_index: 0,
                repeat_mode: playbacks::RepeatMode::None,
                unshuffled_track_ids: Some(vec![
                    second_track_id.clone(),
                    fixture.first_track_id.clone(),
                ]),
                source: None,
            },
            position_ms: Some(1_500),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;

    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let hidden = lyra_db::test_db::insert_library(db, "Hidden", "/lyra-hidden")?;
            let visible = lyra_db::test_db::insert_library(db, "Visible", "/lyra-visible")?;
            let first = lyra_db::lookup::find_node_id_by_id(db, &fixture.first_track_id)?.unwrap();
            let second = lyra_db::lookup::find_node_id_by_id(db, &second_track_id)?.unwrap();
            lyra_db::fixtures::place_track(db, hidden, first)?;
            lyra_db::fixtures::place_track(db, visible, second)?;
            lyra_db::libraries::grant_access(
                db,
                fixture.user_db_id,
                visible,
                lyra_db::libraries::AccessKind::ReadWrite,
            )?;
            let user_role = lyra_db::roles::get_by_name(db, lyra_db::roles::BUILTIN_USER_ROLE)?
                .and_then(|role| role.db_id)
                .unwrap();
            lyra_db::roles::assign_role_to_user(db, fixture.user_db_id, user_role)?;
            Ok(())
        })
        .await?;

    let get = || {
        queue::get_queue(
            headers.clone(),
            Path(created.id.clone()),
            Query(queue::QueueGetQuery { revision: None }),
        )
    };
    let Json(pruned) = get().await.map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert!(pruned.pruned);
    assert_eq!(pruned.revision, 1);
    assert_eq!(pruned.snapshot.track_ids, vec![second_track_id.clone()]);
    assert_eq!(pruned.snapshot.current_index, 0);
    assert_eq!(
        pruned.snapshot.unshuffled_track_ids,
        Some(vec![second_track_id.clone()])
    );
    assert_eq!(pruned.position_ms, 0);

    let progress = |queue_revision, play_id: &str, track_id: Option<String>| {
        report_progress(
            headers.clone(),
            Path(created.id.clone()),
            Json(PlaybackProgressRequest {
                play_id: play_id.to_string(),
                queue_revision,
                track_id,
                position_ms: Some(500),
                duration_ms: Some(90_000),
                state: Some(PlaybackState::Playing),
                rate: None,
                counts_as_listen: None,
                connection_session_key: None,
                handoff_token: None,
            }),
        )
    };
    for track_id in [Some(second_track_id.clone()), None] {
        let refused = match progress(1, NEXT_TEST_PLAY_ID, track_id).await {
            Ok(_) => panic!("progress goes by the stored queue, whose current track is hidden"),
            Err(error) => error.into_response(),
        };
        assert_eq!(refused.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(refused.into_body(), 64 * 1024).await?;
        let body = String::from_utf8_lossy(&body);
        assert!(
            !body.contains(&fixture.first_track_id),
            "the hidden current track's id leaks: {body}"
        );
    }

    let Json(replaced) = replace_queue(
        headers.clone(),
        Path(created.id.clone()),
        Json(QueueReplaceRequest {
            expected_revision: pruned.revision,
            snapshot: pruned.snapshot.clone(),
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(replaced.revision, 2);
    assert_eq!(replaced.snapshot, pruned.snapshot);
    assert!(!replaced.pruned);
    let Json(stored) = get().await.map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert!(!stored.pruned);
    assert_eq!(stored.snapshot, pruned.snapshot);

    let Json(progressed) = progress(
        replaced.revision,
        NEXT_TEST_PLAY_ID,
        Some(second_track_id.clone()),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(progressed.queue_revision, Some(2));
    assert_eq!(
        progressed.current.as_ref().unwrap().track_id,
        second_track_id
    );
    Ok(())
}

#[tokio::test]
async fn playback_rate_is_kept_until_reported_and_bounded() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let headers = fixture.headers;
    let create = |rate: Option<f64>| PlaybackCreateRequest {
        play_id: TEST_PLAY_ID.to_string(),
        queue: QueueSnapshot::single(fixture.first_track_id.clone()),
        position_ms: Some(0),
        duration_ms: Some(100_000),
        state: Some(PlaybackState::Playing),
        rate,
        counts_as_listen: None,
        connection_session_key: None,
    };
    let Err(too_slow) = create_playback(headers.clone(), Json(create(Some(0.1)))).await else {
        anyhow::bail!("a rate below the bound is refused");
    };
    let too_slow = too_slow.into_response();
    assert_eq!(too_slow.status(), StatusCode::BAD_REQUEST);

    let (_, Json(created)) = create_playback(headers.clone(), Json(create(Some(2.0))))
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(created.current.as_ref().unwrap().rate, 2.0);

    let progress = |rate: Option<f64>| PlaybackProgressRequest {
        play_id: TEST_PLAY_ID.to_string(),
        queue_revision: 1,
        track_id: None,
        position_ms: Some(1_000),
        duration_ms: None,
        state: None,
        rate,
        counts_as_listen: None,
        connection_session_key: None,
        handoff_token: None,
    };
    let Json(kept) = report_progress(
        headers.clone(),
        Path(created.id.clone()),
        Json(progress(None)),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(kept.current.as_ref().unwrap().rate, 2.0);
    let Json(changed) = report_progress(
        headers.clone(),
        Path(created.id.clone()),
        Json(progress(Some(1.25))),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(changed.current.as_ref().unwrap().rate, 1.25);
    let Err(too_fast) = report_progress(headers, Path(created.id), Json(progress(Some(4.5)))).await
    else {
        anyhow::bail!("a rate above the bound is refused");
    };
    let too_fast = too_fast.into_response();
    assert_eq!(too_fast.status(), StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
async fn counts_as_listen_is_set_by_the_start_and_cannot_change() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let headers = fixture.headers;
    let (_, Json(created)) = create_playback(
        headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id.clone()),
            position_ms: Some(0),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: Some(false),
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert!(!created.current.as_ref().unwrap().counts_as_listen);

    let progress = |play_id: &str, counts_as_listen: Option<bool>| PlaybackProgressRequest {
        play_id: play_id.to_string(),
        queue_revision: 1,
        track_id: None,
        position_ms: Some(1_000),
        duration_ms: None,
        state: None,
        rate: None,
        counts_as_listen,
        connection_session_key: None,
        handoff_token: None,
    };
    let Json(kept) = report_progress(
        headers.clone(),
        Path(created.id.clone()),
        Json(progress(TEST_PLAY_ID, None)),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert!(!kept.current.as_ref().unwrap().counts_as_listen);
    let Err(changed) = report_progress(
        headers.clone(),
        Path(created.id.clone()),
        Json(progress(TEST_PLAY_ID, Some(true))),
    )
    .await
    else {
        anyhow::bail!("a play cannot change whether it counts");
    };
    assert_eq!(changed.into_response().status(), StatusCode::BAD_REQUEST);

    // A new play counts unless it says otherwise.
    let Json(next) = report_progress(
        headers,
        Path(created.id),
        Json(progress(NEXT_TEST_PLAY_ID, None)),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert!(next.current.as_ref().unwrap().counts_as_listen);
    Ok(())
}

#[tokio::test]
async fn same_track_handoff_completes_on_exact_tokened_progress() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let (status, Json(created)) = create_playback(
        fixture.headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id.clone()),
            position_ms: Some(0),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: Some(1.5),
            counts_as_listen: Some(false),
            connection_session_key: Some("target-session".to_string()),
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(status, StatusCode::CREATED);
    let Json(replaced) = replace_queue(
        fixture.headers.clone(),
        Path(created.id.clone()),
        Json(QueueReplaceRequest {
            expected_revision: 1,
            snapshot: QueueSnapshot::single(fixture.first_track_id.clone()),
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(replaced.revision, 2);

    let registered = remote_registry::register(
        fixture.user_public_id.clone(),
        Some("Target".to_string()),
        "target-session".to_string(),
        tokio::sync::watch::channel(None).0,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let target_id = registered.connection_id;
    let now_ms = crate::services::playback_sessions::now_ms()?;
    let continued_play_id = STATE
        .db
        .read(|db| playbacks::plan_handoff_queue(db, fixture.user_db_id, &created.id, 2, now_ms))?
        .play_id;
    assert_eq!(
        continued_play_id.as_deref(),
        Some(TEST_PLAY_ID),
        "the target continues the current play"
    );
    let (handoff_token, completion_rx) = handoffs::begin(
        None,
        target_id,
        fixture.user_public_id.clone(),
        created.id.clone(),
        2,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error))?;
    let wrong_target_progress = report_progress(
        fixture.headers.clone(),
        Path(created.id.clone()),
        Json(PlaybackProgressRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue_revision: 2,
            track_id: Some(fixture.first_track_id.clone()),
            position_ms: Some(100),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: Some("other-session".to_string()),
            handoff_token: Some(handoff_token.clone()),
        }),
    )
    .await
    .err()
    .expect("another connection session cannot apply the handoff");
    let refused = conflict_body(wrong_target_progress).await?;
    assert_eq!(refused["code"], "handoff_refused");
    assert!(
        refused["message"]
            .as_str()
            .is_some_and(|message| !message.is_empty()),
        "{refused}"
    );
    let Json(handed) = report_progress(
        fixture.headers,
        Path(created.id.clone()),
        Json(PlaybackProgressRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue_revision: 2,
            track_id: Some(fixture.first_track_id),
            position_ms: Some(100),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: Some("target-session".to_string()),
            handoff_token: Some(handoff_token.clone()),
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let handed = handed.current.expect("the target plays on");
    assert_eq!(handed.play_id, TEST_PLAY_ID);
    assert!(
        !handed.counts_as_listen,
        "the handed-off play keeps its flag"
    );
    assert_eq!(handed.rate, 1.5, "the handed-off play keeps its rate");
    assert!(completion_rx.await.expect("handoff completion").is_ok());
    remote_registry::unregister(target_id).await;
    drop(registered.command_rx);
    Ok(())
}

#[tokio::test]
async fn changed_track_handoff_progress_creates_session_and_completes() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let (_, Json(created)) = create_playback(
        fixture.headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id.clone()),
            position_ms: Some(0),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let Json(replaced) = replace_queue(
        fixture.headers.clone(),
        Path(created.id.clone()),
        Json(QueueReplaceRequest {
            expected_revision: 1,
            snapshot: QueueSnapshot::single(fixture.second_track_id.clone()),
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(replaced.revision, 2);

    let now_ms = crate::services::playback_sessions::now_ms()?;
    STATE
        .db
        .read(|db| playbacks::plan_handoff_queue(db, fixture.user_db_id, &created.id, 2, now_ms))?;
    let registered = remote_registry::register(
        fixture.user_public_id.clone(),
        Some("Target".to_string()),
        "target-session".to_string(),
        tokio::sync::watch::channel(None).0,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let target_id = registered.connection_id;
    let (handoff_token, completion_rx) = handoffs::begin(
        None,
        target_id,
        fixture.user_public_id.clone(),
        created.id.clone(),
        2,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error))?;

    let Json(progressed) = report_progress(
        fixture.headers,
        Path(created.id.clone()),
        Json(PlaybackProgressRequest {
            play_id: NEXT_TEST_PLAY_ID.to_string(),
            queue_revision: 2,
            track_id: Some(fixture.second_track_id.clone()),
            position_ms: Some(0),
            duration_ms: Some(90_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: Some("target-session".to_string()),
            handoff_token: Some(handoff_token.clone()),
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(
        progressed.current.as_ref().unwrap().track_id,
        fixture.second_track_id
    );
    assert!(completion_rx.await.expect("handoff completion").is_ok());
    remote_registry::unregister(target_id).await;
    drop(registered.command_rx);
    Ok(())
}

#[tokio::test]
async fn queue_replacement_cannot_overtake_committed_handoff_finish() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let (_, Json(created)) = create_playback(
        fixture.headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id.clone()),
            position_ms: Some(0),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let registered = remote_registry::register(
        fixture.user_public_id.clone(),
        Some("Target".to_string()),
        "target-session".to_string(),
        tokio::sync::watch::channel(None).0,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let target_id = registered.connection_id;
    let (handoff_token, completion_rx) = handoffs::begin(
        None,
        target_id,
        fixture.user_public_id.clone(),
        created.id.clone(),
        1,
    )
    .await
    .map_err(anyhow::Error::msg)?;

    let committed = {
        let current_ms = now_ms().map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let mut writer = STATE.db.writer().await;
        let (playback_db_id, current_track_db_id) = STATE.db.read(|db| -> anyhow::Result<_> {
            let playback_db_id = lyra_db::lookup::find_node_id_by_id(db, &created.id)?
                .expect("created playback should remain present");
            let current_track_db_id =
                lyra_db::lookup::find_node_id_by_id(db, &fixture.first_track_id)?
                    .expect("created track should remain present");
            Ok((playback_db_id, current_track_db_id))
        })?;
        let claim = handoffs::claim_progress(
            &handoff_token,
            &fixture.user_public_id,
            "target-session",
            &created.id,
            1,
        )
        .await
        .map_err(anyhow::Error::msg)?;
        let report = writer.write_outside_catalog(|db| {
            playbacks::report_progress(
                db,
                playbacks::ReportProgressRequest {
                    play_id: TEST_PLAY_ID.to_string(),
                    playback_db_id,
                    user_db_id: fixture.user_db_id,
                    client_name: Some("Target".to_string()),
                    queue_revision: 1,
                    current_track_db_id,
                    mutation: PlaybackMutation {
                        position_ms: Some(100),
                        duration_ms: Some(100_000),
                        state: Some(PlaybackState::Playing),
                        ..PlaybackMutation::default()
                    },
                    now_ms: current_ms,
                    require_full_queue_access: true,
                    reporting_connection: None,
                },
            )
        })?;
        let update = report.finish(&mut writer);
        drop(writer);
        claim.commit(handoffs::AppliedProgress {
            user_public_id: fixture.user_public_id.clone(),
            playback_db_id,
            playback_public_id: created.id.clone(),
            queue_revision: 1,
            expected_session: update.session.playback.clone(),
        })
    };

    let registry_guard = handoffs::hold_registry_write_lock_for_test().await;
    let (db_locked_tx, db_locked_rx) = oneshot::channel();
    let finish_task = tokio::spawn(committed.finish_after_db_lock(db_locked_tx));
    db_locked_rx
        .await
        .expect("handoff finish should report after acquiring the DB read guard");
    assert!(
        STATE.db.get().try_writer().is_none(),
        "handoff finish must retain the DB guard while waiting for the registry"
    );

    let (replacement_started_tx, replacement_started_rx) = oneshot::channel();
    let replacement_task = tokio::spawn(async move {
        let _ = replacement_started_tx.send(());
        replace_queue(
            fixture.headers,
            Path(created.id.clone()),
            Json(QueueReplaceRequest {
                expected_revision: 1,
                snapshot: QueueSnapshot::single(fixture.second_track_id),
            }),
        )
        .await
    });
    replacement_started_rx
        .await
        .expect("queue replacement should start while handoff finish holds the DB guard");
    drop(registry_guard);

    assert!(finish_task.await?);
    assert!(completion_rx.await?.is_ok());
    let Json(replaced) = replacement_task
        .await?
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(replaced.revision, 2);
    let target_scope = crate::services::playbacks::bindings::ConnectionKey::new(
        &fixture.user_public_id,
        "target-session",
    );
    assert_eq!(
        crate::services::playbacks::bindings::get(&target_scope)
            .and_then(|scope| scope.current_playback_session_id),
        None,
        "the later queue replacement must clear the serialized handoff binding"
    );
    remote_registry::unregister(target_id).await;
    drop(registered.command_rx);
    Ok(())
}

#[tokio::test]
async fn a_listen_is_announced_even_when_its_handoff_then_fails() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let dispatch = crate::services::testing::record_plugin_dispatch();
    // A 10 s track counts after 2 s, within the latency allowance of a single report.
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let track_db_id = lyra_db::lookup::find_node_id_by_id(db, &fixture.first_track_id)?
                .expect("track exists");
            let mut track = lyra_db::tracks::get_by_id(db, track_db_id)?.expect("track exists");
            track.duration_ms = Some(10_000);
            lyra_db::tracks::update(db, &track)?;
            Ok(())
        })
        .await?;
    let (_, Json(created)) = create_playback(
        fixture.headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id.clone()),
            position_ms: Some(0),
            duration_ms: Some(10_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let registered = remote_registry::register(
        fixture.user_public_id.clone(),
        Some("Target".to_string()),
        "target-session".to_string(),
        tokio::sync::watch::channel(None).0,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let (handoff_token, completion_rx) = handoffs::begin(
        None,
        registered.connection_id,
        fixture.user_public_id.clone(),
        created.id.clone(),
        1,
    )
    .await
    .map_err(anyhow::Error::msg)?;

    // The progress route's steps: claim, report, commit, then finish once the DB is released.
    let committed = {
        let current_ms = now_ms().map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let mut writer = STATE.db.writer().await;
        let (playback_db_id, current_track_db_id) = STATE.db.read(|db| -> anyhow::Result<_> {
            let playback_db_id =
                lyra_db::lookup::find_node_id_by_id(db, &created.id)?.expect("playback exists");
            let current_track_db_id =
                lyra_db::lookup::find_node_id_by_id(db, &fixture.first_track_id)?
                    .expect("track exists");
            Ok((playback_db_id, current_track_db_id))
        })?;
        let claim = handoffs::claim_progress(
            &handoff_token,
            &fixture.user_public_id,
            "target-session",
            &created.id,
            1,
        )
        .await
        .map_err(anyhow::Error::msg)?;
        let report = writer.write_outside_catalog(|db| {
            playbacks::report_progress(
                db,
                playbacks::ReportProgressRequest {
                    play_id: TEST_PLAY_ID.to_string(),
                    playback_db_id,
                    user_db_id: fixture.user_db_id,
                    client_name: Some("Target".to_string()),
                    queue_revision: 1,
                    current_track_db_id,
                    mutation: PlaybackMutation {
                        position_ms: Some(5_000),
                        duration_ms: Some(10_000),
                        state: Some(PlaybackState::Playing),
                        ..PlaybackMutation::default()
                    },
                    now_ms: current_ms,
                    require_full_queue_access: true,
                    reporting_connection: None,
                },
            )
        })?;
        let update = report.finish(&mut writer);
        drop(writer);
        claim.commit(handoffs::AppliedProgress {
            user_public_id: fixture.user_public_id.clone(),
            playback_db_id,
            playback_public_id: created.id.clone(),
            queue_revision: 1,
            expected_session: update.session.playback.clone(),
        })
    };
    assert_eq!(
        dispatch.listen_updates().len(),
        1,
        "the listen is announced when its report commits"
    );

    handoffs::fail_for_playback(&created.id).await;
    assert!(
        !committed.finish().await,
        "the failed handoff fails the finish"
    );
    assert!(completion_rx.await?.is_err());
    assert_eq!(dispatch.listen_updates().len(), 1);
    remote_registry::unregister(registered.connection_id).await;
    drop(registered.command_rx);
    Ok(())
}

#[tokio::test]
async fn stale_revision_is_rejected_before_handoff_is_queued() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let (_, Json(created)) = create_playback(
        fixture.headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id.clone()),
            position_ms: Some(0),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let registered = remote_registry::register(
        fixture.user_public_id.clone(),
        Some("Target".to_string()),
        "target-session".to_string(),
        tokio::sync::watch::channel(None).0,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let target_id = registered.connection_id;
    let target = remote_registry::list_connections()
        .await
        .into_iter()
        .find(|connection| connection.connection_id == target_id)
        .expect("target should remain registered");

    let Json(updated) = replace_queue(
        fixture.headers,
        Path(created.id.clone()),
        Json(QueueReplaceRequest {
            expected_revision: 1,
            snapshot: QueueSnapshot::single(fixture.first_track_id),
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(updated.revision, 2);

    let error = handoffs::dispatch_and_wait(None, &target, &created.id, 1)
        .await
        .expect_err("the registered handoff must reject the stale revision before queueing");
    assert!(error.to_string().contains("current 2"));
    let mut command_rx = registered.command_rx;
    assert!(matches!(
        command_rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    remote_registry::unregister(target_id).await;
    Ok(())
}

#[tokio::test]
async fn reported_playback_shares_collection_and_rejects_queue_operations() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let (_, Json(native)) = create_playback(
        fixture.headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id.clone()),
            position_ms: Some(0),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let track_db_id = STATE
        .db
        .read(|db| lyra_db::lookup::find_node_id_by_id(db, &fixture.second_track_id))?
        .unwrap();
    let mut writer = STATE.db.writer().await;
    let report = writer.write(|db| -> anyhow::Result<_> {
        Ok(crate::services::playbacks::report_reported_playback(
            db,
            crate::services::playbacks::ReportedPlaybackRequest {
                plugin_id: "external",
                user_db_id: fixture.user_db_id,
                session_key: "reported-player",
                track_db_id,
                play_id: None,
                client_name: Some("External player".into()),
                mutation: PlaybackMutation {
                    position_ms: Some(1_200),
                    duration_ms: Some(100_000),
                    state: Some(PlaybackState::Playing),
                    ..PlaybackMutation::default()
                },
                now_ms: sessions::now_ms()?,
                active_event: sessions::ActiveEvent::Started,
            },
        )?)
    })?;
    report.finish(&mut writer);
    drop(writer);
    let Json(page) = list_playbacks(
        fixture.headers.clone(),
        Query(PlaybackQuery {
            active: Some(true),
            ..Default::default()
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(page.items.len(), 2);
    let reported = page.items.iter().find(|item| item.id != native.id).unwrap();
    assert_eq!(reported.queue_revision, None);
    assert_eq!(
        reported.current.as_ref().unwrap().track_id,
        fixture.second_track_id
    );
    assert_eq!(reported.current.as_ref().unwrap().position_ms, 1_200);
    assert_eq!(reported.plugin_id.as_deref(), Some("external"));
    let native_item = page.items.iter().find(|item| item.id == native.id).unwrap();
    assert_eq!(native_item.plugin_id, None);
    let id = reported.id.clone();
    let Json(detail) = get_playback(
        fixture.headers.clone(),
        Path(id.clone()),
        Query(PlaybackDetailQuery::default()),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(detail.id, id);
    assert!(serde_json::to_value(&detail)?["queue_revision"].is_null());

    let unavailable = serde_json::json!({ "code": "queue_unavailable" });
    let queue_error = match queue::get_queue(
        fixture.headers.clone(),
        Path(id.clone()),
        Query(queue::QueueGetQuery { revision: None }),
    )
    .await
    {
        Ok(_) => panic!("reported playback must not have a fabricated queue"),
        Err(error) => error,
    };
    assert_eq!(conflict_body(queue_error).await?, unavailable);
    let replace_error = match replace_queue(
        fixture.headers.clone(),
        Path(id.clone()),
        Json(QueueReplaceRequest {
            expected_revision: 0,
            snapshot: QueueSnapshot::single(fixture.second_track_id.clone()),
        }),
    )
    .await
    {
        Ok(_) => panic!("queue replacement must not convert reported playback"),
        Err(error) => error,
    };
    assert_eq!(conflict_body(replace_error).await?, unavailable);
    let progress_error = match report_progress(
        fixture.headers.clone(),
        Path(id.clone()),
        Json(PlaybackProgressRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue_revision: 0,
            track_id: Some(fixture.second_track_id.clone()),
            position_ms: Some(2_000),
            duration_ms: None,
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
            handoff_token: None,
        }),
    )
    .await
    {
        Ok(_) => panic!("native progress must require a server-managed queue"),
        Err(error) => error,
    };
    assert_eq!(conflict_body(progress_error).await?, unavailable);

    let other_user_id = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let user = lyra_db::fixtures::test_user(&format!("other-playback-user-{}", nanoid()))?;
            let user_id = lyra_db::users::create(db, &user)?;
            lyra_db::roles::ensure_user_has_role(db, user_id, lyra_db::roles::BUILTIN_ADMIN_ROLE)?;
            Ok(user_id)
        })
        .await?;
    let other_session =
        crate::services::testing::create_session(other_user_id, Default::default()).await?;
    let mut other_headers = HeaderMap::new();
    other_headers.insert(
        AUTHORIZATION,
        format!("Bearer {}", other_session.token).parse()?,
    );
    let foreign_status = match get_playback(
        other_headers.clone(),
        Path(id.clone()),
        Query(PlaybackDetailQuery::default()),
    )
    .await
    {
        Ok(_) => panic!("reported playback must be scoped to its owner"),
        Err(error) => error.into_response().status(),
    };
    assert_eq!(foreign_status, StatusCode::NOT_FOUND);
    let Json(other_page) = list_playbacks(other_headers, Query(PlaybackQuery::default()))
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert!(other_page.items.is_empty());
    let mut writer = STATE.db.writer().await;
    let report = writer.write(|db| -> anyhow::Result<_> {
        Ok(crate::services::playbacks::report_reported_playback(
            db,
            crate::services::playbacks::ReportedPlaybackRequest {
                plugin_id: "external",
                user_db_id: fixture.user_db_id,
                session_key: "reported-player",
                track_db_id,
                play_id: None,
                client_name: None,
                mutation: PlaybackMutation {
                    state: Some(PlaybackState::Stopped),
                    ..Default::default()
                },
                now_ms: sessions::now_ms()?,
                active_event: sessions::ActiveEvent::Progress,
            },
        )?)
    })?;
    report.finish(&mut writer);
    drop(writer);
    let Json(active) = list_playbacks(
        fixture.headers.clone(),
        Query(PlaybackQuery {
            active: Some(true),
            ..Default::default()
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(active.items.len(), 1);
    assert_eq!(active.items[0].id, native.id);
    let Json(stopped) = get_playback(
        fixture.headers,
        Path(id),
        Query(PlaybackDetailQuery::default()),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(stopped.current.unwrap().state, PlaybackState::Stopped);
    Ok(())
}

#[tokio::test]
async fn malformed_play_ids_are_rejected() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    for play_id in ["too-short", "has spaces in the id", &"x".repeat(65)] {
        let error = create_playback(
            fixture.headers.clone(),
            Json(PlaybackCreateRequest {
                play_id: play_id.to_string(),
                queue: QueueSnapshot::single(fixture.first_track_id.clone()),
                position_ms: Some(0),
                duration_ms: Some(100_000),
                state: Some(PlaybackState::Playing),
                rate: None,
                counts_as_listen: None,
                connection_session_key: None,
            }),
        )
        .await
        .err()
        .expect("a malformed play_id is rejected");
        assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
    }
    Ok(())
}

#[tokio::test]
async fn progress_with_a_new_play_id_starts_a_new_track_session() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let (_, Json(created)) = create_playback(
        fixture.headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id.clone()),
            position_ms: Some(0),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(created.current.as_ref().unwrap().play_id, TEST_PLAY_ID);
    let first_session = current_session_id(&created.id).await?;

    let progress = |play_id: &str| PlaybackProgressRequest {
        play_id: play_id.to_string(),
        queue_revision: 1,
        track_id: Some(fixture.first_track_id.clone()),
        position_ms: Some(1_000),
        duration_ms: Some(100_000),
        state: Some(PlaybackState::Playing),
        rate: None,
        counts_as_listen: None,
        connection_session_key: None,
        handoff_token: None,
    };
    let Json(_) = report_progress(
        fixture.headers.clone(),
        Path(created.id.clone()),
        Json(progress(TEST_PLAY_ID)),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(current_session_id(&created.id).await?, first_session);

    let Json(repeated) = report_progress(
        fixture.headers.clone(),
        Path(created.id.clone()),
        Json(progress(NEXT_TEST_PLAY_ID)),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(
        repeated.current.as_ref().unwrap().play_id,
        NEXT_TEST_PLAY_ID
    );
    let next_session = current_session_id(&created.id).await?;
    assert_ne!(next_session, first_session);
    {
        let replaced = STATE
            .db
            .read(|db| lyra_db::playback_sessions::get_by_id(db, first_session.unwrap()))?
            .expect("the replaced session is kept");
        assert_eq!(replaced.state, PlaybackState::Paused);
        assert_eq!(
            replaced.position_ms, 1_000,
            "paused at its last reported position"
        );
    }

    let late = report_progress(
        fixture.headers.clone(),
        Path(created.id.clone()),
        Json(progress(TEST_PLAY_ID)),
    )
    .await
    .err()
    .expect("a replaced play cannot come back");
    let late = late.into_response();
    assert_eq!(late.status(), StatusCode::CONFLICT);
    let body = to_bytes(late.into_body(), 64 * 1024).await?;
    let body: serde_json::Value = serde_json::from_slice(&body)?;
    assert_eq!(body["code"], "play_conflict");
    assert_eq!(body["play_id"], TEST_PLAY_ID);
    assert_eq!(
        body.as_object().map(|body| body.len()),
        Some(2),
        "a play conflict names only the play: {body}"
    );
    assert_eq!(current_session_id(&created.id).await?, next_session);

    let error = report_progress(
        fixture.headers,
        Path(created.id),
        Json(progress("bad play id")),
    )
    .await
    .err()
    .expect("a malformed play_id is rejected");
    assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
    Ok(())
}

async fn conflict_body(error: AppError) -> anyhow::Result<serde_json::Value> {
    let response = error.into_response();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        response.headers().get(CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let body = to_bytes(response.into_body(), 64 * 1024).await?;
    Ok(serde_json::from_slice(&body)?)
}

#[test]
fn every_playback_conflict_is_json_with_its_code() {
    let body = |error: AppError| {
        futures::executor::block_on(conflict_body(error)).expect("a JSON conflict body")
    };
    for (error, expected) in [
        (
            PlaybackError::LimitReached,
            serde_json::json!({ "code": "playback_limit_reached" }),
        ),
        (
            PlaybackError::QueueUnavailable,
            serde_json::json!({ "code": "queue_unavailable" }),
        ),
        (
            PlaybackError::RevisionExhausted,
            serde_json::json!({ "code": "queue_revision_exhausted" }),
        ),
        (
            PlaybackError::RevisionConflict {
                expected_revision: 1,
                current_revision: 2,
            },
            serde_json::json!({
                "code": "queue_revision_conflict",
                "expected_revision": 1,
                "current_revision": 2,
            }),
        ),
        (
            PlaybackError::Session(sessions::PlaybackServiceError::PlayConflict(
                "play".to_string(),
            )),
            serde_json::json!({ "code": "play_conflict", "play_id": "play" }),
        ),
        (
            PlaybackError::AlreadyCreated {
                play_id: "play".to_string(),
                playback_id: "playback".to_string(),
            },
            serde_json::json!({
                "code": "playback_already_created",
                "play_id": "play",
                "playback_id": "playback",
            }),
        ),
    ] {
        assert_eq!(body(map_playback_error(error)), expected);
    }
    assert_eq!(
        body(PlaybackConflict::HandoffFailed.into()),
        serde_json::json!({ "code": "handoff_failed" })
    );
    assert_eq!(
        body(
            PlaybackConflict::HandoffRefused(HandoffRefused {
                message: "expired".to_string(),
            })
            .into()
        ),
        serde_json::json!({ "code": "handoff_refused", "message": "expired" })
    );
}

#[tokio::test]
async fn a_repeated_create_names_the_playback_its_play_created() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let create = |play_id: &str, track_ids: Vec<String>| {
        create_playback(
            fixture.headers.clone(),
            Json(PlaybackCreateRequest {
                play_id: play_id.to_string(),
                queue: QueueSnapshot {
                    track_ids,
                    ..QueueSnapshot::single(String::new())
                },
                position_ms: Some(0),
                duration_ms: Some(100_000),
                state: Some(PlaybackState::Playing),
                rate: None,
                counts_as_listen: None,
                connection_session_key: None,
            }),
        )
    };
    let (_, Json(created)) = create(TEST_PLAY_ID, vec![fixture.first_track_id.clone()])
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let repeated = |track_ids: Vec<String>| async {
        let error = create(TEST_PLAY_ID, track_ids)
            .await
            .err()
            .expect("the play already created a playback");
        conflict_body(error).await
    };
    let expected = serde_json::json!({
        "code": "playback_already_created",
        "play_id": TEST_PLAY_ID,
        "playback_id": created.id,
    });
    assert_eq!(
        repeated(vec![fixture.second_track_id.clone()]).await?,
        expected
    );
    assert_eq!(
        repeated(vec![]).await?,
        expected,
        "the play is checked before the queue"
    );

    let Json(_) = report_progress(
        fixture.headers.clone(),
        Path(created.id.clone()),
        Json(PlaybackProgressRequest {
            play_id: NEXT_TEST_PLAY_ID.to_string(),
            queue_revision: 1,
            track_id: None,
            position_ms: Some(1_000),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
            handoff_token: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let replaced =
                lyra_db::playback_sessions::find_by_play_id(db, fixture.user_db_id, TEST_PLAY_ID)?
                    .expect("the replaced session is kept for a while");
            lyra_db::playback_sessions::delete(db, replaced)?;
            Ok(())
        })
        .await?;
    assert_eq!(
        repeated(vec![fixture.first_track_id.clone()]).await?,
        expected,
        "the playback still knows its play once that play's session is gone"
    );

    let error = create(NEXT_TEST_PLAY_ID, vec![fixture.first_track_id.clone()])
        .await
        .err()
        .expect("a play that only continued a playback has a session");
    assert_eq!(
        conflict_body(error).await?,
        serde_json::json!({ "code": "play_conflict", "play_id": NEXT_TEST_PLAY_ID }),
    );

    let Json(page) = list_playbacks(fixture.headers.clone(), Query(PlaybackQuery::default()))
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(page.total, 1, "no repeat created a playback");
    Ok(())
}

#[tokio::test]
async fn a_position_past_the_duration_reads_as_the_end() -> anyhow::Result<()> {
    let _guard = crate::services::testing::runtime_test_lock().await;
    let fixture = setup_admin_with_tracks().await?;
    let (_, Json(created)) = create_playback(
        fixture.headers.clone(),
        Json(PlaybackCreateRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue: QueueSnapshot::single(fixture.first_track_id.clone()),
            position_ms: Some(100_040),
            duration_ms: Some(100_000),
            state: Some(PlaybackState::Playing),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    assert_eq!(created.current.as_ref().unwrap().position_ms, 100_000);

    let Json(ended) = report_progress(
        fixture.headers,
        Path(created.id),
        Json(PlaybackProgressRequest {
            play_id: TEST_PLAY_ID.to_string(),
            queue_revision: 1,
            track_id: Some(fixture.first_track_id),
            position_ms: Some(100_050),
            duration_ms: None,
            state: Some(PlaybackState::Completed),
            rate: None,
            counts_as_listen: None,
            connection_session_key: None,
            handoff_token: None,
        }),
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let current = ended.current.as_ref().unwrap();
    assert_eq!(current.position_ms, 100_000);
    assert_eq!(current.state, PlaybackState::Completed);
    Ok(())
}

async fn current_session_id(playback_public_id: &str) -> anyhow::Result<Option<DbId>> {
    STATE.db.read(|db| {
        let playback_db_id = lyra_db::lookup::find_node_id_by_id(db, playback_public_id)?
            .ok_or_else(|| anyhow::anyhow!("playback missing"))?;
        Ok(lyra_db::playbacks::get_current_session_id(
            db,
            playback_db_id,
        )?)
    })
}
