// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Which writes keep the catalog index. Building one costs the whole catalog, so what the index
//! doesn't hold must neither need a build nor leave one to the next reader, and every answer after
//! such a write must be the one a new index gives.

use std::sync::Arc;

use agdb::{
    DbId,
    QueryBuilder,
};
use anyhow::Context;
use axum::{
    Router,
    body::Body,
    http::{
        Request,
        StatusCode,
        header,
    },
};
use lyra_db::{
    CreditType,
    DbAccessMut,
    fixtures::{
        connect_credit,
        insert_artist,
        insert_track,
        place_track,
    },
    libraries::AccessKind,
};
use serde_json::{
    Value,
    json,
};
use tower::ServiceExt;

use crate::services::{
    STATE,
    auth::{
        Principal,
        accounts,
        sessions,
    },
    catalog::index::{
        self,
        Snapshot,
    },
    testing::{
        RuntimeTestGuard,
        create_session,
        init_default_test_state,
        runtime_test_lock,
    },
};

struct Caller {
    user: DbId,
    id: String,
    token: String,
}

/// Two listeners and an admin. The writer sees the first library only, the reader both.
struct World {
    router: Router,
    writer: Caller,
    reader: Caller,
    admin: Caller,
    /// The public ids of two tracks of the first library and one of the second.
    tracks: [String; 3],
    /// The release and artist of the first track.
    release: String,
    artist: String,
    second_library: String,
    _guard: RuntimeTestGuard,
}

impl World {
    async fn new() -> anyhow::Result<Self> {
        let guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (users, tracks, release, artist, second_library) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let first = lyra_db::test_db::insert_library(db, "First", "/index/first")?;
                let second = lyra_db::test_db::insert_library(db, "Second", "/index/second")?;
                let mut users = Vec::new();
                for (name, role, libraries) in [
                    ("writer", "user", vec![first]),
                    ("reader", "user", vec![first, second]),
                    ("boss", "admin", vec![]),
                ] {
                    let user = lyra_db::users::create(db, &lyra_db::fixtures::test_user(name)?)?;
                    lyra_db::roles::ensure_user_has_role(db, user, role)?;
                    for library in libraries {
                        lyra_db::libraries::grant_access(db, user, library, AccessKind::ReadWrite)?;
                    }
                    users.push(user);
                }
                let mut tracks = Vec::new();
                let mut releases = Vec::new();
                let mut artists = Vec::new();
                for (title, library) in [("One", first), ("Two", first), ("Three", second)] {
                    let track = insert_track(db, title)?;
                    let release = place_track(db, library, track)?;
                    let artist = insert_artist(db, &format!("Artist of {title}"))?;
                    connect_credit(db, release, artist, CreditType::Artist, None, 0)?;
                    lyra_db::genres::sync_release_genres(db, release, &[format!("Genre {title}")])?;
                    tracks.push(track);
                    releases.push(release);
                    artists.push(artist);
                }
                let public_id = |db_id| {
                    lyra_db::lookup::find_id_by_db_id(db, db_id)?.context("a public id is missing")
                };
                let users = users
                    .into_iter()
                    .map(|user| Ok((user, public_id(user)?)))
                    .collect::<anyhow::Result<Vec<_>>>()?;
                Ok((
                    users,
                    [
                        public_id(tracks[0])?,
                        public_id(tracks[1])?,
                        public_id(tracks[2])?,
                    ],
                    public_id(releases[0])?,
                    public_id(artists[0])?,
                    public_id(second)?,
                ))
            })
            .await?;
        let mut callers = Vec::new();
        for (user, id) in users {
            let token = create_session(user, Default::default()).await?.token;
            callers.push(Caller { user, id, token });
        }
        let [writer, reader, admin] = callers
            .try_into()
            .map_err(|_| anyhow::anyhow!("three callers"))?;
        Ok(Self {
            router: super::build_core_api().router,
            writer,
            reader,
            admin,
            tracks,
            release,
            artist,
            second_library,
            _guard: guard,
        })
    }

    async fn send(
        &self,
        token: &str,
        method: &str,
        uri: &str,
        content_type: &str,
        body: String,
    ) -> anyhow::Result<(StatusCode, Value)> {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, content_type)
            .body(Body::from(body))?;
        let response = self.router.clone().oneshot(request).await?;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        Ok((
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        ))
    }

    async fn get(&self, caller: &Caller, uri: &str) -> anyhow::Result<Value> {
        let (status, body) = self
            .send(&caller.token, "GET", uri, "application/json", String::new())
            .await?;
        anyhow::ensure!(status.is_success(), "GET {uri}: {status} {body}");
        Ok(body)
    }

    async fn write(
        &self,
        caller: &Caller,
        method: &str,
        uri: &str,
        body: Value,
    ) -> anyhow::Result<Value> {
        let (status, answer) = self
            .send(
                &caller.token,
                method,
                uri,
                "application/json",
                body.to_string(),
            )
            .await?;
        anyhow::ensure!(status.is_success(), "{method} {uri}: {status} {answer}");
        Ok(answer)
    }

    /// The ids of the page at `uri`, in order.
    async fn ids(&self, caller: &Caller, uri: &str) -> anyhow::Result<Vec<String>> {
        Ok(self.get(caller, uri).await?["items"]
            .as_array()
            .context("a page has items")?
            .iter()
            .map(|item| item["id"].as_str().unwrap_or_default().to_string())
            .collect())
    }

    /// Every caller's answer to every listing that filters or sorts by personal data, or shows
    /// what the caller may see.
    async fn answers(&self) -> anyhow::Result<Vec<(String, Value)>> {
        const PERSONAL: [&str; 7] = [
            "favorite=true",
            "favorite=false",
            "listened=true",
            "rated=true",
            "rated=false",
            "min_rating=3",
            "tag=mellow",
        ];
        const SORTS: [&str; 5] = [
            "favorited_at",
            "rating",
            "rated_at",
            "listen_count",
            "last_played_at",
        ];
        let mut uris = Vec::new();
        for (kind, filters, sorts) in [
            (
                "tracks",
                vec!["bookmarked=true", "bookmarked=false"],
                vec!["bookmarked_at"],
            ),
            ("releases", vec![], vec!["track_count"]),
            ("artists", vec![], vec!["release_count"]),
        ] {
            uris.push(format!("/api/{kind}"));
            for filter in PERSONAL.into_iter().chain(filters) {
                uris.push(format!("/api/{kind}?{filter}"));
            }
            for sort in SORTS.into_iter().chain(sorts) {
                for order in ["ascending", "descending"] {
                    uris.push(format!("/api/{kind}?sort_by={sort}&sort_order={order}"));
                }
            }
        }
        uris.extend(
            [
                "/api/genres?sort_by=listen_count&sort_order=descending",
                "/api/genres?sort_by=last_played_at",
                "/api/playlists?favorite=true",
                "/api/playlists?sort_by=favorited_at",
                "/api/search?query=one&favorite=true",
                "/api/search?query=one&rated=true",
                "/api/search?query=one&tag=mellow",
                "/api/me/tags",
            ]
            .map(str::to_string),
        );
        let mut answers = Vec::new();
        for (name, caller) in [
            ("writer", &self.writer),
            ("reader", &self.reader),
            ("admin", &self.admin),
        ] {
            for uri in &uris {
                answers.push((format!("{name}: {uri}"), self.get(caller, uri).await?));
            }
        }
        Ok(answers)
    }

    /// Asserts that `write` left `kept` in place and that every answer it gives is the one an
    /// index built after the write gives, and returns that index.
    async fn assert_kept(&self, kept: Arc<Snapshot>, write: &str) -> anyhow::Result<Arc<Snapshot>> {
        assert!(
            current().is_some_and(|current| Arc::ptr_eq(&current, &kept)),
            "{write} made the index stale"
        );
        let from_kept = self.answers().await?;
        assert!(
            current().is_some_and(|current| Arc::ptr_eq(&current, &kept)),
            "a listing after {write} rebuilt the index"
        );
        let rebuilt = rebuild().await?;
        for (kept, fresh) in from_kept.into_iter().zip(self.answers().await?) {
            assert_eq!(kept, fresh, "after {write}");
        }
        Ok(rebuilt)
    }
}

fn current() -> Option<Arc<Snapshot>> {
    STATE.db.read(|db| index::current(db))
}

/// Counts a catalog change that changes nothing, and builds the index anew.
async fn rebuild() -> anyhow::Result<Arc<Snapshot>> {
    STATE
        .db
        .write(|db| -> anyhow::Result<()> {
            let node = db
                .exec_mut(QueryBuilder::insert().nodes().count(1).query())?
                .ids();
            db.exec_mut(QueryBuilder::remove().ids(node).query())?;
            Ok(())
        })
        .await?;
    assert!(current().is_none());
    STATE.db.read(|db| index::snapshot(db))
}

fn at(track: &str) -> Value {
    json!({ "plays": [{
        "play_id": format!("play-{track}"),
        "track_id": track,
        "listened": true,
        "started_at": "2026-01-02T03:04:05Z",
    }] })
}

#[tokio::test]
async fn personal_writes_keep_the_index_and_show_at_once() -> anyhow::Result<()> {
    let world = World::new().await?;
    let World {
        writer,
        reader,
        tracks: [one, two, _],
        release,
        artist,
        ..
    } = &world;
    let playlist = world
        .write(writer, "POST", "/api/playlists", json!({ "name": "Mine" }))
        .await?["id"]
        .as_str()
        .context("the playlist has an id")?
        .to_string();
    let none = Vec::<String>::new;
    let mut kept = rebuild().await?;

    for (kind, target) in [
        ("tracks", one),
        ("releases", release),
        ("artists", artist),
        ("playlists", &playlist),
    ] {
        let favorite = format!("/api/me/favorites/{target}");
        let listed = format!("/api/{kind}?favorite=true");
        for round in ["set", "refreshed"] {
            world.write(writer, "PUT", &favorite, Value::Null).await?;
            assert_eq!(
                world.ids(writer, &listed).await?,
                std::slice::from_ref(target)
            );
            assert_eq!(world.ids(reader, &listed).await?, none());
            kept = world
                .assert_kept(kept, &format!("a favorite of {kind} {round}"))
                .await?;
        }
    }
    world
        .write(
            writer,
            "DELETE",
            &format!("/api/me/favorites/{one}"),
            Value::Null,
        )
        .await?;
    assert_eq!(
        world.ids(writer, "/api/tracks?favorite=true").await?,
        none()
    );
    kept = world.assert_kept(kept, "a favorite removed").await?;

    let by_rating = "/api/tracks?rated=true&sort_by=rating&sort_order=descending";
    let averages = json!({ "target_ids": [one] });
    for (track, rating, order) in [
        (one, 3, vec![one]),
        (two, 2, vec![one, two]),
        (two, 5, vec![two, one]),
    ] {
        world
            .write(
                writer,
                "PUT",
                &format!("/api/me/ratings/{track}"),
                json!({ "rating": rating }),
            )
            .await?;
        assert_eq!(
            world
                .ids(writer, by_rating)
                .await?
                .iter()
                .collect::<Vec<_>>(),
            order
        );
        assert_eq!(world.ids(reader, by_rating).await?, none());
        let average = world
            .write(reader, "POST", "/api/ratings/averages", averages.clone())
            .await?;
        assert!(average.to_string().contains(":3.0"), "{average}");
        kept = world.assert_kept(kept, "a rating set").await?;
    }
    world
        .write(
            writer,
            "DELETE",
            &format!("/api/me/ratings/{two}"),
            Value::Null,
        )
        .await?;
    assert_eq!(
        world.ids(writer, by_rating).await?,
        std::slice::from_ref(one)
    );
    kept = world.assert_kept(kept, "a rating cleared").await?;

    let bookmark = format!("/api/me/bookmarks/{two}");
    let bookmarked = "/api/tracks?bookmarked=true";
    world
        .write(writer, "PUT", &bookmark, json!({ "position_ms": 10 }))
        .await?;
    assert_eq!(
        world.ids(writer, bookmarked).await?,
        std::slice::from_ref(two)
    );
    assert_eq!(world.ids(reader, bookmarked).await?, none());
    kept = world.assert_kept(kept, "a bookmark set").await?;
    world
        .write(writer, "DELETE", &bookmark, Value::Null)
        .await?;
    assert_eq!(world.ids(writer, bookmarked).await?, none());
    kept = world.assert_kept(kept, "a bookmark cleared").await?;

    for target in [one, two] {
        let tag = json!({ "tag": "calm", "color": "red", "target_id": target });
        world.write(writer, "POST", "/api/me/tags", tag).await?;
        kept = world.assert_kept(kept, "a tag attached").await?;
    }
    let tag = world.get(writer, "/api/me/tags").await?["items"][0]["id"]
        .as_str()
        .context("the tag has an id")?
        .to_string();
    let tag = format!("/api/me/tags/{tag}");
    world
        .write(writer, "PATCH", &tag, json!({ "tag": "mellow" }))
        .await?;
    let mellow = "/api/tracks?tag=mellow&sort_by=name";
    assert_eq!(world.ids(writer, mellow).await?, [one.clone(), two.clone()]);
    assert_eq!(world.ids(writer, "/api/tracks?tag=calm").await?, none());
    assert_eq!(world.ids(reader, mellow).await?, none());
    kept = world.assert_kept(kept, "a tag renamed").await?;
    world
        .write(
            writer,
            "DELETE",
            &format!("{tag}/targets/{one}"),
            Value::Null,
        )
        .await?;
    assert_eq!(world.ids(writer, mellow).await?, std::slice::from_ref(two));
    kept = world.assert_kept(kept, "a tag detached").await?;
    world.write(writer, "DELETE", &tag, Value::Null).await?;
    assert_eq!(world.ids(writer, mellow).await?, none());
    kept = world.assert_kept(kept, "a tag deleted").await?;

    world
        .write(writer, "POST", "/api/me/listens", at(two))
        .await?;
    let listened = "/api/tracks?listened=true";
    assert_eq!(
        world.ids(writer, listened).await?,
        std::slice::from_ref(two)
    );
    assert_eq!(world.ids(reader, listened).await?, none());
    world.assert_kept(kept, "a listen").await?;
    Ok(())
}

#[tokio::test]
async fn lyrics_writes_keep_the_index() -> anyhow::Result<()> {
    let world = World::new().await?;
    let track = &world.tracks[0];
    let mut kept = rebuild().await?;
    for (caller, kind, seen_by_reader) in [
        (&world.writer, "personal", false),
        (&world.admin, "shared", true),
    ] {
        let uri = format!("/api/tracks/{track}/lyrics/{kind}");
        for text in ["words", "other words"] {
            let (status, body) = world
                .send(&caller.token, "PUT", &uri, "text/plain", text.to_string())
                .await?;
            assert!(status.is_success(), "{status} {body}");
            for (reader, seen) in [(caller, true), (&world.reader, seen_by_reader)] {
                let (_, lyrics) = world
                    .send(
                        &reader.token,
                        "GET",
                        &format!("/api/tracks/{track}/lyrics"),
                        "application/json",
                        String::new(),
                    )
                    .await?;
                assert_eq!(lyrics.to_string().contains(text), seen, "{kind}: {lyrics}");
            }
            kept = world.assert_kept(kept, &format!("{kind} lyrics")).await?;
        }
        world.write(caller, "DELETE", &uri, Value::Null).await?;
        kept = world
            .assert_kept(kept, &format!("{kind} lyrics removed"))
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn sign_in_writes_keep_the_index_and_apply_at_once() -> anyhow::Result<()> {
    let world = World::new().await?;
    let writer = &world.writer;
    let kept = rebuild().await?;
    let assert_kept = |write: &str| {
        assert!(
            current().is_some_and(|current| Arc::ptr_eq(&current, &kept)),
            "{write} made the index stale"
        );
    };
    let works = async |token: &str| -> anyhow::Result<bool> {
        let (status, _) = world
            .send(
                token,
                "GET",
                "/api/tracks",
                "application/json",
                String::new(),
            )
            .await?;
        Ok(status.is_success())
    };

    let signed_in = create_session(writer.user, Default::default()).await?.token;
    assert!(works(&signed_in).await?);
    assert_kept("a sign-in");
    sessions::set_plugin_data(&signed_in, "demo", json!({ "device": "phone" })).await?;
    assert_kept("a plugin's session data");
    let (status, _) = world
        .send(
            &signed_in,
            "POST",
            "/api/users/logout",
            "application/json",
            String::new(),
        )
        .await?;
    assert!(status.is_success());
    assert!(!works(&signed_in).await?);
    assert_kept("a sign-out");

    let revoked = create_session(writer.user, Default::default()).await?.token;
    let principal = STATE
        .db
        .read(|db| Principal::load(db, writer.user))?
        .context("the writer exists")?;
    let session = STATE.db.read(|db| -> anyhow::Result<_> {
        let mut sessions = lyra_db::users::sessions_for_user(db, writer.user)?;
        sessions.sort_by_key(|session| session.db_id.clone().map(DbId::from));
        Ok(sessions.pop().context("the session exists")?.id)
    })?;
    assert!(sessions::revoke_session(&principal, &session).await?);
    assert_ne!(works(&revoked).await?, works(&writer.token).await?);
    assert_kept("a revoked session");

    let key = world
        .write(
            &world.reader,
            "POST",
            "/api/me/api-keys",
            json!({ "name": "phone" }),
        )
        .await?;
    let secret = key["key"].as_str().context("the key has a secret")?;
    assert!(works(secret).await?);
    assert_kept("a new API key");
    let id = key["id"].as_str().context("the key has an id")?;
    world
        .write(
            &world.reader,
            "DELETE",
            &format!("/api/me/api-keys/{id}"),
            Value::Null,
        )
        .await?;
    assert!(!works(secret).await?);
    assert_kept("a revoked API key");

    let admin = STATE
        .db
        .read(|db| Principal::load(db, world.admin.user))?
        .context("the admin exists")?;
    accounts::set_password(&admin, &world.reader.id, "another password").await?;
    assert!(!works(&world.reader.token).await?);
    assert_kept("a password change");
    Ok(())
}

/// Who may see what stays counted, although the index keeps no viewer's access itself: what a
/// write there changes reaches every listing, so it is not worth telling apart.
#[tokio::test]
async fn access_and_catalog_writes_are_counted_and_show_at_once() -> anyhow::Result<()> {
    let world = World::new().await?;
    let World {
        writer,
        admin,
        tracks: [one, two, three],
        second_library,
        ..
    } = &world;
    let listed = "/api/tracks?sort_by=date_created,id";
    let access = format!("/api/libraries/{second_library}/access");
    let own = vec![one.clone(), two.clone()];
    let all = vec![one.clone(), two.clone(), three.clone()];
    let lock = format!("/api/entities/{}/lock", world.release);
    for (method, uri, body, sees) in [
        (
            "POST",
            access.clone(),
            json!({ "user_id": writer.id }),
            &all,
        ),
        (
            "DELETE",
            format!("{access}/{}", writer.id),
            Value::Null,
            &own,
        ),
        (
            "PUT",
            format!("/api/users/{}/role", writer.id),
            json!({ "role": "admin" }),
            &all,
        ),
        (
            "PUT",
            format!("/api/users/{}/role", writer.id),
            json!({ "role": "user" }),
            &own,
        ),
        ("PUT", lock, Value::Null, &own),
        (
            "DELETE",
            format!("/api/users/{}", world.reader.id),
            Value::Null,
            &own,
        ),
    ] {
        rebuild().await?;
        world.write(admin, method, &uri, body).await?;
        assert!(current().is_none(), "{method} {uri} was not counted");
        let mut seen = world.ids(writer, listed).await?;
        seen.sort();
        let mut sees = sees.clone();
        sees.sort();
        assert_eq!(seen, sees, "after {method} {uri}");
    }
    let deleted = &world.reader.token;
    let (status, _) = world
        .send(deleted, "GET", listed, "application/json", String::new())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    Ok(())
}
