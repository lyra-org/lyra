// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::{
    DbAccessMut,
    ExecOutside,
    OutsideCatalogMut,
};

use crate::nanoid;
use agdb::{
    CountComparison,
    DbElement,
    DbId,
    QueryBuilder,
};
use serde::Serialize;

use super::NodeId;

/// Username of the built-in default user, promoted to admin on every boot.
/// Already lowercase, so it compares directly against stored usernames.
pub const DEFAULT_USERNAME: &str = "default";

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(DbElement, Clone, Debug)]
pub struct User {
    pub db_id: Option<DbId>,
    pub id: String,
    pub username: String,
    pub password: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize, DbElement)]
pub struct Session {
    #[serde(skip)]
    pub db_id: Option<NodeId>,
    pub id: String,
    pub token_hash: String,
    #[serde(skip)]
    pub expires_at_ms: i64,
    pub created_at_ms: i64,
    pub last_seen_at_ms: i64,
    pub user_agent: Option<String>,
    pub client_name: Option<String>,
}

/// Case-insensitive (lowercased) username lookup.
pub fn get_by_username(db: &impl super::DbAccess, username: &str) -> anyhow::Result<Option<User>> {
    super::graph::fetch_typed_by_index(db, "username", &username.to_lowercase(), "User")
}

pub fn get_by_id(db: &impl super::DbAccess, user_db_id: DbId) -> anyhow::Result<Option<User>> {
    super::graph::fetch_typed_by_id(db, user_db_id, "User")
}

pub fn get_by_public_id(db: &impl super::DbAccess, id: &str) -> anyhow::Result<Option<User>> {
    super::graph::fetch_typed_by_index(db, "id", id, "User")
}

pub fn find_db_id_by_public_id(
    db: &impl super::DbAccess,
    id: &str,
) -> anyhow::Result<Option<DbId>> {
    Ok(get_by_public_id(db, id)?.and_then(|user| user.db_id))
}

pub fn get(db: &impl super::DbAccess) -> anyhow::Result<Vec<User>> {
    let mut users: Vec<User> = db
        .exec(
            QueryBuilder::select()
                .elements::<User>()
                .search()
                .from("users")
                .where_()
                .neighbor()
                .end_where()
                .query(),
        )?
        .try_into()?;

    users.sort_by_key(|user| user.username.to_ascii_lowercase());
    Ok(users)
}

pub(crate) fn find_session_by_id(
    db: &impl super::DbAccess,
    session_id: DbId,
) -> anyhow::Result<Option<Session>> {
    super::graph::fetch_typed_by_id(db, session_id, "Session")
}

pub fn find_session_by_public_id(
    db: &impl super::DbAccess,
    id: &str,
) -> anyhow::Result<Option<(DbId, Session)>> {
    Ok(
        super::graph::fetch_typed_by_index::<Session>(db, "id", id, "Session")?.and_then(
            |session| {
                let session_id = session.db_id.clone()?.into();
                Some((session_id, session))
            },
        ),
    )
}

pub fn find_by_session_token_hash(
    db: &impl super::DbAccess,
    token_hash: &str,
) -> anyhow::Result<Option<(User, Session, DbId)>> {
    let sessions: Vec<Session> =
        super::graph::fetch_all_typed_by_index(db, "token_hash", token_hash, "Session")?;

    for session in sessions {
        let Some(session_db_id) = session.db_id.clone().map(DbId::from) else {
            continue;
        };
        if let Some(user) = session_owner(db, session_db_id)? {
            return Ok(Some((user, session, session_db_id)));
        }
    }

    Ok(None)
}

pub fn session_owner(db: &impl super::DbAccess, session_id: DbId) -> anyhow::Result<Option<User>> {
    let mut users: Vec<User> = db
        .exec(
            QueryBuilder::select()
                .elements::<User>()
                .search()
                .from(session_id)
                .where_()
                .neighbor()
                .end_where()
                .query(),
        )?
        .try_into()?;
    Ok(users.pop())
}

/// Creates the default user with `password_hash` unless it exists.
pub fn ensure_default_user(db: &mut impl DbAccessMut, password_hash: &str) -> anyhow::Result<DbId> {
    if let Some(user) = get_by_username(db, DEFAULT_USERNAME)?
        && let Some(db_id) = user.db_id
    {
        return Ok(db_id);
    }

    create(
        db,
        &User {
            db_id: None,
            id: nanoid(),
            username: DEFAULT_USERNAME.to_string(),
            password: password_hash.to_string(),
        },
    )
}

pub fn create(db: &mut impl DbAccessMut, user: &User) -> anyhow::Result<DbId> {
    let user_db_id = db
        .exec_mut(QueryBuilder::insert().element(user).query())?
        .ids()[0];
    db.exec_mut(
        QueryBuilder::insert()
            .edges()
            .from("users")
            .to(user_db_id)
            .query(),
    )?;

    Ok(user_db_id)
}

pub fn login(
    db: &mut impl OutsideCatalogMut,
    user_db_id: DbId,
    session: &Session,
) -> anyhow::Result<DbId> {
    anyhow::ensure!(
        get_by_id(db, user_db_id)?.is_some(),
        "session owner {user_db_id:?} is not a user"
    );
    let session_id = db
        .exec_outside(QueryBuilder::insert().element(session).query())?
        .ids()[0];
    db.exec_outside(
        QueryBuilder::insert()
            .edges()
            .from(session_id)
            .to(user_db_id)
            .query(),
    )?;

    Ok(session_id)
}

pub fn revoke_session_by_id(
    db: &mut impl OutsideCatalogMut,
    session_id: DbId,
) -> anyhow::Result<bool> {
    if find_session_by_id(db, session_id)?.is_none() {
        return Ok(false);
    }
    db.exec_outside(QueryBuilder::remove().ids(session_id).query())?;
    Ok(true)
}

pub fn update_session_last_seen(
    db: &mut impl OutsideCatalogMut,
    session_id: DbId,
    last_seen_at_ms: i64,
) -> anyhow::Result<()> {
    db.exec_outside(
        QueryBuilder::insert()
            .values_uniform([("last_seen_at_ms", last_seen_at_ms).into()])
            .ids(session_id)
            .query(),
    )?;
    Ok(())
}

pub fn session_plugin_data(
    db: &impl super::DbAccess,
    session_id: DbId,
    plugin_id: &str,
) -> anyhow::Result<Option<String>> {
    let key: agdb::DbValue = format!("plugin_session_data:{plugin_id}").into();
    let result = db.exec(QueryBuilder::select().ids(session_id).query())?;
    result
        .elements
        .first()
        .and_then(|element| element.values.iter().find(|value| value.key == key))
        .map(|value| value.value.string().cloned().map_err(Into::into))
        .transpose()
}

pub fn set_session_plugin_data(
    db: &mut impl OutsideCatalogMut,
    session_id: DbId,
    plugin_id: &str,
    value: Option<&str>,
) -> anyhow::Result<()> {
    let key = format!("plugin_session_data:{plugin_id}");
    match value {
        Some(value) => {
            db.exec_outside(
                QueryBuilder::insert()
                    .values_uniform([(key, value).into()])
                    .ids(session_id)
                    .query(),
            )?;
        }
        None => {
            db.exec_outside(QueryBuilder::remove().values([key]).ids(session_id).query())?;
        }
    }
    Ok(())
}

pub fn revoke_session_by_token_hash(
    db: &mut impl OutsideCatalogMut,
    token_hash: &str,
) -> anyhow::Result<bool> {
    let Some((_, _, session_id)) = find_by_session_token_hash(db, token_hash)? else {
        return Ok(false);
    };

    db.exec_outside(QueryBuilder::remove().ids(session_id).query())?;
    Ok(true)
}

pub fn find_sessions_for_user(
    db: &impl super::DbAccess,
    user_db_id: DbId,
) -> anyhow::Result<Vec<DbId>> {
    let result = db.exec(
        QueryBuilder::search()
            .to(user_db_id)
            .where_()
            .distance(CountComparison::Equal(2))
            .and()
            .node()
            .and()
            .key("db_element_id")
            .value("Session")
            .end_where()
            .query(),
    )?;

    Ok(result
        .elements
        .into_iter()
        .filter(|el| el.id.0 > 0)
        .map(|el| el.id)
        .collect())
}

pub fn sessions_for_user(
    db: &impl super::DbAccess,
    user_db_id: DbId,
) -> anyhow::Result<Vec<Session>> {
    Ok(db
        .exec(
            QueryBuilder::select()
                .elements::<Session>()
                .search()
                .to(user_db_id)
                .where_()
                .distance(CountComparison::Equal(2))
                .and()
                .node()
                .and()
                .key("db_element_id")
                .value("Session")
                .end_where()
                .query(),
        )?
        .try_into()?)
}

pub fn revoke_sessions_for_user_except(
    db: &mut impl OutsideCatalogMut,
    user_db_id: DbId,
    keep_public_id: &str,
) -> anyhow::Result<u64> {
    let mut session_ids = Vec::new();
    for session_id in find_sessions_for_user(db, user_db_id)? {
        if find_session_by_id(db, session_id)?.is_none_or(|session| session.id != keep_public_id) {
            session_ids.push(session_id);
        }
    }
    let count = session_ids.len() as u64;
    if !session_ids.is_empty() {
        db.exec_outside(QueryBuilder::remove().ids(session_ids).query())?;
    }
    Ok(count)
}

pub fn revoke_all_sessions_for_user(
    db: &mut impl OutsideCatalogMut,
    user_db_id: DbId,
) -> anyhow::Result<u64> {
    let session_ids = find_sessions_for_user(db, user_db_id)?;
    let count = session_ids.len() as u64;
    if !session_ids.is_empty() {
        db.exec_outside(QueryBuilder::remove().ids(session_ids).query())?;
    }
    Ok(count)
}

pub fn delete_user(db: &mut impl super::DbAccessMut, user_db_id: DbId) -> anyhow::Result<()> {
    super::lyrics::delete_personal_for_owner(db, user_db_id)?;
    revoke_all_sessions_for_user(db, user_db_id)?;
    super::playbacks::remove_for_user(db, user_db_id)?;
    super::settings::plugins::remove_all_for_user(db, user_db_id)?;
    super::favorites::remove_for_user(db, user_db_id)?;
    super::ratings::remove_for_user(db, user_db_id)?;
    super::bookmarks::remove_for_user(db, user_db_id)?;
    super::tags::remove_for_user(db, user_db_id)?;
    super::playlists::release_for_user(db, user_db_id)?;
    super::libraries::remove_access_edges_for_user(db, user_db_id)?;
    super::listens::remove_totals_for_user(db, user_db_id)?;
    let listens = super::listens::ids_for_user(db, user_db_id)?;
    db.exec_mut(QueryBuilder::remove().ids(user_db_id).query())?;
    if !listens.is_empty() {
        db.exec_mut(QueryBuilder::remove().ids(listens).query())?;
    }
    Ok(())
}

pub fn update_user_password(
    db: &mut impl OutsideCatalogMut,
    user_db_id: DbId,
    password_hash: &str,
) -> anyhow::Result<()> {
    db.exec_outside(
        QueryBuilder::insert()
            .values(vec![vec![("password", password_hash).into()]])
            .ids(user_db_id)
            .query(),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::UNUSABLE_PASSWORD_HASH;
    use crate::fixtures::test_user;
    use crate::test_db::new_test_db;
    use crate::test_db::test_session;
    use anyhow::anyhow;

    #[test]
    fn what_a_user_owns_never_reaches_the_user() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = create(&mut db, &test_user("owner")?)?;
        let inbound = |db: &agdb::DbAny| -> anyhow::Result<u64> {
            Ok(db
                .exec(QueryBuilder::select().edge_count_to().ids(user).query())?
                .result)
        };
        let before = inbound(&db)?;

        let playlist = crate::Playlist {
            db_id: None,
            id: nanoid(),
            name: "Playlist".to_string(),
            description: None,
            is_public: Some(false),
            created_at_ms: None,
            updated_at_ms: None,
            revision: 1,
            created_request_id: None,
        };
        let playlist = crate::playlists::create(&mut db, &playlist, user, &[])?;
        let key = crate::api_keys::create(&mut db, user, "laptop", "hash", 1)?;
        crate::settings::plugins::get_or_create_user(&mut db, user, "plugin")?;

        assert_eq!(
            inbound(&db)?,
            before,
            "listens share the user's inbound edges"
        );
        assert_eq!(crate::playlists::get_owner(&db, playlist)?, Some(user));
        assert_eq!(crate::api_keys::get_owner_id(&db, key)?, Some(user));

        assert_eq!(crate::api_keys::delete_all_for_user(&mut db, user)?, [key]);
        delete_user(&mut db, user)?;
        assert!(crate::playlists::get_by_id(&db, playlist)?.is_some());
        assert_eq!(crate::playlists::get_owner(&db, playlist)?, None);
        assert!(crate::graph::inbound_neighbor_ids(&db, playlist, "Playlists")?.is_empty());
        Ok(())
    }

    #[test]
    fn ensure_default_user_is_idempotent() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let first = ensure_default_user(&mut db, UNUSABLE_PASSWORD_HASH)?;
        let second = ensure_default_user(&mut db, UNUSABLE_PASSWORD_HASH)?;
        assert_eq!(first, second);

        let user = get_by_username(&db, "default")?;
        assert!(user.is_some());

        Ok(())
    }

    #[test]
    fn point_lookups_resolve_users_and_sessions_by_type() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create(&mut db, &test_user("alice")?)?;
        let user = get_by_id(&db, user_db_id)?.ok_or_else(|| anyhow!("user must exist"))?;
        let session_id = login(&mut db, user_db_id, &test_session("token-hash-point"))?;

        assert_eq!(
            get_by_public_id(&db, &user.id)?.and_then(|user| user.db_id),
            Some(user_db_id)
        );
        assert_eq!(
            get_by_username(&db, "ALICE")?.and_then(|user| user.db_id),
            Some(user_db_id)
        );
        assert!(get_by_public_id(&db, "missing")?.is_none());
        assert!(get_by_username(&db, "missing")?.is_none());

        let impostor_db_id = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[
                        ("db_element_id", "Track").into(),
                        ("id", "impostor-id").into(),
                        ("username", "mallory").into(),
                    ]])
                    .query(),
            )?
            .ids()[0];
        assert!(get_by_public_id(&db, "impostor-id")?.is_none());
        assert!(get_by_username(&db, "mallory")?.is_none());

        assert_eq!(
            find_session_by_id(&db, session_id)?.map(|session| session.token_hash),
            Some("token-hash-point".to_string())
        );
        assert!(find_session_by_id(&db, user_db_id)?.is_none());
        assert!(find_session_by_id(&db, impostor_db_id)?.is_none());
        assert!(find_session_by_id(&db, DbId(999_999))?.is_none());

        Ok(())
    }

    #[test]
    fn login_rejects_owner_that_is_not_a_user() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create(&mut db, &test_user("alice")?)?;
        let track_db_id = crate::fixtures::insert_track(&mut db, "song")?;

        assert!(login(&mut db, track_db_id, &test_session("token-hash-track")).is_err());
        assert!(find_by_session_token_hash(&db, "token-hash-track")?.is_none());

        delete_user(&mut db, user_db_id)?;
        assert!(login(&mut db, user_db_id, &test_session("token-hash-gone")).is_err());
        assert!(find_by_session_token_hash(&db, "token-hash-gone")?.is_none());

        Ok(())
    }

    #[test]
    fn find_user_by_session_token_hash_resolves_owner() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create(&mut db, &test_user("alice")?)?;

        let session_ref = "token-hash-123".to_string();
        let session_id = login(&mut db, user_db_id, &test_session(&session_ref))?;

        let (user, _session, found_session_id) = find_by_session_token_hash(&db, &session_ref)?
            .ok_or_else(|| anyhow!("expected user for session token hash"))?;

        assert_eq!(found_session_id, session_id);
        assert_eq!(user.username, "alice");

        Ok(())
    }

    #[test]
    fn revoke_session_by_id_removes_session() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create(&mut db, &test_user("alice")?)?;

        let session_ref = "token-hash-abc".to_string();
        let session_id = login(&mut db, user_db_id, &test_session(&session_ref))?;

        let removed = revoke_session_by_id(&mut db, session_id)?;
        assert!(removed);
        assert!(find_by_session_token_hash(&db, &session_ref)?.is_none());

        Ok(())
    }

    #[test]
    fn revoke_session_by_token_hash_removes_session() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create(&mut db, &test_user("alice")?)?;

        let session_ref = "token-hash-def".to_string();
        let _session_id = login(&mut db, user_db_id, &test_session(&session_ref))?;

        let removed = revoke_session_by_token_hash(&mut db, &session_ref)?;
        assert!(removed);
        assert!(find_by_session_token_hash(&db, &session_ref)?.is_none());

        Ok(())
    }

    #[test]
    fn delete_user_cascades_sessions() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create(&mut db, &test_user("alice")?)?;

        login(&mut db, user_db_id, &test_session("token-hash-1"))?;
        login(&mut db, user_db_id, &test_session("token-hash-2"))?;

        assert!(find_by_session_token_hash(&db, "token-hash-1")?.is_some());

        delete_user(&mut db, user_db_id)?;

        assert!(find_by_session_token_hash(&db, "token-hash-1")?.is_none());
        assert!(find_by_session_token_hash(&db, "token-hash-2")?.is_none());
        assert!(get_by_id(&db, user_db_id)?.is_none());

        Ok(())
    }

    #[test]
    fn delete_user_removes_the_users_listens_and_totals() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = crate::test_db::insert_user(&mut db, "alice")?;
        let bob_db_id = crate::test_db::insert_user(&mut db, "bob")?;
        let silent_db_id = crate::test_db::insert_user(&mut db, "silent")?;
        let track_db_id = crate::fixtures::insert_track(&mut db, "song")?;
        let listens = [
            crate::fixtures::insert_listen(&mut db, user_db_id, track_db_id, 1_000)?,
            crate::fixtures::insert_listen(&mut db, user_db_id, track_db_id, 2_000)?,
        ];
        let bob_listen = crate::fixtures::insert_listen(&mut db, bob_db_id, track_db_id, 3_000)?;
        let nodes_before = db.exec(QueryBuilder::select().node_count().query())?.result;

        db.transaction_mut(|t| delete_user(t, user_db_id))?;
        db.transaction_mut(|t| delete_user(t, silent_db_id))?;

        for listen in listens {
            assert!(
                db.exec(QueryBuilder::select().ids(listen).query()).is_err(),
                "a deleted user's listen stayed"
            );
        }
        assert_eq!(
            db.exec(QueryBuilder::select().node_count().query())?.result,
            nodes_before - 5,
            "two users, two listens and a totals node go"
        );
        assert_eq!(
            crate::listens::ids_for_user(&db, bob_db_id)?,
            vec![bob_listen]
        );
        assert_eq!(
            crate::listens::total(&db, bob_db_id, track_db_id)?.map(|total| total.count),
            Some(1)
        );
        Ok(())
    }

    #[test]
    fn delete_user_removes_the_nodes_of_the_users_entries() -> anyhow::Result<()> {
        use crate::{
            bookmarks,
            favorites::{
                self,
                FavoriteKind,
            },
            ratings::{
                self,
                RatingValue,
            },
        };

        let mut db = new_test_db()?;
        let alice = crate::test_db::insert_user(&mut db, "alice")?;
        let bob = crate::test_db::insert_user(&mut db, "bob")?;
        let track = crate::fixtures::insert_track(&mut db, "song")?;
        let nodes_without_entries = db.exec(QueryBuilder::select().node_count().query())?.result;
        for user in [alice, bob] {
            favorites::add(&mut db, user, track, FavoriteKind::Track, 1)?;
            ratings::upsert(
                &mut db,
                user,
                track,
                RatingValue::new(3).expect("rating"),
                1,
            )?;
            bookmarks::upsert(&mut db, user, track, 1_000, None, 1)?;
        }

        db.transaction_mut(|t| delete_user(t, alice))?;

        assert_eq!(
            db.exec(QueryBuilder::select().node_count().query())?.result,
            nodes_without_entries - 1 + 3,
            "only bob's three nodes are left"
        );
        assert!(favorites::has(&db, bob, track)?);
        assert!(ratings::get(&db, bob, track)?.is_some());
        assert!(bookmarks::get(&db, bob, track)?.is_some());
        Ok(())
    }

    #[test]
    fn delete_user_cascades_personal_lyrics_and_children() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = crate::test_db::insert_user(&mut db, "alice")?;
        let bob_db_id = crate::test_db::insert_user(&mut db, "bob")?;
        let track_db_id = crate::fixtures::insert_track(&mut db, "song")?;
        let lyrics_db_id = crate::lyrics::upsert_personal(
            &mut db,
            track_db_id,
            crate::lyrics::LyricsInput {
                language: "eng".to_string(),
                plain_text: "hello".to_string(),
                lines: vec![crate::lyrics::LineInput {
                    ts_ms: 1_000,
                    text: "hello".to_string(),
                    words: vec![crate::lyrics::WordInput {
                        ts_ms: 1_000,
                        char_start: 0,
                        char_end: 5,
                    }],
                }],
                last_checked_at_ms: 1,
            },
            user_db_id,
            Some(2_000),
        )?;
        let bob_lyrics_db_id = crate::lyrics::upsert_personal(
            &mut db,
            track_db_id,
            crate::lyrics::LyricsInput {
                language: "eng".to_string(),
                plain_text: "bob".to_string(),
                lines: Vec::new(),
                last_checked_at_ms: 1,
            },
            bob_db_id,
            None,
        )?;
        let detail = crate::lyrics::get_detail(&db, lyrics_db_id)?.expect("lyrics");
        let line_db_id: DbId = detail.lines[0]
            .line
            .db_id
            .clone()
            .expect("line db id")
            .into();
        let word_db_id: DbId = detail.lines[0].words[0]
            .db_id
            .clone()
            .expect("word db id")
            .into();

        delete_user(&mut db, user_db_id)?;

        assert!(
            db.exec(QueryBuilder::select().ids(lyrics_db_id).query())
                .is_err()
        );
        assert!(
            db.exec(QueryBuilder::select().ids(line_db_id).query())
                .is_err()
        );
        assert!(
            db.exec(QueryBuilder::select().ids(word_db_id).query())
                .is_err()
        );
        assert!(get_by_id(&db, user_db_id)?.is_none());
        assert_eq!(
            crate::lyrics::find_personal(&db, track_db_id, bob_db_id)?
                .and_then(|lyrics| lyrics.db_id)
                .map(DbId::from),
            Some(bob_lyrics_db_id)
        );
        Ok(())
    }

    #[test]
    fn revoke_all_sessions_for_user_removes_all() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create(&mut db, &test_user("alice")?)?;

        login(&mut db, user_db_id, &test_session("token-hash-a"))?;
        login(&mut db, user_db_id, &test_session("token-hash-b"))?;

        let count = revoke_all_sessions_for_user(&mut db, user_db_id)?;
        assert_eq!(count, 2);
        assert!(find_by_session_token_hash(&db, "token-hash-a")?.is_none());
        assert!(find_by_session_token_hash(&db, "token-hash-b")?.is_none());
        assert!(get_by_id(&db, user_db_id)?.is_some());

        Ok(())
    }
}
