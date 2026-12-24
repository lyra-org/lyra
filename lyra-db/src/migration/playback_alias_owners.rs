// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The aliases of saved and reported playbacks name their user by public id. Before, they named
//! the user's `DbId`, which opening a file of an older agdb format renumbers while it keeps alias
//! text as it was. Each alias is rebuilt from the user its playback's `owner` edge leads to;
//! one whose playback has no owner left can find nothing and goes.

use agdb::{
    CountComparison,
    DbAnyTransactionMut,
    DbId,
    DbValue,
    QueryBuilder,
};

const SAVED_SUFFIX: &str = ":saved-playback";
const REPORTED_PREFIX: &str = "reported-playback:";

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let aliases = t.exec(QueryBuilder::select().aliases().query())?.elements;
    for element in aliases {
        let Some(DbValue::String(alias)) = element.values.first().map(|value| &value.value) else {
            continue;
        };
        let Some(rebuild) = parse(alias) else {
            continue;
        };
        t.exec_mut(QueryBuilder::remove().aliases(alias.as_str()).query())?;
        if let Some(user_id) = owner_id(t, element.id)? {
            t.exec_mut(
                QueryBuilder::insert()
                    .aliases(rebuild.with_user(&user_id))
                    .ids(element.id)
                    .query(),
            )?;
        }
    }
    Ok(())
}

/// An alias of the old shape, without the user it named.
enum Rebuild<'a> {
    Saved {
        client: &'a str,
        plugin_id: &'a str,
    },
    Reported {
        plugin_id: &'a str,
        session_key: &'a str,
    },
}

impl Rebuild<'_> {
    fn with_user(&self, user_id: &str) -> String {
        match self {
            Self::Saved { client, plugin_id } => format!(
                "{}:{client}:{}:{user_id}:{plugin_id}:saved-playback",
                client.len(),
                user_id.len()
            ),
            Self::Reported {
                plugin_id,
                session_key,
            } => format!(
                "reported-playback:{}:{user_id}:{}:{plugin_id}:{session_key}",
                user_id.len(),
                plugin_id.len()
            ),
        }
    }
}

/// `{client len}:{client}:{user DbId}:{plugin id}:saved-playback` and
/// `reported-playback:{user DbId}:{plugin id len}:{plugin id}:{session key}`.
fn parse(alias: &str) -> Option<Rebuild<'_>> {
    if let Some(rest) = alias.strip_prefix(REPORTED_PREFIX) {
        let rest = skip_number(rest)?;
        let (plugin_len, rest) = rest.split_once(':')?;
        let plugin_len = plugin_len.parse::<usize>().ok()?;
        let plugin_id = rest.get(..plugin_len)?;
        let session_key = rest.get(plugin_len..)?.strip_prefix(':')?;
        return Some(Rebuild::Reported {
            plugin_id,
            session_key,
        });
    }
    let rest = alias.strip_suffix(SAVED_SUFFIX)?;
    let (client_len, rest) = rest.split_once(':')?;
    let client_len = client_len.parse::<usize>().ok()?;
    let client = rest.get(..client_len)?;
    let rest = rest.get(client_len..)?.strip_prefix(':')?;
    let plugin_id = skip_number(rest)?;
    Some(Rebuild::Saved { client, plugin_id })
}

/// What follows a number and its `:`.
fn skip_number(text: &str) -> Option<&str> {
    let (number, rest) = text.split_once(':')?;
    (!number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())).then_some(rest)
}

/// The public id of the user the playback's `owner` edge leads to.
fn owner_id(t: &DbAnyTransactionMut<'_>, playback: DbId) -> anyhow::Result<Option<String>> {
    let owner = t
        .exec(
            QueryBuilder::select()
                .search()
                .from(playback)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .keys("owner")
                .query(),
        )?
        .elements
        .into_iter()
        .find(|edge| edge.to.0 > 0)
        .map(|edge| edge.to);
    let Some(owner) = owner else {
        return Ok(None);
    };
    Ok(t.exec(
        QueryBuilder::select()
            .values(vec![DbValue::from("id")])
            .ids(owner)
            .query(),
    )?
    .elements
    .into_iter()
    .flat_map(|element| element.values)
    .find_map(|value| match value.value {
        DbValue::String(id) => Some(id),
        _ => None,
    }))
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        DbId,
        QueryBuilder,
    };

    use crate::{
        PlaybackSession,
        PlaybackState,
        fixtures::{
            insert_track,
            test_user,
        },
        playbacks::{
            self,
            Playback,
            PlaybackSource,
            Queue,
            RepeatMode,
        },
        test_db::new_test_db,
    };

    fn session() -> PlaybackSession {
        PlaybackSession {
            db_id: None,
            id: crate::nanoid(),
            play_id: crate::nanoid(),
            client_name: None,
            plugin_id: None,
            position_ms: 0,
            duration_ms: None,
            played_ms: 0,
            last_position_ms: 0,
            last_position_at_ms: 1,
            latency_allowance_used_ms: 0,
            rate_permille: 1000,
            counts_as_listen: false,
            state: PlaybackState::Playing,
            updated_at_ms: 1,
            live_until_ms: u64::MAX,
            created_at_ms: 1,
        }
    }

    fn playback(source: PlaybackSource) -> Playback {
        Playback {
            db_id: None,
            id: crate::nanoid(),
            source,
            created_at_ms: 1,
            updated_at_ms: 1,
            created_play_id: None,
        }
    }

    fn queue() -> PlaybackSource {
        PlaybackSource::Queue(Queue {
            revision: 1,
            track_ids: vec!["track".to_string()],
            current_index: 0,
            repeat_mode: RepeatMode::None,
            unshuffled_track_ids: None,
            source: None,
        })
    }

    fn reported(session_key: &str) -> PlaybackSource {
        PlaybackSource::Reported(playbacks::ReportedSource {
            session_key: session_key.to_string(),
        })
    }

    /// A playback the user owns, aliased as `alias`.
    fn aliased(
        db: &mut DbAny,
        user: DbId,
        source: PlaybackSource,
        alias: &str,
    ) -> anyhow::Result<DbId> {
        let track = insert_track(db, "Track")?;
        let session = crate::playback_sessions::create(db, &session(), track, user)?;
        let playback = playbacks::create(db, &playback(source), user, session)?;
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(playback)
                .to(user)
                .values_uniform([("owner", 1_u64).into()])
                .query(),
        )?;
        db.exec_mut(QueryBuilder::insert().aliases(alias).ids(playback).query())?;
        Ok(playback)
    }

    fn run(db: &mut DbAny) -> anyhow::Result<()> {
        db.transaction_mut(super::run)
    }

    #[test]
    fn aliases_of_renumbered_users_find_their_playbacks_again() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let alice = crate::users::create(&mut db, &test_user("alice")?)?;
        let bob = crate::users::create(&mut db, &test_user("bob")?)?;
        // Each alias names the other user's old `DbId`, as a renumbered file can leave it.
        let saved = aliased(
            &mut db,
            alice,
            queue(),
            &format!("7:Phone:7:{}:subsonic:saved-playback", bob.0),
        )?;
        let reported = aliased(
            &mut db,
            bob,
            reported("device:1"),
            &format!("reported-playback:{}:4:demo:device:1", alice.0),
        )?;

        run(&mut db)?;

        let found = playbacks::get_saved(&db, alice, "subsonic", "Phone:7")?;
        assert_eq!(found.and_then(|playback| playback.db_id), Some(saved));
        assert!(playbacks::get_saved(&db, bob, "subsonic", "Phone:7")?.is_none());
        let found = playbacks::get_reported(&db, bob, "demo", "device:1", 2)?;
        assert_eq!(found.and_then(|playback| playback.db_id), Some(reported));
        assert!(playbacks::get_reported(&db, alice, "demo", "device:1", 2)?.is_none());
        Ok(())
    }

    #[test]
    fn other_aliases_stay_and_an_ownerless_playbacks_alias_goes() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let alice = crate::users::create(&mut db, &test_user("alice")?)?;
        let ownerless = aliased(&mut db, alice, queue(), "5:Phone:1:subsonic:saved-playback")?;
        let owner_edge = db
            .exec(
                QueryBuilder::search()
                    .from(ownerless)
                    .where_()
                    .edge()
                    .and()
                    .keys("owner")
                    .query(),
            )?
            .ids();
        db.exec_mut(QueryBuilder::remove().ids(owner_edge).query())?;
        let other = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .aliases("kept:saved-playback")
                    .query(),
            )?
            .ids()[0];
        let aliases = |db: &DbAny| -> anyhow::Result<Vec<String>> {
            Ok(db
                .exec(QueryBuilder::select().aliases().query())?
                .elements
                .into_iter()
                .map(|element| element.values[0].value.to_string())
                .collect())
        };
        let before = aliases(&db)?;

        run(&mut db)?;

        let after = aliases(&db)?;
        assert!(!after.iter().any(|alias| alias.contains("Phone")));
        assert_eq!(after.len(), before.len() - 1);
        assert!(after.contains(&"kept:saved-playback".to_string()));
        assert_eq!(
            db.exec(QueryBuilder::select().ids("kept:saved-playback").query())?
                .ids(),
            vec![other]
        );
        Ok(())
    }
}
