// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A user's playbacks, playlists, tags, API keys and plugin settings are edges from a node of theirs
//! for each. Before, each had an edge to the user itself, so finding them went through every listen
//! of the user, which reach the user the same way.

use std::collections::HashSet;

use agdb::{
    CountComparison,
    DbAnyTransactionMut,
    DbId,
    QueryBuilder,
};

/// The node type of each kind of element, and the element's own.
const KINDS: [(&str, &str); 5] = [
    ("Playbacks", "Playback"),
    ("Playlists", "Playlist"),
    ("Tags", "Tag"),
    ("ApiKeys", "ApiKey"),
    ("UserPlugins", "UserPluginSettings"),
];

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let users = t
        .exec(
            QueryBuilder::search()
                .from("users")
                .where_()
                .neighbor()
                .query(),
        )?
        .ids();
    for user in users {
        for (node_kind, kind) in KINDS {
            move_to_node(t, user, node_kind, kind)?;
        }
    }
    Ok(())
}

fn move_to_node(
    t: &mut DbAnyTransactionMut<'_>,
    user: DbId,
    node_kind: &str,
    kind: &str,
) -> anyhow::Result<()> {
    let mut owned = t
        .exec(
            QueryBuilder::search()
                .to(user)
                .where_()
                .neighbor()
                .and()
                .key("db_element_id")
                .value(kind)
                .query(),
        )?
        .ids();
    if owned.is_empty() {
        return Ok(());
    }
    let nodes = owned.iter().copied().collect::<HashSet<_>>();
    let removed = t
        .exec(
            QueryBuilder::select()
                .search()
                .to(user)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .query(),
        )?
        .elements
        .into_iter()
        .filter(|edge| nodes.contains(&edge.from))
        .map(|edge| edge.id)
        .collect::<Vec<_>>();
    t.exec_mut(QueryBuilder::remove().ids(removed).query())?;
    let node = t
        .exec_mut(
            QueryBuilder::insert()
                .nodes()
                .values([[("db_element_id", node_kind).into()]])
                .query(),
        )?
        .ids()[0];
    t.exec_mut(QueryBuilder::insert().edges().from(user).to(node).query())?;
    // Read newest first; a node lists the edge inserted last first.
    owned.reverse();
    t.exec_mut(QueryBuilder::insert().edges().from(node).to(owned).query())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        DbId,
        QueryBuilder,
    };

    use crate::{
        api_keys,
        fixtures::{
            insert_listen,
            insert_track,
            test_user,
        },
        graph::{
            neighbor_ids,
            select_edges_from,
            user_node,
        },
        playbacks,
        settings::plugins,
        tags,
        test_db::new_test_db,
    };

    fn run(db: &mut DbAny) -> anyhow::Result<()> {
        db.transaction_mut(super::run)
    }

    /// A playback of the shape before the step.
    fn playback(db: &mut DbAny, owner: Option<DbId>, id: &str) -> anyhow::Result<DbId> {
        let playback = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[
                        ("db_element_id", "Playback").into(),
                        ("id", id).into(),
                        ("queue_revision", 1_u64).into(),
                        ("queue_track_ids", vec!["track".to_string()]).into(),
                        ("queue_current_index", 0_u64).into(),
                        ("queue_repeat_mode", "none").into(),
                        ("created_at_ms", 1_u64).into(),
                        ("updated_at_ms", 1_u64).into(),
                    ]])
                    .query(),
            )?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from("playbacks")
                .to(playback)
                .query(),
        )?;
        if let Some(owner) = owner {
            db.exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(playback)
                    .to(owner)
                    .values_uniform([("owner", 1_u64).into()])
                    .query(),
            )?;
        }
        Ok(playback)
    }

    /// A tag of the shape before the step.
    fn tag(db: &mut DbAny, owner: DbId, target: DbId, name: &str) -> anyhow::Result<DbId> {
        let tag = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[
                        ("db_element_id", "Tag").into(),
                        ("id", name).into(),
                        ("tag", name).into(),
                        ("color", "blue").into(),
                        ("created_at_ms", 1_i64).into(),
                    ]])
                    .query(),
            )?
            .ids()[0];
        for (to, key) in [(owner, "tag_owner"), (target, "tag_edge")] {
            db.exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(tag)
                    .to(to)
                    .values_uniform([(key, 1_i64).into()])
                    .query(),
            )?;
        }
        Ok(tag)
    }

    fn listed(db: &DbAny, user: DbId) -> anyhow::Result<Vec<DbId>> {
        Ok(playbacks::list_projections_for_user(db, user)?
            .into_iter()
            .map(|playback| playback.db_id)
            .collect())
    }

    #[test]
    fn playbacks_move_to_their_owners_node_in_order() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let alice = crate::users::create(&mut db, &test_user("alice")?)?;
        let bob = crate::users::create(&mut db, &test_user("bob")?)?;
        let idle = crate::users::create(&mut db, &test_user("idle")?)?;
        let track = insert_track(&mut db, "Track")?;
        let first = playback(&mut db, Some(alice), "first")?;
        insert_listen(&mut db, alice, track, 1_000)?;
        let bobs = playback(&mut db, Some(bob), "bobs")?;
        let ownerless = playback(&mut db, None, "ownerless")?;
        let second = playback(&mut db, Some(alice), "second")?;

        run(&mut db)?;

        assert_eq!(listed(&db, alice)?, [second, first], "newest first");
        assert_eq!(listed(&db, bob)?, [bobs]);
        assert!(neighbor_ids(&db, idle, "Playbacks")?.is_empty());
        for (playback, owner) in [
            (first, Some(alice)),
            (second, Some(alice)),
            (bobs, Some(bob)),
            (ownerless, None),
        ] {
            assert_eq!(playbacks::get_owner_id(&db, playback)?, owner);
            assert!(select_edges_from(&db, playback)?.is_empty());
        }
        assert_eq!(
            crate::listens::total(&db, alice, track)?.map(|total| total.count),
            Some(1)
        );
        Ok(())
    }

    #[test]
    fn tags_move_to_their_owners_node() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let alice = crate::users::create(&mut db, &test_user("alice")?)?;
        let bob = crate::users::create(&mut db, &test_user("bob")?)?;
        let track = insert_track(&mut db, "Track")?;
        let first = tag(&mut db, alice, track, "first")?;
        let bobs = tag(&mut db, bob, track, "bobs")?;
        let second = tag(&mut db, alice, track, "second")?;

        run(&mut db)?;

        assert_eq!(tags::owner_tag_ids(&db, alice)?, [second, first]);
        assert_eq!(tags::owner_tag_ids(&db, bob)?, [bobs]);
        for (tag, owner) in [(first, alice), (second, alice), (bobs, bob)] {
            assert_eq!(tags::get_owner(&db, tag)?, Some(owner));
            assert_eq!(tags::get_targets(&db, tag)?, [track]);
            assert_eq!(select_edges_from(&db, tag)?.len(), 1);
        }
        Ok(())
    }

    /// Puts what hangs from the user's node back on edges to the user, the shape before the step.
    fn to_old_shape(db: &mut DbAny, user: DbId, node_kind: &str) -> anyhow::Result<()> {
        let node = user_node(db, user, node_kind)?.expect("the user's node");
        let mut owned = select_edges_from(db, node)?
            .into_iter()
            .map(|edge| edge.to)
            .collect::<Vec<_>>();
        owned.reverse();
        db.exec_mut(QueryBuilder::remove().ids(node).query())?;
        db.exec_mut(QueryBuilder::insert().edges().from(owned).to(user).query())?;
        Ok(())
    }

    #[test]
    fn playlists_api_keys_and_plugin_settings_move_to_their_owners_nodes() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let alice = crate::users::create(&mut db, &test_user("alice")?)?;
        let bob = crate::users::create(&mut db, &test_user("bob")?)?;
        let mut playlist = |owner: DbId, name: &str| {
            crate::playlists::create(
                &mut db,
                &crate::Playlist {
                    db_id: None,
                    id: name.to_string(),
                    name: name.to_string(),
                    description: None,
                    is_public: Some(false),
                    created_at_ms: None,
                    updated_at_ms: None,
                    revision: 1,
                    created_request_id: None,
                },
                owner,
                &[],
            )
        };
        let first = playlist(alice, "first")?;
        let bobs = playlist(bob, "bobs")?;
        let second = playlist(alice, "second")?;
        let key = api_keys::create(&mut db, alice, "laptop", "hash", 1)?;
        let set = plugins::get_or_create_user(&mut db, alice, "plugin")?;
        for (user, node_kind) in [
            (alice, "Playlists"),
            (bob, "Playlists"),
            (alice, "ApiKeys"),
            (alice, "UserPlugins"),
        ] {
            to_old_shape(&mut db, user, node_kind)?;
        }
        assert!(crate::playlists::owned_ids(&db, alice)?.is_empty());

        run(&mut db)?;

        assert_eq!(crate::playlists::owned_ids(&db, alice)?, [second, first]);
        assert_eq!(crate::playlists::owned_ids(&db, bob)?, [bobs]);
        assert_eq!(crate::playlists::get_owner(&db, bobs)?, Some(bob));
        assert_eq!(api_keys::count_for_user(&db, alice)?, 1);
        assert_eq!(api_keys::get_owner_id(&db, key)?, Some(alice));
        assert_eq!(
            plugins::find_user(&db, alice, "plugin")?.map(|found| found.id),
            Some(set.id)
        );
        assert!(plugins::find_user(&db, bob, "plugin")?.is_none());
        for moved in [first, second, bobs, key] {
            assert!(select_edges_from(&db, moved)?.is_empty());
        }
        Ok(())
    }

    #[test]
    fn a_user_owning_nothing_stays_as_it_is() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = crate::users::create(&mut db, &test_user("alice")?)?;

        run(&mut db)?;

        assert!(select_edges_from(&db, user)?.is_empty());
        Ok(())
    }
}
