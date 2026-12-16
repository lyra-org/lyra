// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A user's favorites, ratings and bookmarks are edges from a `Favorites`, `Ratings` and
//! `Bookmarks` node of theirs. Before, they left the user itself, so every read of the user's own
//! edges went through them. The edges from a user to their display cover profiles go, as a profile
//! is found by its identity.

use std::collections::HashSet;

use agdb::{
    CountComparison,
    DbAnyTransactionMut,
    DbElement,
    DbId,
    QueryBuilder,
};

/// The node type of each kind of entry, and the key only its edges hold.
const KINDS: [(&str, &str); 3] = [
    ("Favorites", "favorite_kind"),
    ("Ratings", "rating_value"),
    ("Bookmarks", "bookmark_position_ms"),
];

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    for user in neighbors(t, "users", "User")? {
        let profiles = neighbors(t, user, "DisplayCoverProfile")?
            .into_iter()
            .collect::<HashSet<_>>();
        let mut entries = KINDS.map(|_| Vec::new());
        let mut removed = Vec::new();
        for edge in edges_from(t, user)? {
            if let Some(kind) = KINDS.iter().position(|(_, key)| has_key(&edge, key)) {
                removed.push(edge.id);
                entries[kind].push(edge);
            } else if profiles.contains(&edge.to) {
                removed.push(edge.id);
            }
        }
        if !removed.is_empty() {
            t.exec_mut(QueryBuilder::remove().ids(removed).query())?;
        }
        for ((node_kind, _), edges) in KINDS.into_iter().zip(entries) {
            if !edges.is_empty() {
                insert_entries(t, user, node_kind, edges)?;
            }
        }
    }
    Ok(())
}

/// Inserts `edges`, listed newest first, from a new node of the user's, so that it lists them in
/// the same order.
fn insert_entries(
    t: &mut DbAnyTransactionMut<'_>,
    user: DbId,
    node_kind: &str,
    edges: Vec<DbElement>,
) -> anyhow::Result<()> {
    let node = t
        .exec_mut(
            QueryBuilder::insert()
                .nodes()
                .values([[("db_element_id", node_kind).into()]])
                .query(),
        )?
        .ids()[0];
    t.exec_mut(QueryBuilder::insert().edges().from(user).to(node).query())?;
    let (targets, values): (Vec<_>, Vec<_>) = edges
        .into_iter()
        .rev()
        .map(|edge| (edge.to, edge.values))
        .unzip();
    t.exec_mut(
        QueryBuilder::insert()
            .edges()
            .from(vec![node; targets.len()])
            .to(targets)
            .values(values)
            .query(),
    )?;
    Ok(())
}

fn neighbors(
    t: &DbAnyTransactionMut<'_>,
    from: impl Into<agdb::QueryId>,
    kind: &str,
) -> anyhow::Result<Vec<DbId>> {
    Ok(t.exec(
        QueryBuilder::search()
            .from(from)
            .where_()
            .neighbor()
            .and()
            .key("db_element_id")
            .value(kind)
            .query(),
    )?
    .ids())
}

fn edges_from(t: &DbAnyTransactionMut<'_>, from: DbId) -> anyhow::Result<Vec<DbElement>> {
    Ok(t.exec(
        QueryBuilder::select()
            .search()
            .from(from)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .query(),
    )?
    .elements)
}

fn has_key(edge: &DbElement, key: &str) -> bool {
    edge.values
        .iter()
        .any(|kv| kv.key.string().is_ok_and(|stored| stored == key))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use agdb::{
        DbAny,
        DbElement,
        DbId,
        DbKeyValue,
        QueryBuilder,
    };

    use crate::{
        bookmarks::{
            self,
            Bookmark,
        },
        covers::display::{
            DisplayCoverScope,
            DisplayCoverTargetKind,
            get_profile,
        },
        favorites::{
            self,
            FavoriteKind,
        },
        fixtures::{
            connect,
            insert_artist,
            insert_listen,
            insert_release,
            insert_track,
        },
        graph::{
            edge_exists,
            neighbor_ids,
            select_edges_from,
        },
        libraries,
        listens,
        ratings,
        roles,
        test_db::{
            insert_library,
            insert_user,
            new_test_db,
        },
    };

    fn run(db: &mut DbAny) -> anyhow::Result<()> {
        db.transaction_mut(super::run)
    }

    /// An edge of the shape before the step, from the user itself.
    fn edge(
        db: &mut DbAny,
        user: DbId,
        target: DbId,
        values: Vec<DbKeyValue>,
    ) -> anyhow::Result<DbId> {
        Ok(db
            .exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(user)
                    .to(target)
                    .values([values])
                    .query(),
            )?
            .ids()[0])
    }

    fn favorite(kind: &str, first: i64, last: i64) -> Vec<DbKeyValue> {
        vec![
            ("favorite_kind", kind).into(),
            ("first_favorited_at_ms", first).into(),
            ("last_refreshed_at_ms", last).into(),
        ]
    }

    fn rating(value: u64, created: i64, updated: i64) -> Vec<DbKeyValue> {
        vec![
            ("rating_value", value).into(),
            ("rating_created_at_ms", created).into(),
            ("rating_updated_at_ms", updated).into(),
        ]
    }

    fn bookmark(position: u64, comment: Option<&str>, at: i64) -> Vec<DbKeyValue> {
        let mut values = vec![
            ("bookmark_position_ms", position).into(),
            ("bookmark_created_at_ms", at).into(),
            ("bookmark_updated_at_ms", at).into(),
        ];
        values.extend(comment.map(|comment| ("bookmark_comment", comment).into()));
        values
    }

    fn contents(edges: Vec<DbElement>) -> Vec<(DbId, Vec<DbKeyValue>)> {
        edges
            .into_iter()
            .map(|edge| (edge.to, edge.values))
            .collect()
    }

    #[test]
    fn entries_keep_their_order_and_values() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = insert_user(&mut db, "alice")?;
        let tracks = (0..120)
            .map(|at| insert_track(&mut db, &format!("Track {at}")))
            .collect::<anyhow::Result<Vec<_>>>()?;
        // Edges taken out from between the others leave their ids to be used again out of order.
        let mut gone = Vec::new();
        for (at, &track) in tracks.iter().enumerate() {
            let time = at as i64;
            let kept = [
                favorite("track", time, time + 1),
                rating(at as u64 % 5 + 1, time, time + 2),
                bookmark(at as u64, (at % 2 == 0).then_some("here"), time),
            ];
            for values in kept {
                gone.push(edge(&mut db, user, track, Vec::new())?);
                edge(&mut db, user, track, values)?;
            }
        }
        gone.sort_by_key(|id| id.0 % 7);
        db.exec_mut(QueryBuilder::remove().ids(gone).query())?;
        for &track in tracks.iter().rev().step_by(3) {
            edge(&mut db, user, track, favorite("release", 1, 1))?;
        }
        let before = contents(select_edges_from(&db, user)?);

        run(&mut db)?;

        for (kind, key) in super::KINDS {
            let nodes = neighbor_ids(&db, user, kind)?;
            assert_eq!(nodes.len(), 1, "{kind}");
            let expected = before
                .iter()
                .filter(|(_, values)| values.iter().any(|kv| kv.key == key.into()))
                .cloned()
                .collect::<Vec<_>>();
            assert_eq!(
                contents(select_edges_from(&db, nodes[0])?),
                expected,
                "{kind}"
            );
        }
        assert_eq!(
            favorites::list_ids(&db, user, FavoriteKind::Track)?,
            tracks.iter().rev().copied().collect::<Vec<_>>(),
            "newest first"
        );
        assert_eq!(select_edges_from(&db, user)?.len(), 3);
        Ok(())
    }

    #[test]
    fn users_sharing_targets_keep_their_own_entries() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let alice = insert_user(&mut db, "alice")?;
        let bob = insert_user(&mut db, "bob")?;
        let silent = insert_user(&mut db, "silent")?;
        let track = insert_track(&mut db, "Track")?;
        let artist = insert_artist(&mut db, "Artist")?;
        edge(&mut db, alice, track, favorite("track", 10, 20))?;
        edge(&mut db, bob, track, favorite("track", 30, 40))?;
        edge(&mut db, alice, track, rating(4, 11, 21))?;
        edge(&mut db, bob, track, rating(2, 31, 41))?;
        edge(&mut db, alice, artist, rating(5, 12, 22))?;
        edge(&mut db, alice, track, bookmark(7_000, Some("the solo"), 13))?;
        edge(&mut db, bob, artist, favorite("artist", 50, 60))?;

        run(&mut db)?;

        assert_eq!(
            favorites::first_favorited_at(&db, alice, FavoriteKind::Track)?,
            HashMap::from([(track, 10)])
        );
        let favorite = &favorites::for_targets(&db, bob, &[track])?[&track];
        assert_eq!(
            (
                favorite.first_favorited_at_ms,
                favorite.last_refreshed_at_ms
            ),
            (30, 40)
        );
        assert_eq!(
            favorites::list_ids(&db, bob, FavoriteKind::Artist)?,
            vec![artist]
        );
        assert!(!favorites::has(&db, alice, artist)?);
        let rating = |user, target| -> anyhow::Result<Option<(u8, i64)>> {
            Ok(ratings::get(&db, user, target)?
                .map(|rating| (rating.value.get(), rating.updated_at_ms)))
        };
        assert_eq!(rating(alice, track)?, Some((4, 21)));
        assert_eq!(rating(alice, artist)?, Some((5, 22)));
        assert_eq!(rating(bob, track)?, Some((2, 41)));
        assert_eq!(rating(bob, artist)?, None);
        assert_eq!(
            ratings::averages_for_targets(&db, &[track])?,
            HashMap::from([(track, 3.0)])
        );
        assert_eq!(
            bookmarks::get(&db, alice, track)?,
            Some(Bookmark {
                position_ms: 7_000,
                comment: Some("the solo".to_string()),
                created_at_ms: 13,
                updated_at_ms: 13,
            })
        );
        assert!(
            neighbor_ids(&db, bob, "Bookmarks")?.is_empty(),
            "bob has no bookmarks"
        );
        assert!(select_edges_from(&db, silent)?.is_empty());
        Ok(())
    }

    #[test]
    fn the_users_other_edges_stay() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = insert_user(&mut db, "alice")?;
        let library = insert_library(&mut db, "Music", "/tmp/lyra-user-entry-nodes")?;
        let track = insert_track(&mut db, "Track")?;
        let role = roles::create(
            &mut db,
            &roles::Role {
                db_id: None,
                id: crate::nanoid(),
                name: "listener".to_string(),
                permissions: Vec::new(),
            },
        )?;
        roles::assign_role_to_user(&mut db, user, role)?;
        libraries::grant_access(&mut db, user, library, libraries::AccessKind::ReadWrite)?;
        crate::lyrics::upsert_personal(
            &mut db,
            track,
            crate::lyrics::LyricsInput {
                language: "eng".to_string(),
                plain_text: "hello".to_string(),
                lines: Vec::new(),
                last_checked_at_ms: 1,
            },
            user,
            None,
        )?;
        insert_listen(&mut db, user, track, 1_000)?;
        edge(&mut db, user, track, Vec::new())?;
        edge(&mut db, user, track, vec![("unknown", 1_u64).into()])?;
        let before = select_edges_from(&db, user)?;
        assert_eq!(before.len(), 6);
        edge(&mut db, user, track, favorite("track", 1, 1))?;

        run(&mut db)?;

        let favorites_node = neighbor_ids(&db, user, "Favorites")?;
        let mut after = select_edges_from(&db, user)?;
        after.retain(|edge| !favorites_node.contains(&edge.to));
        assert_eq!(after, before);
        assert_eq!(
            roles::get_role_for_user(&db, user)?.map(|role| role.name),
            Some("listener".to_string())
        );
        assert_eq!(libraries::accessible_library_ids(&db, user)?.len(), 1);
        assert!(crate::lyrics::find_personal(&db, track, user)?.is_some());
        assert_eq!(
            listens::total(&db, user, track)?.map(|total| total.count),
            Some(1)
        );
        Ok(())
    }

    #[test]
    fn display_cover_profiles_stay_without_their_users_edge() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = insert_user(&mut db, "alice")?;
        let track = insert_track(&mut db, "Track")?;
        let release = insert_release(&mut db, "Release")?;
        crate::fixtures::link_track(&mut db, release, track)?;
        let genre = crate::genres::resolve_by_name(&mut db, "Rock")?;
        crate::genres::link_to_release(&mut db, genre, release)?;
        insert_listen(&mut db, user, track, 1_000)?;
        let user_id = crate::users::get_by_id(&db, user)?.expect("user").id;
        let genre_id = crate::genres::get_by_id(&db, genre)?.expect("genre").id;
        let profile = |db: &DbAny| {
            get_profile(
                db,
                DisplayCoverScope::User,
                DisplayCoverTargetKind::Genre,
                Some(&user_id),
                &genre_id,
            )
        };
        let (profile_db_id, _) = profile(&db)?.expect("user profile");
        let before = select_edges_from(&db, user)?;
        connect(&mut db, user, profile_db_id)?;

        run(&mut db)?;

        assert_eq!(select_edges_from(&db, user)?, before);
        let (kept, stored) = profile(&db)?.expect("user profile");
        assert_eq!(kept, profile_db_id);
        assert_eq!(stored.user_total_listens, 1);
        assert!(edge_exists(&db, genre, profile_db_id)?);
        Ok(())
    }
}
