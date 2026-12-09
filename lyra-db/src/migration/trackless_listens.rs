// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A removed track now takes its listens with it. Before, they stayed, holding only their edge to
//! their user; every listen without an edge to a track goes.

use std::collections::HashSet;

use agdb::{
    DbAnyTransactionMut,
    DbId,
    QueryBuilder,
};

/// How many edges one read takes their ends from.
const EDGE_CHUNK: usize = 10_000;

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let listens = nodes_of_kind(t, "Listen")?;
    if listens.is_empty() {
        return Ok(());
    }
    let tracks = nodes_of_kind(t, "Track")?;
    let edges = t
        .exec(QueryBuilder::search().elements().where_().edge().query())?
        .ids();
    let mut tracked = HashSet::new();
    for chunk in edges.chunks(EDGE_CHUNK) {
        for edge in t.exec(QueryBuilder::select().ids(chunk).query())?.elements {
            if listens.contains(&edge.from) && tracks.contains(&edge.to) {
                tracked.insert(edge.from);
            }
        }
    }
    let trackless = listens.difference(&tracked).copied().collect::<Vec<_>>();
    if !trackless.is_empty() {
        t.exec_mut(QueryBuilder::remove().ids(trackless).query())?;
    }
    Ok(())
}

fn nodes_of_kind(t: &DbAnyTransactionMut<'_>, kind: &str) -> anyhow::Result<HashSet<DbId>> {
    Ok(t.exec(
        QueryBuilder::search()
            .elements()
            .where_()
            .node()
            .and()
            .key("db_element_id")
            .value(kind)
            .query(),
    )?
    .ids()
    .into_iter()
    .collect())
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        QueryBuilder,
    };

    use crate::{
        fixtures::{
            connect,
            insert_listen,
            insert_release,
            insert_track,
        },
        listens,
        test_db::{
            insert_user,
            new_test_db,
        },
    };

    fn run(db: &mut DbAny) -> anyhow::Result<()> {
        db.transaction_mut(super::run)
    }

    #[test]
    fn listens_of_removed_tracks_go_and_the_others_stay() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = insert_user(&mut db, "listener")?;
        let other_user = insert_user(&mut db, "other")?;
        let gone = insert_track(&mut db, "Gone")?;
        let kept = insert_track(&mut db, "Kept")?;
        insert_listen(&mut db, user, gone, 1_000)?;
        insert_listen(&mut db, other_user, gone, 2_000)?;
        let stays = insert_listen(&mut db, user, kept, 3_000)?;
        let other_stays = insert_listen(&mut db, other_user, kept, 4_000)?;
        // A removed track took only its edges before.
        db.exec_mut(QueryBuilder::remove().ids(gone).query())?;

        run(&mut db)?;

        assert_eq!(listens::ids_for_user(&db, user)?, vec![stays]);
        assert_eq!(listens::ids_for_user(&db, other_user)?, vec![other_stays]);
        assert_eq!(listens::track_of(&db, stays)?, kept);
        assert_eq!(
            listens::totals(&db, user)?
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            vec![kept]
        );
        Ok(())
    }

    #[test]
    fn only_an_edge_from_the_listen_to_a_track_keeps_it() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = insert_user(&mut db, "listener")?;
        let gone = insert_track(&mut db, "Gone")?;
        let kept = insert_track(&mut db, "Kept")?;
        let release = insert_release(&mut db, "Release")?;
        let to_release = insert_listen(&mut db, user, gone, 1_000)?;
        let from_track = insert_listen(&mut db, user, gone, 2_000)?;
        let stays = insert_listen(&mut db, user, kept, 3_000)?;
        db.exec_mut(QueryBuilder::remove().ids(gone).query())?;
        connect(&mut db, to_release, release)?;
        connect(&mut db, kept, from_track)?;

        run(&mut db)?;
        assert_eq!(listens::ids_for_user(&db, user)?, vec![stays]);
        run(&mut db)?;
        assert_eq!(listens::ids_for_user(&db, user)?, vec![stays]);
        Ok(())
    }

    #[test]
    fn a_database_without_listens_runs_it() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_track(&mut db, "Unplayed")?;
        run(&mut db)
    }
}
