// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Playlists carry a revision that every change raises, starting at 1. A playlist stored
//! before it starts there.

use agdb::{
    DbAnyTransactionMut,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let playlists = t
        .exec(
            QueryBuilder::search()
                .elements()
                .where_()
                .node()
                .and()
                .key("db_element_id")
                .value("Playlist")
                .and()
                .not()
                .keys("revision")
                .query(),
        )?
        .ids();
    if !playlists.is_empty() {
        t.exec_mut(
            QueryBuilder::insert()
                .values_uniform([("revision", 1_u64).into()])
                .ids(playlists)
                .query(),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        DbId,
        DbKeyValue,
        QueryBuilder,
    };

    use crate::{
        playlists,
        test_db::new_test_db,
    };

    fn playlist(db: &mut DbAny, values: Vec<DbKeyValue>) -> anyhow::Result<DbId> {
        let mut stored: Vec<DbKeyValue> = vec![
            ("db_element_id", "Playlist").into(),
            ("id", crate::nanoid()).into(),
            ("name", "Mix").into(),
        ];
        stored.extend(values);
        let playlist = db
            .exec_mut(QueryBuilder::insert().nodes().values([stored]).query())?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from("playlists")
                .to(playlist)
                .query(),
        )?;
        Ok(playlist)
    }

    #[test]
    fn a_playlist_without_a_revision_starts_at_the_first() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let old = playlist(&mut db, Vec::new())?;
        let described = playlist(&mut db, vec![("description", "kept").into()])?;
        let current = playlist(&mut db, vec![("revision", 7_u64).into()])?;

        db.transaction_mut(super::run)?;

        let read = |id| playlists::get_by_id(&db, id).map(|playlist| playlist.expect("playlist"));
        assert_eq!(read(old)?.revision, 1);
        let described = read(described)?;
        assert_eq!(described.revision, 1);
        assert_eq!(described.description.as_deref(), Some("kept"));
        assert_eq!(read(current)?.revision, 7);
        Ok(())
    }
}
