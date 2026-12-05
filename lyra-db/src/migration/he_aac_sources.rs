// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A scan now stores HE-AAC as its own codec where it stored AAC, with the rate and channels it
//! decodes to, and AAC whose channels a program config element gives with those its decoder
//! finds. Every audio file holding an AAC source loses its stamp, so the next sync to find it
//! reads it again, a missing one once it is back.

use std::collections::BTreeSet;

use agdb::{
    DbAnyTransactionMut,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let sources = t
        .exec(
            QueryBuilder::search()
                .elements()
                .where_()
                .node()
                .and()
                .key("db_element_id")
                .value("TrackSource")
                .and()
                .key("codec")
                .value("aac")
                .query(),
        )?
        .ids();
    let mut unstamped = BTreeSet::new();
    for source in sources {
        unstamped.extend(
            t.exec(
                QueryBuilder::search()
                    .from(source)
                    .where_()
                    .neighbor()
                    .and()
                    .key("db_element_id")
                    .value("Entry")
                    .and()
                    .key("kind")
                    .value("file")
                    .and()
                    .key("file_kind")
                    .value("audio")
                    .and()
                    .keys("synced_at_ms")
                    .query(),
            )?
            .ids(),
        );
    }
    if !unstamped.is_empty() {
        t.exec_mut(
            QueryBuilder::remove()
                .values(["synced_at_ms"])
                .ids(unstamped.into_iter().collect::<Vec<_>>())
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
        entries,
        test_db::new_test_db,
    };

    fn insert(db: &mut DbAny, values: Vec<DbKeyValue>) -> DbId {
        db.exec_mut(QueryBuilder::insert().nodes().values([values]).query())
            .expect("insert node")
            .ids()[0]
    }

    /// An audio file a sync stamped, with `extra` values.
    fn audio(db: &mut DbAny, path: &str, extra: Vec<DbKeyValue>) -> DbId {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "Entry").into(),
            ("id", crate::nanoid()).into(),
            ("full_path", path).into(),
            ("kind", "file").into(),
            ("file_kind", "audio").into(),
            ("name", path).into(),
            ("size", 1_u64).into(),
            ("file_modified_at_ms", 1_u64).into(),
            ("file_created_at_ms", 1_u64).into(),
            ("synced_at_ms", 5_u64).into(),
        ];
        values.extend(extra);
        insert(db, values)
    }

    /// A source playing `audio`, of `codec` when the scan told it.
    fn source(db: &mut DbAny, audio: DbId, codec: Option<&str>) {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "TrackSource").into(),
            ("id", crate::nanoid()).into(),
            ("source_kind", "embedded_tags").into(),
            ("identity", crate::nanoid()).into(),
            ("is_primary", true).into(),
        ];
        values.extend(codec.map(|codec| ("codec", codec).into()));
        let source = insert(db, values);
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(source)
                .to(audio)
                .query(),
        )
        .expect("insert edge");
    }

    fn synced_at(db: &DbAny, entry: DbId) -> Option<u64> {
        entries::get_by_id(db, entry)
            .expect("read entry")
            .expect("entry")
            .synced_at_ms
    }

    #[test]
    fn every_audio_file_holding_an_aac_source_is_read_again() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let m4a = audio(&mut db, "/m/Album/01.m4a", Vec::new());
        let adts = audio(&mut db, "/m/Album/02.aac", Vec::new());
        let offline = audio(
            &mut db,
            "/m/Offline/01.m4a",
            vec![("missing_at_ms", 6_u64).into()],
        );
        let alac = audio(&mut db, "/m/Album/03.m4a", Vec::new());
        let flac = audio(&mut db, "/m/Album/04.flac", Vec::new());
        let unknown = audio(&mut db, "/m/Album/05.m4a", Vec::new());
        for file in [m4a, adts, offline] {
            source(&mut db, file, Some("aac"));
        }
        source(&mut db, alac, Some("alac"));
        source(&mut db, flac, Some("flac"));
        source(&mut db, unknown, None);

        db.transaction_mut(super::run)?;

        assert_eq!(synced_at(&db, m4a), None);
        assert_eq!(synced_at(&db, adts), None);
        assert_eq!(synced_at(&db, offline), None);
        assert_eq!(synced_at(&db, alac), Some(5));
        assert_eq!(synced_at(&db, flac), Some(5));
        assert_eq!(synced_at(&db, unknown), Some(5));
        Ok(())
    }
}
