// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A scan now stores the exact length of ADTS files, and of MPEG audio files without a usable
//! frame count in their first frame, where it stored the tag reader's estimate from their
//! bitrate. Every audio file holding a source of the `aac` or `mp3` container loses its stamp, so
//! the next sync to find it reads it again, a missing one once it is back.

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
                .where_()
                .key("container")
                .value("aac")
                .or()
                .key("container")
                .value("mp3")
                .end_where()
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

    /// A source playing `audio`, of `container` when the scan told it.
    fn source(db: &mut DbAny, audio: DbId, container: Option<&str>) {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "TrackSource").into(),
            ("id", crate::nanoid()).into(),
            ("source_kind", "embedded_tags").into(),
            ("identity", crate::nanoid()).into(),
            ("is_primary", true).into(),
        ];
        values.extend(container.map(|container| ("container", container).into()));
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
    fn every_audio_file_whose_container_counts_no_frames_is_read_again() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let adts = audio(&mut db, "/m/Album/01.aac", Vec::new());
        let mp3 = audio(&mut db, "/m/Album/02.mp3", Vec::new());
        let offline = audio(
            &mut db,
            "/m/Offline/01.mp3",
            vec![("missing_at_ms", 6_u64).into()],
        );
        let m4a = audio(&mut db, "/m/Album/03.m4a", Vec::new());
        let flac = audio(&mut db, "/m/Album/04.flac", Vec::new());
        let unknown = audio(&mut db, "/m/Album/05.mp3", Vec::new());
        source(&mut db, adts, Some("aac"));
        source(&mut db, mp3, Some("mp3"));
        source(&mut db, offline, Some("mp3"));
        source(&mut db, m4a, Some("m4a"));
        source(&mut db, flac, Some("flac"));
        source(&mut db, unknown, None);

        db.transaction_mut(super::run)?;

        assert_eq!(synced_at(&db, adts), None);
        assert_eq!(synced_at(&db, mp3), None);
        assert_eq!(synced_at(&db, offline), None);
        assert_eq!(synced_at(&db, m4a), Some(5));
        assert_eq!(synced_at(&db, flac), Some(5));
        assert_eq!(synced_at(&db, unknown), Some(5));
        Ok(())
    }
}
