// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A scan now reads Ogg FLAC, which it took for AAC in ADTS or for MPEG audio, reading none of its
//! tags. Every `.ogg` audio file a sync stamped that holds no source, or one in an AAC or MP3
//! container, loses its stamp, so the next sync to find it reads it again.

use std::path::Path;

use agdb::{
    DbAnyTransactionMut,
    DbId,
    DbValue,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let files = t
        .exec(
            QueryBuilder::select()
                .values(["full_path"])
                .search()
                .elements()
                .where_()
                .node()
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
        .elements;
    let mut unstamped: Vec<DbId> = Vec::new();
    for file in files {
        let ogg = file.values.iter().any(|kv| {
            kv.key == DbValue::from("full_path")
                && kv.value.string().is_ok_and(|path| {
                    Path::new(path)
                        .extension()
                        .is_some_and(|extension| extension.eq_ignore_ascii_case("ogg"))
                })
        });
        if !ogg {
            continue;
        }
        let sources = t
            .exec(
                QueryBuilder::select()
                    .values(["container"])
                    .search()
                    .to(file.id)
                    .where_()
                    .neighbor()
                    .and()
                    .key("db_element_id")
                    .value("TrackSource")
                    .query(),
            )?
            .elements;
        let misread = sources.is_empty()
            || sources.iter().any(|source| {
                source.values.iter().any(|kv| {
                    kv.key == DbValue::from("container")
                        && kv
                            .value
                            .string()
                            .is_ok_and(|container| container == "aac" || container == "mp3")
                })
            });
        if misread {
            unstamped.push(file.id);
        }
    }
    if !unstamped.is_empty() {
        t.exec_mut(
            QueryBuilder::remove()
                .values(["synced_at_ms"])
                .ids(unstamped)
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

    /// An audio file a sync stamped.
    fn audio(db: &mut DbAny, path: &str) -> DbId {
        insert(
            db,
            vec![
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
            ],
        )
    }

    /// A source playing `audio`, in `container` and of `codec`.
    fn source(db: &mut DbAny, audio: DbId, container: &str, codec: &str) {
        let source = insert(
            db,
            vec![
                ("db_element_id", "TrackSource").into(),
                ("id", crate::nanoid()).into(),
                ("source_kind", "embedded_tags").into(),
                ("identity", crate::nanoid()).into(),
                ("is_primary", true).into(),
                ("container", container).into(),
                ("codec", codec).into(),
            ],
        );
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
    fn every_ogg_file_read_as_aac_or_mpeg_audio_or_as_nothing_is_read_again() -> anyhow::Result<()>
    {
        let mut db = new_test_db()?;
        let adts = audio(&mut db, "/m/Album/01.ogg");
        let mpeg = audio(&mut db, "/m/Album/02.OGG");
        let skipped = audio(&mut db, "/m/Album/03.ogg");
        let vorbis = audio(&mut db, "/m/Album/04.ogg");
        let aac = audio(&mut db, "/m/Album/05.aac");
        let unsourced_mp3 = audio(&mut db, "/m/Album/06.mp3");
        source(&mut db, adts, "aac", "aac");
        source(&mut db, mpeg, "mp3", "mp2");
        source(&mut db, vorbis, "ogg", "vorbis");
        source(&mut db, aac, "aac", "aac");

        db.transaction_mut(super::run)?;

        assert_eq!(synced_at(&db, adts), None);
        assert_eq!(synced_at(&db, mpeg), None);
        assert_eq!(synced_at(&db, skipped), None);
        assert_eq!(synced_at(&db, vorbis), Some(5));
        assert_eq!(synced_at(&db, aac), Some(5));
        assert_eq!(synced_at(&db, unsourced_mp3), Some(5));
        Ok(())
    }
}
