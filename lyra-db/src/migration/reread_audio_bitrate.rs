// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A sync stores a source's bitrate as its audio stream's, leaving out tags and artwork, only when
//! it reads the file, and no later sync reads a stamped file again unless it changed, so sources
//! read before would keep the whole file's rate. Every audio file holding a track source loses its
//! stamp, so the next sync to find it reads it, a missing one once it is back.

use agdb::{
    DbAnyTransactionMut,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let audio = t
        .exec(
            QueryBuilder::search()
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
        .ids();
    let mut unstamped = Vec::new();
    for entry in audio {
        let sources = t
            .exec(
                QueryBuilder::search()
                    .to(entry)
                    .where_()
                    .neighbor()
                    .and()
                    .key("db_element_id")
                    .value("TrackSource")
                    .query(),
            )?
            .ids();
        if !sources.is_empty() {
            unstamped.push(entry);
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
        entries::get_by_id,
        test_db::new_test_db,
    };

    fn seed(db: &mut DbAny, path: &str, extra: Vec<DbKeyValue>) -> anyhow::Result<DbId> {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "Entry").into(),
            ("id", path).into(),
            ("full_path", path).into(),
            ("kind", "file").into(),
            ("name", path).into(),
            ("size", 1_u64).into(),
            ("file_modified_at_ms", 1_u64).into(),
            ("file_created_at_ms", 1_u64).into(),
        ];
        values.extend(extra);
        Ok(db
            .exec_mut(QueryBuilder::insert().nodes().values([values]).query())?
            .ids()[0])
    }

    #[test]
    fn every_audio_file_holding_a_source_is_read_again() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let synced = || ("synced_at_ms", 5_u64).into();
        let audio = || ("file_kind", "audio").into();
        let missing_at = || ("missing_at_ms", 6_u64).into();
        let ingested = seed(&mut db, "/m/Album/01.flac", vec![audio(), synced()])?;
        let sourceless = seed(&mut db, "/m/Covers/01.flac", vec![audio(), synced()])?;
        let held = seed(
            &mut db,
            "/m/Mixed/01.flac",
            vec![audio(), synced(), ("rejected_at_ms", 6_u64).into()],
        )?;
        let offline = seed(
            &mut db,
            "/m/Offline/01.flac",
            vec![audio(), synced(), missing_at()],
        )?;
        let gone = seed(
            &mut db,
            "/m/Gone/01.flac",
            vec![audio(), synced(), missing_at()],
        )?;
        let sheet = seed(
            &mut db,
            "/m/Live/live.cue",
            vec![("file_kind", "cue").into(), synced()],
        )?;
        let source = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[("db_element_id", "TrackSource").into()]])
                    .query(),
            )?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from([source, source, source])
                .to([ingested, held, offline])
                .query(),
        )?;

        db.transaction_mut(super::run)?;

        let synced_at = |entry| -> anyhow::Result<Option<u64>> {
            Ok(get_by_id(&db, entry)?.expect("entry").synced_at_ms)
        };
        assert_eq!(synced_at(ingested)?, None);
        assert_eq!(synced_at(held)?, None);
        assert!(
            get_by_id(&db, held)?
                .expect("entry")
                .rejected_at_ms
                .is_some()
        );
        assert_eq!(synced_at(offline)?, None);
        assert_eq!(synced_at(sourceless)?, Some(5));
        assert_eq!(synced_at(gone)?, Some(5));
        assert_eq!(synced_at(sheet)?, Some(5));
        Ok(())
    }
}
