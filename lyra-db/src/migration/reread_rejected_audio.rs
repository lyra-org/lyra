// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A sync that rejected an audio file stamped it synced, holding the tracks it had, so no later
//! sync read it again unless it changed. Files a sync now reads differently, such as one whose
//! folder names its album, would stay out: every audio file holding its tracks, and every present
//! one without a track source, loses its stamp, so the next sync to find it reads it. A missing
//! file without a source keeps its stamp, which tells the folder covers it holds nothing.

use agdb::{
    DbAnyTransactionMut,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let audio = t
        .exec(
            QueryBuilder::select()
                .values(["rejected_at_ms", "missing_at_ms"])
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
    let mut unstamped = Vec::new();
    for entry in audio {
        let has = |key: &str| {
            entry
                .values
                .iter()
                .any(|kv| kv.key.string().is_ok_and(|stored| stored == key))
        };
        if has("rejected_at_ms") {
            unstamped.push(entry.id);
            continue;
        }
        if has("missing_at_ms") {
            continue;
        }
        let entry = entry.id;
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
        if sources.is_empty() {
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
    fn held_and_present_sourceless_audio_is_read_again() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let synced = || ("synced_at_ms", 5_u64).into();
        let audio = || ("file_kind", "audio").into();
        let rejected = seed(&mut db, "/m/Covers/01.flac", vec![audio(), synced()])?;
        let ingested = seed(&mut db, "/m/Album/01.flac", vec![audio(), synced()])?;
        let held = seed(
            &mut db,
            "/m/Mixed/01.flac",
            vec![audio(), synced(), ("rejected_at_ms", 6_u64).into()],
        )?;
        let held_missing = seed(
            &mut db,
            "/m/Offline/01.flac",
            vec![
                audio(),
                synced(),
                ("rejected_at_ms", 6_u64).into(),
                ("missing_at_ms", 7_u64).into(),
            ],
        )?;
        let missing = seed(
            &mut db,
            "/m/Gone/01.flac",
            vec![audio(), synced(), ("missing_at_ms", 6_u64).into()],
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
                .to([ingested, held, held_missing])
                .query(),
        )?;

        db.transaction_mut(super::run)?;

        let synced_at = |entry| -> anyhow::Result<Option<u64>> {
            Ok(get_by_id(&db, entry)?.expect("entry").synced_at_ms)
        };
        assert_eq!(synced_at(rejected)?, None);
        assert_eq!(synced_at(held)?, None);
        assert!(
            get_by_id(&db, held)?
                .expect("entry")
                .rejected_at_ms
                .is_some()
        );
        assert_eq!(synced_at(held_missing)?, None);
        assert_eq!(synced_at(ingested)?, Some(5));
        assert_eq!(synced_at(missing)?, Some(5));
        assert_eq!(synced_at(sheet)?, Some(5));
        Ok(())
    }
}
