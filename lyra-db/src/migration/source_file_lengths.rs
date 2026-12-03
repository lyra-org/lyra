// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A delivery times a track source without an end by the length of its file, which sources now
//! store, where it took the length of the source's track. So that it times them as before until a
//! sync reads the files, such a source takes its file's length to be where its track ends: its
//! start plus its track's length. Every audio file holding a source loses its stamp, so the next
//! sync to find it reads the file's true length, a missing one once it is back.

use std::collections::BTreeSet;

use agdb::{
    DbAnyTransactionMut,
    DbElement,
    DbKeyValue,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let sources = t
        .exec(
            QueryBuilder::select()
                .values(["start_ms", "end_ms", "file_duration_ms"])
                .search()
                .elements()
                .where_()
                .node()
                .and()
                .key("db_element_id")
                .value("TrackSource")
                .query(),
        )?
        .elements;
    seed_lengths(t, &sources)?;
    unstamp_audio(t, &sources)
}

/// Gives each source without an end the length its tracks agree on, from its start.
fn seed_lengths(t: &mut DbAnyTransactionMut<'_>, sources: &[DbElement]) -> anyhow::Result<()> {
    let mut ids = Vec::new();
    let mut lengths: Vec<Vec<DbKeyValue>> = Vec::new();
    for source in sources {
        if has(source, "end_ms") || has(source, "file_duration_ms") {
            continue;
        }
        let tracks = t.exec(
            QueryBuilder::select()
                .values(["duration_ms"])
                .search()
                .to(source.id)
                .where_()
                .neighbor()
                .and()
                .key("db_element_id")
                .value("Track")
                .query(),
        )?;
        let mut durations = tracks
            .elements
            .iter()
            .filter_map(|track| value(track, "duration_ms"))
            .filter(|&ms| ms > 0);
        let Some(duration_ms) = durations.next() else {
            continue;
        };
        if durations.any(|other| other != duration_ms) {
            continue;
        }
        let start_ms = value(source, "start_ms").unwrap_or(0);
        ids.push(source.id);
        lengths.push(vec![
            ("file_duration_ms", start_ms.saturating_add(duration_ms)).into(),
        ]);
    }
    if !ids.is_empty() {
        t.exec_mut(QueryBuilder::insert().values(lengths).ids(ids).query())?;
    }
    Ok(())
}

/// Removes the stamp of each stamped audio file one of `sources` plays.
fn unstamp_audio(t: &mut DbAnyTransactionMut<'_>, sources: &[DbElement]) -> anyhow::Result<()> {
    let mut unstamped = BTreeSet::new();
    for source in sources {
        unstamped.extend(
            t.exec(
                QueryBuilder::search()
                    .from(source.id)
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

fn has(element: &DbElement, key: &str) -> bool {
    element
        .values
        .iter()
        .any(|kv| kv.key.string().is_ok_and(|stored| stored == key))
}

fn value(element: &DbElement, key: &str) -> Option<u64> {
    element
        .values
        .iter()
        .find(|kv| kv.key.string().is_ok_and(|stored| stored == key))
        .and_then(|kv| kv.value.to_u64().ok())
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
        track_sources,
    };

    fn insert(db: &mut DbAny, values: Vec<DbKeyValue>) -> DbId {
        db.exec_mut(QueryBuilder::insert().nodes().values([values]).query())
            .expect("insert node")
            .ids()[0]
    }

    fn link(db: &mut DbAny, from: DbId, to: DbId) {
        db.exec_mut(QueryBuilder::insert().edges().from(from).to(to).query())
            .expect("insert edge");
    }

    /// A file of `file_kind` a sync stamped.
    fn file(db: &mut DbAny, path: &str, file_kind: &str, extra: Vec<DbKeyValue>) -> DbId {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "Entry").into(),
            ("id", crate::nanoid()).into(),
            ("full_path", path).into(),
            ("kind", "file").into(),
            ("file_kind", file_kind).into(),
            ("name", path).into(),
            ("size", 1_u64).into(),
            ("file_modified_at_ms", 1_u64).into(),
            ("file_created_at_ms", 1_u64).into(),
            ("synced_at_ms", 5_u64).into(),
        ];
        values.extend(extra);
        insert(db, values)
    }

    fn track(db: &mut DbAny, duration_ms: Option<u64>) -> DbId {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "Track").into(),
            ("id", crate::nanoid()).into(),
        ];
        values.extend(duration_ms.map(|ms| ("duration_ms", ms).into()));
        insert(db, values)
    }

    /// A source of `track` playing `start_ms..end_ms` of `audio`.
    fn source(
        db: &mut DbAny,
        track: DbId,
        audio: DbId,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> DbId {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "TrackSource").into(),
            ("id", crate::nanoid()).into(),
            ("source_kind", "embedded_tags").into(),
            ("identity", crate::nanoid()).into(),
            ("is_primary", true).into(),
        ];
        values.extend(start_ms.map(|ms| ("start_ms", ms).into()));
        values.extend(end_ms.map(|ms| ("end_ms", ms).into()));
        let source = insert(db, values);
        link(db, track, source);
        link(db, source, audio);
        source
    }

    fn file_length(db: &DbAny, source: DbId) -> Option<u64> {
        track_sources::get_by_id(db, source)
            .expect("read source")
            .expect("source")
            .file_duration_ms
    }

    fn synced_at(db: &DbAny, entry: DbId) -> Option<u64> {
        entries::get_by_id(db, entry)
            .expect("read entry")
            .expect("entry")
            .synced_at_ms
    }

    #[test]
    fn a_source_without_an_end_runs_to_the_end_of_its_track() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let audio = file(&mut db, "/m/a.flac", "audio", Vec::new());
        let song = track(&mut db, Some(180_000));
        let whole = source(&mut db, song, audio, None, None);
        let image = file(&mut db, "/m/image.flac", "audio", Vec::new());
        let last = track(&mut db, Some(200_000));
        let tail = source(&mut db, last, image, Some(60_000), None);

        db.transaction_mut(super::run)?;

        assert_eq!(file_length(&db, whole), Some(180_000));
        assert_eq!(file_length(&db, tail), Some(260_000));
        Ok(())
    }

    #[test]
    fn a_source_with_an_end_or_a_track_of_unknown_length_gets_none() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let image = file(&mut db, "/m/image.flac", "audio", Vec::new());
        let first = track(&mut db, Some(60_000));
        let cut = source(&mut db, first, image, None, Some(60_000));
        let audio = file(&mut db, "/m/a.flac", "audio", Vec::new());
        let unknown = track(&mut db, None);
        let untimed = source(&mut db, unknown, audio, None, None);
        let silent = track(&mut db, Some(0));
        let empty = source(&mut db, silent, audio, None, None);

        db.transaction_mut(super::run)?;

        assert_eq!(file_length(&db, cut), None);
        assert_eq!(file_length(&db, untimed), None);
        assert_eq!(file_length(&db, empty), None);
        Ok(())
    }

    #[test]
    fn a_source_of_several_tracks_gets_the_length_they_agree_on() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let audio = file(&mut db, "/m/a.flac", "audio", Vec::new());
        let shared = |db: &mut DbAny, lengths: [Option<u64>; 2]| {
            let [first, second] = lengths.map(|ms| track(db, ms));
            let source = source(db, first, audio, None, None);
            link(db, second, source);
            source
        };
        let agreed = shared(&mut db, [Some(180_000), Some(180_000)]);
        let half_known = shared(&mut db, [Some(180_000), None]);
        let disputed = shared(&mut db, [Some(180_000), Some(200_000)]);

        db.transaction_mut(super::run)?;

        assert_eq!(file_length(&db, agreed), Some(180_000));
        assert_eq!(file_length(&db, half_known), Some(180_000));
        assert_eq!(file_length(&db, disputed), None);
        Ok(())
    }

    #[test]
    fn a_stored_length_is_kept() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let audio = file(&mut db, "/m/a.flac", "audio", Vec::new());
        let song = track(&mut db, Some(180_000));
        let read = source(&mut db, song, audio, None, None);
        db.exec_mut(
            QueryBuilder::insert()
                .values_uniform([("file_duration_ms", 181_234_u64).into()])
                .ids(read)
                .query(),
        )?;

        db.transaction_mut(super::run)?;

        assert_eq!(file_length(&db, read), Some(181_234));
        Ok(())
    }

    #[test]
    fn every_audio_file_holding_a_source_is_read_again() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let missing_at = || ("missing_at_ms", 6_u64).into();
        let ingested = file(&mut db, "/m/Album/01.flac", "audio", Vec::new());
        let sourceless = file(&mut db, "/m/Covers/01.flac", "audio", Vec::new());
        let held = file(
            &mut db,
            "/m/Mixed/01.flac",
            "audio",
            vec![("rejected_at_ms", 6_u64).into()],
        );
        let offline = file(&mut db, "/m/Offline/01.flac", "audio", vec![missing_at()]);
        let gone = file(&mut db, "/m/Gone/01.flac", "audio", vec![missing_at()]);
        let sheet = file(&mut db, "/m/Live/live.cue", "cue", Vec::new());
        let song = track(&mut db, Some(180_000));
        for audio in [ingested, held, offline] {
            source(&mut db, song, audio, None, None);
        }

        db.transaction_mut(super::run)?;

        assert_eq!(synced_at(&db, ingested), None);
        assert_eq!(synced_at(&db, held), None);
        assert!(
            entries::get_by_id(&db, held)?
                .expect("entry")
                .rejected_at_ms
                .is_some()
        );
        assert_eq!(synced_at(&db, offline), None);
        assert_eq!(synced_at(&db, sourceless), Some(5));
        assert_eq!(synced_at(&db, gone), Some(5));
        assert_eq!(synced_at(&db, sheet), Some(5));
        Ok(())
    }
}
