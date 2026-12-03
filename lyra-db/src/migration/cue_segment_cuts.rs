// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Cue track sources stored a start of 0 for a track starting with its file, and, for the last
//! track a sheet plays on a file, an end at the file's probed length. Neither cuts the file, so
//! neither stays: a source keeps only an end that is where another track of its sheet starts on
//! the same file. A sheet with a track whose start or file isn't stored keeps every end.

use std::collections::HashSet;

use agdb::{
    CountComparison,
    DbAnyTransactionMut,
    DbElement,
    DbId,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let sheets = t
        .exec(
            QueryBuilder::search()
                .from("cue_sheets")
                .where_()
                .distance(CountComparison::Equal(2))
                .and()
                .key("db_element_id")
                .value("CueSheet")
                .query(),
        )?
        .ids();

    let mut starts = Vec::new();
    let mut ends = Vec::new();
    for sheet in sheets {
        let cue_tracks = t.exec(
            QueryBuilder::select()
                .values(["index01_frames"])
                .search()
                .from(sheet)
                .where_()
                .neighbor()
                .and()
                .key("db_element_id")
                .value("CueTrack")
                .query(),
        )?;
        // Each track's file and start in ms, when both are stored.
        let mut tracks = Vec::with_capacity(cue_tracks.elements.len());
        for cue_track in &cue_tracks.elements {
            let audio = match neighbors(t, cue_track.id, "Entry")?.as_slice() {
                [audio] => Some(*audio),
                _ => None,
            };
            let start_ms = value(cue_track, "index01_frames").map(|frames| frames * 1000 / 75);
            tracks.push((cue_track.id, audio.zip(start_ms)));
        }
        let placed = tracks
            .iter()
            .map(|&(cue_track, placed)| {
                placed.map(|(audio, start_ms)| (cue_track, audio, start_ms))
            })
            .collect::<Option<Vec<_>>>();

        for &(cue_track, _) in &tracks {
            let sources = t.exec(
                QueryBuilder::select()
                    .values(["start_ms", "end_ms"])
                    .search()
                    .to(cue_track)
                    .where_()
                    .neighbor()
                    .and()
                    .key("db_element_id")
                    .value("TrackSource")
                    .and()
                    .key("source_kind")
                    .value("cue")
                    .query(),
            )?;
            for source in &sources.elements {
                if value(source, "start_ms") == Some(0) {
                    starts.push(source.id);
                }
                if let (Some(end_ms), Some(placed)) = (value(source, "end_ms"), &placed)
                    && !ends_where_a_sibling_starts(placed, cue_track, end_ms)
                {
                    ends.push(source.id);
                }
            }
        }
    }

    for (key, ids) in [("start_ms", starts), ("end_ms", ends)] {
        if !ids.is_empty() {
            t.exec_mut(QueryBuilder::remove().values([key]).ids(ids).query())?;
        }
    }
    Ok(())
}

/// Whether `end_ms` is where another of the sheet's `tracks`, as `(cue track, audio entry, start
/// in ms)`, starts on the file `cue_track` plays: the only end a cue source had other than its
/// file's length.
fn ends_where_a_sibling_starts(tracks: &[(DbId, DbId, u64)], cue_track: DbId, end_ms: u64) -> bool {
    let Some(&(_, audio, _)) = tracks.iter().find(|(track, ..)| *track == cue_track) else {
        return true;
    };
    tracks
        .iter()
        .filter(|(track, on, _)| *track != cue_track && *on == audio)
        .map(|(.., start_ms)| *start_ms)
        .collect::<HashSet<_>>()
        .contains(&end_ms)
}

fn value(element: &DbElement, key: &str) -> Option<u64> {
    element
        .values
        .iter()
        .find(|kv| kv.key.string().is_ok_and(|stored| stored == key))
        .and_then(|kv| kv.value.to_u64().ok())
}

fn neighbors(t: &DbAnyTransactionMut<'_>, from: DbId, kind: &str) -> anyhow::Result<Vec<DbId>> {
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

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        DbId,
        QueryBuilder,
    };

    use crate::{
        test_db::new_test_db,
        track_sources,
    };

    fn insert(db: &mut DbAny, root: Option<&str>, values: Vec<agdb::DbKeyValue>) -> DbId {
        let id = db
            .exec_mut(QueryBuilder::insert().nodes().values([values]).query())
            .expect("insert node")
            .ids()[0];
        if let Some(root) = root {
            link(db, root, id);
        }
        id
    }

    fn link(db: &mut DbAny, from: impl Into<agdb::QueryId>, to: DbId) {
        db.exec_mut(QueryBuilder::insert().edges().from(from).to(to).query())
            .expect("insert edge");
    }

    fn audio(db: &mut DbAny) -> DbId {
        insert(
            db,
            None,
            vec![
                ("db_element_id", "Entry").into(),
                ("id", crate::nanoid()).into(),
            ],
        )
    }

    fn sheet(db: &mut DbAny) -> DbId {
        insert(
            db,
            Some("cue_sheets"),
            vec![
                ("db_element_id", "CueSheet").into(),
                ("id", crate::nanoid()).into(),
                ("source_hash", "hash").into(),
                ("identity", crate::nanoid()).into(),
            ],
        )
    }

    /// A track of `sheet` on `audio` whose source stored `start_ms` and `end_ms`.
    fn track(
        db: &mut DbAny,
        sheet: DbId,
        audio: DbId,
        track_no: u32,
        index01_frames: u32,
        end_ms: u64,
    ) -> DbId {
        let cue_track = insert(
            db,
            Some("cue_tracks"),
            vec![
                ("db_element_id", "CueTrack").into(),
                ("id", crate::nanoid()).into(),
                ("track_no", track_no).into(),
                ("index01_frames", index01_frames).into(),
                ("identity", crate::nanoid()).into(),
            ],
        );
        link(db, sheet, cue_track);
        link(db, cue_track, audio);
        let track = insert(
            db,
            Some("tracks"),
            vec![
                ("db_element_id", "Track").into(),
                ("id", crate::nanoid()).into(),
            ],
        );
        let source = insert(
            db,
            None,
            vec![
                ("db_element_id", "TrackSource").into(),
                ("id", crate::nanoid()).into(),
                ("source_kind", "cue").into(),
                ("identity", crate::nanoid()).into(),
                ("is_primary", true).into(),
                ("start_ms", u64::from(index01_frames) * 1000 / 75).into(),
                ("end_ms", end_ms).into(),
            ],
        );
        link(db, track, source);
        link(db, source, audio);
        link(db, source, cue_track);
        source
    }

    fn cue_track_of(db: &DbAny, source: DbId) -> DbId {
        db.exec(
            QueryBuilder::search()
                .from(source)
                .where_()
                .neighbor()
                .and()
                .key("db_element_id")
                .value("CueTrack")
                .query(),
        )
        .expect("search cue track")
        .ids()[0]
    }

    fn bounds(db: &DbAny, source: DbId) -> (Option<u64>, Option<u64>) {
        let source = track_sources::get_by_id(db, source)
            .expect("read source")
            .expect("source");
        (source.start_ms, source.end_ms)
    }

    #[test]
    fn a_track_spanning_its_file_keeps_no_bounds() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let sheet = sheet(&mut db);
        let (first, second) = (audio(&mut db), audio(&mut db));
        let first = track(&mut db, sheet, first, 1, 0, 180_000);
        let second = track(&mut db, sheet, second, 2, 0, 200_000);

        db.transaction_mut(super::run)?;

        assert_eq!(bounds(&db, first), (None, None));
        assert_eq!(bounds(&db, second), (None, None));
        Ok(())
    }

    #[test]
    fn a_disc_image_keeps_its_cuts() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let sheet = sheet(&mut db);
        let image = audio(&mut db);
        let first = track(&mut db, sheet, image, 1, 0, 1_000);
        let second = track(&mut db, sheet, image, 2, 75, 2_000);
        let last = track(&mut db, sheet, image, 3, 150, 5_000);

        db.transaction_mut(super::run)?;

        assert_eq!(bounds(&db, first), (None, Some(1_000)));
        assert_eq!(bounds(&db, second), (Some(1_000), Some(2_000)));
        assert_eq!(bounds(&db, last), (Some(2_000), None));
        Ok(())
    }

    /// A sheet lists `later` before `earlier`, so `later` ends where `earlier` starts and
    /// `earlier` runs to the end of the file.
    #[test]
    fn an_end_is_kept_where_a_sibling_starts_whatever_the_order() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let sheet = sheet(&mut db);
        let image = audio(&mut db);
        let later = track(&mut db, sheet, image, 1, 150, 1_000);
        let earlier = track(&mut db, sheet, image, 2, 75, 5_000);

        db.transaction_mut(super::run)?;

        assert_eq!(bounds(&db, later), (Some(2_000), Some(1_000)));
        assert_eq!(bounds(&db, earlier), (Some(1_000), None));
        Ok(())
    }

    #[test]
    fn a_source_without_an_end_keeps_none() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let sheet = sheet(&mut db);
        let file = audio(&mut db);
        let unprobed = track(&mut db, sheet, file, 1, 0, 0);
        db.exec_mut(
            QueryBuilder::remove()
                .values(["end_ms"])
                .ids(unprobed)
                .query(),
        )?;

        db.transaction_mut(super::run)?;

        assert_eq!(bounds(&db, unprobed), (None, None));
        Ok(())
    }

    #[test]
    fn a_track_of_another_sheet_on_the_same_file_cuts_nothing() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let image = audio(&mut db);
        let (one, other) = (sheet(&mut db), sheet(&mut db));
        let first = track(&mut db, one, image, 1, 0, 5_000);
        track(&mut db, other, image, 1, 375, 9_000);

        db.transaction_mut(super::run)?;

        assert_eq!(bounds(&db, first), (None, None));
        Ok(())
    }

    #[test]
    fn a_track_starting_into_its_own_file_keeps_its_start() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let sheet = sheet(&mut db);
        let file = audio(&mut db);
        let source = track(&mut db, sheet, file, 1, 75, 180_000);

        db.transaction_mut(super::run)?;

        assert_eq!(bounds(&db, source), (Some(1_000), None));
        Ok(())
    }

    #[test]
    fn a_second_run_changes_nothing() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let sheet = sheet(&mut db);
        let image = audio(&mut db);
        let sources = [
            track(&mut db, sheet, image, 1, 0, 1_000),
            track(&mut db, sheet, image, 2, 75, 5_000),
        ];
        db.transaction_mut(super::run)?;
        let once = sources.map(|source| bounds(&db, source));

        db.transaction_mut(super::run)?;

        assert_eq!(sources.map(|source| bounds(&db, source)), once);
        assert_eq!(once, [(None, Some(1_000)), (Some(1_000), None)]);
        Ok(())
    }

    #[test]
    fn a_source_of_another_kind_is_left_alone() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let sheet = sheet(&mut db);
        let file = audio(&mut db);
        let source = track(&mut db, sheet, file, 1, 0, 180_000);
        db.exec_mut(
            QueryBuilder::insert()
                .values_uniform([("source_kind", "embedded_tags").into()])
                .ids(source)
                .query(),
        )?;

        db.transaction_mut(super::run)?;

        assert_eq!(bounds(&db, source), (Some(0), Some(180_000)));
        Ok(())
    }

    #[test]
    fn a_sheet_with_a_track_of_unknown_start_keeps_its_ends() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let sheet = sheet(&mut db);
        let image = audio(&mut db);
        let first = track(&mut db, sheet, image, 1, 0, 1_000);
        let unknown = track(&mut db, sheet, image, 2, 75, 5_000);
        let cue_track = cue_track_of(&db, unknown);
        db.exec_mut(
            QueryBuilder::remove()
                .values(["index01_frames"])
                .ids(cue_track)
                .query(),
        )?;

        db.transaction_mut(super::run)?;

        assert_eq!(bounds(&db, first), (None, Some(1_000)));
        assert_eq!(bounds(&db, unknown), (Some(1_000), Some(5_000)));
        Ok(())
    }

    #[test]
    fn a_sheet_with_a_track_of_unknown_file_keeps_its_ends() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let sheet = sheet(&mut db);
        let image = audio(&mut db);
        let first = track(&mut db, sheet, image, 1, 0, 1_000);
        let unknown = track(&mut db, sheet, image, 2, 75, 5_000);
        let cue_track = cue_track_of(&db, unknown);
        let edges = db
            .exec(
                QueryBuilder::search()
                    .from(cue_track)
                    .where_()
                    .edge()
                    .and()
                    .distance(agdb::CountComparison::Equal(1))
                    .query(),
            )?
            .ids();
        db.exec_mut(QueryBuilder::remove().ids(edges).query())?;

        db.transaction_mut(super::run)?;

        assert_eq!(bounds(&db, first), (None, Some(1_000)));
        assert_eq!(bounds(&db, unknown), (Some(1_000), Some(5_000)));
        Ok(())
    }
}
