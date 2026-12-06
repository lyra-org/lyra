// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! ReplayGain gains move from a track to each of its sources, as a track may now hold copies of
//! differing files. A track's gains were read from the file it was last scanned from, which its
//! sources play, so each source takes them unless it holds gains of its own.

use agdb::{
    DbAnyTransactionMut,
    DbElement,
    DbKeyValue,
    QueryBuilder,
};

const GAIN_KEYS: [&str; 2] = ["track_gain_db", "album_gain_db"];

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let tracks = t
        .exec(
            QueryBuilder::select()
                .values(GAIN_KEYS)
                .search()
                .elements()
                .where_()
                .node()
                .and()
                .key("db_element_id")
                .value("Track")
                .and()
                .where_()
                .keys("track_gain_db")
                .or()
                .keys("album_gain_db")
                .end_where()
                .query(),
        )?
        .elements;
    for track in &tracks {
        let gains: Vec<DbKeyValue> = track
            .values
            .iter()
            .filter(|kv| {
                kv.key
                    .string()
                    .is_ok_and(|key| GAIN_KEYS.contains(&key.as_str()))
            })
            .cloned()
            .collect();
        if gains.is_empty() {
            continue;
        }
        let sources = t
            .exec(
                QueryBuilder::select()
                    .values(GAIN_KEYS)
                    .search()
                    .from(track.id)
                    .where_()
                    .neighbor()
                    .and()
                    .key("db_element_id")
                    .value("TrackSource")
                    .query(),
            )?
            .elements;
        for source in sources.iter().filter(|source| !has_gain(source)) {
            t.exec_mut(
                QueryBuilder::insert()
                    .values_uniform(gains.clone())
                    .ids(source.id)
                    .query(),
            )?;
        }
    }
    let ids = tracks.iter().map(|track| track.id).collect::<Vec<_>>();
    if !ids.is_empty() {
        t.exec_mut(QueryBuilder::remove().values(GAIN_KEYS).ids(ids).query())?;
    }
    Ok(())
}

fn has_gain(source: &DbElement) -> bool {
    source.values.iter().any(|kv| {
        kv.key
            .string()
            .is_ok_and(|key| GAIN_KEYS.contains(&key.as_str()))
    })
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
        test_db::new_test_db,
        track_sources,
        tracks,
    };

    fn insert(db: &mut DbAny, values: Vec<DbKeyValue>) -> DbId {
        db.exec_mut(QueryBuilder::insert().nodes().values([values]).query())
            .expect("insert node")
            .ids()[0]
    }

    fn track(db: &mut DbAny, gains: Vec<DbKeyValue>) -> DbId {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "Track").into(),
            ("id", crate::nanoid()).into(),
            ("track_title", "Track").into(),
        ];
        values.extend(gains);
        insert(db, values)
    }

    fn source(db: &mut DbAny, track: DbId, gains: Vec<DbKeyValue>) -> DbId {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "TrackSource").into(),
            ("id", crate::nanoid()).into(),
            ("source_kind", "embedded_tags").into(),
            ("identity", crate::nanoid()).into(),
            ("is_primary", true).into(),
        ];
        values.extend(gains);
        let source = insert(db, values);
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(track)
                .to(source)
                .query(),
        )
        .expect("insert edge");
        source
    }

    fn gains(db: &DbAny, source: DbId) -> (Option<f64>, Option<f64>) {
        let source = track_sources::get_by_id(db, source)
            .expect("read source")
            .expect("source");
        (source.track_gain_db, source.album_gain_db)
    }

    #[test]
    fn each_source_takes_its_tracks_gains_unless_it_holds_its_own() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let gained = track(
            &mut db,
            vec![
                ("track_gain_db", -6.5).into(),
                ("album_gain_db", -7.0).into(),
            ],
        );
        let first = source(&mut db, gained, Vec::new());
        let second = source(&mut db, gained, Vec::new());
        let own = source(&mut db, gained, vec![("track_gain_db", 1.5).into()]);
        let album_only = track(&mut db, vec![("album_gain_db", 2.0).into()]);
        let album_source = source(&mut db, album_only, Vec::new());
        let plain = track(&mut db, Vec::new());
        let plain_source = source(&mut db, plain, Vec::new());

        db.transaction_mut(super::run)?;

        assert_eq!(gains(&db, first), (Some(-6.5), Some(-7.0)));
        assert_eq!(gains(&db, second), (Some(-6.5), Some(-7.0)));
        assert_eq!(gains(&db, own), (Some(1.5), None));
        assert_eq!(gains(&db, album_source), (None, Some(2.0)));
        assert_eq!(gains(&db, plain_source), (None, None));
        for track in [gained, album_only, plain] {
            let keys = db
                .exec(QueryBuilder::select().keys().ids(track).query())?
                .elements[0]
                .values
                .iter()
                .filter_map(|kv| kv.key.string().ok().cloned())
                .collect::<Vec<_>>();
            assert!(
                !keys.iter().any(|key| key.ends_with("_gain_db")),
                "the track keeps no gains: {keys:?}"
            );
            assert!(tracks::get_by_id(&db, track)?.is_some());
        }
        Ok(())
    }
}
