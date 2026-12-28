// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The lookups of a track's lyrics that left nothing to store: one per provider, hanging off the
//! track. A provider without one was never asked about the track, or its last hit was stored.

use agdb::{
    DbElement,
    DbError,
    DbId,
    DbTypeMarker,
    DbValue,
    QueryBuilder,
};

use crate::{
    DbAccess,
    ExecOutside,
    NodeId,
    OutsideCatalogMut,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, DbTypeMarker)]
pub enum LookupAnswer {
    /// No lyrics, or none that fit the track.
    NothingUsable,
    /// The track has no words.
    Instrumental,
}

impl LookupAnswer {
    fn as_db_str(self) -> &'static str {
        match self {
            Self::NothingUsable => "nothing_usable",
            Self::Instrumental => "instrumental",
        }
    }
}

impl From<LookupAnswer> for DbValue {
    fn from(value: LookupAnswer) -> Self {
        Self::from(value.as_db_str())
    }
}

impl From<&LookupAnswer> for DbValue {
    fn from(value: &LookupAnswer) -> Self {
        (*value).into()
    }
}

impl TryFrom<DbValue> for LookupAnswer {
    type Error = DbError;

    fn try_from(value: DbValue) -> Result<Self, Self::Error> {
        match value.string()?.as_str() {
            "nothing_usable" => Ok(Self::NothingUsable),
            "instrumental" => Ok(Self::Instrumental),
            other => Err(DbError::serialization(
                agdb::DbErrorType::TypeError,
                format!("invalid LookupAnswer value '{other}'"),
            )),
        }
    }
}

/// A provider's last lookup of a track's lyrics.
#[derive(DbElement, Clone, Debug)]
pub struct LyricsLookup {
    pub db_id: Option<NodeId>,
    pub provider_id: String,
    /// Fingerprint of what the provider was told about the track.
    pub inputs: String,
    pub answer: LookupAnswer,
    /// How many lookups in a row, this one included, gave `answer` for the same `inputs`.
    pub streak: u64,
    pub answered_at_ms: u64,
    /// How long after `answered_at_ms` the provider is left alone about the same `inputs`.
    pub wait_ms: u64,
}

pub fn for_track(db: &impl DbAccess, track_id: DbId) -> anyhow::Result<Vec<LyricsLookup>> {
    Ok(db
        .exec(
            QueryBuilder::select()
                .elements::<LyricsLookup>()
                .search()
                .from(track_id)
                .where_()
                .neighbor()
                .end_where()
                .query(),
        )?
        .try_into()?)
}

pub fn get(
    db: &impl DbAccess,
    track_id: DbId,
    provider_id: &str,
) -> anyhow::Result<Option<LyricsLookup>> {
    Ok(for_track(db, track_id)?
        .into_iter()
        .find(|lookup| lookup.provider_id == provider_id))
}

/// Stores `lookup` as its provider's one of the track, over the one before it.
pub fn set(
    db: &mut impl OutsideCatalogMut,
    track_id: DbId,
    mut lookup: LyricsLookup,
) -> anyhow::Result<()> {
    lookup.db_id = get(db, track_id, &lookup.provider_id)?.and_then(|previous| previous.db_id);
    let inserted = db.exec_outside(QueryBuilder::insert().element(&lookup).query())?;
    if lookup.db_id.is_none() {
        db.exec_outside(
            QueryBuilder::insert()
                .edges()
                .from(track_id)
                .to(inserted.ids())
                .query(),
        )?;
    }
    Ok(())
}

/// Forgets the provider's lookup of the track, if it has one.
pub fn remove(
    db: &mut impl OutsideCatalogMut,
    track_id: DbId,
    provider_id: &str,
) -> anyhow::Result<()> {
    let lookup = get(db, track_id, provider_id)?;
    remove_nodes(db, lookup)
}

pub(super) fn remove_for_track(
    db: &mut impl OutsideCatalogMut,
    track_id: DbId,
) -> anyhow::Result<()> {
    let lookups = for_track(db, track_id)?;
    remove_nodes(db, lookups)
}

fn remove_nodes(
    db: &mut impl OutsideCatalogMut,
    lookups: impl IntoIterator<Item = LyricsLookup>,
) -> anyhow::Result<()> {
    let ids: Vec<DbId> = lookups
        .into_iter()
        .filter_map(|lookup| lookup.db_id.map(DbId::from))
        .collect();
    if !ids.is_empty() {
        db.exec_outside(QueryBuilder::remove().ids(ids).query())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_db::new_test_db;

    fn lookup(provider_id: &str, answer: LookupAnswer, streak: u64) -> LyricsLookup {
        LyricsLookup {
            db_id: None,
            provider_id: provider_id.to_string(),
            inputs: "inputs".to_string(),
            answer,
            streak,
            answered_at_ms: 100,
            wait_ms: 10,
        }
    }

    #[test]
    fn a_track_keeps_one_lookup_per_provider() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track = crate::fixtures::insert_track(&mut db, "song")?;
        set(&mut db, track, lookup("a", LookupAnswer::NothingUsable, 1))?;
        set(&mut db, track, lookup("b", LookupAnswer::Instrumental, 1))?;
        set(&mut db, track, lookup("a", LookupAnswer::NothingUsable, 2))?;

        assert_eq!(for_track(&db, track)?.len(), 2);
        assert_eq!(get(&db, track, "a")?.expect("lookup").streak, 2);
        assert_eq!(
            get(&db, track, "b")?.expect("lookup").answer,
            LookupAnswer::Instrumental
        );

        remove(&mut db, track, "a")?;
        remove(&mut db, track, "a")?;
        assert!(get(&db, track, "a")?.is_none());
        assert!(get(&db, track, "b")?.is_some());
        Ok(())
    }

    #[test]
    fn lookups_go_with_their_track() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track = crate::fixtures::insert_track(&mut db, "song")?;
        set(&mut db, track, lookup("a", LookupAnswer::NothingUsable, 1))?;
        let stored = get(&db, track, "a")?
            .and_then(|lookup| lookup.db_id)
            .map(DbId::from)
            .expect("stored lookup");

        db.transaction_mut(|t| crate::metadata::cascade_remove_entities(t, &[track]))?;

        assert!(
            db.exec(QueryBuilder::select().ids(stored).query()).is_err(),
            "the lookup's node is gone too"
        );
        Ok(())
    }
}
