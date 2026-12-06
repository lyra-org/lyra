// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A release's shape: how many of its tracks take each disc and track position.

use std::collections::{
    BTreeMap,
    HashMap,
};

use agdb::DbId;

use crate::{
    DbAccess,
    graph::inbound_neighbor_ids,
};

#[derive(PartialEq, Eq)]
struct Shape {
    positions: BTreeMap<(u32, u32), usize>,
    unnumbered: usize,
}

fn shape(db: &impl DbAccess, release: DbId) -> anyhow::Result<Option<Shape>> {
    if super::get_by_id(db, release)?.is_none() {
        return Ok(None);
    }
    let mut shape = Shape {
        positions: BTreeMap::new(),
        unnumbered: 0,
    };
    for track in crate::tracks::get_direct(db, release)? {
        match track.track {
            Some(number) => {
                *shape
                    .positions
                    .entry((track.disc.unwrap_or(1), number))
                    .or_default() += 1;
            }
            None => shape.unnumbered += 1,
        }
    }
    Ok(Some(shape))
}

/// The shapes of releases before a write changes them.
#[derive(Default)]
#[must_use = "shapes nothing compares tell nothing"]
pub struct Shapes(HashMap<DbId, Shape>);

impl Shapes {
    /// The shapes of the releases holding `tracks`.
    pub fn of_releases_holding(
        db: &impl DbAccess,
        tracks: impl IntoIterator<Item = DbId>,
    ) -> anyhow::Result<Self> {
        let mut shapes = Self::default();
        shapes.add_releases_holding(db, tracks)?;
        Ok(shapes)
    }

    /// Adds the shapes of the releases holding `tracks` it doesn't have yet.
    pub fn add_releases_holding(
        &mut self,
        db: &impl DbAccess,
        tracks: impl IntoIterator<Item = DbId>,
    ) -> anyhow::Result<()> {
        for track in tracks {
            for release in inbound_neighbor_ids(db, track, "Release")? {
                if self.0.contains_key(&release) {
                    continue;
                }
                if let Some(shape) = shape(db, release)? {
                    self.0.insert(release, shape);
                }
            }
        }
        Ok(())
    }

    /// The releases still stored whose shape differs from the one taken.
    pub fn changed(self, db: &impl DbAccess) -> anyhow::Result<Vec<DbId>> {
        let mut changed = Vec::new();
        for (release, before) in self.0 {
            if shape(db, release)?.is_some_and(|after| after != before) {
                changed.push(release);
            }
        }
        Ok(changed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fixtures::{
            insert_release,
            insert_track,
            link_track,
        },
        test_db::new_test_db,
    };

    #[test]
    fn another_track_at_a_taken_position_changes_the_shape() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release = insert_release(&mut db, "Album")?;
        let numbered = |db: &mut agdb::DbAny, number: u32| -> anyhow::Result<DbId> {
            let track = insert_track(db, "Song")?;
            let mut stored = crate::tracks::get_by_id(db, track)?.expect("track");
            stored.track = Some(number);
            crate::tracks::update(db, &stored)?;
            link_track(db, release, track)?;
            Ok(track)
        };
        let first = numbered(&mut db, 1)?;
        numbered(&mut db, 2)?;

        let unchanged = Shapes::of_releases_holding(&db, [first])?;
        assert!(unchanged.changed(&db)?.is_empty(), "the same shape");

        let shapes = Shapes::of_releases_holding(&db, [first])?;
        numbered(&mut db, 1)?;
        assert_eq!(shapes.changed(&db)?, [release]);
        Ok(())
    }
}
