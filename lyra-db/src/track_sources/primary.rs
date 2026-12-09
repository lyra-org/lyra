// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Which of a track's sources is its primary: the one playback tries first and whose file's tags
//! author the track's scanned metadata.

use crate::DbAccessMut;

use std::cmp::Ordering;

use agdb::{
    DbId,
    QueryBuilder,
};

use super::{
    SourceFormat,
    TrackSource,
};
use crate::DbAccess;

/// What ranks a source as its track's primary.
#[derive(Clone, Copy, Debug)]
pub struct PrimaryCandidate<'a> {
    pub format: SourceFormat,
    pub cue_segment: bool,
    /// The source's identity, which orders sources that rank alike.
    pub identity: &'a str,
}

impl<'a> From<&'a TrackSource> for PrimaryCandidate<'a> {
    fn from(source: &'a TrackSource) -> Self {
        Self {
            format: source.format(),
            cue_segment: source.is_cue_segment(),
            identity: &source.identity,
        }
    }
}

/// `Less` when `left` makes the better primary: lossless over lossy, then the higher bit depth,
/// sample rate and bitrate, then a file of its own over a CUE segment, then the lower identity.
pub fn compare(left: &PrimaryCandidate<'_>, right: &PrimaryCandidate<'_>) -> Ordering {
    let rank = |candidate: &PrimaryCandidate<'_>| {
        (
            candidate.format.is_lossless(),
            candidate.format.bit_depth.unwrap_or(0),
            candidate.format.sample_rate_hz.unwrap_or(0),
            candidate.format.bitrate_bps.unwrap_or(0),
            !candidate.cue_segment,
        )
    };
    rank(right)
        .cmp(&rank(left))
        .then_with(|| left.identity.cmp(right.identity))
}

/// The track's sources, as stored.
pub fn of_track(db: &impl DbAccess, track_db_id: DbId) -> anyhow::Result<Vec<TrackSource>> {
    let mut sources = Vec::new();
    for source_db_id in crate::graph::neighbor_ids(db, track_db_id, "TrackSource")? {
        sources.extend(super::get_by_id(db, source_db_id)?);
    }
    Ok(sources)
}

/// A source as [`choose`] weighs it.
pub struct Contender<'a> {
    pub rank: PrimaryCandidate<'a>,
    /// Whether a user chose it as the primary.
    pub pinned: bool,
    /// Whether its file can play.
    pub available: bool,
}

/// The index of the contender to make primary: the pinned one, else the one ranking first among
/// those that can play, else among them all. A pin holds while its file can't play: the user chose
/// it, and playback falls back to the next source meanwhile.
pub fn choose(contenders: &[Contender<'_>]) -> Option<usize> {
    contenders
        .iter()
        .position(|contender| contender.pinned)
        .or_else(|| {
            (0..contenders.len()).min_by(|&left, &right| {
                let (left, right) = (&contenders[left], &contenders[right]);
                right
                    .available
                    .cmp(&left.available)
                    .then_with(|| compare(&left.rank, &right.rank))
            })
        })
}

/// Makes `source_db_id` its track's primary, pinned or not, and every other source of the track
/// neither.
pub fn mark(
    db: &mut impl DbAccessMut,
    track_db_id: DbId,
    source_db_id: DbId,
    pinned: bool,
) -> anyhow::Result<()> {
    for source in of_track(db, track_db_id)? {
        let Some(id) = source.db_id else {
            continue;
        };
        let is_primary = id == source_db_id;
        let pin = is_primary && pinned;
        if source.is_primary != is_primary {
            db.exec_mut(
                QueryBuilder::insert()
                    .values_uniform([("is_primary", is_primary).into()])
                    .ids(id)
                    .query(),
            )?;
        }
        if source.is_pinned() != pin {
            if pin {
                db.exec_mut(
                    QueryBuilder::insert()
                        .values_uniform([("pinned", true).into()])
                        .ids(id)
                        .query(),
                )?;
            } else {
                db.exec_mut(QueryBuilder::remove().values(["pinned"]).ids(id).query())?;
            }
        }
    }
    Ok(())
}

/// Picks the track's primary again, as [`choose`] does, returning it with whether it changed;
/// `None` for a track without sources.
pub fn repick(
    db: &mut impl DbAccessMut,
    track_db_id: DbId,
) -> anyhow::Result<Option<(DbId, bool)>> {
    let sources = of_track(db, track_db_id)?;
    let mut contenders = Vec::with_capacity(sources.len());
    for source in &sources {
        contenders.push(Contender {
            rank: PrimaryCandidate::from(source),
            pinned: source.is_pinned(),
            available: match source.db_id {
                Some(id) => super::is_available(db, id)?,
                None => false,
            },
        });
    }
    let Some(chosen) = choose(&contenders).map(|index| &sources[index]) else {
        return Ok(None);
    };
    let Some(chosen_id) = chosen.db_id else {
        return Ok(None);
    };
    let changed = !chosen.is_primary;
    if changed
        || sources
            .iter()
            .any(|source| source.is_primary && source.db_id != Some(chosen_id))
    {
        mark(db, track_db_id, chosen_id, chosen.is_pinned())?;
    }
    Ok(Some((chosen_id, changed)))
}

/// Picks the primary of each of `tracks` that still exists again, as [`repick`] does, and marks the
/// files of a changed pick for the next sync to read, so its tags author the track's scanned
/// metadata.
pub fn repick_and_reread(db: &mut impl DbAccessMut, tracks: &[DbId]) -> anyhow::Result<()> {
    let mut reread = Vec::new();
    for track in crate::graph::existing_ids(db, &crate::dedup_positive_ids(tracks), "Track")? {
        if let Some((primary, true)) = repick(db, track)? {
            reread.extend(super::depended_entries(db, primary)?);
        }
    }
    crate::entries::mark_unsynced(db, &reread)
}

/// Picks the primary again, as [`repick_and_reread`] does, of the tracks playing the sources
/// that depend on `entries`, once whether those can play changed.
pub fn repick_depending_on(db: &mut impl DbAccessMut, entries: &[DbId]) -> anyhow::Result<()> {
    let mut tracks = Vec::new();
    for &entry in entries {
        for source in super::depending_on(db, entry)? {
            tracks.extend(crate::graph::inbound_neighbor_ids(db, source, "Track")?);
        }
    }
    repick_and_reread(db, &tracks)
}

/// The track's primary source, if it has one marked.
pub fn get(db: &impl DbAccess, track_db_id: DbId) -> anyhow::Result<Option<TrackSource>> {
    Ok(of_track(db, track_db_id)?
        .into_iter()
        .find(|source| source.is_primary))
}
