// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The copies of each track a read batch holds. Files at one disc and track position that are the
//! same track, or that a merge or an earlier fold put on one track, fold onto one stored track,
//! and only its primary source's tags author it: a copy that isn't the primary updates its own
//! source and nothing else.

use std::collections::{
    HashMap,
    HashSet,
};

use agdb::{
    DbAnyTransactionMut,
    DbId,
};
use lyra_db::track_sources::{
    CUE_SOURCE_KIND,
    primary::{
        self,
        Contender,
        PrimaryCandidate,
    },
};

use super::{
    super::{
        TrackMetadata,
        folding,
    },
    releases::TrackIngest,
};

/// One track's copies in a batch.
pub(super) struct Copies {
    pub(super) members: Vec<TrackIngest>,
    /// The stored track the copies fold onto, if any.
    pub(super) track_db_id: Option<DbId>,
    /// The member whose tags author the track, or `None` when a stored copy the batch doesn't
    /// hold stays its primary.
    pub(super) author: Option<usize>,
    /// Whether the track holds stored copies the batch doesn't.
    pub(super) shared: bool,
}

impl Copies {
    /// The authoring member's tags, filled where they leave a tag out from the other members'.
    pub(super) fn authoring(&self) -> Option<&TrackMetadata> {
        self.author.map(|author| &self.members[author].meta)
    }
}

/// Folds `tracks`, one release's tracks of a batch, into the copies of each track. Copies stored
/// on one track stay together, and the tracks a fold's copies are on merge into the oldest. Copies
/// stay apart when a dismissal names them, or sources of the tracks they are on.
pub(super) fn fold(
    db: &mut DbAnyTransactionMut<'_>,
    mut tracks: Vec<TrackIngest>,
) -> anyhow::Result<Vec<Copies>> {
    let mut sources: HashMap<String, DbId> = HashMap::new();
    for track in &mut tracks {
        let source = lyra_db::lookup::find_id_by_index(
            db,
            "identity",
            &track.meta.source_key,
            "TrackSource",
        )?;
        // Where the copy is now, as a merge of an earlier release of the batch may have moved it.
        track.track_db_id = match source {
            Some(source) => {
                sources.insert(track.meta.source_key.clone(), source);
                lyra_db::graph::inbound_neighbor_ids(db, source, "Track")?
                    .first()
                    .copied()
            }
            None => None,
        };
    }
    // Each copy stands for every source of the track it is stored on, or for its own: folding two
    // copies merges their tracks, so a dismissal between any of those keeps them apart.
    let mut sides: HashMap<String, Vec<DbId>> = HashMap::new();
    for track in &tracks {
        let side = match track.track_db_id {
            Some(stored) => lyra_db::graph::neighbor_ids(db, stored, "TrackSource")?,
            None => sources
                .get(&track.meta.source_key)
                .copied()
                .into_iter()
                .collect(),
        };
        sides.insert(track.meta.source_key.clone(), side);
    }
    let mut apart: HashSet<(DbId, DbId)> = HashSet::new();
    for &source in sides.values().flatten() {
        for dismissal in lyra_db::dismissals::of_member(db, source)? {
            for other in lyra_db::dismissals::members(db, dismissal)? {
                apart.insert((source, other));
            }
        }
    }
    let folded = lyra_metadata::fold_copies(
        tracks,
        |track| &track.meta,
        |left, right| {
            if left.track_db_id.is_some() && left.track_db_id == right.track_db_id {
                // Copies a merge or an earlier fold joined stay joined.
                return Some(true);
            }
            let (left_side, right_side) = (
                &sides[&left.meta.source_key],
                &sides[&right.meta.source_key],
            );
            let dismissed = left_side.iter().any(|&own| {
                right_side
                    .iter()
                    .any(|&other| apart.contains(&(own, other)))
            });
            dismissed.then_some(false)
        },
    );

    let batch_sources: HashSet<DbId> = sources.values().copied().collect();
    let mut copies = Vec::with_capacity(folded.len());
    for members in folded {
        copies.push(settle(db, members, &sources, &batch_sources)?);
    }
    Ok(copies)
}

fn settle(
    db: &mut DbAnyTransactionMut<'_>,
    mut members: Vec<TrackIngest>,
    sources: &HashMap<String, DbId>,
    batch_sources: &HashSet<DbId>,
) -> anyhow::Result<Copies> {
    let mut owned = Vec::new();
    for track in members.iter().filter_map(|member| member.track_db_id) {
        if !owned.contains(&track) {
            owned.push(track);
        }
    }
    let track_db_id = oldest(db, &owned)?;
    if let Some(kept) = track_db_id {
        for &other in owned.iter().filter(|&&other| other != kept) {
            folding::merge_tracks(db, kept, other)?;
        }
    }

    let stored = match track_db_id {
        Some(track) => primary::of_track(db, track)?,
        None => Vec::new(),
    };
    let pinned: HashSet<DbId> = stored
        .iter()
        .filter(|source| source.is_pinned())
        .filter_map(|source| source.db_id)
        .collect();
    let mut contenders: Vec<Contender<'_>> = members
        .iter()
        .map(|member| Contender {
            rank: candidate(&member.meta),
            pinned: sources
                .get(&member.meta.source_key)
                .is_some_and(|source| pinned.contains(source)),
            available: true,
        })
        .collect();
    let mut shared = false;
    for source in &stored {
        let Some(id) = source.db_id.filter(|id| !batch_sources.contains(id)) else {
            continue;
        };
        shared = true;
        contenders.push(Contender {
            rank: PrimaryCandidate::from(source),
            pinned: source.is_pinned(),
            available: lyra_db::track_sources::is_available(db, id)?,
        });
    }
    let author = primary::choose(&contenders).filter(|&index| index < members.len());

    for member in &mut members {
        member.track_db_id = track_db_id;
    }
    if let Some(author) = author {
        fill_authoring(&mut members, author);
    }
    Ok(Copies {
        members,
        track_db_id,
        author,
        shared,
    })
}

fn candidate(meta: &TrackMetadata) -> PrimaryCandidate<'_> {
    PrimaryCandidate {
        format: meta.format,
        cue_segment: meta.source_kind.as_deref() == Some(CUE_SOURCE_KIND),
        identity: &meta.source_key,
    }
}

/// The track among `tracks` created first.
fn oldest(db: &impl lyra_db::DbAccess, tracks: &[DbId]) -> anyhow::Result<Option<DbId>> {
    let mut oldest: Option<(Option<u64>, DbId)> = None;
    for &track in tracks {
        let Some(stored) = lyra_db::tracks::get_by_id(db, track)? else {
            continue;
        };
        let key = (stored.created_at_ms, track);
        let earlier = oldest.is_none_or(|(created, id)| match (key.0, created) {
            (Some(left), Some(right)) => (left, track.0) < (right, id.0),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => track.0 < id.0,
        });
        if earlier {
            oldest = Some(key);
        }
    }
    Ok(oldest.map(|(_, track)| track))
}

/// Fills the tags the authoring member leaves out from the other members'.
fn fill_authoring(members: &mut [TrackIngest], author: usize) {
    if members.len() < 2 {
        return;
    }
    let others: Vec<TrackMetadata> = members
        .iter()
        .enumerate()
        .filter(|&(index, _)| index != author)
        .map(|(_, member)| member.meta.clone())
        .collect();
    let meta = &mut members[author].meta;
    for other in others {
        macro_rules! fill {
            ($($field:ident),*) => {
                $(if meta.$field.is_none() {
                    meta.$field = other.$field.clone();
                })*
            };
        }
        fill!(
            album_artists,
            date,
            year,
            title,
            artists,
            disc,
            disc_total,
            track,
            track_total,
            genres,
            label,
            catalog_number,
            barcode
        );
    }
}
