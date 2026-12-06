// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! How a release merge's plan reads to a client, as a change's preview and a suggestion report it.

use agdb::DbId;
use anyhow::Context;
use lyra_db::DbAccess;
use serde::Serialize;

use super::{
    Mode,
    Tracklists,
};

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct TrackPosition {
    pub(crate) disc: u32,
    pub(crate) track: u32,
}

/// A losing release's track folding into the winner's at its position, as a copy of one track.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct FoldedTrack {
    /// The winner's track, which keeps its ID and takes the other's sources.
    pub(crate) track_id: String,
    pub(crate) folded_track_id: String,
    pub(crate) disc: u32,
    pub(crate) track: u32,
}

/// A losing release's disc taking another number on the winner.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct MovedDisc {
    pub(crate) from: u32,
    pub(crate) to: u32,
    /// `true` for a disc of its own, `false` for one of the winner's discs it repeats.
    pub(crate) new: bool,
}

/// How a losing release's tracks combine with the winner's, each loser planned against the winner
/// as the losers before it leave it.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ReleaseMergePlan {
    pub(crate) loser_id: String,
    pub(crate) folded_tracks: Vec<FoldedTrack>,
    pub(crate) moved_discs: Vec<MovedDisc>,
    /// Positions, once the discs move, where the winner and the loser each keep their own track,
    /// as their tags differ.
    pub(crate) kept_apart: Vec<TrackPosition>,
}

/// How each of `losers` would combine with `winner` in a release merge a user asks for, each
/// planned against the winner as the losers before it would leave it.
pub(crate) fn release_merge_plans(
    db: &impl DbAccess,
    tracklists: &mut Tracklists<'_>,
    winner: DbId,
    losers: &[DbId],
) -> anyhow::Result<Vec<ReleaseMergePlan>> {
    let mut winner = tracklists.get(db, winner)?.clone();
    let mut plans = Vec::with_capacity(losers.len());
    for &loser in losers {
        let tracks = tracklists.get(db, loser)?.clone();
        let plan = super::plan(&winner, &tracks, Mode::Manual)
            .expect("a merge a user asks for always has a plan");
        plans.push(ReleaseMergePlan {
            loser_id: public_id(db, loser)?,
            folded_tracks: plan
                .folds
                .iter()
                .map(|fold| {
                    Ok(FoldedTrack {
                        track_id: public_id(db, fold.kept)?,
                        folded_track_id: public_id(db, fold.absorbed)?,
                        disc: fold.disc,
                        track: fold.track,
                    })
                })
                .collect::<anyhow::Result<_>>()?,
            moved_discs: plan
                .discs
                .iter()
                .map(|moved| MovedDisc {
                    from: moved.from,
                    to: moved.to,
                    new: moved.new,
                })
                .collect(),
            kept_apart: plan
                .apart
                .iter()
                .map(|&(disc, track)| TrackPosition { disc, track })
                .collect(),
        });
        winner = super::combined(winner, tracks, &plan);
    }
    Ok(plans)
}

fn public_id(db: &impl DbAccess, entity: DbId) -> anyhow::Result<String> {
    lyra_db::lookup::find_id_by_db_id(db, entity)?
        .with_context(|| format!("entity {} is gone", entity.0))
}
