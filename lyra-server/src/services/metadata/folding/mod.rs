// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Copies of one track or release becoming one: a track holds every copy of itself as a source,
//! and a release every edition copy of its tracks. Automatic merging takes only uncontested
//! evidence; what it declines becomes a suggestion a user can apply or dismiss.

mod links;
mod plan;
mod preview;
mod releases;
pub(crate) mod suggestions;
mod tracks;

pub(crate) use links::{
    Pairing,
    pair_linked,
    release_links,
};
pub(crate) use plan::{
    Declined,
    Mode,
    Tracklist,
    Tracklists,
    apply as apply_plan,
    combined,
    plan,
};
#[cfg(test)]
pub(crate) use preview::{
    FoldedTrack,
    MovedDisc,
};
pub(crate) use preview::{
    ReleaseMergePlan,
    release_merge_plans,
};
pub(crate) use releases::{
    merge_release_into_inside_tx,
    release_library_ids,
    select_release_merge_winner,
};
pub(crate) use tracks::{
    CopyError,
    merge_tracks,
    move_user_data,
    pin_primary,
    split_source,
};
