// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Copies of one track becoming one: a track holds every copy of itself as a source.

mod tracks;

pub(crate) use tracks::{
    merge_tracks,
    move_user_data,
};
