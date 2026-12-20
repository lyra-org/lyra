// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Removing a name an artist kept from a merged duplicate, under a merge's access rule: every
//! library's scans see where the name routes.

use lyra_db::DbAccessMut;

use agdb::DbId;
use lyra_db::DbAccess;

use super::{
    ChangeContext,
    ChangeError,
};

fn alias_owner(
    db: &impl DbAccess,
    context: &ChangeContext,
    artist_id: &str,
) -> Result<DbId, ChangeError> {
    let (artist, libraries) = context.reached(db, artist_id)?;
    if lyra_db::graph::element_kind(db, artist)?.as_deref() != Some("Artist") {
        return Err(ChangeError::entity_not_found(artist_id));
    }
    context.require_every_library(&libraries)?;
    context.check_runs(&libraries)?;
    Ok(artist)
}

fn alias_not_found(name: &str) -> ChangeError {
    ChangeError::NotFound(format!("No scan alias: {name}"))
}

pub(super) fn preview_remove(
    db: &impl DbAccess,
    context: &ChangeContext,
    artist_id: &str,
    name: &str,
) -> Result<(), ChangeError> {
    let artist = alias_owner(db, context, artist_id)?;
    let held = lyra_db::artists::get_by_id(db, artist)?
        .ok_or_else(|| anyhow::anyhow!("artist {} missing", artist.0))?
        .scan_aliases
        .iter()
        .any(|alias| alias == name);
    if held {
        Ok(())
    } else {
        Err(alias_not_found(name))
    }
}

/// Removes a scan alias, so a wrong merge stops routing the name to the artist.
pub(super) fn apply_remove(
    t: &mut impl DbAccessMut,
    context: &ChangeContext,
    artist_id: &str,
    name: &str,
) -> Result<(), ChangeError> {
    let artist = alias_owner(t, context, artist_id)?;
    if lyra_db::artists::remove_scan_alias(t, artist, name)? {
        Ok(())
    } else {
        Err(alias_not_found(name))
    }
}
