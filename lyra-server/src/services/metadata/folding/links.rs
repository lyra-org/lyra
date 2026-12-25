// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The IDs that say releases are one, and how automatic merging pairs the releases they link.

use lyra_db::DbAccess;

use std::collections::{
    BTreeMap,
    BTreeSet,
    HashSet,
};

use agdb::DbId;

use super::release_library_ids;
use crate::services::metadata::id_links::{
    DeclaredIds,
    LinkedComponent,
    LinkedIds,
};

/// The ID type a release's barcode links and separates releases by, which no provider declares.
pub(crate) const BARCODE_ID_TYPE: &str = "barcode";

/// Whether a loser paired with the winner merged into it.
pub(crate) enum Pairing {
    Merged,
    Apart,
}

/// How `loser` links to `group`, releases that are one: `None` when they share no ID of
/// `component`, else whether they share only a barcode.
fn link(
    linked: &LinkedIds,
    component: &LinkedComponent<'_>,
    group: &[DbId],
    loser: DbId,
) -> Option<bool> {
    let mut shared = linked.shared(&component.keys, group, loser).peekable();
    shared.peek()?;
    Some(shared.all(|key| key.provider_id.is_empty() && key.id_type == BARCODE_ID_TYPE))
}

/// Pairs the releases of one linked component in `db` as automatic merging does. The winner
/// `winner_of` picks pairs with each release its IDs link it to directly and no value of `linked`
/// separates from it, `pair` telling whether they merge, given the winner and the releases merged
/// into it so far, and whether only their barcode links them. A release that merges brings its
/// IDs, so the ones left try again, until none merges. The releases left apart pair among
/// themselves in turn: copies of one edition stay linked to another edition sharing their barcode.
pub(crate) fn pair_linked<D>(
    db: &mut D,
    component: &LinkedComponent<'_>,
    linked: &LinkedIds,
    winner_of: impl Fn(&D, &[DbId]) -> anyhow::Result<DbId>,
    mut pair: impl FnMut(&mut D, &[DbId], DbId, bool) -> anyhow::Result<Pairing>,
) -> anyhow::Result<()> {
    let mut remaining = component.ids.clone();
    while remaining.len() > 1 {
        let winner = winner_of(db, &remaining)?;
        let mut group = vec![winner];
        let mut pending: Vec<DbId> = remaining.into_iter().filter(|&id| id != winner).collect();
        loop {
            let mut merged = false;
            let mut left = Vec::new();
            for loser in pending {
                let barcode_only = link(linked, component, &group, loser)
                    .filter(|_| !linked.conflict(&group, loser));
                let Some(barcode_only) = barcode_only else {
                    left.push(loser);
                    continue;
                };
                match pair(db, &group, loser, barcode_only)? {
                    Pairing::Merged => {
                        group.push(loser);
                        merged = true;
                    }
                    Pairing::Apart => left.push(loser),
                }
            }
            pending = left;
            if !merged {
                break;
            }
        }
        remaining = pending;
    }
    Ok(())
}

/// Reads the IDs of the library's releases, by the sets of libraries holding them, as releases
/// merge only within one set: the values of the ID types `declared` unique to a release, which
/// link when their provider is in `provider_scope`, and barcodes, which always link. Values of any
/// provider keep releases apart.
pub(crate) fn release_links(
    db: &impl DbAccess,
    library_db_id: DbId,
    declared: &DeclaredIds,
    provider_scope: Option<&HashSet<String>>,
) -> anyhow::Result<BTreeMap<BTreeSet<String>, LinkedIds>> {
    let mut links: BTreeMap<BTreeSet<String>, LinkedIds> = BTreeMap::new();
    for release in lyra_db::releases::get_direct(db, library_db_id)? {
        let Some(release_db_id) = release.db_id.map(Into::into) else {
            continue;
        };
        let external_ids = lyra_db::external_ids::get_for_entity(db, release_db_id)?;
        let aliases = lyra_db::external_ids::get_aliases_for_entity(db, release_db_id)?;
        let barcode = release
            .barcode
            .as_deref()
            .and_then(lyra_metadata::normalize_barcode);
        if external_ids.is_empty() && aliases.is_empty() && barcode.is_none() {
            continue;
        }
        let linked = links
            .entry(release_library_ids(db, release_db_id)?)
            .or_default();
        let in_scope =
            |provider_id: &str| provider_scope.is_none_or(|scope| scope.contains(provider_id));
        for external_id in external_ids {
            let in_scope = in_scope(&external_id.provider_id);
            linked.add_external_id(release_db_id, &external_id, declared, in_scope);
        }
        for alias in aliases {
            let in_scope = in_scope(&alias.provider_id);
            linked.add_alias(release_db_id, &alias, declared, in_scope);
        }
        if let Some(barcode) = barcode {
            linked.add(
                release_db_id,
                "",
                BARCODE_ID_TYPE,
                &barcode,
                lyra_db::IdSource::Resolved,
                true,
            );
        }
    }
    Ok(links)
}
