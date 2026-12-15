// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Track chains: ordered groups of tracks from one release that play together.
//!
//! A `Chain` node hangs off its release by an owned edge and reaches each
//! member track by an edge holding the member's 0-based [`POSITION_KEY`].

use crate::DbAccessMut;

use std::collections::{
    HashMap,
    HashSet,
};

use crate::nanoid;
use agdb::{
    CountComparison,
    DbElement,
    DbId,
    DbType,
    DbValue,
    QueryBuilder,
};

use super::DbAccess;
use super::NodeId;

const POSITION_KEY: &str = "chain_position";

#[derive(DbElement, Clone, Debug)]
pub struct Chain {
    pub db_id: Option<NodeId>,
    pub id: String,
}

/// A chain with its member tracks in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReleaseChain {
    pub id: String,
    pub track_db_ids: Vec<DbId>,
}

/// A track's place in its chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainLink {
    pub chain_db_id: DbId,
    pub chain_id: String,
    /// The release the chain hangs off.
    pub release_db_id: DbId,
    pub position: u64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ChainError {
    #[error("release not found")]
    ReleaseNotFound,
    #[error("a chain needs at least two tracks")]
    TooShort,
    #[error("track {} is listed more than once", .0.0)]
    DuplicateTrack(DbId),
    #[error("track {} is not on the release", .0.0)]
    TrackNotOnRelease(DbId),
    #[error("track {} is already in a chain on another release", .0.0)]
    ChainedElsewhere(DbId),
}

/// The release's chains, ordered by where their first track sits on the release.
pub fn get_for_release(
    db: &impl DbAccess,
    release_db_id: DbId,
) -> anyhow::Result<Vec<ReleaseChain>> {
    let chains = db
        .exec(
            QueryBuilder::select()
                .elements::<Chain>()
                .search()
                .from(release_db_id)
                .where_()
                .neighbor()
                .and()
                .key("db_element_id")
                .value("Chain")
                .query(),
        )?
        .elements;
    let mut release_chains = Vec::with_capacity(chains.len());
    for element in chains {
        let chain_db_id = element.id;
        let chain = Chain::from_db_element(element)?;
        release_chains.push(ReleaseChain {
            id: chain.id,
            track_db_ids: member_edges(db, chain_db_id)?
                .into_iter()
                .map(|member| member.track)
                .collect(),
        });
    }
    sort_chains(db, &mut release_chains)?;
    Ok(release_chains)
}

fn sort_chains(db: &impl DbAccess, release_chains: &mut [ReleaseChain]) -> anyhow::Result<()> {
    if release_chains.len() < 2 {
        return Ok(());
    }
    let first_tracks = release_chains
        .iter()
        .filter_map(|chain| chain.track_db_ids.first().copied())
        .collect::<Vec<_>>();
    let tracks = super::tracks::get_by_ids(db, &first_tracks)?;
    let place = |chain: &ReleaseChain| {
        let track = chain
            .track_db_ids
            .first()
            .and_then(|track_db_id| tracks.get(track_db_id));
        (
            track.and_then(|track| track.disc),
            track.and_then(|track| track.track),
        )
    };
    release_chains.sort_by(|left, right| {
        let (left_disc, left_track) = place(left);
        let (right_disc, right_track) = place(right);
        super::compare_option(&left_disc, &right_disc)
            .then_with(|| super::compare_option(&left_track, &right_track))
            .then_with(|| left.id.cmp(&right.id))
    });
    Ok(())
}

fn total_chains(db: &impl DbAccess) -> anyhow::Result<u64> {
    Ok(db
        .exec(
            QueryBuilder::select()
                .edge_count_from()
                .ids("chains")
                .query(),
        )?
        .result)
}

/// The chain place of each of `track_db_ids` that is chained.
pub fn links_for_tracks(
    db: &impl DbAccess,
    track_db_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, ChainLink>> {
    if track_db_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let count = total_chains(db)?;
    if count == 0 {
        return Ok(HashMap::new());
    }
    let wanted: HashSet<DbId> = track_db_ids.iter().copied().filter(|id| id.0 > 0).collect();
    let mut positions = Vec::new();
    // Walk the smaller side: incoming edges for a few tracks, or the chain collection
    // once for a catalog-sized request.
    if wanted.len() as u64 <= count {
        for track in wanted {
            let query = QueryBuilder::select()
                .search()
                .to(track)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .keys(POSITION_KEY)
                .query();
            let edges = match db.exec(query) {
                Err(error) if error.ty == agdb::DbErrorType::NotFound => continue,
                result => result?,
            };
            for edge in edges.elements {
                if let Some(position) = edge_position(&edge.values) {
                    positions.push((track, edge.from, position));
                }
            }
        }
    } else {
        let edges = db.exec(
            QueryBuilder::select()
                .search()
                .from("chains")
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(3))
                .and()
                .keys(POSITION_KEY)
                .query(),
        )?;
        for edge in edges.elements {
            if wanted.contains(&edge.to)
                && let Some(position) = edge_position(&edge.values)
            {
                positions.push((edge.to, edge.from, position));
            }
        }
    }
    if positions.is_empty() {
        return Ok(HashMap::new());
    }
    let chain_db_ids = super::dedup_positive_ids(
        &positions
            .iter()
            .map(|(_, chain, _)| *chain)
            .collect::<Vec<_>>(),
    );
    let mut releases = HashMap::new();
    for chain_db_id in &chain_db_ids {
        if let Some(release) =
            super::graph::inbound_neighbor_ids(db, *chain_db_id, "Release")?.first()
        {
            releases.insert(*chain_db_id, *release);
        }
    }
    let chains: HashMap<DbId, Chain> = super::graph::bulk_fetch_typed(db, chain_db_ids, "Chain")?;
    Ok(positions
        .into_iter()
        .filter_map(|(track_db_id, chain_db_id, position)| {
            let chain = chains.get(&chain_db_id)?;
            Some((
                track_db_id,
                ChainLink {
                    chain_db_id,
                    chain_id: chain.id.clone(),
                    release_db_id: *releases.get(&chain_db_id)?,
                    position,
                },
            ))
        })
        .collect())
}

/// Replace every chain on the release with `chains`, each a list of its
/// member tracks in order. An empty list clears the release's chains.
pub fn replace_for_release(
    db: &mut impl DbAccessMut,
    release_db_id: DbId,
    chains: &[Vec<DbId>],
) -> anyhow::Result<Result<Vec<ReleaseChain>, ChainError>> {
    if !super::graph::is_kind(db, release_db_id, "Release")? {
        return Ok(Err(ChainError::ReleaseNotFound));
    }
    let existing = super::graph::neighbor_ids(db, release_db_id, "Chain")?;
    if chains.is_empty() {
        remove_ids(db, &existing)?;
        return Ok(Ok(Vec::new()));
    }
    if let Err(error) = validate(db, release_db_id, &existing, chains)? {
        return Ok(Err(error));
    }
    remove_ids(db, &existing)?;

    let nodes = chains
        .iter()
        .map(|_| Chain {
            db_id: None,
            id: nanoid(),
        })
        .collect::<Vec<_>>();
    let ids = db
        .exec_mut(QueryBuilder::insert().elements(&nodes).query())?
        .ids();
    db.exec_mut(
        QueryBuilder::insert()
            .edges()
            .from("chains")
            .to(ids.as_slice())
            .query(),
    )?;
    db.exec_mut(
        QueryBuilder::insert()
            .edges()
            .from(release_db_id)
            .to(ids.as_slice())
            .values_uniform([("owned", 1).into()])
            .query(),
    )?;

    let mut from = Vec::new();
    let mut to = Vec::new();
    let mut positions = Vec::new();
    for (id, tracks) in ids.into_iter().zip(chains) {
        for (position, &track) in (0_u64..).zip(tracks) {
            from.push(id);
            to.push(track);
            positions.push(vec![(POSITION_KEY, position).into()]);
        }
    }
    db.exec_mut(
        QueryBuilder::insert()
            .edges()
            .from(from)
            .to(to)
            .values(positions)
            .query(),
    )?;
    let mut stored = nodes
        .into_iter()
        .zip(chains)
        .map(|(node, tracks)| ReleaseChain {
            id: node.id,
            track_db_ids: tracks.clone(),
        })
        .collect::<Vec<_>>();
    sort_chains(db, &mut stored)?;
    Ok(Ok(stored))
}

fn validate(
    db: &impl DbAccess,
    release_db_id: DbId,
    existing: &[DbId],
    chains: &[Vec<DbId>],
) -> anyhow::Result<Result<(), ChainError>> {
    let release_tracks: HashSet<DbId> = super::graph::neighbor_ids(db, release_db_id, "Track")?
        .into_iter()
        .collect();
    let has_other_chains = total_chains(db)? > existing.len() as u64;
    let release_chains: HashSet<DbId> = existing.iter().copied().collect();
    let mut seen = HashSet::new();
    for track_db_ids in chains {
        if track_db_ids.len() < 2 {
            return Ok(Err(ChainError::TooShort));
        }
        for &track_db_id in track_db_ids {
            if !seen.insert(track_db_id) {
                return Ok(Err(ChainError::DuplicateTrack(track_db_id)));
            }
            if !release_tracks.contains(&track_db_id) {
                return Ok(Err(ChainError::TrackNotOnRelease(track_db_id)));
            }
            if has_other_chains
                && super::graph::inbound_neighbor_ids(db, track_db_id, "Chain")?
                    .iter()
                    .any(|chain_db_id| !release_chains.contains(chain_db_id))
            {
                return Ok(Err(ChainError::ChainedElsewhere(track_db_id)));
            }
        }
    }
    Ok(Ok(()))
}

/// Hand every chain the `from` release owns to the `to` release, members and places unchanged,
/// for a merge that moves all of `from`'s tracks to `to`.
pub fn move_release_chains(
    db: &mut impl DbAccessMut,
    from_release_db_id: DbId,
    to_release_db_id: DbId,
) -> anyhow::Result<()> {
    for chain_db_id in super::graph::neighbor_ids(db, from_release_db_id, "Chain")? {
        super::graph::remove_edges_between(db, from_release_db_id, chain_db_id)?;
        super::graph::ensure_owned_edge(db, to_release_db_id, chain_db_id)?;
    }
    Ok(())
}

/// Remove the chains the track belongs to on the release it is leaving.
pub(crate) fn remove_for_departing_track(
    db: &mut impl DbAccessMut,
    release_db_id: DbId,
    track_db_id: DbId,
) -> anyhow::Result<()> {
    let owned: HashSet<DbId> = super::graph::neighbor_ids(db, release_db_id, "Chain")?
        .into_iter()
        .collect();
    let departing = super::graph::inbound_neighbor_ids(db, track_db_id, "Chain")?
        .into_iter()
        .filter(|chain_db_id| owned.contains(chain_db_id))
        .collect::<Vec<_>>();
    remove_ids(db, &departing)
}

/// Hands `from`'s place in its chains to `to`, and drops `to`'s own places, renumbering what
/// remains; a chain left with fewer than two tracks goes.
pub fn hand_over(db: &mut impl DbAccessMut, from: DbId, to: DbId) -> anyhow::Result<()> {
    let mut chain_db_ids = super::graph::inbound_neighbor_ids(db, to, "Chain")?;
    chain_db_ids.extend(super::graph::inbound_neighbor_ids(db, from, "Chain")?);
    chain_db_ids.sort_unstable();
    chain_db_ids.dedup();
    for chain_db_id in chain_db_ids {
        update_members(db, chain_db_id, to, Some(from))?;
    }
    Ok(())
}

/// Takes `track` out of its chains, renumbering what remains; a chain left with fewer than two
/// tracks goes.
pub fn leave(db: &mut impl DbAccessMut, track: DbId) -> anyhow::Result<()> {
    for chain_db_id in super::graph::inbound_neighbor_ids(db, track, "Chain")? {
        update_members(db, chain_db_id, track, None)?;
    }
    Ok(())
}

/// Remove the track's old place and optionally give it another track's place.
fn update_members(
    db: &mut impl DbAccessMut,
    chain: DbId,
    track: DbId,
    replace: Option<DbId>,
) -> anyhow::Result<()> {
    let members = member_edges(db, chain)?;
    let mut remove = Vec::new();
    let mut changed = Vec::new();
    let mut positions = Vec::new();
    let mut insert = None;
    let mut position = 0_u64;
    for member in members {
        if member.track == track {
            remove.push(member.edge);
            continue;
        }
        if Some(member.track) == replace {
            remove.push(member.edge);
            insert = Some(position);
        } else if member.position != position {
            changed.push(member.edge);
            positions.push(vec![(POSITION_KEY, position).into()]);
        }
        position += 1;
    }
    if position < 2 {
        return remove_ids(db, &[chain]);
    }
    if !remove.is_empty() {
        db.exec_mut(QueryBuilder::remove().ids(remove).query())?;
    }
    if let Some(position) = insert {
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(chain)
                .to(track)
                .values_uniform([(POSITION_KEY, position).into()])
                .query(),
        )?;
    }
    if !changed.is_empty() {
        db.exec_mut(
            QueryBuilder::insert()
                .values(positions)
                .ids(changed)
                .query(),
        )?;
    }
    Ok(())
}

/// Remove the chains owned by, or holding, a node that is about to be deleted.
pub(crate) fn remove_for_entity(db: &mut impl DbAccessMut, node_db_id: DbId) -> anyhow::Result<()> {
    let mut chain_db_ids = super::graph::neighbor_ids(db, node_db_id, "Chain")?;
    chain_db_ids.extend(super::graph::inbound_neighbor_ids(db, node_db_id, "Chain")?);
    remove_ids(db, &chain_db_ids)
}

fn remove_ids(db: &mut impl DbAccessMut, chain_db_ids: &[DbId]) -> anyhow::Result<()> {
    if !chain_db_ids.is_empty() {
        db.exec_mut(QueryBuilder::remove().ids(chain_db_ids).query())?;
    }
    Ok(())
}

struct Member {
    edge: DbId,
    track: DbId,
    position: u64,
}

fn member_edges(db: &impl DbAccess, chain_db_id: DbId) -> anyhow::Result<Vec<Member>> {
    let mut members = db
        .exec(
            QueryBuilder::select()
                .search()
                .from(chain_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .keys(POSITION_KEY)
                .query(),
        )?
        .elements
        .into_iter()
        .filter_map(|edge| {
            Some(Member {
                edge: edge.id,
                track: edge.to,
                position: edge_position(&edge.values)?,
            })
        })
        .collect::<Vec<_>>();
    members.sort_unstable_by_key(|member| member.position);
    Ok(members)
}

fn edge_position(values: &[agdb::DbKeyValue]) -> Option<u64> {
    values.iter().find_map(|kv| match (&kv.key, &kv.value) {
        (DbValue::String(key), DbValue::U64(position)) if key == POSITION_KEY => Some(*position),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{
        insert_release,
        insert_track,
    };
    use crate::test_db::new_test_db;

    struct Urn {
        release: DbId,
        tracks: Vec<DbId>,
    }

    fn release_with_tracks(
        db: &mut impl DbAccessMut,
        title: &str,
        count: u32,
    ) -> anyhow::Result<Urn> {
        let release = insert_release(db, title)?;
        let mut tracks = Vec::new();
        for number in 1..=count {
            let track_db_id = insert_track(db, &format!("{title} {number}"))?;
            let mut track = crate::tracks::get_by_id(db, track_db_id)?.expect("track");
            track.disc = Some(1);
            track.track = Some(number);
            crate::tracks::update(db, &track)?;
            crate::releases::link_track(db, release, track_db_id)?;
            tracks.push(track_db_id);
        }
        Ok(Urn { release, tracks })
    }

    fn members(chains: &[ReleaseChain]) -> Vec<Vec<DbId>> {
        chains
            .iter()
            .map(|chain| chain.track_db_ids.clone())
            .collect()
    }

    fn chain_count(db: &impl DbAccess) -> anyhow::Result<usize> {
        Ok(crate::graph::neighbor_ids(db, "chains", "Chain")?.len())
    }

    #[test]
    fn handing_over_within_one_chain_keeps_it_valid() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 4)?;
        let t = &urn.tracks;
        replace_for_release(&mut db, urn.release, &[vec![t[0], t[1], t[2], t[3]]])??;

        // t[1] takes t[3]'s place and leaves its own.
        db.transaction_mut(|tx| hand_over(tx, t[3], t[1]))?;
        let _ = crate::releases::unlink_track(&mut db, urn.release, t[3])?;
        assert_eq!(
            members(&get_for_release(&db, urn.release)?),
            vec![vec![t[0], t[2], t[1]]]
        );
        assert_eq!(links_for_tracks(&db, &[t[1]])?[&t[1]].position, 2);

        // A chain left with one track goes.
        let pair = release_with_tracks(&mut db, "Pair", 2)?;
        let p = &pair.tracks;
        replace_for_release(&mut db, pair.release, &[vec![p[0], p[1]]])??;
        db.transaction_mut(|tx| hand_over(tx, p[1], p[0]))?;
        assert!(get_for_release(&db, pair.release)?.is_empty());
        Ok(())
    }

    #[test]
    fn handing_over_takes_the_place_in_another_chain() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let old = release_with_tracks(&mut db, "Old", 3)?;
        let new = release_with_tracks(&mut db, "New", 2)?;
        replace_for_release(&mut db, old.release, std::slice::from_ref(&old.tracks))??;
        replace_for_release(&mut db, new.release, std::slice::from_ref(&new.tracks))??;

        db.transaction_mut(|tx| hand_over(tx, new.tracks[1], old.tracks[0]))?;
        assert_eq!(
            members(&get_for_release(&db, old.release)?),
            vec![vec![old.tracks[1], old.tracks[2]]]
        );
        let links = links_for_tracks(&db, &[old.tracks[0]])?;
        assert_eq!(links[&old.tracks[0]].position, 1);
        assert_eq!(links[&old.tracks[0]].release_db_id, new.release);
        Ok(())
    }

    #[test]
    fn chains_read_back_in_member_and_release_order() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 6)?;
        let t = &urn.tracks;

        let stored =
            replace_for_release(&mut db, urn.release, &[vec![t[5], t[4]], vec![t[1], t[2]]])??;

        assert_eq!(members(&stored), vec![vec![t[1], t[2]], vec![t[5], t[4]]]);
        assert_eq!(get_for_release(&db, urn.release)?, stored);
        let links = links_for_tracks(&db, &[t[0], t[2], t[5]])?;
        assert_eq!(links.len(), 2);
        assert_eq!(links[&t[2]].position, 1);
        assert_eq!(links[&t[2]].chain_id, stored[0].id);
        assert_eq!(links[&t[5]].position, 0);
        assert_eq!(links[&t[5]].chain_id, stored[1].id);
        Ok(())
    }

    #[test]
    fn individual_and_bulk_lookups_agree_after_replacement() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 7)?;
        let t = &urn.tracks;
        let pairs = vec![vec![t[5], t[1]], vec![t[0], t[3]], vec![t[2], t[4]]];
        let stored = replace_for_release(&mut db, urn.release, &pairs)??;
        assert_eq!(get_for_release(&db, urn.release)?, stored);
        let all = links_for_tracks(&db, t)?;
        assert_eq!(all.len(), 6);
        for chain in &stored {
            let pair = &chain.track_db_ids;
            let links = links_for_tracks(&db, &[pair[0], pair[1], pair[0]])?;
            assert_eq!(links.len(), 2);
            for (position, track) in (0_u64..).zip(pair) {
                assert_eq!(links[track], all[track]);
                assert_eq!(links[track].position, position);
                assert_eq!(links[track].chain_id, chain.id);
                assert_eq!(links[track].release_db_id, urn.release);
            }
        }
        assert!(links_for_tracks(&db, &[t[6], DbId(i64::MAX)])?.is_empty());
        Ok(())
    }

    #[test]
    fn leaving_a_chain_renumbers_only_the_remaining_members_in_order() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 5)?;
        let t = &urn.tracks;
        let stored = replace_for_release(&mut db, urn.release, std::slice::from_ref(t))??;
        db.transaction_mut(|tx| leave(tx, t[1]))?;
        let links = links_for_tracks(&db, t)?;
        assert_eq!(links.len(), 4);
        for (position, track) in (0_u64..).zip([t[0], t[2], t[3], t[4]]) {
            assert_eq!(links[&track].position, position);
            assert_eq!(links[&track].chain_id, stored[0].id);
        }
        assert!(!links.contains_key(&t[1]));
        Ok(())
    }

    #[test]
    fn replacing_swaps_the_whole_set_and_an_empty_set_clears_it() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 4)?;
        let t = &urn.tracks;
        replace_for_release(&mut db, urn.release, &[vec![t[0], t[1]]])??;

        let second = replace_for_release(&mut db, urn.release, &[vec![t[1], t[2], t[3]]])??;
        assert_eq!(members(&second), vec![vec![t[1], t[2], t[3]]]);
        assert_eq!(chain_count(&db)?, 1);
        assert!(!links_for_tracks(&db, &[t[0]])?.contains_key(&t[0]));

        assert!(replace_for_release(&mut db, urn.release, &[])??.is_empty());
        assert!(get_for_release(&db, urn.release)?.is_empty());
        assert_eq!(chain_count(&db)?, 0);
        Ok(())
    }

    #[test]
    fn invalid_sets_are_rejected_and_keep_the_stored_chains() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 4)?;
        let other = release_with_tracks(&mut db, "Other", 1)?;
        let t = &urn.tracks;
        let stored = replace_for_release(&mut db, urn.release, &[vec![t[0], t[1]]])??;

        let cases = [
            (vec![vec![t[2]]], ChainError::TooShort),
            (vec![vec![t[2], t[2]]], ChainError::DuplicateTrack(t[2])),
            (
                vec![vec![t[0], t[1]], vec![t[1], t[2]]],
                ChainError::DuplicateTrack(t[1]),
            ),
            (
                vec![vec![t[2], other.tracks[0]]],
                ChainError::TrackNotOnRelease(other.tracks[0]),
            ),
        ];
        for (chains, expected) in cases {
            assert_eq!(
                replace_for_release(&mut db, urn.release, &chains)?,
                Err(expected)
            );
            assert_eq!(get_for_release(&db, urn.release)?, stored);
        }
        assert_eq!(
            replace_for_release(&mut db, t[0], &[])?,
            Err(ChainError::ReleaseNotFound)
        );
        Ok(())
    }

    #[test]
    fn a_track_chained_on_one_release_cannot_join_a_chain_on_another() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 2)?;
        let other = release_with_tracks(&mut db, "Urn (Deluxe)", 1)?;
        let t = &urn.tracks;
        crate::releases::link_track(&mut db, other.release, t[1])?;
        let stored = replace_for_release(&mut db, urn.release, std::slice::from_ref(t))??;

        assert_eq!(
            replace_for_release(&mut db, other.release, &[vec![other.tracks[0], t[1]]])?,
            Err(ChainError::ChainedElsewhere(t[1]))
        );
        assert_eq!(get_for_release(&db, urn.release)?, stored);
        assert!(get_for_release(&db, other.release)?.is_empty());
        Ok(())
    }

    #[test]
    fn deleting_a_member_removes_its_whole_chain() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 5)?;
        let t = &urn.tracks;
        replace_for_release(
            &mut db,
            urn.release,
            &[vec![t[0], t[1], t[2]], vec![t[3], t[4]]],
        )??;

        crate::metadata::cascade_remove_entities(&mut db, &[t[1]])?;

        assert_eq!(chain_count(&db)?, 1);
        assert_eq!(
            members(&get_for_release(&db, urn.release)?),
            vec![vec![t[3], t[4]]]
        );
        assert!(links_for_tracks(&db, &[t[0], t[2]])?.is_empty());
        Ok(())
    }

    #[test]
    fn a_member_leaving_the_release_removes_its_whole_chain() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 4)?;
        let other = release_with_tracks(&mut db, "Other", 0)?;
        let t = &urn.tracks;
        replace_for_release(&mut db, urn.release, &[vec![t[0], t[1]], vec![t[2], t[3]]])??;

        let _ = crate::releases::replace_track_release(&mut db, other.release, t[1])?;
        assert_eq!(
            members(&get_for_release(&db, urn.release)?),
            vec![vec![t[2], t[3]]]
        );

        let _ = crate::releases::unlink_track(&mut db, urn.release, t[3])?;
        assert!(get_for_release(&db, urn.release)?.is_empty());
        assert!(links_for_tracks(&db, t)?.is_empty());
        Ok(())
    }

    #[test]
    fn keeping_a_member_on_its_release_keeps_the_chain() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 2)?;
        let t = &urn.tracks;
        let stored = replace_for_release(&mut db, urn.release, std::slice::from_ref(t))??;

        let _ = crate::releases::replace_track_release(&mut db, urn.release, t[0])?;
        crate::releases::link_track(&mut db, urn.release, t[1])?;

        assert_eq!(get_for_release(&db, urn.release)?, stored);
        Ok(())
    }

    #[test]
    fn moved_chains_keep_their_members_and_places_on_the_new_release() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let disc_two = release_with_tracks(&mut db, "Urn (Disc 2)", 3)?;
        let urn = release_with_tracks(&mut db, "Urn", 2)?;
        let t = &disc_two.tracks;
        let own = replace_for_release(&mut db, urn.release, std::slice::from_ref(&urn.tracks))??;
        let moving = replace_for_release(&mut db, disc_two.release, &[vec![t[2], t[0]]])??;

        for &track in t {
            crate::releases::link_track(&mut db, urn.release, track)?;
        }
        move_release_chains(&mut db, disc_two.release, urn.release)?;
        for &track in t {
            let _ = crate::releases::unlink_track(&mut db, disc_two.release, track)?;
        }

        assert!(get_for_release(&db, disc_two.release)?.is_empty());
        let stored = get_for_release(&db, urn.release)?;
        assert_eq!(stored.len(), 2);
        assert!(stored.contains(&own[0]));
        assert!(stored.contains(&moving[0]));
        assert_eq!(chain_count(&db)?, 2);
        let links = links_for_tracks(&db, t)?;
        assert_eq!(links[&t[2]].position, 0);
        assert_eq!(links[&t[0]].position, 1);
        Ok(())
    }

    #[test]
    fn deleting_a_release_removes_its_chains() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let urn = release_with_tracks(&mut db, "Urn", 2)?;
        replace_for_release(&mut db, urn.release, std::slice::from_ref(&urn.tracks))??;

        crate::metadata::cascade_remove_entities(&mut db, &[urn.release])?;

        assert_eq!(chain_count(&db)?, 0);
        assert!(links_for_tracks(&db, &urn.tracks)?.is_empty());
        Ok(())
    }
}
