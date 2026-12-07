// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::collections::HashMap;

use agdb::{
    CountComparison,
    DbAny,
    DbAnyTransactionMut,
    DbElement,
    DbId,
    DbValue,
    QueryBuilder,
};

use crate::nanoid;
use crate::roots::MEMBERS;
use serde::Serialize;

use super::DbAccess;
use super::NodeId;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(DbElement, Serialize, Clone, Debug)]
pub struct Playlist {
    #[serde(skip)]
    pub db_id: Option<NodeId>,
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub is_public: Option<bool>,
    pub created_at_ms: Option<u64>,
    pub updated_at_ms: Option<u64>,
    /// Raised by every change to the playlist or its entries, from [`FIRST_REVISION`].
    pub revision: u64,
    /// The client's `request_id` of the create that made the playlist.
    #[serde(skip)]
    pub created_request_id: Option<String>,
}

/// The revision a playlist is created at.
pub const FIRST_REVISION: u64 = 1;

const REVISION_KEY: &str = "revision";
const CREATED_REQUEST_ID_KEY: &str = "created_request_id";
/// The entry edge key holding the client's `request_id` of the add that made the entry.
const REQUEST_ID_KEY: &str = "request_id";
/// The entry edge key holding the playlist's revision after the add that made the entry.
const REQUEST_REVISION_KEY: &str = "request_revision";

#[derive(Debug, Clone)]
pub struct PlaylistTrack {
    pub edge_id: DbId,
    pub entry_id: String,
    pub position: u64,
}

/// The entries an add with a `request_id` made that the playlist still holds.
#[derive(Debug, Clone)]
pub struct AddedByRequest {
    /// The playlist's revision after that add.
    pub revision: u64,
    pub entries: Vec<PlaylistTrack>,
}

/// The `request_id` of an add, kept on each entry it makes with the revision it produced.
#[derive(Clone, Copy)]
struct EntryRequest<'a> {
    request_id: &'a str,
    revision: u64,
}

#[cfg(any(test, feature = "testing"))]
pub fn create(db: &mut DbAny, playlist: &Playlist, owner_db_id: DbId) -> anyhow::Result<DbId> {
    db.transaction_mut(|t| create_in_transaction(t, playlist, owner_db_id, &[]))
}

/// Creates the playlist at [`FIRST_REVISION`], whatever `playlist` holds, with `track_db_ids` as
/// its entries.
pub fn create_in_transaction(
    t: &mut DbAnyTransactionMut<'_>,
    playlist: &Playlist,
    owner_db_id: DbId,
    track_db_ids: &[DbId],
) -> anyhow::Result<DbId> {
    let playlist = Playlist {
        db_id: None,
        revision: FIRST_REVISION,
        ..playlist.clone()
    };
    let playlist_db_id = t
        .exec_mut(QueryBuilder::insert().element(&playlist).query())?
        .ids()[0];

    // Edge from "playlists" collection to this playlist node
    t.exec_mut(
        QueryBuilder::insert()
            .edges()
            .from("playlists")
            .to(playlist_db_id)
            .query(),
    )?;

    // Ownership edge from playlist to user, tagged with ("owner", 1)
    let owner_edge = t
        .exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(playlist_db_id)
                .to(owner_db_id)
                .query(),
        )?
        .ids()[0];
    t.exec_mut(
        QueryBuilder::insert()
            .values_uniform([("owner", 1).into()])
            .ids(owner_edge)
            .query(),
    )?;
    insert_entries(t, playlist_db_id, track_db_ids, 0, None)?;

    Ok(playlist_db_id)
}

pub fn get(db: &DbAny) -> anyhow::Result<Vec<Playlist>> {
    let playlists: Vec<Playlist> = db
        .exec(
            QueryBuilder::select()
                .elements::<Playlist>()
                .search()
                .from("playlists")
                .where_()
                .distance(MEMBERS)
                .query(),
        )?
        .try_into()?;

    Ok(playlists)
}

pub fn get_by_user(db: &DbAny, user_db_id: DbId) -> anyhow::Result<Vec<Playlist>> {
    let mut playlists = Vec::new();
    for playlist_db_id in owned_ids(db, user_db_id)? {
        if let Some(playlist) = get_by_id(db, playlist_db_id)? {
            playlists.push(playlist);
        }
    }
    Ok(playlists)
}

/// The playlists the user owns, read from the owner edges reaching the user without hydrating
/// the playlists. Other kinds own their nodes through the same edge key, so only the playlists
/// among the owned nodes count.
pub fn owned_ids(db: &impl DbAccess, user_db_id: DbId) -> anyhow::Result<Vec<DbId>> {
    let owned = db
        .exec(
            QueryBuilder::select()
                .search()
                .to(user_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .keys("owner")
                .end_where()
                .query(),
        )?
        .elements
        .iter()
        .map(|element| element.from)
        .collect::<Vec<_>>();
    super::graph::existing_ids(db, &owned, "Playlist")
}

/// The user's playlist a create with `request_id` made.
pub fn find_created_by_request_id(
    db: &impl DbAccess,
    user_db_id: DbId,
    request_id: &str,
) -> anyhow::Result<Option<DbId>> {
    let owned = owned_ids(db, user_db_id)?;
    Ok(
        super::graph::select_fields(db, &owned, &[CREATED_REQUEST_ID_KEY])?
            .into_iter()
            .find_map(|(playlist_db_id, fields)| {
                (fields.text(CREATED_REQUEST_ID_KEY) == Some(request_id)).then_some(playlist_db_id)
            }),
    )
}

pub fn get_by_id(
    db: &impl super::DbAccess,
    playlist_db_id: DbId,
) -> anyhow::Result<Option<Playlist>> {
    super::graph::fetch_typed_by_id(db, playlist_db_id, "Playlist")
}

/// Atomically aligns the stored row to `playlist`, raising the stored revision, and returns the
/// new revision.
pub fn update(db: &mut DbAny, playlist: &Playlist) -> anyhow::Result<u64> {
    db.transaction_mut(|t| update_in_transaction(t, playlist))
}

/// [`update`] inside the caller's transaction. `playlist.revision` is ignored.
pub fn update_in_transaction(
    db: &mut DbAnyTransactionMut<'_>,
    playlist: &Playlist,
) -> anyhow::Result<u64> {
    let playlist_db_id = playlist
        .db_id
        .clone()
        .map(DbId::from)
        .ok_or_else(|| anyhow::anyhow!("playlist update missing db_id"))?;
    let playlist = Playlist {
        revision: next_revision(db, playlist_db_id)?,
        ..playlist.clone()
    };
    write_fields(db, playlist_db_id, &playlist)?;
    Ok(playlist.revision)
}

/// Makes `playlist` the stored row, its fields as given and `track_db_ids` its entries, in order
/// and with repeats, as one change, and returns the new revision. `playlist.revision` is ignored.
pub fn replace_in_transaction(
    db: &mut DbAnyTransactionMut<'_>,
    playlist: &Playlist,
    track_db_ids: &[DbId],
) -> anyhow::Result<u64> {
    let playlist_db_id = playlist
        .db_id
        .clone()
        .map(DbId::from)
        .ok_or_else(|| anyhow::anyhow!("playlist replace missing db_id"))?;
    let playlist = Playlist {
        revision: next_revision(db, playlist_db_id)?,
        ..playlist.clone()
    };
    write_fields(db, playlist_db_id, &playlist)?;
    let edge_ids = stored_entries(db, playlist_db_id)?
        .into_iter()
        .map(|entry| entry.edge_id)
        .collect::<Vec<_>>();
    remove_entries(db, playlist_db_id, &edge_ids)?;
    insert_entries(db, playlist_db_id, track_db_ids, 0, None)?;
    Ok(playlist.revision)
}

/// The playlist's stored revision.
pub fn revision(db: &impl DbAccess, playlist_db_id: DbId) -> anyhow::Result<u64> {
    let element = db
        .exec(
            QueryBuilder::select()
                .values([REVISION_KEY])
                .ids(playlist_db_id)
                .query(),
        )?
        .elements
        .into_iter()
        .next()
        .ok_or_else(|| anyhow::anyhow!("playlist {} is missing", playlist_db_id.0))?;
    element
        .values
        .first()
        .map(|kv| kv.value.to_u64())
        .transpose()?
        .ok_or_else(|| anyhow::anyhow!("playlist {} has no revision", playlist_db_id.0))
}

fn next_revision(db: &impl DbAccess, playlist_db_id: DbId) -> anyhow::Result<u64> {
    Ok(revision(db, playlist_db_id)?.saturating_add(1))
}

/// Raises the playlist's revision by one, saturating, and returns the new revision.
pub(crate) fn bump_revision(db: &mut impl DbAccess, playlist_db_id: DbId) -> anyhow::Result<u64> {
    let revision = next_revision(db, playlist_db_id)?;
    db.exec_mut(
        QueryBuilder::insert()
            .values_uniform([(REVISION_KEY, revision).into()])
            .ids(playlist_db_id)
            .query(),
    )?;
    Ok(revision)
}

/// Raises by one the revision of each of these that is a playlist, however often it is listed.
pub(crate) fn bump_revisions(db: &mut impl DbAccess, ids: &[DbId]) -> anyhow::Result<()> {
    for playlist_db_id in
        super::graph::existing_ids(db, &super::dedup_positive_ids(ids), "Playlist")?
    {
        bump_revision(db, playlist_db_id)?;
    }
    Ok(())
}

fn write_fields(
    db: &mut DbAnyTransactionMut<'_>,
    playlist_db_id: DbId,
    playlist: &Playlist,
) -> anyhow::Result<()> {
    super::replace_element_in_transaction(
        db,
        playlist_db_id,
        [
            ("description", playlist.description.is_none()),
            ("is_public", playlist.is_public.is_none()),
            ("created_at_ms", playlist.created_at_ms.is_none()),
            ("updated_at_ms", playlist.updated_at_ms.is_none()),
            ("created_request_id", playlist.created_request_id.is_none()),
        ],
        playlist,
    )
}

/// Deletes the playlist and detaches its covers, listing the files of those no other owner
/// shares for discarding.
pub fn delete(db: &mut DbAny, playlist_db_id: DbId) -> anyhow::Result<()> {
    db.transaction_mut(|t| {
        super::favorites::remove_inbound_for_target(t, playlist_db_id)?;
        super::covers::display::remove_playlist_cover_profile(t, playlist_db_id)?;
        super::covers::remove_all(t, playlist_db_id)?;
        t.exec_mut(QueryBuilder::remove().ids(playlist_db_id).query())?;
        Ok(())
    })
}

pub fn get_owner(db: &impl super::DbAccess, playlist_db_id: DbId) -> anyhow::Result<Option<DbId>> {
    let result = db.exec(
        QueryBuilder::select()
            .search()
            .from(playlist_db_id)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .and()
            .key("owner")
            .value(agdb::DbValue::I64(1))
            .end_where()
            .query(),
    )?;

    for element in &result.elements {
        let to_id = element.to;
        if to_id.0 == 0 {
            continue;
        }
        if to_id.0 > 0 {
            return Ok(Some(to_id));
        }
    }

    Ok(None)
}

pub fn add_track(
    db: &mut impl DbAccess,
    playlist_db_id: DbId,
    track_db_id: DbId,
) -> anyhow::Result<PlaylistTrack> {
    add_tracks(db, playlist_db_id, &[track_db_id], None)?
        .pop()
        .ok_or_else(|| anyhow::anyhow!("adding a playlist entry inserted none"))
}

/// Add multiple tracks, returning a `PlaylistTrack` per track, and raises the revision unless
/// there are none. Each entry keeps `request_id`, which [`added_by_request`] finds it by.
pub fn add_tracks(
    db: &mut impl DbAccess,
    playlist_db_id: DbId,
    track_db_ids: &[DbId],
    request_id: Option<&str>,
) -> anyhow::Result<Vec<PlaylistTrack>> {
    if track_db_ids.is_empty() {
        return Ok(Vec::new());
    }
    let request = entry_request(db, playlist_db_id, request_id)?;
    let stored = stored_entries(db, playlist_db_id)?;
    let next_stored = stored
        .iter()
        .map(|t| t.position.saturating_add(1))
        .max()
        .unwrap_or(0);
    let mut added = insert_entries(db, playlist_db_id, track_db_ids, next_stored, request)?;
    // Positions read as indexes, which a gap left by an older build may put behind the stored one.
    for (index, entry) in (stored.len() as u64..).zip(&mut added) {
        entry.position = index;
    }
    Ok(added)
}

/// Inserts `track_db_ids` in order at the 0-based `position`, clamped to the playlist's length,
/// renumbering every entry as [`move_track`] does. Returns a `PlaylistTrack` per track, and
/// raises the revision unless there are none. Each entry keeps `request_id`, as [`add_tracks`]
/// does.
pub fn insert_tracks(
    db: &mut impl DbAccess,
    playlist_db_id: DbId,
    track_db_ids: &[DbId],
    position: u64,
    request_id: Option<&str>,
) -> anyhow::Result<Vec<PlaylistTrack>> {
    if track_db_ids.is_empty() {
        return Ok(Vec::new());
    }
    let request = entry_request(db, playlist_db_id, request_id)?;
    let tracks = stored_entries(db, playlist_db_id)?;
    let insert_at = usize::try_from(position)
        .unwrap_or(usize::MAX)
        .min(tracks.len());
    let (before, after) = tracks.split_at(insert_at);
    set_positions(db, before.iter().map(|t| t.edge_id), 0)?;
    set_positions(
        db,
        after.iter().map(|t| t.edge_id),
        (insert_at + track_db_ids.len()) as u64,
    )?;
    insert_entries(db, playlist_db_id, track_db_ids, insert_at as u64, request)
}

/// Raises the revision for an add, pairing it with the add's `request_id`.
fn entry_request<'a>(
    db: &mut impl DbAccess,
    playlist_db_id: DbId,
    request_id: Option<&'a str>,
) -> anyhow::Result<Option<EntryRequest<'a>>> {
    let revision = bump_revision(db, playlist_db_id)?;
    Ok(request_id.map(|request_id| EntryRequest {
        request_id,
        revision,
    }))
}

fn insert_entries(
    db: &mut impl DbAccess,
    playlist_db_id: DbId,
    track_db_ids: &[DbId],
    first_position: u64,
    request: Option<EntryRequest<'_>>,
) -> anyhow::Result<Vec<PlaylistTrack>> {
    if track_db_ids.is_empty() {
        return Ok(Vec::new());
    }
    let entries = (first_position..)
        .zip(track_db_ids)
        .map(|(position, _)| (position, nanoid()))
        .collect::<Vec<_>>();
    let values = entries
        .iter()
        .map(|(position, entry_id)| {
            let mut values = vec![
                ("position", *position).into(),
                ("entry_id", entry_id.as_str()).into(),
            ];
            if let Some(request) = request {
                values.push((REQUEST_ID_KEY, request.request_id).into());
                values.push((REQUEST_REVISION_KEY, request.revision).into());
            }
            values
        })
        .collect::<Vec<_>>();
    // One pairwise insert for every entry: an insert per entry costs a write each.
    let edge_ids = db
        .exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(vec![playlist_db_id; track_db_ids.len()])
                .to(track_db_ids)
                .values(values)
                .query(),
        )?
        .ids();
    anyhow::ensure!(
        edge_ids.len() == entries.len(),
        "inserted {} playlist entries, expected {}",
        edge_ids.len(),
        entries.len()
    );
    Ok(edge_ids
        .into_iter()
        .zip(entries)
        .map(|(edge_id, (position, entry_id))| PlaylistTrack {
            edge_id,
            entry_id,
            position,
        })
        .collect())
}

/// Removes one entry edge without renumbering the rest, for tests that need a gap.
#[cfg(test)]
pub fn remove_track(db: &mut impl DbAccess, edge_id: DbId) -> anyhow::Result<()> {
    db.exec_mut(QueryBuilder::remove().ids(edge_id).query())?;
    Ok(())
}

/// Removes these entry edges of the playlist in one query, raising the revision unless there
/// are none.
pub fn remove_tracks(
    db: &mut impl DbAccess,
    playlist_db_id: DbId,
    edge_ids: &[DbId],
) -> anyhow::Result<()> {
    if edge_ids.is_empty() {
        return Ok(());
    }
    remove_entries(db, playlist_db_id, edge_ids)?;
    bump_revision(db, playlist_db_id)?;
    Ok(())
}

/// Removes these entry edges of the playlist in one query.
///
/// agdb keeps a node's outgoing edges in a singly linked list and unlinks an edge by walking
/// from the head to its predecessor, so the edges go in list order: removing a whole playlist
/// is then linear rather than quadratic.
fn remove_entries(
    db: &mut impl DbAccess,
    playlist_db_id: DbId,
    edge_ids: &[DbId],
) -> anyhow::Result<()> {
    if edge_ids.is_empty() {
        return Ok(());
    }
    let removing = edge_ids
        .iter()
        .copied()
        .collect::<std::collections::HashSet<_>>();
    // The playlist's entry edges in list order: never its owner edge or any other.
    let listed = db
        .exec(
            QueryBuilder::search()
                .from(playlist_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .keys("entry_id")
                .query(),
        )?
        .ids();
    let ordered = listed
        .into_iter()
        .filter(|edge_id| removing.contains(edge_id))
        .collect::<Vec<_>>();
    anyhow::ensure!(
        ordered.len() == removing.len(),
        "a playlist entry to remove is not in the playlist"
    );
    db.exec_mut(QueryBuilder::remove().ids(ordered).query())?;
    renumber(db, playlist_db_id)
}

/// Numbers the playlist's entries densely from 0 in order, writing only from the first one out
/// of place.
fn renumber(db: &mut impl DbAccess, playlist_db_id: DbId) -> anyhow::Result<()> {
    let entries = stored_entries(db, playlist_db_id)?;
    let Some(first) = entries
        .iter()
        .zip(0u64..)
        .position(|(entry, index)| entry.position != index)
    else {
        return Ok(());
    };
    set_positions(db, entries[first..].iter().map(|t| t.edge_id), first as u64)
}

/// The playlist's entries in order, each `position` its 0-based index, which `move_track` and
/// `insert_tracks` take. An older build left gaps in the stored positions after removals; the
/// index reads past them.
pub fn get_tracks(db: &impl DbAccess, playlist_db_id: DbId) -> anyhow::Result<Vec<PlaylistTrack>> {
    let mut tracks = stored_entries(db, playlist_db_id)?;
    for (index, track) in (0u64..).zip(&mut tracks) {
        track.position = index;
    }
    Ok(tracks)
}

/// The playlist's entries an add with `request_id` made that it still holds, in order and
/// numbered as [`get_tracks`] numbers them, or `None` when it holds none.
pub fn added_by_request(
    db: &impl DbAccess,
    playlist_db_id: DbId,
    request_id: &str,
) -> anyhow::Result<Option<AddedByRequest>> {
    let added = db
        .exec(
            QueryBuilder::select()
                .values([REQUEST_REVISION_KEY])
                .search()
                .from(playlist_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .key(REQUEST_ID_KEY)
                .value(request_id)
                .query(),
        )?
        .elements;
    let Some(first) = added.first() else {
        return Ok(None);
    };
    let revision = first
        .values
        .first()
        .map(|kv| kv.value.to_u64())
        .transpose()?
        .ok_or_else(|| anyhow::anyhow!("playlist entry {} has no request revision", first.id.0))?;
    let added = added
        .iter()
        .map(|element| element.id)
        .collect::<std::collections::HashSet<_>>();
    let mut entries = get_tracks(db, playlist_db_id)?;
    entries.retain(|entry| added.contains(&entry.edge_id));
    Ok(Some(AddedByRequest { revision, entries }))
}

/// The playlist's entries in order, with their stored positions.
fn stored_entries(db: &impl DbAccess, playlist_db_id: DbId) -> anyhow::Result<Vec<PlaylistTrack>> {
    let result = db.exec(
        QueryBuilder::select()
            .search()
            .from(playlist_db_id)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .and()
            .keys("entry_id")
            .end_where()
            .query(),
    )?;

    let mut tracks = Vec::new();
    for element in &result.elements {
        let position = element
            .values
            .iter()
            .find_map(|kv| match (&kv.key, &kv.value) {
                (DbValue::String(k), DbValue::U64(v)) if k == "position" => Some(*v),
                _ => None,
            })
            .unwrap_or(0);

        let entry_id = element
            .values
            .iter()
            .find_map(|kv| match (&kv.key, &kv.value) {
                (DbValue::String(k), DbValue::String(v)) if k == "entry_id" => Some(v.clone()),
                _ => None,
            })
            .unwrap_or_default();

        tracks.push(PlaylistTrack {
            edge_id: element.id,
            entry_id,
            position,
        });
    }

    tracks.sort_by_key(|t| t.position);
    Ok(tracks)
}

/// Return tracks for multiple playlists, keyed by playlist.
///
/// This runs one graph search per playlist; only the caller's downstream track
/// load can be batched.
pub fn get_tracks_many(
    db: &impl DbAccess,
    playlist_db_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<PlaylistTrack>>> {
    let unique_ids = super::dedup_positive_ids(playlist_db_ids);
    let mut result: HashMap<DbId, Vec<PlaylistTrack>> = unique_ids
        .iter()
        .copied()
        .map(|id| (id, Vec::new()))
        .collect();
    if unique_ids.is_empty() {
        return Ok(result);
    }

    for &playlist_id in &unique_ids {
        let tracks = get_tracks(db, playlist_id)?;
        result.insert(playlist_id, tracks);
    }

    Ok(result)
}

/// Moves the entry to the 0-based `new_position`, clamped to the playlist's length, raising the
/// revision unless the entry is already there.
pub fn move_track(
    db: &mut impl DbAccess,
    playlist_db_id: DbId,
    edge_id: DbId,
    new_position: u64,
) -> anyhow::Result<()> {
    let mut tracks = get_tracks(db, playlist_db_id)?;

    // Find the track being moved
    let current_idx = tracks
        .iter()
        .position(|t| t.edge_id == edge_id)
        .ok_or_else(|| anyhow::anyhow!("edge not found in playlist"))?;

    // Remove from current position and insert at new position
    let track = tracks.remove(current_idx);
    let insert_at = usize::try_from(new_position)
        .unwrap_or(usize::MAX)
        .min(tracks.len());
    if insert_at == current_idx {
        return Ok(());
    }
    tracks.insert(insert_at, track);

    set_positions(db, tracks.iter().map(|t| t.edge_id), 0)?;
    bump_revision(db, playlist_db_id)?;
    Ok(())
}

/// Moves the playlist entries of the track `from` onto `to`, with their values, raising the
/// revision of each playlist holding one.
pub fn retarget_track(db: &mut impl DbAccess, from: DbId, to: DbId) -> anyhow::Result<()> {
    if from == to {
        return Ok(());
    }
    let holders = get_by_track(db, from)?;
    super::graph::retarget_inbound(db, "Playlist", from, to)?;
    for playlist_db_id in holders {
        bump_revision(db, playlist_db_id)?;
    }
    Ok(())
}

/// Numbers `edge_ids` in order from `first`, in one query.
fn set_positions(
    db: &mut impl DbAccess,
    edge_ids: impl IntoIterator<Item = DbId>,
    first: u64,
) -> anyhow::Result<()> {
    let (ids, values): (Vec<DbId>, Vec<Vec<agdb::DbKeyValue>>) = edge_ids
        .into_iter()
        .zip(first..)
        .map(|(edge_id, position)| (edge_id, vec![("position", position).into()]))
        .unzip();
    if ids.is_empty() {
        return Ok(());
    }
    db.exec_mut(QueryBuilder::insert().values(values).ids(ids).query())?;
    Ok(())
}

pub fn resolve_edge_targets(db: &impl DbAccess, edge_ids: &[DbId]) -> anyhow::Result<Vec<DbId>> {
    if edge_ids.is_empty() {
        return Ok(Vec::new());
    }
    let result = db.exec(QueryBuilder::select().ids(edge_ids).query())?;
    Ok(result
        .elements
        .iter()
        .filter_map(|e| (e.id.0 < 0 && e.to.0 != 0).then_some(e.to))
        .collect())
}

/// Return the playlists holding at least one entry for `track_db_id`.
///
/// Uses one inbound search from the track and needs no root lookup.
pub fn get_by_track(db: &impl DbAccess, track_db_id: DbId) -> anyhow::Result<Vec<DbId>> {
    let result = db.exec(
        QueryBuilder::select()
            .search()
            .to(track_db_id)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .and()
            .keys("entry_id")
            .end_where()
            .query(),
    )?;

    let mut playlist_db_ids = Vec::new();
    for element in &result.elements {
        let from_id = element.from;
        if from_id.0 <= 0 || playlist_db_ids.contains(&from_id) {
            continue;
        }
        playlist_db_ids.push(from_id);
    }

    Ok(playlist_db_ids)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nanoid;
    use crate::roots::{
        self,
        Root,
    };
    use crate::test_db::new_test_db;
    use agdb::{
        DbAny,
        QueryBuilder,
    };

    fn create_test_user(db: &mut DbAny) -> anyhow::Result<DbId> {
        let user_db_id = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[("username", "testuser").into()]])
                    .query(),
            )?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from("users")
                .to(user_db_id)
                .query(),
        )?;
        Ok(user_db_id)
    }

    fn create_test_track(db: &mut DbAny, title: &str) -> anyhow::Result<DbId> {
        let track_db_id = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[("track_title", title).into()]])
                    .query(),
            )?
            .ids()[0];
        roots::link(db, Root::Tracks, track_db_id)?;
        Ok(track_db_id)
    }

    #[test]
    fn listing_playlists_stops_at_the_playlists_root() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;
        let playlist = |name: &str| Playlist {
            db_id: None,
            id: nanoid(),
            name: name.to_string(),
            description: None,
            is_public: None,
            created_at_ms: None,
            updated_at_ms: None,
            revision: 1,
            created_request_id: None,
        };
        let member = create(&mut db, &playlist("Member"), user_db_id)?;
        let stray = db
            .exec_mut(QueryBuilder::insert().element(playlist("Stray")).query())?
            .ids()[0];
        crate::test_db::hang_in_users_library(&mut db, user_db_id, stray)?;

        let ids = get(&db)?
            .into_iter()
            .map(|playlist| playlist.db_id.map(DbId::from))
            .collect::<Vec<_>>();

        assert_eq!(ids, vec![Some(member)]);
        Ok(())
    }

    #[test]
    fn get_by_user_reads_only_the_users_own_playlists() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let alice = create_test_user(&mut db)?;
        let bob = create_test_user(&mut db)?;
        let playlist = |name: &str| Playlist {
            db_id: None,
            id: nanoid(),
            name: name.to_string(),
            description: None,
            is_public: Some(true),
            created_at_ms: None,
            updated_at_ms: None,
            revision: 1,
            created_request_id: None,
        };
        let alices = create(&mut db, &playlist("Alice's"), alice)?;
        create(&mut db, &playlist("Bob's"), bob)?;
        super::super::favorites::add(
            &mut db,
            bob,
            alices,
            super::super::favorites::FavoriteKind::Playlist,
            1,
        )?;
        // Other kinds own their nodes through the same edge key, whatever its value's type.
        for owner in [agdb::DbValue::U64(1), agdb::DbValue::I64(1)] {
            let owned = db
                .exec_mut(
                    QueryBuilder::insert()
                        .nodes()
                        .values([[("db_element_id", "Playback").into()]])
                        .query(),
                )?
                .ids()[0];
            db.exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(owned)
                    .to(alice)
                    .values_uniform([("owner", owner).into()])
                    .query(),
            )?;
        }
        assert_eq!(owned_ids(&db, alice)?, [alices]);

        let names: Vec<String> = get_by_user(&db, alice)?
            .into_iter()
            .map(|playlist| playlist.name)
            .collect();
        assert_eq!(
            names,
            ["Alice's"],
            "Bob's favorite of Alice's playlist must not lead to Bob's playlists"
        );
        Ok(())
    }

    #[test]
    fn playlist_owner() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;

        let playlist = Playlist {
            db_id: None,
            id: nanoid(),
            name: "Owned".to_string(),
            description: None,
            is_public: None,
            created_at_ms: None,
            updated_at_ms: None,
            revision: 1,
            created_request_id: None,
        };
        let playlist_db_id = create(&mut db, &playlist, user_db_id)?;

        let owner = get_owner(&db, playlist_db_id)?;
        assert_eq!(owner, Some(user_db_id));

        Ok(())
    }

    /// Appends and `move_track` must share one position base. `move_track`
    /// treats `new_position` as a 0-based index, so moving an entry to the
    /// position the API already reports for it has to be a no-op.
    #[test]
    fn append_positions_match_move_track_index_base() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;
        let track_a = create_test_track(&mut db, "Track A")?;
        let track_b = create_test_track(&mut db, "Track B")?;
        let track_c = create_test_track(&mut db, "Track C")?;

        let playlist = Playlist {
            db_id: None,
            id: nanoid(),
            name: "Position Base".to_string(),
            description: None,
            is_public: None,
            created_at_ms: None,
            updated_at_ms: None,
            revision: 1,
            created_request_id: None,
        };
        let playlist_db_id = create(&mut db, &playlist, user_db_id)?;

        let first = add_track(&mut db, playlist_db_id, track_a)?;
        assert_eq!(first.position, 0, "first append into empty playlist");
        let appended = add_tracks(&mut db, playlist_db_id, &[track_b, track_c], None)?;
        assert_eq!(appended[0].position, 1);
        assert_eq!(appended[1].position, 2);

        let before = get_tracks(&db, playlist_db_id)?;
        let head = &before[0];
        move_track(&mut db, playlist_db_id, head.edge_id, head.position)?;
        let after = get_tracks(&db, playlist_db_id)?;
        assert_eq!(
            after.iter().map(|t| t.entry_id.clone()).collect::<Vec<_>>(),
            before
                .iter()
                .map(|t| t.entry_id.clone())
                .collect::<Vec<_>>(),
            "moving an entry to its reported position must not reorder"
        );

        let empty = create(
            &mut db,
            &Playlist {
                db_id: None,
                id: nanoid(),
                name: "Bulk Base".to_string(),
                description: None,
                is_public: None,
                created_at_ms: None,
                updated_at_ms: None,
                revision: 1,
                created_request_id: None,
            },
            user_db_id,
        )?;
        let bulk = add_tracks(&mut db, empty, &[track_a, track_b], None)?;
        assert_eq!(bulk[0].position, 0);
        assert_eq!(bulk[1].position, 1);

        Ok(())
    }

    #[test]
    fn insert_tracks_opens_a_gap_at_the_clamped_position() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;
        let track_a = create_test_track(&mut db, "Track A")?;
        let track_b = create_test_track(&mut db, "Track B")?;
        let track_c = create_test_track(&mut db, "Track C")?;
        let playlist_db_id = create(
            &mut db,
            &Playlist {
                db_id: None,
                id: nanoid(),
                name: "Inserted".to_string(),
                description: None,
                is_public: None,
                created_at_ms: None,
                updated_at_ms: None,
                revision: 1,
                created_request_id: None,
            },
            user_db_id,
        )?;
        let appended = add_tracks(&mut db, playlist_db_id, &[track_a, track_b, track_a], None)?;
        // A removal leaves a gap in the stored positions; insertion counts entries, not positions.
        remove_track(&mut db, appended[1].edge_id)?;

        let inserted = insert_tracks(&mut db, playlist_db_id, &[track_c, track_b], 1, None)?;
        assert_eq!(
            inserted.iter().map(|t| t.position).collect::<Vec<_>>(),
            [1, 2]
        );
        let past_end = insert_tracks(&mut db, playlist_db_id, &[track_c], 99, None)?;
        assert_eq!(past_end[0].position, 4);

        let tracks = get_tracks(&db, playlist_db_id)?;
        assert_eq!(
            tracks.iter().map(|t| t.position).collect::<Vec<_>>(),
            [0, 1, 2, 3, 4]
        );
        let edge_ids = tracks.iter().map(|t| t.edge_id).collect::<Vec<_>>();
        assert_eq!(
            resolve_edge_targets(&db, &edge_ids)?,
            [track_a, track_c, track_b, track_a, track_c]
        );

        Ok(())
    }

    /// Guards the hand-maintained clear list in `update` against struct drift.
    #[test]
    fn update_clears_every_optional_key() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;
        let playlist_db_id = create(
            &mut db,
            &Playlist {
                db_id: None,
                id: "drift-guard".to_string(),
                name: "Drift Guard".to_string(),
                description: None,
                is_public: None,
                created_at_ms: None,
                updated_at_ms: None,
                revision: 1,
                created_request_id: None,
            },
            user_db_id,
        )?;
        let db_id = Some(super::super::NodeId::from(playlist_db_id));

        update(
            &mut db,
            &Playlist {
                db_id: db_id.clone(),
                id: "drift-guard".to_string(),
                name: "Drift Guard".to_string(),
                description: Some("d".to_string()),
                is_public: Some(true),
                created_at_ms: Some(1),
                updated_at_ms: Some(2),
                revision: 1,
                created_request_id: Some("request".to_string()),
            },
        )?;

        update(
            &mut db,
            &Playlist {
                db_id,
                id: "drift-guard".to_string(),
                name: "Drift Guard".to_string(),
                description: None,
                is_public: None,
                created_at_ms: None,
                updated_at_ms: None,
                revision: 1,
                created_request_id: None,
            },
        )?;

        let keys = crate::test_db::stored_keys(&db, playlist_db_id)?;
        assert_eq!(
            keys,
            ["db_element_id", "id", "name", "revision"]
                .into_iter()
                .map(str::to_string)
                .collect(),
            "only non-Option keys may remain after an all-None update"
        );
        Ok(())
    }

    #[test]
    fn update_in_transaction_rolls_back_clears() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;
        let playlist_db_id = create(
            &mut db,
            &Playlist {
                db_id: None,
                id: "rollback".to_string(),
                name: "Before".to_string(),
                description: Some("keep".to_string()),
                is_public: None,
                created_at_ms: None,
                updated_at_ms: None,
                revision: 1,
                created_request_id: None,
            },
            user_db_id,
        )?;

        let result = db.transaction_mut(|t| -> anyhow::Result<()> {
            update_in_transaction(
                t,
                &Playlist {
                    db_id: Some(super::super::NodeId::from(playlist_db_id)),
                    id: "rollback".to_string(),
                    name: "After".to_string(),
                    description: None,
                    is_public: None,
                    created_at_ms: None,
                    updated_at_ms: None,
                    revision: 1,
                    created_request_id: None,
                },
            )?;
            anyhow::bail!("force rollback")
        });
        assert!(result.is_err());

        let stored = get_by_id(&db, playlist_db_id)?.expect("playlist remains");
        assert_eq!(stored.name, "Before");
        assert_eq!(stored.description.as_deref(), Some("keep"));
        Ok(())
    }

    #[test]
    fn get_tracks_ignores_edges_without_entries() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;
        let track = create_test_track(&mut db, "Real Entry")?;

        let playlist = Playlist {
            db_id: None,
            id: nanoid(),
            name: "Entry Filter".to_string(),
            description: None,
            is_public: None,
            created_at_ms: None,
            updated_at_ms: None,
            revision: 1,
            created_request_id: None,
        };
        let playlist_db_id = create(&mut db, &playlist, user_db_id)?;
        add_track(&mut db, playlist_db_id, track)?;

        // Playlists carry outbound edges that are not entries — the owner edge
        // and the display cover profile edge. Only `entry_id` edges are tracks.
        let unrelated = create_test_track(&mut db, "Not An Entry")?;
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(playlist_db_id)
                .to(unrelated)
                .query(),
        )?;

        let tracks = get_tracks(&db, playlist_db_id)?;
        assert_eq!(tracks.len(), 1);
        let track_ids = resolve_edge_targets(&db, &[tracks[0].edge_id])?;
        assert_eq!(track_ids, [track]);

        Ok(())
    }

    /// A playlist holding one entry per title, in order.
    fn playlist_of(db: &mut DbAny, titles: &[&str]) -> anyhow::Result<(DbId, Vec<DbId>)> {
        let user_db_id = create_test_user(db)?;
        let playlist = Playlist {
            db_id: None,
            id: nanoid(),
            name: "Positions".to_string(),
            description: None,
            is_public: None,
            created_at_ms: None,
            updated_at_ms: None,
            revision: 1,
            created_request_id: None,
        };
        let playlist_db_id = create(db, &playlist, user_db_id)?;
        let tracks = titles
            .iter()
            .map(|title| create_test_track(db, title))
            .collect::<anyhow::Result<Vec<_>>>()?;
        add_tracks(db, playlist_db_id, &tracks, None)?;
        Ok((playlist_db_id, tracks))
    }

    /// The tracks in order, and whether the positions read as their indexes.
    fn order(db: &DbAny, playlist_db_id: DbId) -> anyhow::Result<Vec<DbId>> {
        let tracks = get_tracks(db, playlist_db_id)?;
        for (index, track) in (0u64..).zip(&tracks) {
            assert_eq!(track.position, index, "positions read as indexes");
        }
        let edge_ids = tracks.iter().map(|t| t.edge_id).collect::<Vec<_>>();
        resolve_edge_targets(db, &edge_ids)
    }

    fn stored(db: &DbAny, playlist_db_id: DbId) -> anyhow::Result<Vec<u64>> {
        Ok(stored_entries(db, playlist_db_id)?
            .into_iter()
            .map(|t| t.position)
            .collect())
    }

    #[test]
    fn removal_renumbers_so_a_move_takes_the_reported_position() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (playlist_db_id, tracks) = playlist_of(&mut db, &["A", "B", "C", "D"])?;
        let [a, b, c, d] = tracks[..] else {
            unreachable!()
        };
        let entries = get_tracks(&db, playlist_db_id)?;
        remove_tracks(&mut db, playlist_db_id, &[entries[0].edge_id])?;
        assert_eq!(stored(&db, playlist_db_id)?, [0, 1, 2]);

        let c_entry = get_tracks(&db, playlist_db_id)?[1].clone();
        assert_eq!(c_entry.position, 1);
        move_track(&mut db, playlist_db_id, c_entry.edge_id, c_entry.position)?;
        assert_eq!(
            order(&db, playlist_db_id)?,
            [b, c, d],
            "a move to its own place keeps it"
        );

        let appended = add_tracks(&mut db, playlist_db_id, &[a], None)?;
        assert_eq!(appended[0].position, 3);
        assert_eq!(order(&db, playlist_db_id)?, [b, c, d, a]);
        assert_eq!(stored(&db, playlist_db_id)?, [0, 1, 2, 3]);
        Ok(())
    }

    #[test]
    fn gapped_positions_read_and_take_as_indexes() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (playlist_db_id, tracks) = playlist_of(&mut db, &["A", "B", "C"])?;
        let [a, b, c] = tracks[..] else {
            unreachable!()
        };
        // An older build left gaps after removals.
        let entries = stored_entries(&db, playlist_db_id)?;
        for (entry, position) in entries.iter().zip([1u64, 4, 9]) {
            db.exec_mut(
                QueryBuilder::insert()
                    .values_uniform([("position", position).into()])
                    .ids(entry.edge_id)
                    .query(),
            )?;
        }
        assert_eq!(order(&db, playlist_db_id)?, [a, b, c]);

        let d = create_test_track(&mut db, "D")?;
        let appended = add_tracks(&mut db, playlist_db_id, &[d], None)?;
        assert_eq!(appended[0].position, 3, "an append reports its index");
        assert_eq!(order(&db, playlist_db_id)?, [a, b, c, d]);

        let c_entry = get_tracks(&db, playlist_db_id)?[2].clone();
        move_track(&mut db, playlist_db_id, c_entry.edge_id, 1)?;
        assert_eq!(order(&db, playlist_db_id)?, [a, c, b, d]);

        let e = create_test_track(&mut db, "E")?;
        let inserted = insert_tracks(&mut db, playlist_db_id, &[e], 2, None)?;
        assert_eq!(inserted[0].position, 2);
        assert_eq!(order(&db, playlist_db_id)?, [a, c, e, b, d]);
        assert_eq!(stored(&db, playlist_db_id)?, [0, 1, 2, 3, 4]);
        Ok(())
    }

    #[test]
    fn remove_tracks_refuses_edges_that_are_not_entries() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (playlist_db_id, _) = playlist_of(&mut db, &["A"])?;
        let owner_edge = db
            .exec(
                QueryBuilder::search()
                    .from(playlist_db_id)
                    .where_()
                    .edge()
                    .and()
                    .distance(CountComparison::Equal(1))
                    .and()
                    .keys("owner")
                    .query(),
            )?
            .ids();
        let entry = get_tracks(&db, playlist_db_id)?[0].edge_id;

        assert!(remove_tracks(&mut db, playlist_db_id, &[entry, owner_edge[0]]).is_err());
        assert!(
            get_owner(&db, playlist_db_id)?.is_some(),
            "the owner edge stays"
        );
        assert_eq!(
            get_tracks(&db, playlist_db_id)?.len(),
            1,
            "and so does the entry"
        );
        Ok(())
    }

    #[test]
    fn get_by_track_returns_holding_playlists() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;
        let track = create_test_track(&mut db, "Shared")?;
        let untracked = create_test_track(&mut db, "Elsewhere")?;

        let mut playlist_db_ids = Vec::new();
        for name in ["First", "Second"] {
            let playlist = Playlist {
                db_id: None,
                id: nanoid(),
                name: name.to_string(),
                description: None,
                is_public: None,
                created_at_ms: None,
                updated_at_ms: None,
                revision: 1,
                created_request_id: None,
            };
            let playlist_db_id = create(&mut db, &playlist, user_db_id)?;
            // Twice, to prove duplicate entries do not duplicate the playlist.
            add_track(&mut db, playlist_db_id, track)?;
            add_track(&mut db, playlist_db_id, track)?;
            playlist_db_ids.push(playlist_db_id);
        }

        let mut holders = get_by_track(&db, track)?;
        holders.sort_by_key(|id| id.0);
        playlist_db_ids.sort_by_key(|id| id.0);
        assert_eq!(holders, playlist_db_ids);
        assert!(get_by_track(&db, untracked)?.is_empty());

        Ok(())
    }

    #[test]
    fn find_created_by_request_id_reads_only_the_users_playlists() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let alice = create_test_user(&mut db)?;
        let bob = create_test_user(&mut db)?;
        let playlist = |request_id: Option<&str>| Playlist {
            db_id: None,
            id: nanoid(),
            name: "Requested".to_string(),
            description: None,
            is_public: Some(true),
            created_at_ms: None,
            updated_at_ms: None,
            revision: 1,
            created_request_id: request_id.map(str::to_string),
        };
        let plain = create(&mut db, &playlist(None), alice)?;
        let alices = create(&mut db, &playlist(Some("request-one")), alice)?;
        let bobs = create(&mut db, &playlist(Some("request-two")), bob)?;
        super::super::favorites::add(
            &mut db,
            bob,
            alices,
            super::super::favorites::FavoriteKind::Playlist,
            1,
        )?;

        assert_eq!(
            find_created_by_request_id(&db, alice, "request-one")?,
            Some(alices)
        );
        assert_eq!(find_created_by_request_id(&db, bob, "request-one")?, None);
        assert_eq!(find_created_by_request_id(&db, alice, "request-two")?, None);
        assert_eq!(
            find_created_by_request_id(&db, bob, "request-two")?,
            Some(bobs)
        );
        let mut owned = owned_ids(&db, alice)?;
        owned.sort();
        assert_eq!(owned, [plain, alices]);

        delete(&mut db, alices)?;
        assert_eq!(
            find_created_by_request_id(&db, alice, "request-one")?,
            None,
            "deleting the playlist frees its request"
        );
        Ok(())
    }

    #[test]
    fn added_by_request_follows_entries_through_moves_removals_and_merges() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (playlist_db_id, tracks) = playlist_of(&mut db, &["A", "B"])?;
        let [a, b] = tracks[..] else { unreachable!() };
        let c = create_test_track(&mut db, "C")?;
        assert!(added_by_request(&db, playlist_db_id, "request")?.is_none());
        let added = insert_tracks(&mut db, playlist_db_id, &[c, a, b], 1, Some("request"))?;
        add_tracks(&mut db, playlist_db_id, &[c], Some("other"))?;
        let entry_ids = |entries: &[PlaylistTrack]| {
            entries
                .iter()
                .map(|entry| entry.entry_id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(revision(&db, playlist_db_id)?, 4);
        let found = added_by_request(&db, playlist_db_id, "request")?.expect("added");
        assert_eq!(found.revision, 3, "the revision the add left");
        let found = found.entries;
        assert_eq!(entry_ids(&found), entry_ids(&added));
        assert_eq!(
            found.iter().map(|entry| entry.position).collect::<Vec<_>>(),
            [1, 2, 3]
        );

        // A move, a removal and a merge of a track keep the request.
        move_track(&mut db, playlist_db_id, added[0].edge_id, 0)?;
        remove_tracks(&mut db, playlist_db_id, &[added[1].edge_id])?;
        let merged = create_test_track(&mut db, "Merged")?;
        retarget_track(&mut db, b, merged)?;
        assert_eq!(
            revision(&db, playlist_db_id)?,
            7,
            "a move, a removal and a merge"
        );
        // An older build left gaps in the stored positions.
        let stored = stored_entries(&db, playlist_db_id)?;
        for (entry, position) in stored.iter().zip([3_u64, 5, 8, 9, 12]) {
            db.exec_mut(
                QueryBuilder::insert()
                    .values_uniform([("position", position).into()])
                    .ids(entry.edge_id)
                    .query(),
            )?;
        }

        let found = added_by_request(&db, playlist_db_id, "request")?.expect("added");
        assert_eq!(found.revision, 3);
        let found = found.entries;
        assert_eq!(
            entry_ids(&found),
            [added[0].entry_id.clone(), added[2].entry_id.clone()]
        );
        assert_eq!(
            found.iter().map(|entry| entry.position).collect::<Vec<_>>(),
            [0, 2],
            "positions read as indexes"
        );
        let edge_ids = found.iter().map(|entry| entry.edge_id).collect::<Vec<_>>();
        assert_eq!(resolve_edge_targets(&db, &edge_ids)?, [c, merged]);

        let edge_ids = found.iter().map(|entry| entry.edge_id).collect::<Vec<_>>();
        remove_tracks(&mut db, playlist_db_id, &edge_ids)?;
        assert!(added_by_request(&db, playlist_db_id, "request")?.is_none());
        Ok(())
    }

    #[test]
    fn every_change_raises_the_revision_once_and_no_op_writes_none() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = create_test_user(&mut db)?;
        let a = create_test_track(&mut db, "A")?;
        let b = create_test_track(&mut db, "B")?;
        let playlist = Playlist {
            db_id: None,
            id: nanoid(),
            name: "Revised".to_string(),
            description: None,
            is_public: None,
            created_at_ms: None,
            updated_at_ms: None,
            revision: 40,
            created_request_id: None,
        };
        let playlist_db_id =
            db.transaction_mut(|t| create_in_transaction(t, &playlist, user_db_id, &[a, b]))?;
        let current = |db: &DbAny| revision(db, playlist_db_id);
        assert_eq!(
            current(&db)?,
            FIRST_REVISION,
            "a create with entries is one change"
        );
        assert_eq!(get_tracks(&db, playlist_db_id)?.len(), 2);

        add_tracks(&mut db, playlist_db_id, &[], None)?;
        insert_tracks(&mut db, playlist_db_id, &[], 0, None)?;
        remove_tracks(&mut db, playlist_db_id, &[])?;
        let first = get_tracks(&db, playlist_db_id)?[0].edge_id;
        move_track(&mut db, playlist_db_id, first, 0)?;
        assert_eq!(current(&db)?, 1, "writes changing nothing");

        add_tracks(&mut db, playlist_db_id, &[a], None)?;
        assert_eq!(current(&db)?, 2);
        insert_tracks(&mut db, playlist_db_id, &[b, a], 0, None)?;
        assert_eq!(current(&db)?, 3);
        move_track(&mut db, playlist_db_id, first, 0)?;
        assert_eq!(current(&db)?, 4);
        remove_tracks(&mut db, playlist_db_id, &[first])?;
        assert_eq!(current(&db)?, 5);
        let mut stored = get_by_id(&db, playlist_db_id)?.expect("playlist");
        stored.name = "Renamed".to_string();
        stored.revision = 1;
        assert_eq!(
            update(&mut db, &stored)?,
            6,
            "a stale revision is not written back"
        );
        assert_eq!(current(&db)?, 6);
        assert_eq!(
            db.transaction_mut(|t| replace_in_transaction(t, &stored, &[b, b, a]))?,
            7,
            "a replace is one change"
        );
        assert_eq!(
            resolve_edge_targets(
                &db,
                &get_tracks(&db, playlist_db_id)?
                    .iter()
                    .map(|entry| entry.edge_id)
                    .collect::<Vec<_>>()
            )?,
            [b, b, a]
        );
        retarget_track(&mut db, a, b)?;
        assert_eq!(current(&db)?, 8, "a merge of a held track");
        retarget_track(&mut db, a, b)?;
        assert_eq!(current(&db)?, 8, "a merge of a track it doesn't hold");
        retarget_track(&mut db, b, b)?;
        assert_eq!(current(&db)?, 8, "a merge of a track into itself");
        Ok(())
    }

    #[test]
    fn removing_a_held_track_raises_the_revision() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (playlist_db_id, _) = playlist_of(&mut db, &[])?;
        let tracks = [
            crate::fixtures::insert_track(&mut db, "A")?,
            crate::fixtures::insert_track(&mut db, "B")?,
        ];
        add_tracks(&mut db, playlist_db_id, &tracks, None)?;
        let before = revision(&db, playlist_db_id)?;
        crate::metadata::cascade_remove_entities(&mut db, &[tracks[0]])?;
        assert_eq!(revision(&db, playlist_db_id)?, before + 1);
        assert_eq!(get_tracks(&db, playlist_db_id)?.len(), 1);
        Ok(())
    }

    #[test]
    fn stored_covers_raise_the_revision_and_display_cover_syncs_do_not() -> anyhow::Result<()> {
        use crate::covers::{
            self,
            CoverSource,
        };

        let mut db = new_test_db()?;
        let (playlist_db_id, _) = playlist_of(&mut db, &["A"])?;
        let before = revision(&db, playlist_db_id)?;
        crate::covers::display::sync_playlist_cover(&mut db, playlist_db_id)?;
        assert_eq!(revision(&db, playlist_db_id)?, before);

        let cover = covers::Cover {
            db_id: None,
            id: nanoid(),
            path: "/tmp/lyra-playlist-revision-cover.png".to_string(),
            mime_type: "image/png".to_string(),
            hash: "a".repeat(64),
            blurhash: None,
            provider_id: None,
        };
        db.transaction_mut(|t| {
            covers::upsert(t, playlist_db_id, CoverSource::Manual, cover.clone())
        })?;
        assert_eq!(revision(&db, playlist_db_id)?, before + 1);
        db.transaction_mut(|t| covers::remove(t, playlist_db_id, CoverSource::Manual))?;
        assert_eq!(revision(&db, playlist_db_id)?, before + 2);
        db.transaction_mut(|t| covers::remove(t, playlist_db_id, CoverSource::Manual))?;
        assert_eq!(
            revision(&db, playlist_db_id)?,
            before + 2,
            "removing no cover changes nothing"
        );
        let cover = covers::Cover {
            id: nanoid(),
            ..cover
        };
        db.transaction_mut(|t| covers::upsert(t, playlist_db_id, CoverSource::Manual, cover))?;
        db.transaction_mut(|t| covers::remove_all(t, playlist_db_id))?;
        assert_eq!(
            revision(&db, playlist_db_id)?,
            before + 3,
            "detaching the covers of a playlist going needs no revision"
        );
        Ok(())
    }
}
