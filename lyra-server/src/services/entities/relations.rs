// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

use std::collections::{
    HashMap,
    HashSet,
};

use agdb::DbId;
use lyra_metadata::LookupHints;

use lyra_db::{
    Artist,
    Entry,
    Release,
    Track,
    external_ids::ExternalId,
};

use super::{
    CreditInheritance,
    ResolvedCreditedArtist,
    TrackArtistContext,
    TrackCreditedArtistContext,
    dedupe_db_ids,
    resolve_release_credited_artists_map,
    resolve_track_artists_with_context,
    resolve_track_credited_artists_with_context,
};

#[derive(Default)]
pub(crate) struct ArtistOwnedEntities {
    pub(crate) releases_by_artist: HashMap<DbId, Vec<Release>>,
    pub(crate) tracks_by_artist: HashMap<DbId, Vec<Track>>,
}

pub(crate) fn db_ids_from_tracks(tracks: &[Track]) -> Vec<DbId> {
    tracks
        .iter()
        .filter_map(|track| track.db_id.clone().map(DbId::from))
        .collect()
}

pub(crate) fn db_ids_from_releases(releases: &[Release]) -> Vec<DbId> {
    releases
        .iter()
        .filter_map(|release| release.db_id.clone().map(DbId::from))
        .collect()
}

pub(crate) fn album_track_sort_key(track: &Track) -> (u32, u32, String, i64) {
    let disc = track.disc.unwrap_or(1);
    let track_number = track.track.unwrap_or(u32::MAX);
    let title = track.track_title.to_ascii_lowercase();
    let db_id = track
        .db_id
        .clone()
        .map(|id| {
            let id: DbId = id.into();
            id.0
        })
        .unwrap_or(i64::MAX);

    (disc, track_number, title, db_id)
}

pub(crate) fn sort_album_tracks(tracks: &mut [Track]) {
    tracks.sort_by_key(album_track_sort_key);
}

pub(crate) fn release_tracks_by_release(
    db: &impl DbAccess,
    release_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<Track>>> {
    let mut tracks_by_release = lyra_db::tracks::get_direct_many(db, release_ids)?;
    for tracks in tracks_by_release.values_mut() {
        sort_album_tracks(tracks);
    }
    Ok(tracks_by_release)
}

pub(crate) fn release_tracks(db: &impl DbAccess, release_id: DbId) -> anyhow::Result<Vec<Track>> {
    Ok(release_tracks_by_release(db, &[release_id])?
        .remove(&release_id)
        .unwrap_or_default())
}

pub(crate) fn track_releases_by_track(
    db: &impl DbAccess,
    track_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<Release>>> {
    lyra_db::releases::get_by_tracks(db, track_ids)
}

/// The releases holding each of `track_ids` that the viewer sees, in name order, keyed by every
/// id given: a track the viewer doesn't see, or that is on no release it sees, maps to none. It
/// reads the catalog index, so the caller must not call it from a write that already wrote.
pub(crate) fn visible_releases_by_track(
    db: &impl DbAccess,
    viewer: &crate::services::catalog::Viewer,
    track_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<Release>>> {
    let found = crate::services::catalog::lookups::releases_by_track(db, viewer, track_ids)?;
    Ok(track_ids
        .iter()
        .map(|track| {
            let releases = found
                .get(track)
                .into_iter()
                .flatten()
                .map(|release| release.item.clone())
                .collect();
            (*track, releases)
        })
        .collect())
}

pub(crate) fn release_credited_artists_by_release(
    db: &impl DbAccess,
    release_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<ResolvedCreditedArtist>>> {
    resolve_release_credited_artists_map(db, release_ids)
}

pub(crate) fn raw_artists_by_owner(
    db: &impl DbAccess,
    owner_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<Artist>>> {
    lyra_db::artists::get_many_by_owner(db, owner_ids)
}

pub(crate) fn track_artists_by_track(
    db: &impl DbAccess,
    track_ids: &[DbId],
    releases_by_track: Option<&HashMap<DbId, Vec<Release>>>,
    artists_by_release: Option<&HashMap<DbId, Vec<Artist>>>,
) -> anyhow::Result<HashMap<DbId, Vec<Artist>>> {
    let ctx = TrackArtistContext {
        releases_by_track,
        artists_by_release,
        scope_release_id: None,
    };
    resolve_track_artists_with_context(db, track_ids, &ctx)
}

pub(crate) fn track_artists_for_release(
    db: &impl DbAccess,
    track_ids: &[DbId],
    release_id: DbId,
    artists_by_release: Option<&HashMap<DbId, Vec<Artist>>>,
) -> anyhow::Result<HashMap<DbId, Vec<Artist>>> {
    let ctx = TrackArtistContext {
        releases_by_track: None,
        artists_by_release,
        scope_release_id: Some(release_id),
    };
    resolve_track_artists_with_context(db, track_ids, &ctx)
}

/// The credited artists of each track; a track without credits of its own inherits those of
/// `release_id` alone.
pub(crate) fn track_credited_artists_for_release(
    db: &impl DbAccess,
    track_ids: &[DbId],
    release_id: DbId,
    credited_artists_by_release: Option<&HashMap<DbId, Vec<ResolvedCreditedArtist>>>,
) -> anyhow::Result<HashMap<DbId, Vec<ResolvedCreditedArtist>>> {
    let ctx = TrackCreditedArtistContext {
        inherit_from: CreditInheritance::Release(release_id),
        credited_artists_by_release,
    };
    resolve_track_credited_artists_with_context(db, track_ids, &ctx)
}

/// The credited artists of each track; a track without credits of its own inherits those of the
/// releases holding it that the viewer sees, from `releases_by_track` when given, else read from
/// the catalog index, so the caller must not call it from a write that already wrote.
pub(crate) fn visible_track_credited_artists_by_track(
    db: &impl DbAccess,
    viewer: &crate::services::catalog::Viewer,
    track_ids: &[DbId],
    releases_by_track: Option<&HashMap<DbId, Vec<Release>>>,
) -> anyhow::Result<HashMap<DbId, Vec<ResolvedCreditedArtist>>> {
    let ctx = TrackCreditedArtistContext {
        inherit_from: match releases_by_track {
            Some(releases_by_track) => CreditInheritance::Releases(releases_by_track),
            None => CreditInheritance::Visible(viewer),
        },
        credited_artists_by_release: None,
    };
    resolve_track_credited_artists_with_context(db, track_ids, &ctx)
}

pub(crate) fn track_entries(db: &impl DbAccess, track_id: DbId) -> anyhow::Result<Vec<Entry>> {
    lyra_db::entries::get_by_track(db, track_id)
}

pub(crate) fn entries_by_track(
    db: &impl DbAccess,
    track_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<Entry>>> {
    let unique_track_ids = dedupe_db_ids(track_ids);
    let mut entries_by_track: HashMap<DbId, Vec<Entry>> = unique_track_ids
        .iter()
        .copied()
        .map(|track_id| (track_id, Vec::new()))
        .collect();

    for track_id in unique_track_ids {
        entries_by_track.insert(track_id, track_entries(db, track_id)?);
    }

    Ok(entries_by_track)
}

pub(crate) fn unique_entries_for_tracks(
    db: &impl DbAccess,
    tracks: &[Track],
) -> anyhow::Result<Vec<Entry>> {
    let track_ids = db_ids_from_tracks(tracks);
    let mut entries_by_track = entries_by_track(db, &track_ids)?;
    let mut entries = Vec::new();
    let mut seen = HashSet::new();

    for track_id in track_ids {
        let Some(track_entries) = entries_by_track.remove(&track_id) else {
            continue;
        };
        for entry in track_entries {
            let Some(entry_db_id) = entry.db_id else {
                continue;
            };
            if seen.insert(entry_db_id) {
                entries.push(entry);
            }
        }
    }

    Ok(entries)
}

pub(crate) fn first_file_path(entries: &[Entry]) -> Option<String> {
    entries
        .iter()
        .filter(|entry| entry.kind == lyra_db::entries::EntryKind::File)
        .map(|entry| entry.full_path.to_string_lossy().to_string())
        .min()
}

pub(crate) fn lookup_hints_for_entries(
    entries: &[Entry],
    library_root: Option<&str>,
) -> LookupHints {
    first_file_path(entries)
        .as_deref()
        .map(|path| {
            lyra_metadata::extract_lookup_hints_from_file_path_with_library_root(path, library_root)
        })
        .unwrap_or_default()
}

pub(crate) fn external_id_rows_by_entity(
    db: &impl DbAccess,
    entity_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<ExternalId>>> {
    let mut external_ids = HashMap::new();
    for entity_id in dedupe_db_ids(entity_ids) {
        external_ids.insert(
            entity_id,
            lyra_db::external_ids::get_for_entity(db, entity_id)?,
        );
    }
    Ok(external_ids)
}

fn crediting_owner_ids_by_artist(
    db: &impl DbAccess,
    artist_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<DbId>>> {
    dedupe_db_ids(artist_ids)
        .into_iter()
        .map(|artist_id| {
            Ok((
                artist_id,
                lyra_db::credits::crediting_owner_ids(db, artist_id)?,
            ))
        })
        .collect()
}

pub(crate) fn artist_owned_entities_by_artist(
    db: &impl DbAccess,
    artist_ids: &[DbId],
    include_releases: bool,
    include_tracks: bool,
) -> anyhow::Result<ArtistOwnedEntities> {
    let owner_ids_by_artist = crediting_owner_ids_by_artist(db, artist_ids)?;
    let mut all_owner_ids = Vec::new();
    let mut seen_owner_ids = HashSet::new();
    for owner_ids in owner_ids_by_artist.values() {
        for owner_id in owner_ids {
            if seen_owner_ids.insert(*owner_id) {
                all_owner_ids.push(*owner_id);
            }
        }
    }

    let releases_by_id: HashMap<DbId, Release> = if include_releases {
        lyra_db::graph::bulk_fetch_typed(db, all_owner_ids.clone(), "Release")?
    } else {
        HashMap::new()
    };
    let tracks_by_id: HashMap<DbId, Track> = if include_tracks {
        lyra_db::graph::bulk_fetch_typed(db, all_owner_ids, "Track")?
    } else {
        HashMap::new()
    };

    let mut owned = ArtistOwnedEntities::default();
    for artist_id in dedupe_db_ids(artist_ids) {
        let owner_ids = owner_ids_by_artist
            .get(&artist_id)
            .cloned()
            .unwrap_or_default();

        if include_releases {
            let mut releases = Vec::new();
            let mut seen_release_ids = HashSet::new();
            for owner_id in &owner_ids {
                let Some(release) = releases_by_id.get(owner_id) else {
                    continue;
                };
                if seen_release_ids.insert(*owner_id) {
                    releases.push(release.clone());
                }
            }
            owned.releases_by_artist.insert(artist_id, releases);
        }

        if include_tracks {
            let mut tracks = Vec::new();
            let mut seen_track_ids = HashSet::new();
            for owner_id in &owner_ids {
                let Some(track) = tracks_by_id.get(owner_id) else {
                    continue;
                };
                if seen_track_ids.insert(*owner_id) {
                    tracks.push(track.clone());
                }
            }
            sort_album_tracks(&mut tracks);
            owned.tracks_by_artist.insert(artist_id, tracks);
        }
    }

    Ok(owned)
}

pub(crate) fn artist_releases_by_artist(
    db: &impl DbAccess,
    artist_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<Release>>> {
    Ok(artist_owned_entities_by_artist(db, artist_ids, true, false)?.releases_by_artist)
}

pub(crate) fn artist_tracks_by_artist(
    db: &impl DbAccess,
    artist_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<Track>>> {
    Ok(artist_owned_entities_by_artist(db, artist_ids, false, true)?.tracks_by_artist)
}
