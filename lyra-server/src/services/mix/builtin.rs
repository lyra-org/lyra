// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The built-in genre-overlap mixer, which serves the blends no plugin mixer does.

use lyra_db::DbAccess;

use std::collections::{
    HashMap,
    HashSet,
};

use agdb::{
    DbId,
    QueryBuilder,
};
use lyra_db::Track;
use rand::seq::SliceRandom;

use super::{
    MixHandlerSpec,
    MixSeedType,
    MixViewer,
    filter_tracks_by_library_visibility,
    request::ResolvedSeeds,
};
use crate::services::auth::Principal;

const MAX_PER_ARTIST: usize = 3;

/// What the built-in mixer takes: blends of one seed of any type, not excluded, or of history
/// alone.
/// It never serves a request that pins a mixer.
pub(super) fn spec() -> MixHandlerSpec {
    MixHandlerSpec {
        seed_types: vec![
            MixSeedType::Track,
            MixSeedType::Release,
            MixSeedType::Artist,
            MixSeedType::Genre,
            MixSeedType::Playlist,
        ],
        max_seeds: 1,
        exclude: false,
        query: false,
    }
}

/// The built-in blend of a request [`spec`] covers: of its one explicit seed, or of the viewer's
/// history when it has none.
pub(super) fn mix(
    db: &impl DbAccess,
    seeds: &ResolvedSeeds,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    match seeds.explicit.as_slice() {
        [] => builtin_from_recent_listens(db, viewer.require(db)?, viewer, limit),
        [seed] => match seed.seed_type {
            MixSeedType::Track => builtin_from_track(db, seed.db_id, viewer, limit),
            MixSeedType::Release => builtin_from_release(db, seed.db_id, viewer, limit),
            MixSeedType::Artist => builtin_from_artist(db, seed.db_id, viewer, limit),
            MixSeedType::Genre => builtin_from_genre(db, seed.db_id, viewer, limit),
            MixSeedType::Playlist => builtin_from_playlist(db, seed.db_id, viewer, limit),
        },
        _ => anyhow::bail!("the built-in mixer takes one seed"),
    }
}

fn expand_and_weight(
    db: &impl DbAccess,
    seed_genres: &[lyra_db::genres::Genre],
) -> anyhow::Result<Vec<(DbId, u32)>> {
    let seed_ids: Vec<DbId> = seed_genres
        .iter()
        .filter_map(|g| g.db_id.clone().map(DbId::from))
        .collect();
    lyra_db::genres::expand_related(db, &seed_ids, 2)
}

fn builtin_from_track(
    db: &impl DbAccess,
    track_db_id: DbId,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    let releases = lyra_db::releases::get_by_track(db, track_db_id)?;
    let seed_genres = collect_genres_from_releases(db, &releases)?;
    let weighted = expand_and_weight(db, &seed_genres)?;
    tracks_for_genres(db, &weighted, viewer, limit)
}

fn builtin_from_release(
    db: &impl DbAccess,
    release_db_id: DbId,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    let seed_genres = lyra_db::genres::get_for_release(db, release_db_id)?;
    if seed_genres.is_empty() {
        return fallback_from_seed_tracks(
            db,
            lyra_db::tracks::get_direct(db, release_db_id)?,
            viewer,
            limit,
        );
    }
    let weighted = expand_and_weight(db, &seed_genres)?;
    tracks_for_genres(db, &weighted, viewer, limit)
}

fn builtin_from_artist(
    db: &impl DbAccess,
    artist_db_id: DbId,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    let releases = lyra_db::releases::get_by_artist(db, artist_db_id)?;
    // Release credits are the artist's primary discography: when any exist, track credits are
    // never unioned in, so a lone album outranks any number of guest features.
    if releases.is_empty() {
        return builtin_from_artist_track_credits(db, artist_db_id, viewer, limit);
    }
    let seed_genres = collect_genres_from_releases(db, &releases)?;
    if seed_genres.is_empty() {
        let release_ids: Vec<DbId> = releases
            .into_iter()
            .filter_map(|release| release.db_id.map(DbId::from))
            .collect();
        return fallback_from_seed_tracks(
            db,
            lyra_db::tracks::get_by_releases(db, &release_ids)?,
            viewer,
            limit,
        );
    }
    let weighted = expand_and_weight(db, &seed_genres)?;
    tracks_for_genres(db, &weighted, viewer, limit)
}

const TRACK_CREDIT_SEED_COUNT: usize = 50;

/// Seeds artists whose only credits are track-level — features, remixers,
/// compilation and soundtrack contributors — from those tracks' releases.
fn builtin_from_artist_track_credits(
    db: &impl DbAccess,
    artist_db_id: DbId,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    let track_ids = lyra_db::tracks::get_bounded_ids_by_artist(
        db,
        artist_db_id,
        viewer.accessible_library_ids.as_ref(),
        TRACK_CREDIT_SEED_COUNT,
    )?;
    builtin_from_seed_track_ids(db, &track_ids, viewer, limit)
}

fn builtin_from_genre(
    db: &impl DbAccess,
    genre_db_id: DbId,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    // Existence verified by seed resolution in the same read.
    let weighted = lyra_db::genres::expand_related(db, &[genre_db_id], 2)?;
    tracks_for_genres(db, &weighted, viewer, limit)
}

const PLAYLIST_SEED_COUNT: usize = 50;

/// Seeds a playlist from entries spread evenly over it, so a long one is neither read in full
/// for its genres nor stood for by its start alone.
fn builtin_from_playlist(
    db: &impl DbAccess,
    playlist_db_id: DbId,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    let edge_ids: Vec<DbId> = lyra_db::playlists::get_tracks(db, playlist_db_id)?
        .iter()
        .map(|t| t.edge_id)
        .collect();
    if edge_ids.is_empty() {
        return Ok(Vec::new());
    }
    let seed_edge_ids = evenly_spaced(&edge_ids, PLAYLIST_SEED_COUNT);
    let seed_track_ids = lyra_db::playlists::resolve_edge_targets(db, &seed_edge_ids)?;
    let seed_genres = collect_genres_from_track_ids(db, &seed_track_ids)?;
    if seed_genres.is_empty() {
        let track_ids = lyra_db::playlists::resolve_edge_targets(db, &edge_ids)?;
        return fallback_from_seed_track_ids(db, &track_ids, viewer, limit);
    }
    let weighted = expand_and_weight(db, &seed_genres)?;
    tracks_for_genres(db, &weighted, viewer, limit)
}

/// At most `count` of `items` in order, evenly spaced from the first.
fn evenly_spaced<T: Copy>(items: &[T], count: usize) -> Vec<T> {
    if items.len() <= count {
        return items.to_vec();
    }
    (0..count)
        .map(|index| items[index * items.len() / count])
        .collect()
}

const RECENT_LISTEN_COUNT: usize = 50;

fn builtin_from_recent_listens(
    db: &impl DbAccess,
    user_db_id: DbId,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    let track_ids = recent_listen_tracks(db, user_db_id, viewer.accessible_library_ids.as_ref())?
        .into_iter()
        .map(|(track_db_id, _)| track_db_id)
        .collect::<Vec<_>>();
    builtin_from_seed_track_ids(db, &track_ids, viewer, limit)
}

/// The tracks the user played most recently, latest first, each with its public id.
pub(super) fn recent_listen_tracks(
    db: &impl DbAccess,
    user_db_id: DbId,
    accessible_library_ids: Option<&HashSet<String>>,
) -> anyhow::Result<Vec<(DbId, String)>> {
    let mut recent = lyra_db::listens::totals(db, user_db_id)?
        .into_iter()
        .map(|(track, total)| (std::cmp::Reverse(total.last_played_at_ms), track))
        .collect::<Vec<_>>();
    recent.sort_unstable();
    recent.truncate(RECENT_LISTEN_COUNT);

    let recent = recent
        .into_iter()
        .map(|(_, track)| track)
        .collect::<Vec<_>>();
    let mut public_ids = lyra_db::lookup::find_ids_by_db_ids(db, &recent)?;
    let mut tracks = Vec::new();
    for track_db_id in recent {
        if let Some(accessible_library_ids) = accessible_library_ids
            && !track_accessible_to_library_set(db, track_db_id, accessible_library_ids)?
        {
            continue;
        }
        if let Some(public_id) = public_ids.remove(&track_db_id) {
            tracks.push((track_db_id, public_id));
        }
    }

    Ok(tracks)
}

fn track_accessible_to_library_set(
    db: &impl DbAccess,
    track_db_id: DbId,
    accessible_library_ids: &HashSet<String>,
) -> anyhow::Result<bool> {
    Ok(lyra_db::libraries::get_for_entity(db, track_db_id)?
        .into_iter()
        .any(|library| accessible_library_ids.contains(&library.id)))
}

/// Genres of the distinct releases containing `track_ids`. Seed genres come from every release,
/// visible or not, since the tracks they pick are kept to the viewer's libraries afterwards.
fn collect_genres_from_track_ids(
    db: &impl DbAccess,
    track_ids: &[DbId],
) -> anyhow::Result<Vec<lyra_db::genres::Genre>> {
    let releases_by_track = lyra_db::releases::get_by_tracks(db, track_ids)?;
    let mut seen_release_ids = HashSet::new();
    let releases: Vec<lyra_db::Release> = releases_by_track
        .into_values()
        .flatten()
        .filter_map(|r| {
            let id = r.db_id.clone().map(DbId::from)?;
            seen_release_ids.insert(id).then_some(r)
        })
        .collect();
    collect_genres_from_releases(db, &releases)
}

fn collect_genres_from_releases(
    db: &impl DbAccess,
    releases: &[lyra_db::Release],
) -> anyhow::Result<Vec<lyra_db::genres::Genre>> {
    let mut seen = HashSet::new();
    let mut genres = Vec::new();
    for release in releases {
        let Some(release_db_id) = release.db_id.clone().map(DbId::from) else {
            continue;
        };
        for genre in lyra_db::genres::get_for_release(db, release_db_id)? {
            let Some(genre_db_id) = genre.db_id.clone().map(DbId::from) else {
                continue;
            };
            if seen.insert(genre_db_id) {
                genres.push(genre);
            }
        }
    }
    Ok(genres)
}

fn tracks_for_genres(
    db: &impl DbAccess,
    genres: &[(DbId, u32)],
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    if genres.is_empty() {
        return Ok(Vec::new());
    }

    let release_scores = release_weighted_scores(db, genres)?;
    if release_scores.is_empty() {
        return Ok(Vec::new());
    }

    // Group releases by score tier
    let mut releases_by_score: HashMap<u32, Vec<DbId>> = HashMap::new();
    for (&release_id, &score) in &release_scores {
        releases_by_score.entry(score).or_default().push(release_id);
    }
    let mut tiers: Vec<u32> = releases_by_score.keys().copied().collect();
    tiers.sort_unstable_by(|a, b| b.cmp(a));

    let mut rng = rand::rng();
    let mut all_tracks: Vec<Track> = Vec::new();
    let mut seen = HashSet::new();

    // Fetch tracks tier-by-tier
    for tier in &tiers {
        let Some(mut tier_releases) = releases_by_score.remove(tier) else {
            continue;
        };
        tier_releases.shuffle(&mut rng);

        let tier_tracks = lyra_db::tracks::get_direct_many(db, &tier_releases)?;
        let mut tier_flat: Vec<Track> = tier_tracks.into_values().flatten().collect();
        tier_flat.retain(|t| {
            t.db_id
                .clone()
                .map(DbId::from)
                .is_some_and(|id| seen.insert(id))
        });
        tier_flat.shuffle(&mut rng);
        all_tracks.extend(tier_flat);
    }
    all_tracks = filter_tracks_by_library_visibility(
        db,
        all_tracks,
        viewer.accessible_library_ids.as_ref(),
    )?;

    // Partition into unheard and heard, preserving score order within each
    let (unheard, heard) = partition_by_listen_history(db, all_tracks, viewer.principal.as_ref())?;

    let mut combined = unheard;
    combined.extend(heard);

    let result = cap_per_artist(db, combined, limit)?;

    Ok(result)
}

/// Mixes from seed track ids: their releases' genres, or the seed tracks themselves
/// when those releases carry no genres.
fn builtin_from_seed_track_ids(
    db: &impl DbAccess,
    track_ids: &[DbId],
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    if track_ids.is_empty() {
        return Ok(Vec::new());
    }

    let seed_genres = collect_genres_from_track_ids(db, track_ids)?;
    if seed_genres.is_empty() {
        return fallback_from_seed_track_ids(db, track_ids, viewer, limit);
    }
    let weighted = expand_and_weight(db, &seed_genres)?;
    tracks_for_genres(db, &weighted, viewer, limit)
}

fn fallback_from_seed_track_ids(
    db: &impl DbAccess,
    track_ids: &[DbId],
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    let tracks_by_id = lyra_db::tracks::get_by_ids(db, track_ids)?;
    let tracks = track_ids
        .iter()
        .filter_map(|id| tracks_by_id.get(id).cloned())
        .collect();
    fallback_from_seed_tracks(db, tracks, viewer, limit)
}

fn fallback_from_seed_tracks(
    db: &impl DbAccess,
    mut tracks: Vec<Track>,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    tracks =
        filter_tracks_by_library_visibility(db, tracks, viewer.accessible_library_ids.as_ref())?;
    if tracks.is_empty() {
        return Ok(tracks);
    }

    tracks.shuffle(&mut rand::rng());
    let (unheard, heard) = partition_by_listen_history(db, tracks, viewer.principal.as_ref())?;
    let mut combined = unheard;
    combined.extend(heard);
    cap_per_artist(db, combined, limit)
}

fn release_weighted_scores(
    db: &impl DbAccess,
    genres: &[(DbId, u32)],
) -> anyhow::Result<HashMap<DbId, u32>> {
    let mut scores: HashMap<DbId, u32> = HashMap::new();
    for &(genre_id, weight) in genres {
        let releases: Vec<lyra_db::Release> = db
            .exec(
                QueryBuilder::select()
                    .elements::<lyra_db::Release>()
                    .search()
                    .from(genre_id)
                    .where_()
                    .neighbor()
                    .end_where()
                    .query(),
            )?
            .try_into()?;
        for release in releases {
            if let Some(db_id) = release.db_id.map(DbId::from) {
                *scores.entry(db_id).or_insert(0) += weight;
            }
        }
    }
    Ok(scores)
}

fn partition_by_listen_history(
    db: &impl DbAccess,
    tracks: Vec<Track>,
    viewer: Option<&Principal>,
) -> anyhow::Result<(Vec<Track>, Vec<Track>)> {
    let Some(viewer) = viewer else {
        return Ok((tracks, Vec::new()));
    };
    let user_db_id = viewer.require(db)?;

    let listened = lyra_db::listens::listened_track_ids(db, user_db_id)?;

    let mut unheard = Vec::new();
    let mut heard = Vec::new();
    for track in tracks {
        let track_db_id = track.db_id.clone().map(DbId::from);
        if !track_db_id.is_some_and(|id| listened.contains(&id)) {
            unheard.push(track);
        } else {
            heard.push(track);
        }
    }

    Ok((unheard, heard))
}

fn cap_per_artist(
    db: &impl DbAccess,
    tracks: Vec<Track>,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    let track_ids: Vec<DbId> = tracks
        .iter()
        .filter_map(|t| t.db_id.clone().map(DbId::from))
        .collect();

    let artists_by_track = lyra_db::artists::get_many_by_owner(db, &track_ids)?;

    let primary_artist_for = |track: &Track| -> Option<DbId> {
        let track_db_id = track.db_id.clone().map(DbId::from)?;
        artists_by_track
            .get(&track_db_id)?
            .first()?
            .db_id
            .clone()
            .map(DbId::from)
    };

    // First pass: prefer diversity — cap per artist
    let mut artist_counts: HashMap<DbId, usize> = HashMap::new();
    let mut result = Vec::with_capacity(limit);
    let mut overflow = Vec::new();

    for track in tracks {
        match primary_artist_for(&track) {
            Some(artist_id) => {
                let count = artist_counts.entry(artist_id).or_insert(0);
                if *count < MAX_PER_ARTIST {
                    *count += 1;
                    result.push(track);
                } else {
                    overflow.push(track);
                }
            }
            None => {
                result.push(track);
            }
        }
    }

    // Second pass: if under limit, backfill from overflow
    if result.len() < limit {
        for track in overflow {
            result.push(track);
            if result.len() >= limit {
                break;
            }
        }
    }

    result.truncate(limit);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::mix::{
        DEFAULT_LIMIT,
        MAX_LIMIT,
    };
    use lyra_db::DbAccessMut;
    use lyra_db::{
        fixtures::{
            connect,
            insert_artist,
            insert_release,
            insert_track,
            place_track,
        },
        genres,
        test_db::{
            connect_artist,
            insert_library,
            new_test_db,
        },
    };

    #[test]
    fn from_track_returns_genre_matched_tracks() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let rock_id = genres::resolve_by_name(&mut db, "Rock")?;
        let jazz_id = genres::resolve_by_name(&mut db, "Jazz")?;

        let release_a = insert_release(&mut db, "Rock Release")?;
        genres::link_to_release(&mut db, rock_id, release_a)?;
        let track_a = insert_track(&mut db, "Rock Track")?;
        lyra_db::fixtures::link_track(&mut db, release_a, track_a)?;

        let release_b = insert_release(&mut db, "Another Rock Release")?;
        genres::link_to_release(&mut db, rock_id, release_b)?;
        let track_b = insert_track(&mut db, "Another Rock Track")?;
        lyra_db::fixtures::link_track(&mut db, release_b, track_b)?;

        let release_c = insert_release(&mut db, "Jazz Release")?;
        genres::link_to_release(&mut db, jazz_id, release_c)?;
        let track_c = insert_track(&mut db, "Jazz Track")?;
        lyra_db::fixtures::link_track(&mut db, release_c, track_c)?;

        let result = builtin_from_track(&db, track_a, &MixViewer::default(), DEFAULT_LIMIT)?;

        let titles: HashSet<&str> = result.iter().map(|t| t.track_title.as_str()).collect();
        assert!(titles.contains("Rock Track"));
        assert!(titles.contains("Another Rock Track"));
        assert!(!titles.contains("Jazz Track"));

        Ok(())
    }

    #[test]
    fn from_release_returns_genre_matched_tracks() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let jazz_id = genres::resolve_by_name(&mut db, "Jazz")?;

        let release_a = insert_release(&mut db, "Jazz Release A")?;
        genres::link_to_release(&mut db, jazz_id, release_a)?;
        let track_a = insert_track(&mut db, "Jazz A")?;
        lyra_db::fixtures::link_track(&mut db, release_a, track_a)?;

        let release_b = insert_release(&mut db, "Jazz Release B")?;
        genres::link_to_release(&mut db, jazz_id, release_b)?;
        let track_b = insert_track(&mut db, "Jazz B")?;
        lyra_db::fixtures::link_track(&mut db, release_b, track_b)?;

        let result = builtin_from_release(&db, release_a, &MixViewer::default(), DEFAULT_LIMIT)?;
        assert_eq!(result.len(), 2);

        Ok(())
    }

    #[test]
    fn from_release_without_genres_returns_seed_tracks() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let release = insert_release(&mut db, "No Genre Release")?;
        let track_a = insert_track(&mut db, "Seed A")?;
        let track_b = insert_track(&mut db, "Seed B")?;
        lyra_db::fixtures::link_track(&mut db, release, track_a)?;
        lyra_db::fixtures::link_track(&mut db, release, track_b)?;

        let result = builtin_from_release(&db, release, &MixViewer::default(), DEFAULT_LIMIT)?;
        let titles: HashSet<&str> = result.iter().map(|t| t.track_title.as_str()).collect();
        assert_eq!(titles.len(), 2);
        assert!(titles.contains("Seed A"));
        assert!(titles.contains("Seed B"));

        Ok(())
    }

    #[test]
    fn from_artist_returns_genre_matched_tracks() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let blues_id = genres::resolve_by_name(&mut db, "Blues")?;

        let artist = insert_artist(&mut db, "BB King")?;
        let release = insert_release(&mut db, "Live at the Regal")?;
        connect_artist(&mut db, release, artist)?;
        genres::link_to_release(&mut db, blues_id, release)?;
        let track = insert_track(&mut db, "Every Day I Have the Blues")?;
        lyra_db::fixtures::link_track(&mut db, release, track)?;

        let release_b = insert_release(&mut db, "Other Blues")?;
        genres::link_to_release(&mut db, blues_id, release_b)?;
        let track_b = insert_track(&mut db, "Blues Track")?;
        lyra_db::fixtures::link_track(&mut db, release_b, track_b)?;

        let result = builtin_from_artist(&db, artist, &MixViewer::default(), DEFAULT_LIMIT)?;
        assert_eq!(result.len(), 2);

        Ok(())
    }

    #[test]
    fn from_artist_without_genres_returns_artist_release_tracks() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let artist = insert_artist(&mut db, "No Genre Artist")?;
        let release = insert_release(&mut db, "No Genre Release")?;
        connect_artist(&mut db, release, artist)?;
        let track_a = insert_track(&mut db, "Artist A")?;
        let track_b = insert_track(&mut db, "Artist B")?;
        lyra_db::fixtures::link_track(&mut db, release, track_a)?;
        lyra_db::fixtures::link_track(&mut db, release, track_b)?;

        let result = builtin_from_artist(&db, artist, &MixViewer::default(), DEFAULT_LIMIT)?;
        let titles: HashSet<&str> = result.iter().map(|t| t.track_title.as_str()).collect();
        assert_eq!(titles.len(), 2);
        assert!(titles.contains("Artist A"));
        assert!(titles.contains("Artist B"));

        Ok(())
    }

    #[test]
    fn from_artist_with_only_track_credits_returns_genre_matched_tracks() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let soul_id = genres::resolve_by_name(&mut db, "Soul")?;
        let polka_id = genres::resolve_by_name(&mut db, "Polka")?;

        let album_artist = insert_artist(&mut db, "Various Artists")?;
        let featured = insert_artist(&mut db, "Featured Guest")?;

        let compilation = insert_release(&mut db, "Soul Compilation")?;
        connect_artist(&mut db, compilation, album_artist)?;
        genres::link_to_release(&mut db, soul_id, compilation)?;
        let guest_track = insert_track(&mut db, "Guest Verse")?;
        lyra_db::fixtures::link_track(&mut db, compilation, guest_track)?;
        connect_artist(&mut db, guest_track, featured)?;

        let other_release = insert_release(&mut db, "Other Soul")?;
        genres::link_to_release(&mut db, soul_id, other_release)?;
        let other_track = insert_track(&mut db, "Other Soul Track")?;
        lyra_db::fixtures::link_track(&mut db, other_release, other_track)?;

        let polka_release = insert_release(&mut db, "Polka Release")?;
        genres::link_to_release(&mut db, polka_id, polka_release)?;
        let polka_track = insert_track(&mut db, "Polka Track")?;
        lyra_db::fixtures::link_track(&mut db, polka_release, polka_track)?;

        assert!(
            lyra_db::releases::get_by_artist(&db, featured)?.is_empty(),
            "fixture invariant broken: featured artist has a release-level credit"
        );

        let result = builtin_from_artist(&db, featured, &MixViewer::default(), DEFAULT_LIMIT)?;
        let titles: HashSet<&str> = result.iter().map(|t| t.track_title.as_str()).collect();
        assert!(titles.contains("Guest Verse"));
        assert!(titles.contains("Other Soul Track"));
        assert!(!titles.contains("Polka Track"));

        Ok(())
    }

    #[test]
    fn from_artist_with_only_track_credits_without_genres_returns_credited_tracks()
    -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let album_artist = insert_artist(&mut db, "Soundtrack Host")?;
        let remixer = insert_artist(&mut db, "Remixer")?;

        let release = insert_release(&mut db, "No Genre Soundtrack")?;
        connect_artist(&mut db, release, album_artist)?;
        let remix_a = insert_track(&mut db, "Remix A")?;
        let remix_b = insert_track(&mut db, "Remix B")?;
        let host_track = insert_track(&mut db, "Host Track")?;
        lyra_db::fixtures::link_track(&mut db, release, remix_a)?;
        lyra_db::fixtures::link_track(&mut db, release, remix_b)?;
        lyra_db::fixtures::link_track(&mut db, release, host_track)?;
        connect_artist(&mut db, remix_a, remixer)?;
        connect_artist(&mut db, remix_b, remixer)?;

        let result = builtin_from_artist(&db, remixer, &MixViewer::default(), DEFAULT_LIMIT)?;
        let titles: HashSet<&str> = result.iter().map(|t| t.track_title.as_str()).collect();
        assert_eq!(titles, HashSet::from(["Remix A", "Remix B"]));

        Ok(())
    }

    #[test]
    fn artist_track_credit_seeds_filter_visibility_before_deterministic_cap() -> anyhow::Result<()>
    {
        let mut db = new_test_db()?;

        let artist = insert_artist(&mut db, "Prolific Guest")?;
        let visible_library = insert_library(&mut db, "Visible", "/music/visible")?;
        let hidden_library = insert_library(&mut db, "Hidden", "/music/hidden")?;
        let visible_library_public_id = lyra_db::libraries::get_by_id(&db, visible_library)?
            .expect("visible library exists")
            .id;
        let visible_release = insert_release(&mut db, "Visible Release")?;
        let hidden_release = insert_release(&mut db, "Hidden Release")?;
        connect(&mut db, visible_library, visible_release)?;
        connect(&mut db, hidden_library, hidden_release)?;

        let mut visible_track_ids = Vec::new();
        for index in 0..55 {
            let track = insert_track(&mut db, &format!("Visible {index:02}"))?;
            lyra_db::fixtures::link_track(&mut db, visible_release, track)?;
            connect_artist(&mut db, track, artist)?;
            visible_track_ids.push(track);
        }
        for index in 0..60 {
            let track = insert_track(&mut db, &format!("Hidden {index:02}"))?;
            lyra_db::fixtures::link_track(&mut db, hidden_release, track)?;
            connect_artist(&mut db, track, artist)?;
        }
        assert!(lyra_db::releases::get_by_artist(&db, artist)?.is_empty());

        let viewer = MixViewer {
            accessible_library_ids: Some(HashSet::from([visible_library_public_id])),
            ..MixViewer::default()
        };
        let expected_seed_ids = visible_track_ids
            .into_iter()
            .rev()
            .take(TRACK_CREDIT_SEED_COUNT)
            .collect::<Vec<_>>();
        let first_seed_ids = lyra_db::tracks::get_bounded_ids_by_artist(
            &db,
            artist,
            viewer.accessible_library_ids.as_ref(),
            TRACK_CREDIT_SEED_COUNT,
        )?;
        let second_seed_ids = lyra_db::tracks::get_bounded_ids_by_artist(
            &db,
            artist,
            viewer.accessible_library_ids.as_ref(),
            TRACK_CREDIT_SEED_COUNT,
        )?;
        assert_eq!(first_seed_ids, expected_seed_ids);
        assert_eq!(second_seed_ids, expected_seed_ids);

        let result = builtin_from_artist(&db, artist, &viewer, DEFAULT_LIMIT)?;
        let result_ids = result
            .iter()
            .filter_map(|track| track.db_id.clone().map(DbId::from))
            .collect::<HashSet<_>>();
        assert_eq!(result.len(), TRACK_CREDIT_SEED_COUNT);
        assert_eq!(result_ids, expected_seed_ids.into_iter().collect());
        Ok(())
    }

    #[test]
    fn artist_diversity_caps_per_artist() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let rock_id = genres::resolve_by_name(&mut db, "Rock")?;
        let prolific = insert_artist(&mut db, "Prolific Artist")?;
        let other = insert_artist(&mut db, "Other Artist")?;

        // 5 tracks by the prolific artist
        for i in 0..5 {
            let release = insert_release(&mut db, &format!("Prolific Release {i}"))?;
            genres::link_to_release(&mut db, rock_id, release)?;
            let track = insert_track(&mut db, &format!("Prolific Track {i}"))?;
            lyra_db::fixtures::link_track(&mut db, release, track)?;
            connect_artist(&mut db, track, prolific)?;
        }

        // 2 tracks by another artist
        for i in 0..2 {
            let release = insert_release(&mut db, &format!("Other Release {i}"))?;
            genres::link_to_release(&mut db, rock_id, release)?;
            let track = insert_track(&mut db, &format!("Other Track {i}"))?;
            lyra_db::fixtures::link_track(&mut db, release, track)?;
            connect_artist(&mut db, track, other)?;
        }

        let seed_release = insert_release(&mut db, "Seed")?;
        genres::link_to_release(&mut db, rock_id, seed_release)?;
        let seed_track = insert_track(&mut db, "Seed Track")?;
        lyra_db::fixtures::link_track(&mut db, seed_release, seed_track)?;
        connect_artist(&mut db, seed_track, prolific)?;

        // With a tight limit, the cap should prefer diversity
        let result = builtin_from_track(&db, seed_track, &MixViewer::default(), 5)?;
        assert_eq!(result.len(), 5);

        // Prolific artist should be capped at MAX_PER_ARTIST in the first pass,
        // so with limit=5, other artist's tracks should all appear
        let other_count = result
            .iter()
            .filter(|t| t.track_title.starts_with("Other"))
            .count();
        assert_eq!(other_count, 2);

        let prolific_count = result
            .iter()
            .filter(|t| t.track_title.starts_with("Prolific") || t.track_title.starts_with("Seed"))
            .count();
        assert_eq!(prolific_count, 3);

        Ok(())
    }

    #[test]
    fn artist_diversity_backfills_when_under_limit() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let rock_id = genres::resolve_by_name(&mut db, "Rock")?;
        let solo = insert_artist(&mut db, "Solo Artist")?;

        // 5 tracks all by the same artist — only source of tracks
        for i in 0..5 {
            let release = insert_release(&mut db, &format!("Solo Release {i}"))?;
            genres::link_to_release(&mut db, rock_id, release)?;
            let track = insert_track(&mut db, &format!("Solo Track {i}"))?;
            lyra_db::fixtures::link_track(&mut db, release, track)?;
            connect(&mut db, track, solo)?;
        }

        let seed_release = insert_release(&mut db, "Seed")?;
        genres::link_to_release(&mut db, rock_id, seed_release)?;
        let seed_track = insert_track(&mut db, "Seed Track")?;
        lyra_db::fixtures::link_track(&mut db, seed_release, seed_track)?;
        connect(&mut db, seed_track, solo)?;

        // All 6 tracks are by the same artist, but backfill should include them all
        let result = builtin_from_track(&db, seed_track, &MixViewer::default(), DEFAULT_LIMIT)?;
        assert_eq!(result.len(), 6);

        Ok(())
    }

    fn insert_user(db: &mut impl DbAccessMut) -> anyhow::Result<DbId> {
        use agdb::QueryBuilder;
        use lyra_db::users::User;

        let user = User {
            db_id: None,
            id: lyra_db::nanoid(),
            username: "testuser".to_string(),
            password: "hashed".to_string(),
        };
        let user_id = db
            .exec_mut(QueryBuilder::insert().element(&user).query())?
            .ids()[0];
        Ok(user_id)
    }

    #[test]
    fn recent_listen_tracks_are_the_latest_played_first_each_once() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_id = insert_user(&mut db)?;
        let early = insert_track(&mut db, "Early")?;
        let replayed = insert_track(&mut db, "Replayed")?;
        let late = insert_track(&mut db, "Late")?;
        for (track, started_at_ms) in [(replayed, 1_000), (early, 2_000), (late, 3_000)] {
            lyra_db::fixtures::insert_listen(&mut db, user_id, track, started_at_ms)?;
        }
        lyra_db::fixtures::insert_listen(&mut db, user_id, replayed, 4_000)?;

        let recents = recent_listen_tracks(&db, user_id, None)?;

        assert_eq!(
            recents.iter().map(|(track, _)| *track).collect::<Vec<_>>(),
            vec![replayed, late, early]
        );
        assert_eq!(
            Some(&recents[0].1),
            lyra_db::lookup::find_id_by_db_id(&db, replayed)?.as_ref()
        );
        Ok(())
    }

    #[test]
    fn recent_listen_track_ids_filters_by_current_library_access() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_id = insert_user(&mut db)?;
        let library_id = insert_library(&mut db, "Recent Access", "/tmp/lyra-recent-access")?;
        let library_public_id = lyra_db::lookup::find_id_by_db_id(&db, library_id)?
            .ok_or_else(|| anyhow::anyhow!("library missing public id"))?;
        let track = insert_track(&mut db, "Visible Recent Track")?;
        place_track(&mut db, library_id, track)?;
        lyra_db::fixtures::insert_listen(&mut db, user_id, track, 1_000_000)?;

        let hidden = recent_listen_tracks(&db, user_id, Some(&HashSet::new()))?;
        assert!(
            hidden.is_empty(),
            "recent-listen seeds must be hidden without access to the containing library",
        );

        let visible_libraries = HashSet::from([library_public_id]);
        let visible = recent_listen_tracks(&db, user_id, Some(&visible_libraries))?;
        assert_eq!(
            visible
                .into_iter()
                .map(|(track, _)| track)
                .collect::<Vec<_>>(),
            vec![track]
        );
        Ok(())
    }

    #[test]
    fn unheard_tracks_appear_before_heard() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let rock_id = genres::resolve_by_name(&mut db, "Rock")?;
        let user_id = insert_user(&mut db)?;

        // Create heard tracks
        let mut heard_track_ids = Vec::new();
        for i in 0..3 {
            let release = insert_release(&mut db, &format!("Heard Release {i}"))?;
            genres::link_to_release(&mut db, rock_id, release)?;
            let track = insert_track(&mut db, &format!("Heard Track {i}"))?;
            lyra_db::fixtures::link_track(&mut db, release, track)?;
            lyra_db::fixtures::insert_listen(&mut db, user_id, track, 1_000_000)?;
            heard_track_ids.push(track);
        }

        // Create unheard tracks
        for i in 0..3 {
            let release = insert_release(&mut db, &format!("Unheard Release {i}"))?;
            genres::link_to_release(&mut db, rock_id, release)?;
            let track = insert_track(&mut db, &format!("Unheard Track {i}"))?;
            lyra_db::fixtures::link_track(&mut db, release, track)?;
        }

        let seed_release = insert_release(&mut db, "Seed")?;
        genres::link_to_release(&mut db, rock_id, seed_release)?;
        let seed_track = insert_track(&mut db, "Seed Track")?;
        lyra_db::fixtures::link_track(&mut db, seed_release, seed_track)?;

        let result = builtin_from_track(
            &db,
            seed_track,
            &MixViewer {
                principal: Some(Principal::for_user(
                    &db,
                    user_id,
                    Vec::new(),
                    HashSet::new(),
                )),
                ..MixViewer::default()
            },
            DEFAULT_LIMIT,
        )?;

        // All 7 tracks should be present (3 heard + 3 unheard + 1 seed)
        assert_eq!(result.len(), 7);

        // The first 4 tracks should all be unheard (3 unheard + 1 seed)
        let heard_ids: HashSet<DbId> = heard_track_ids.into_iter().collect();
        let first_four: Vec<bool> = result[..4]
            .iter()
            .map(|t| {
                t.db_id
                    .clone()
                    .map(DbId::from)
                    .is_some_and(|id| heard_ids.contains(&id))
            })
            .collect();
        assert!(
            first_four.iter().all(|&is_heard| !is_heard),
            "expected first 4 tracks to be unheard, but some were heard"
        );

        Ok(())
    }

    #[test]
    fn higher_genre_overlap_ranks_first() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let rock_id = genres::resolve_by_name(&mut db, "Rock")?;
        let blues_id = genres::resolve_by_name(&mut db, "Blues")?;
        let pop_id = genres::resolve_by_name(&mut db, "Pop")?;

        // Seed track: Rock + Blues
        let seed_release = insert_release(&mut db, "Seed Release")?;
        genres::link_to_release(&mut db, rock_id, seed_release)?;
        genres::link_to_release(&mut db, blues_id, seed_release)?;
        let seed_track = insert_track(&mut db, "Seed Track")?;
        lyra_db::fixtures::link_track(&mut db, seed_release, seed_track)?;

        // Release with 2 genre overlap (Rock + Blues) — should rank higher
        let high_release = insert_release(&mut db, "High Overlap")?;
        genres::link_to_release(&mut db, rock_id, high_release)?;
        genres::link_to_release(&mut db, blues_id, high_release)?;
        let high_track = insert_track(&mut db, "High Overlap Track")?;
        lyra_db::fixtures::link_track(&mut db, high_release, high_track)?;

        // Release with 1 genre overlap (Rock only) — should rank lower
        let low_release = insert_release(&mut db, "Low Overlap")?;
        genres::link_to_release(&mut db, rock_id, low_release)?;
        genres::link_to_release(&mut db, pop_id, low_release)?;
        let low_track = insert_track(&mut db, "Low Overlap Track")?;
        lyra_db::fixtures::link_track(&mut db, low_release, low_track)?;

        let result = builtin_from_track(&db, seed_track, &MixViewer::default(), DEFAULT_LIMIT)?;
        assert_eq!(result.len(), 3);

        // Find positions of high and low overlap tracks
        let high_pos = result
            .iter()
            .position(|t| t.track_title == "High Overlap Track")
            .expect("high overlap track present");
        let low_pos = result
            .iter()
            .position(|t| t.track_title == "Low Overlap Track")
            .expect("low overlap track present");

        assert!(
            high_pos < low_pos,
            "expected high overlap track (pos {high_pos}) before low overlap track (pos {low_pos})"
        );

        Ok(())
    }

    #[test]
    fn from_recent_listens_uses_listened_genres() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let rock_id = genres::resolve_by_name(&mut db, "Rock")?;
        let jazz_id = genres::resolve_by_name(&mut db, "Jazz")?;
        let user_id = insert_user(&mut db)?;

        // User listened to a Rock track
        let listened_release = insert_release(&mut db, "Listened Rock Release")?;
        genres::link_to_release(&mut db, rock_id, listened_release)?;
        let listened_track = insert_track(&mut db, "Listened Rock Track")?;
        lyra_db::fixtures::link_track(&mut db, listened_release, listened_track)?;
        lyra_db::fixtures::insert_listen(&mut db, user_id, listened_track, 1_000_000)?;

        // Other Rock tracks in library (should appear in mix)
        let rock_release = insert_release(&mut db, "Other Rock Release")?;
        genres::link_to_release(&mut db, rock_id, rock_release)?;
        let rock_track = insert_track(&mut db, "Other Rock Track")?;
        lyra_db::fixtures::link_track(&mut db, rock_release, rock_track)?;

        // Jazz tracks in library (should NOT appear — user hasn't listened to jazz)
        let jazz_release = insert_release(&mut db, "Jazz Release")?;
        genres::link_to_release(&mut db, jazz_id, jazz_release)?;
        let jazz_track = insert_track(&mut db, "Jazz Track")?;
        lyra_db::fixtures::link_track(&mut db, jazz_release, jazz_track)?;

        let viewer = MixViewer {
            principal: Some(Principal::for_user(
                &db,
                user_id,
                Vec::new(),
                HashSet::new(),
            )),
            ..MixViewer::default()
        };
        let result = builtin_from_recent_listens(&db, user_id, &viewer, DEFAULT_LIMIT)?;

        let titles: HashSet<&str> = result.iter().map(|t| t.track_title.as_str()).collect();
        assert!(titles.contains("Other Rock Track"));
        assert!(titles.contains("Listened Rock Track"));
        assert!(!titles.contains("Jazz Track"));

        Ok(())
    }

    #[test]
    fn from_genre_returns_tracks_in_that_genre() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let rock_id = genres::resolve_by_name(&mut db, "Rock")?;
        let jazz_id = genres::resolve_by_name(&mut db, "Jazz")?;

        let release_a = insert_release(&mut db, "Rock A")?;
        genres::link_to_release(&mut db, rock_id, release_a)?;
        let track_a = insert_track(&mut db, "Rock Track A")?;
        lyra_db::fixtures::link_track(&mut db, release_a, track_a)?;

        let release_b = insert_release(&mut db, "Rock B")?;
        genres::link_to_release(&mut db, rock_id, release_b)?;
        let track_b = insert_track(&mut db, "Rock Track B")?;
        lyra_db::fixtures::link_track(&mut db, release_b, track_b)?;

        let release_c = insert_release(&mut db, "Jazz C")?;
        genres::link_to_release(&mut db, jazz_id, release_c)?;
        let track_c = insert_track(&mut db, "Jazz Track C")?;
        lyra_db::fixtures::link_track(&mut db, release_c, track_c)?;

        let result = builtin_from_genre(&db, rock_id, &MixViewer::default(), DEFAULT_LIMIT)?;
        let titles: HashSet<&str> = result.iter().map(|t| t.track_title.as_str()).collect();
        assert!(titles.contains("Rock Track A"));
        assert!(titles.contains("Rock Track B"));
        assert!(!titles.contains("Jazz Track C"));

        Ok(())
    }

    #[test]
    fn from_playlist_uses_track_genres() -> anyhow::Result<()> {
        use lyra_db::playlists::{
            self,
            Playlist,
        };

        let mut db = new_test_db()?;

        let rock_id = genres::resolve_by_name(&mut db, "Rock")?;
        let jazz_id = genres::resolve_by_name(&mut db, "Jazz")?;
        let pop_id = genres::resolve_by_name(&mut db, "Pop")?;
        let user_id = insert_user(&mut db)?;

        // Pin the fixture invariant so a future taxonomy seeding Pop fails loudly.
        let related_to_rock = genres::expand_related(&db, &[rock_id], 2)?;
        let related_to_jazz = genres::expand_related(&db, &[jazz_id], 2)?;
        assert!(
            !related_to_rock.iter().any(|(id, _)| *id == pop_id),
            "fixture invariant broken: Pop is reachable from Rock at depth 2"
        );
        assert!(
            !related_to_jazz.iter().any(|(id, _)| *id == pop_id),
            "fixture invariant broken: Pop is reachable from Jazz at depth 2"
        );

        let release_p1 = insert_release(&mut db, "Playlist Rock")?;
        genres::link_to_release(&mut db, rock_id, release_p1)?;
        let track_p1 = insert_track(&mut db, "Playlist Rock Track")?;
        lyra_db::fixtures::link_track(&mut db, release_p1, track_p1)?;

        let release_p2 = insert_release(&mut db, "Playlist Jazz")?;
        genres::link_to_release(&mut db, jazz_id, release_p2)?;
        let track_p2 = insert_track(&mut db, "Playlist Jazz Track")?;
        lyra_db::fixtures::link_track(&mut db, release_p2, track_p2)?;

        let release_other_rock = insert_release(&mut db, "Other Rock")?;
        genres::link_to_release(&mut db, rock_id, release_other_rock)?;
        let track_other_rock = insert_track(&mut db, "Other Rock Track")?;
        lyra_db::fixtures::link_track(&mut db, release_other_rock, track_other_rock)?;

        let release_other_jazz = insert_release(&mut db, "Other Jazz")?;
        genres::link_to_release(&mut db, jazz_id, release_other_jazz)?;
        let track_other_jazz = insert_track(&mut db, "Other Jazz Track")?;
        lyra_db::fixtures::link_track(&mut db, release_other_jazz, track_other_jazz)?;

        let release_pop = insert_release(&mut db, "Pop Release")?;
        genres::link_to_release(&mut db, pop_id, release_pop)?;
        let track_pop = insert_track(&mut db, "Pop Track")?;
        lyra_db::fixtures::link_track(&mut db, release_pop, track_pop)?;

        let playlist = Playlist {
            db_id: None,
            id: lyra_db::nanoid(),
            name: "Mix Seed".to_string(),
            description: None,
            is_public: Some(true),
            created_at_ms: Some(0),
            updated_at_ms: Some(0),
            revision: 1,
            created_request_id: None,
        };
        let playlist_db_id = playlists::create(&mut db, &playlist, user_id, &[])?;
        playlists::add_track(&mut db, playlist_db_id, track_p1)?;
        playlists::add_track(&mut db, playlist_db_id, track_p2)?;

        let result =
            builtin_from_playlist(&db, playlist_db_id, &MixViewer::default(), DEFAULT_LIMIT)?;
        let titles: HashSet<&str> = result.iter().map(|t| t.track_title.as_str()).collect();
        assert!(titles.contains("Other Rock Track"));
        assert!(titles.contains("Other Jazz Track"));
        assert!(!titles.contains("Pop Track"));

        Ok(())
    }

    #[test]
    fn from_playlist_seeds_a_long_playlist_from_entries_spread_over_it() -> anyhow::Result<()> {
        use lyra_db::playlists::{
            self,
            Playlist,
        };

        let mut db = new_test_db()?;
        let user_id = insert_user(&mut db)?;
        let genre_release = |db: &mut _, name: &str| -> anyhow::Result<(DbId, DbId)> {
            let genre = genres::resolve_by_name(db, name)?;
            let held = insert_release(db, &format!("Playlist {name}"))?;
            genres::link_to_release(db, genre, held)?;
            let other = insert_release(db, &format!("Other {name}"))?;
            genres::link_to_release(db, genre, other)?;
            let other_track = insert_track(db, &format!("Other {name} Track"))?;
            lyra_db::fixtures::link_track(db, other, other_track)?;
            Ok((genre, held))
        };
        let (rock_id, rock) = genre_release(&mut db, "Rock")?;
        let (jazz_id, jazz) = genre_release(&mut db, "Jazz")?;
        let (pop_id, pop) = genre_release(&mut db, "Pop")?;
        assert!(
            !genres::expand_related(&db, &[rock_id, jazz_id], 2)?
                .iter()
                .any(|(id, _)| *id == pop_id),
            "fixture invariant broken: Pop is reachable from Rock or Jazz at depth 2"
        );

        let playlist = Playlist {
            db_id: None,
            id: lyra_db::nanoid(),
            name: "Long Mix Seed".to_string(),
            description: None,
            is_public: Some(true),
            created_at_ms: Some(0),
            updated_at_ms: Some(0),
            revision: 1,
            created_request_id: None,
        };
        let playlist_db_id = playlists::create(&mut db, &playlist, user_id, &[])?;
        // Twice the seed count, so every other entry seeds: Pop sits on one that doesn't.
        for index in 0..PLAYLIST_SEED_COUNT * 2 {
            let release = match index {
                1 => pop,
                _ if index < PLAYLIST_SEED_COUNT => rock,
                _ => jazz,
            };
            let track = insert_track(&mut db, &format!("Entry {index}"))?;
            lyra_db::fixtures::link_track(&mut db, release, track)?;
            playlists::add_track(&mut db, playlist_db_id, track)?;
        }

        let result = builtin_from_playlist(&db, playlist_db_id, &MixViewer::default(), MAX_LIMIT)?;
        let titles: HashSet<&str> = result.iter().map(|t| t.track_title.as_str()).collect();
        assert!(titles.contains("Other Rock Track"));
        assert!(titles.contains("Other Jazz Track"));
        assert!(!titles.contains("Other Pop Track"));

        Ok(())
    }
}
