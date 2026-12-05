// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::{
        BTreeMap,
        HashMap,
    },
    path::Path,
};

use crate::{
    ParsedReleaseGroup,
    ReleaseCoalesceTrack,
    artists::normalize_unicode_nfc,
    normalize_barcode,
};

#[derive(Debug, Clone)]
struct ReleaseGroupCandidate<T: ReleaseCoalesceTrack> {
    source_dir: String,
    tracks: Vec<T>,
    inferred_disc_from_dir: Option<u32>,
}

impl<T: ReleaseCoalesceTrack> ReleaseGroupCandidate<T> {
    /// The disc a track sits on: its tag's, else its disc folder's, else the first.
    fn disc_of(&self, track: &T) -> u32 {
        track.disc().or(self.inferred_disc_from_dir).unwrap_or(1)
    }

    /// Each track's disc and track position, or `None` when a track has no track number.
    fn positions(&self) -> Option<Vec<(DiscTrack, &T)>> {
        self.tracks
            .iter()
            .map(|track| {
                Some((
                    DiscTrack {
                        disc: self.disc_of(track),
                        track: track.track()?,
                    },
                    track,
                ))
            })
            .collect()
    }

    /// Whether no track names a disc, by its tags or its folder.
    fn disc_less(&self) -> bool {
        self.inferred_disc_from_dir.is_none()
            && self.tracks.iter().all(|track| track.disc().is_none())
    }

    fn nested_in(&self, other: &Self) -> bool {
        let (own, other) = (Path::new(&self.source_dir), Path::new(&other.source_dir));
        own != other && own.starts_with(other)
    }
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
struct DiscTrack {
    disc: u32,
    track: u32,
}

/// One release the folders assemble, and whether a member took a disc number of its own.
struct Bucket<T: ReleaseCoalesceTrack> {
    members: Vec<ReleaseGroupCandidate<T>>,
    assembled: bool,
}

enum Join {
    /// The candidate's positions are free: it joins as it is.
    Merge,
    /// The candidate repeats positions with other tracks: it joins as this disc.
    Disc(u32),
}

pub fn coalesce_release_groups<T: ReleaseCoalesceTrack>(
    groups: Vec<ParsedReleaseGroup<T>>,
) -> Vec<Vec<T>> {
    if groups.is_empty() {
        return Vec::new();
    }

    let mut by_coalesce_group: BTreeMap<usize, Vec<ReleaseGroupCandidate<T>>> = BTreeMap::new();
    for group in groups {
        if group.tracks.is_empty() {
            continue;
        }

        let inferred_disc_from_dir = infer_disc_from_folder_name(&group.source_dir);
        let tracks_by_release_key = split_tracks_by_release_key(group.tracks);

        for tracks in tracks_by_release_key.into_values() {
            by_coalesce_group
                .entry(group.coalesce_group_key)
                .or_default()
                .push(ReleaseGroupCandidate {
                    source_dir: group.source_dir.clone(),
                    tracks,
                    inferred_disc_from_dir,
                });
        }
    }

    let mut coalesced_batches = Vec::new();
    for mut candidates in by_coalesce_group.into_values() {
        candidates.sort_by(|left, right| {
            left.source_dir.cmp(&right.source_dir).then_with(|| {
                representative_release_title(&left.tracks)
                    .unwrap_or_default()
                    .cmp(&representative_release_title(&right.tracks).unwrap_or_default())
            })
        });

        let mut buckets: Vec<Bucket<T>> = Vec::new();
        for mut candidate in candidates {
            let joined = buckets
                .iter()
                .enumerate()
                .find_map(|(index, bucket)| Some((index, join(bucket, &candidate)?)));
            match joined {
                Some((index, join)) => {
                    let bucket = &mut buckets[index];
                    if let Join::Disc(disc) = join {
                        for track in &mut candidate.tracks {
                            track.set_disc(Some(disc));
                        }
                        bucket.assembled = true;
                    }
                    bucket.members.push(candidate);
                }
                None => buckets.push(Bucket {
                    members: vec![candidate],
                    assembled: false,
                }),
            }
        }

        for Bucket {
            members: mut bucket,
            assembled,
        } in buckets
        {
            // A disc folder names the disc of the tracks that don't, and once a nested folder
            // took a disc of its own, the tracks naming none are on the first.
            for group in &mut bucket {
                let disc = group.inferred_disc_from_dir.or(assembled.then_some(1));
                for track in &mut group.tracks {
                    if track.disc().is_none() && disc.is_some() {
                        track.set_disc(disc);
                    }
                }
            }
            if bucket.len() > 1 {
                let canonical_title = select_canonical_release_title(&bucket);
                for group in &mut bucket {
                    for track in &mut group.tracks {
                        track.set_album(canonical_title.clone());
                    }
                }
                bucket.sort_by(compare_canonical_priority);
            }

            let mut merged_tracks = Vec::new();
            for group in bucket {
                merged_tracks.extend(group.tracks);
            }

            if !merged_tracks.is_empty() {
                coalesced_batches.push(merged_tracks);
            }
        }
    }

    coalesced_batches
}

/// How `candidate` joins `bucket`, if it does. Every track needs a track number, and a folder
/// nested in another can't tag discs the other leaves out, unless its name gives its disc. Where
/// their positions are free, tags decide as [`groups_can_merge`] does. Where the candidate repeats
/// positions, it is another disc of the release only when the folders and tags both say so: it
/// sits in a member's folder, names no disc, carries compatible release tags, and every repeated
/// position holds another track there, as the titles and lengths of both tell. Copies of the same
/// tracks, a mix, or copies too bare to tell stay apart.
fn join<T: ReleaseCoalesceTrack>(
    bucket: &Bucket<T>,
    candidate: &ReleaseGroupCandidate<T>,
) -> Option<Join> {
    if bucket
        .members
        .iter()
        .any(|member| discs_contradict(member, candidate))
    {
        return None;
    }
    let candidate_positions = candidate.positions()?;
    let mut taken: HashMap<DiscTrack, Vec<&T>> = HashMap::new();
    for member in &bucket.members {
        for (position, track) in member.positions()? {
            taken.entry(position).or_default().push(track);
        }
    }

    let mut collisions = candidate_positions
        .iter()
        .filter_map(|(position, track)| Some((*track, taken.get(position)?)))
        .peekable();
    if collisions.peek().is_none() {
        return bucket
            .members
            .iter()
            .all(|member| groups_can_merge(member, candidate))
            .then_some(Join::Merge);
    }

    let assembles = candidate.disc_less()
        && bucket
            .members
            .iter()
            .any(|member| candidate.nested_in(member))
        && bucket
            .members
            .iter()
            .all(|member| assembly_tags_compatible(member, candidate))
        && collisions.all(|(track, held)| {
            held.iter()
                .all(|other| crate::different_tracks(&facts(track), &facts(*other)))
        });
    if !assembles {
        return None;
    }
    let last_disc = taken
        .keys()
        .map(|position| position.disc)
        .max()
        .unwrap_or(1);
    Some(Join::Disc(last_disc + 1))
}

/// Whether one of two groups sits in the other's folder and tags discs the other names none of,
/// while its folder's name gives none: a disc-less album folder holding a folder tagged as a disc
/// says two things about the release.
fn discs_contradict<T: ReleaseCoalesceTrack>(
    left: &ReleaseGroupCandidate<T>,
    right: &ReleaseGroupCandidate<T>,
) -> bool {
    let (parent, child) = if right.nested_in(left) {
        (left, right)
    } else if left.nested_in(right) {
        (right, left)
    } else {
        return false;
    };
    parent.disc_less()
        && child.inferred_disc_from_dir.is_none()
        && child.tracks.iter().any(|track| track.disc().is_some())
}

/// The tracks of one assembled release as the copies of each track: tracks at one disc and track
/// position that are the same track fold together, as a release can't hold two tracks at one
/// position. Same position with another title is a tagging error, so those tracks stay. `known`
/// overrides sameness for two tracks whose relation the caller already knows: `Some(true)` for
/// copies, `Some(false)` for distinct tracks. A track joins the copies `known` says it is one of
/// wherever their tags place them, and none it says it isn't. Each list keeps the order of its
/// first track; a track without a track number has no position to fold by otherwise. `metadata`
/// reads each item's tags.
pub fn fold_copies<T, M: ReleaseCoalesceTrack>(
    tracks: Vec<T>,
    metadata: impl Fn(&T) -> &M,
    known: impl Fn(&T, &T) -> Option<bool>,
) -> Vec<Vec<T>> {
    let mut folded: Vec<Vec<T>> = Vec::new();
    let mut at_position: HashMap<DiscTrack, Vec<usize>> = HashMap::new();
    for track in tracks {
        let tags = metadata(&track);
        let position = tags.track().map(|number| DiscTrack {
            disc: tags.disc().unwrap_or(1),
            track: number,
        });
        let known_copies = (0..folded.len()).find(|&index| {
            folded[index]
                .iter()
                .any(|copy| known(&track, copy) == Some(true))
                && folded[index]
                    .iter()
                    .all(|copy| known(&track, copy) != Some(false))
        });
        let joined = known_copies.or_else(|| {
            at_position.get(&position?)?.iter().copied().find(|&index| {
                folded[index].iter().all(|copy| {
                    known(&track, copy)
                        .unwrap_or_else(|| crate::same_track(&facts(tags), &facts(metadata(copy))))
                })
            })
        });
        let index = match joined {
            Some(index) => {
                folded[index].push(track);
                index
            }
            None => {
                folded.push(vec![track]);
                folded.len() - 1
            }
        };
        if let Some(position) = position {
            let copies = at_position.entry(position).or_default();
            if !copies.contains(&index) {
                copies.push(index);
            }
        }
    }
    folded
}

fn facts<T: ReleaseCoalesceTrack>(track: &T) -> crate::TrackFacts<'_> {
    crate::TrackFacts {
        title: track.title(),
        duration_ms: track.duration_ms(),
        artists: track.artists().unwrap_or_default(),
        cue_segment: track.cue_segment(),
    }
}

/// Folders decide which candidates are compared; tags decide which merge: a shared barcode, the
/// same title, or a disc-style folder layout. Without evidence they stay apart, and differing
/// barcodes keep them apart regardless.
fn groups_can_merge<T: ReleaseCoalesceTrack>(
    left: &ReleaseGroupCandidate<T>,
    right: &ReleaseGroupCandidate<T>,
) -> bool {
    if let (Some(left_barcode), Some(right_barcode)) =
        (barcode(&left.tracks), barcode(&right.tracks))
    {
        return crate::barcodes_match(&left_barcode, &right_barcode);
    }
    if !soft_checks_compatible(left, right) {
        return false;
    }

    same_title(left, right) || disc_folder_layout(left, right)
}

/// Whether two groups' release tags let one be another disc of the other: a matching barcode, or
/// the same title, album artist and year with no barcode against it.
fn assembly_tags_compatible<T: ReleaseCoalesceTrack>(
    left: &ReleaseGroupCandidate<T>,
    right: &ReleaseGroupCandidate<T>,
) -> bool {
    if let (Some(left_barcode), Some(right_barcode)) =
        (barcode(&left.tracks), barcode(&right.tracks))
    {
        return crate::barcodes_match(&left_barcode, &right_barcode);
    }
    same_title(left, right)
        && representative_artist_key(&left.tracks) == representative_artist_key(&right.tracks)
        && representative_year(&left.tracks) == representative_year(&right.tracks)
}

fn same_title<T: ReleaseCoalesceTrack>(
    left: &ReleaseGroupCandidate<T>,
    right: &ReleaseGroupCandidate<T>,
) -> bool {
    let title =
        |tracks: &[T]| representative_release_title(tracks).map(|title| normalize_text_key(&title));
    title(&left.tracks).is_some() && title(&left.tracks) == title(&right.tracks)
}

/// One is a disc folder of the other, or both are disc folders in the same folder.
fn disc_folder_layout<T: ReleaseCoalesceTrack>(
    left: &ReleaseGroupCandidate<T>,
    right: &ReleaseGroupCandidate<T>,
) -> bool {
    let (left_dir, right_dir) = (Path::new(&left.source_dir), Path::new(&right.source_dir));
    match (
        left.inferred_disc_from_dir.is_some(),
        right.inferred_disc_from_dir.is_some(),
    ) {
        (true, true) => left_dir.parent() == right_dir.parent(),
        (true, false) => left_dir.parent() == Some(right_dir),
        (false, true) => right_dir.parent() == Some(left_dir),
        (false, false) => false,
    }
}

/// The barcode every track that has one agrees on.
fn barcode<T: ReleaseCoalesceTrack>(tracks: &[T]) -> Option<String> {
    crate::release_barcode(tracks.iter().map(|track| {
        track
            .barcode()
            .filter(|barcode| normalize_barcode(barcode).is_some())
    }))
}

fn soft_checks_compatible<T: ReleaseCoalesceTrack>(
    left: &ReleaseGroupCandidate<T>,
    right: &ReleaseGroupCandidate<T>,
) -> bool {
    if let (Some(left_artist), Some(right_artist)) = (
        representative_artist_key(&left.tracks),
        representative_artist_key(&right.tracks),
    ) && left_artist != right_artist
    {
        return false;
    }

    if let (Some(left_year), Some(right_year)) = (
        representative_year(&left.tracks),
        representative_year(&right.tracks),
    ) && left_year != right_year
    {
        return false;
    }

    true
}

fn infer_disc_from_folder_name(source_dir: &str) -> Option<u32> {
    disc_number_from_folder_name(&Path::new(source_dir).file_name()?.to_string_lossy())
}

/// The disc a folder named like `Disc 2`, `CD-2` or `disk_02` holds.
pub fn disc_number_from_folder_name(name: &str) -> Option<u32> {
    let normalized = name.trim().to_ascii_lowercase();
    for prefix in ["disc", "cd", "disk"] {
        if let Some(suffix) = normalized.strip_prefix(prefix) {
            let suffix = suffix.trim_start_matches([' ', '-', '_']);
            if suffix.is_empty() || !suffix.chars().all(|ch| ch.is_ascii_digit()) {
                return None;
            }
            let parsed = suffix.parse::<u32>().ok()?;
            if parsed == 0 {
                return None;
            }
            return Some(parsed);
        }
    }

    None
}

fn representative_artist_key<T: ReleaseCoalesceTrack>(tracks: &[T]) -> Option<String> {
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut observed_tracks = 0usize;
    for track in tracks {
        let names =
            if let Some(album_artists) = track.album_artists().filter(|value| !value.is_empty()) {
                album_artists
            } else if let Some(artists) = track.artists() {
                artists
            } else {
                continue;
            };

        let normalized_names: Vec<String> = names
            .iter()
            .map(|name| normalize_text_key(name))
            .filter(|name| !name.is_empty())
            .collect();
        if normalized_names.is_empty() {
            continue;
        }

        observed_tracks += 1;
        let key = normalized_names.join("\u{1f}");
        *counts.entry(key).or_insert(0) += 1;
    }

    let (best_key, best_count) =
        counts
            .into_iter()
            .max_by(|(left_key, left_count), (right_key, right_count)| {
                left_count
                    .cmp(right_count)
                    .then_with(|| right_key.cmp(left_key))
            })?;

    if best_count == observed_tracks || (best_count >= 2 && best_count * 2 > observed_tracks) {
        Some(best_key)
    } else {
        None
    }
}

fn representative_year<T: ReleaseCoalesceTrack>(tracks: &[T]) -> Option<u32> {
    let mut counts: HashMap<u32, usize> = HashMap::new();
    for track in tracks {
        let year = track.year()?;
        *counts.entry(year).or_insert(0) += 1;
    }

    counts
        .into_iter()
        .max_by(|(left_year, left_count), (right_year, right_count)| {
            left_count
                .cmp(right_count)
                .then_with(|| right_year.cmp(left_year))
        })
        .map(|(year, _)| year)
}

fn select_canonical_release_title<T: ReleaseCoalesceTrack>(
    bucket: &[ReleaseGroupCandidate<T>],
) -> Option<String> {
    #[derive(Debug)]
    struct Candidate {
        title: Option<String>,
        normalized_title: String,
        min_disc: Option<u32>,
        track_count: usize,
    }

    let mut candidates: Vec<Candidate> = bucket
        .iter()
        .map(|group| {
            let title = representative_release_title(&group.tracks);
            let normalized_title = title.as_deref().map(normalize_text_key).unwrap_or_default();
            let min_disc = minimum_disc_number(group);

            Candidate {
                title,
                normalized_title,
                min_disc,
                track_count: group.tracks.len(),
            }
        })
        .collect();

    if candidates.iter().any(|candidate| candidate.title.is_some()) {
        candidates.retain(|candidate| candidate.title.is_some());
    }

    candidates.sort_by(|left, right| {
        compare_optional_u32(left.min_disc, right.min_disc)
            .then_with(|| right.track_count.cmp(&left.track_count))
            .then_with(|| left.normalized_title.cmp(&right.normalized_title))
    });

    candidates.into_iter().find_map(|candidate| candidate.title)
}

fn representative_release_title<T: ReleaseCoalesceTrack>(tracks: &[T]) -> Option<String> {
    let mut counts: HashMap<String, usize> = HashMap::new();
    for track in tracks {
        let Some(album) = track.album() else {
            continue;
        };
        let normalized = normalize_unicode_nfc(album).trim().to_string();
        if normalized.is_empty() {
            continue;
        }
        *counts.entry(normalized).or_insert(0) += 1;
    }

    counts
        .into_iter()
        .max_by(|(left_title, left_count), (right_title, right_count)| {
            left_count
                .cmp(right_count)
                .then_with(|| right_title.cmp(left_title))
        })
        .map(|(title, _)| title)
}

fn minimum_disc_number<T: ReleaseCoalesceTrack>(group: &ReleaseGroupCandidate<T>) -> Option<u32> {
    group
        .tracks
        .iter()
        .filter_map(|track| track.disc())
        .min()
        .or(group.inferred_disc_from_dir)
}

fn compare_optional_u32(left: Option<u32>, right: Option<u32>) -> std::cmp::Ordering {
    match (left, right) {
        (Some(left), Some(right)) => left.cmp(&right),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn compare_canonical_priority<T: ReleaseCoalesceTrack>(
    left: &ReleaseGroupCandidate<T>,
    right: &ReleaseGroupCandidate<T>,
) -> std::cmp::Ordering {
    compare_optional_u32(minimum_disc_number(left), minimum_disc_number(right))
        .then_with(|| right.tracks.len().cmp(&left.tracks.len()))
        .then_with(|| left.source_dir.cmp(&right.source_dir))
}

fn normalize_text_key(value: &str) -> String {
    normalize_unicode_nfc(value).trim().to_lowercase()
}

fn split_tracks_by_release_key<T: ReleaseCoalesceTrack>(
    tracks: Vec<T>,
) -> BTreeMap<String, Vec<T>> {
    let mut by_release_key: BTreeMap<String, Vec<T>> = BTreeMap::new();
    for track in tracks {
        let release_key = normalize_unicode_nfc(track.album().unwrap_or(""));
        by_release_key.entry(release_key).or_default().push(track);
    }
    by_release_key
}
