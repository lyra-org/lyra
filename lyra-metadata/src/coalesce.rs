// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::{
        BTreeMap,
        HashMap,
    },
    path::{
        Path,
        PathBuf,
    },
};

#[cfg(test)]
mod oracle;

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
    tags: ReleaseTags,
}

/// What a candidate's tracks say about their release, read from them once, as each candidate is
/// compared with many.
#[derive(Debug, Clone)]
struct ReleaseTags {
    title: Option<String>,
    title_key: Option<String>,
    artist_key: Option<String>,
    year: Option<u32>,
    /// The normalized barcode every track that has one agrees on.
    barcode: Option<String>,
}

impl ReleaseTags {
    fn of<T: ReleaseCoalesceTrack>(tracks: &[T]) -> Self {
        let title = representative_release_title(tracks);
        Self {
            title_key: title.as_deref().map(normalize_text_key),
            title,
            artist_key: representative_artist_key(tracks),
            year: representative_year(tracks),
            barcode: barcode(tracks).as_deref().and_then(normalize_barcode),
        }
    }

    /// Whether both have a title and it is the same.
    fn same_title(&self, other: &Self) -> bool {
        self.title_key.is_some() && self.title_key == other.title_key
    }

    /// Whether the barcodes match, when both have one.
    fn same_barcode(&self, other: &Self) -> Option<bool> {
        Some(self.barcode.as_ref()? == other.barcode.as_ref()?)
    }
}

/// A sign that two candidates are one release. No candidate joins a bucket without sharing one
/// with each of its members.
#[derive(Debug, Eq, Hash, PartialEq)]
enum Evidence {
    Barcode(String),
    Title(String),
    /// A disc folder inside this folder.
    DiscFolderIn(Option<PathBuf>),
    /// A folder whose name gives no disc.
    Folder(PathBuf),
}

impl<T: ReleaseCoalesceTrack> ReleaseGroupCandidate<T> {
    fn new(source_dir: String, inferred_disc_from_dir: Option<u32>, tracks: Vec<T>) -> Self {
        Self {
            tags: ReleaseTags::of(&tracks),
            source_dir,
            tracks,
            inferred_disc_from_dir,
        }
    }

    fn dir(&self) -> &Path {
        Path::new(&self.source_dir)
    }

    fn tag_evidence(&self) -> impl Iterator<Item = Evidence> {
        let barcode = self.tags.barcode.clone().map(Evidence::Barcode);
        let title = self.tags.title_key.clone().map(Evidence::Title);
        barcode.into_iter().chain(title)
    }

    /// The evidence this candidate offers the ones after it.
    fn offered(&self) -> impl Iterator<Item = Evidence> {
        let folder = match self.inferred_disc_from_dir {
            Some(_) => Evidence::DiscFolderIn(self.dir().parent().map(Path::to_path_buf)),
            None => Evidence::Folder(self.dir().to_path_buf()),
        };
        self.tag_evidence().chain([folder])
    }

    /// The evidence of another candidate this one can join by: tags they share, or a layout
    /// [`disc_folder_layout`] accepts.
    fn sought(&self) -> impl Iterator<Item = Evidence> {
        let parent = self.dir().parent().map(Path::to_path_buf);
        let layout = match self.inferred_disc_from_dir {
            Some(_) => [
                parent.clone().map(Evidence::Folder),
                Some(Evidence::DiscFolderIn(parent)),
            ],
            None => [
                Some(Evidence::DiscFolderIn(Some(self.dir().to_path_buf()))),
                None,
            ],
        };
        self.tag_evidence().chain(layout.into_iter().flatten())
    }

    /// The disc a track sits on: its tag's, else its disc folder's, else the first.
    fn disc_of(&self, track: &T) -> u32 {
        track.disc().or(self.inferred_disc_from_dir).unwrap_or(1)
    }

    /// Each track's disc and track position, or `None` when a track has no track number.
    fn positions(&self) -> Option<Vec<DiscTrack>> {
        self.tracks
            .iter()
            .map(|track| {
                Some(DiscTrack {
                    disc: self.disc_of(track),
                    track: track.track()?,
                })
            })
            .collect()
    }

    /// Whether no track names a disc, by its tags or its folder.
    fn disc_less(&self) -> bool {
        self.inferred_disc_from_dir.is_none()
            && self.tracks.iter().all(|track| track.disc().is_none())
    }

    fn nested_in(&self, other: &Self) -> bool {
        self.dir() != other.dir() && self.dir().starts_with(other.dir())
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
    /// The member and track, by their indexes, at each position.
    taken: HashMap<DiscTrack, Vec<(usize, usize)>>,
    /// Whether a member's track has no track number, so nothing can join.
    closed: bool,
    assembled: bool,
}

impl<T: ReleaseCoalesceTrack> Bucket<T> {
    fn new() -> Self {
        Self {
            members: Vec::new(),
            taken: HashMap::new(),
            closed: false,
            assembled: false,
        }
    }

    fn push(&mut self, candidate: ReleaseGroupCandidate<T>) {
        let member = self.members.len();
        match candidate.positions() {
            Some(positions) => {
                for (track, position) in positions.into_iter().enumerate() {
                    self.taken
                        .entry(position)
                        .or_default()
                        .push((member, track));
                }
            }
            None => self.closed = true,
        }
        self.members.push(candidate);
    }
}

enum Join {
    /// The candidate's positions are free: it joins as it is.
    Merge,
    /// The candidate repeats positions with other tracks: it joins as this disc.
    Disc(u32),
}

/// Assembles the tracks of each release from the folders of each coalesce group. Returns `None`
/// once `cancelled` tells to stop, which it is asked before placing each folder's release.
pub fn coalesce_release_groups<T: ReleaseCoalesceTrack>(
    groups: Vec<ParsedReleaseGroup<T>>,
    cancelled: impl Fn() -> bool,
) -> Option<Vec<Vec<T>>> {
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
                .push(ReleaseGroupCandidate::new(
                    group.source_dir.clone(),
                    inferred_disc_from_dir,
                    tracks,
                ));
        }
    }

    let mut coalesced_batches = Vec::new();
    for mut candidates in by_coalesce_group.into_values() {
        candidates.sort_by(|left, right| {
            left.source_dir
                .cmp(&right.source_dir)
                .then_with(|| left.tags.title.cmp(&right.tags.title))
        });

        let mut buckets: Vec<Bucket<T>> = Vec::new();
        // The buckets by what their first member offers, so a candidate is compared only with the
        // ones it may join.
        let mut offering: HashMap<Evidence, Vec<usize>> = HashMap::new();
        for mut candidate in candidates {
            if cancelled() {
                return None;
            }
            let joined = candidate.positions().and_then(|positions| {
                let mut possible: Vec<usize> = candidate
                    .sought()
                    .filter_map(|evidence| offering.get(&evidence))
                    .flatten()
                    .copied()
                    .collect();
                possible.sort_unstable();
                possible.dedup();
                possible
                    .into_iter()
                    .find_map(|index| Some((index, join(&buckets[index], &candidate, &positions)?)))
            });
            let index = match joined {
                Some((index, join)) => {
                    if let Join::Disc(disc) = join {
                        for track in &mut candidate.tracks {
                            track.set_disc(Some(disc));
                        }
                        buckets[index].assembled = true;
                    }
                    index
                }
                None => {
                    for evidence in candidate.offered() {
                        offering.entry(evidence).or_default().push(buckets.len());
                    }
                    buckets.push(Bucket::new());
                    buckets.len() - 1
                }
            };
            buckets[index].push(candidate);
        }

        for Bucket {
            members: mut bucket,
            assembled,
            ..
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

    Some(coalesced_batches)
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
    positions: &[DiscTrack],
) -> Option<Join> {
    if bucket.closed {
        return None;
    }
    let mut collisions = candidate
        .tracks
        .iter()
        .zip(positions)
        .filter_map(|(track, position)| Some((track, bucket.taken.get(position)?)))
        .peekable();
    if collisions.peek().is_none() {
        return bucket
            .members
            .iter()
            .all(|member| {
                groups_can_merge(member, candidate) && !discs_contradict(member, candidate)
            })
            .then_some(Join::Merge);
    }

    let assembles = bucket
        .members
        .iter()
        .all(|member| assembly_tags_compatible(&member.tags, &candidate.tags))
        && candidate.disc_less()
        && bucket
            .members
            .iter()
            .any(|member| candidate.nested_in(member))
        && !bucket
            .members
            .iter()
            .any(|member| discs_contradict(member, candidate))
        && collisions.all(|(track, held)| {
            held.iter().all(|&(member, other)| {
                let other = &bucket.members[member].tracks[other];
                crate::different_tracks(&facts(track), &facts(other))
            })
        });
    if !assembles {
        return None;
    }
    let last_disc = bucket
        .taken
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
    left.tags.same_barcode(&right.tags).unwrap_or_else(|| {
        soft_checks_compatible(&left.tags, &right.tags)
            && (left.tags.same_title(&right.tags) || disc_folder_layout(left, right))
    })
}

/// Whether two groups' release tags let one be another disc of the other: a matching barcode, or
/// the same title, album artist and year with no barcode against it.
fn assembly_tags_compatible(left: &ReleaseTags, right: &ReleaseTags) -> bool {
    left.same_barcode(right).unwrap_or_else(|| {
        left.same_title(right) && left.artist_key == right.artist_key && left.year == right.year
    })
}

/// One is a disc folder of the other, or both are disc folders in the same folder.
fn disc_folder_layout<T: ReleaseCoalesceTrack>(
    left: &ReleaseGroupCandidate<T>,
    right: &ReleaseGroupCandidate<T>,
) -> bool {
    let (left_dir, right_dir) = (left.dir(), right.dir());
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

/// Whether neither the artists nor the years of two groups differ, where both have one.
fn soft_checks_compatible(left: &ReleaseTags, right: &ReleaseTags) -> bool {
    fn agree<V: PartialEq>(left: &Option<V>, right: &Option<V>) -> bool {
        left.is_none() || right.is_none() || left == right
    }
    agree(&left.artist_key, &right.artist_key) && agree(&left.year, &right.year)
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
        .map(|group| Candidate {
            title: group.tags.title.clone(),
            normalized_title: group.tags.title_key.clone().unwrap_or_default(),
            min_disc: minimum_disc_number(group),
            track_count: group.tracks.len(),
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

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::TrackMetadata;

    /// A small deterministic generator, so a failing case can be repeated by its seed.
    struct Random(u64);

    impl Random {
        fn below(&mut self, limit: usize) -> usize {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut mixed = self.0;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            ((mixed ^ (mixed >> 31)) % limit as u64) as usize
        }

        fn pick<'a>(&mut self, values: &[&'a str]) -> &'a str {
            values[self.below(values.len())]
        }

        fn chance(&mut self, percent: usize) -> bool {
            self.below(100) < percent
        }
    }

    const TITLES: &[&str] = &[
        "Album",
        "album ",
        "Caf\u{e9}",
        "Cafe\u{301}",
        "\u{591c}\u{306e}\u{6b4c}",
        "Greatest Hits",
        "GREATEST HITS",
        "Album Deluxe",
        "\u{c9}t\u{e9}",
        " ",
    ];
    const ARTISTS: &[&str] = &["One", "one", "Two", "Bj\u{f6}rk", "Bjo\u{308}rk", " "];
    const BARCODES: &[&str] = &[
        "602455505934",
        "0602455505934",
        "00602455505934",
        "602 455-505934",
        "4547366000001",
        "4547366000002",
        "00000000",
        "not a barcode",
    ];
    const FOLDERS: &[&str] = &[
        "/m",
        "/m/A",
        "/m/A/",
        "/m/A/CD1",
        "/m/A/CD2",
        "/m/A/Disc 1",
        "/m/A/Bonus",
        "/m/A/CD1/audio",
        "/m/B",
        "/m/B/CD 2",
        "/m/\u{591c}",
        "CD1",
        "/",
    ];

    fn untagged_track() -> TrackMetadata {
        TrackMetadata {
            id: Default::default(),
            file_path: None,
            album: None,
            album_artists: None,
            date: None,
            year: None,
            title: None,
            artists: None,
            artist_relations: Default::default(),
            disc: None,
            disc_total: None,
            track: None,
            track_total: None,
            duration_ms: None,
            genres: None,
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media_formats: Default::default(),
            barcode: None,
            release_types: Default::default(),
            track_gain_db: None,
            album_gain_db: None,
        }
    }

    fn random_track(random: &mut Random, single_album: Option<&str>) -> TrackMetadata {
        let optional = |random: &mut Random, percent, values: &[&str]| {
            random
                .chance(percent)
                .then(|| random.pick(values).to_string())
        };
        TrackMetadata {
            album: match single_album {
                Some(album) => Some(album.to_string()),
                None => optional(random, 90, TITLES),
            },
            album_artists: optional(random, 50, ARTISTS).map(|artist| vec![artist]),
            artists: optional(random, 90, ARTISTS).map(|artist| vec![artist]),
            title: optional(random, 90, &["Intro", "intro", "Song", "Outro"]),
            year: random.chance(60).then(|| 2000 + random.below(2) as u32),
            disc: random.chance(40).then(|| 1 + random.below(3) as u32),
            track: random.chance(95).then(|| 1 + random.below(12) as u32),
            duration_ms: random
                .chance(80)
                .then(|| 60_000 * (1 + random.below(3) as u64)),
            barcode: optional(random, 35, BARCODES),
            ..untagged_track()
        }
    }

    fn random_groups(random: &mut Random) -> Vec<ParsedReleaseGroup<TrackMetadata>> {
        // Uniform tags leave the merges to the layout, as a well tagged release does.
        let uniform = random.chance(50);
        // And one release across the folders, naming no disc, is what nested discs assemble from.
        let shared = random.chance(30).then(|| TrackMetadata {
            disc: None,
            ..random_track(random, None)
        });
        (0..1 + random.below(12))
            .map(|_| {
                let mut tracks: Vec<TrackMetadata> = Vec::new();
                let first = shared.clone().unwrap_or_else(|| random_track(random, None));
                for number in 0..random.below(6) {
                    let mut track = random_track(random, first.album.as_deref());
                    if uniform {
                        track = TrackMetadata {
                            title: track.title,
                            duration_ms: track.duration_ms,
                            track: Some(number as u32 + 1),
                            ..first.clone()
                        };
                    }
                    tracks.push(track);
                }
                ParsedReleaseGroup {
                    coalesce_group_key: random.below(2),
                    source_dir: random.pick(FOLDERS).to_string(),
                    tracks,
                }
            })
            .collect()
    }

    #[test]
    fn random_folders_assemble_as_comparing_every_pair_does() {
        let (mut merged, mut assembled_discs) = (0, 0);
        for seed in 0..4_000 {
            let groups = random_groups(&mut Random(seed));
            let folders = groups
                .iter()
                .filter(|group| !group.tracks.is_empty())
                .count();
            let last_disc = |tracks: &[TrackMetadata]| tracks.iter().filter_map(|t| t.disc).max();
            let tagged = groups
                .iter()
                .filter_map(|group| last_disc(&group.tracks))
                .max();
            let expected = oracle::coalesce_release_groups(groups.clone());
            merged += usize::from(expected.len() < folders);
            let assembled = expected.iter().filter_map(|tracks| last_disc(tracks)).max();
            assembled_discs += usize::from(assembled > tagged.max(Some(2)));
            let assembled = coalesce_release_groups(groups, || false).expect("not cancelled");
            assert_eq!(
                format!("{assembled:?}"),
                format!("{expected:?}"),
                "seed {seed}"
            );
        }
        assert!(merged > 500, "{merged} of the libraries merged folders");
        assert!(
            assembled_discs > 20,
            "{assembled_discs} gave a folder a disc"
        );
    }

    #[test]
    fn coalescing_stops_once_cancelled() {
        let singles = (0..100)
            .map(|index| ParsedReleaseGroup {
                coalesce_group_key: 0,
                source_dir: "/m/Singles".to_string(),
                tracks: vec![TrackMetadata {
                    album: Some(format!("Single {index}")),
                    ..untagged_track()
                }],
            })
            .collect();
        let asked = Cell::new(0);
        let cancelled = || {
            asked.set(asked.get() + 1);
            asked.get() > 10
        };

        assert!(coalesce_release_groups(singles, cancelled).is_none());
        assert_eq!(asked.get(), 11, "nothing is placed after the cancel");
    }
}
