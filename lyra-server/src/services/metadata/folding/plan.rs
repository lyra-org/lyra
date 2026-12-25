// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! How two releases' tracks combine when one merges into the other. Each of the losing release's
//! discs lines up with a disc of the winner no other of its discs took: its own number first, else
//! another disc whose tracks it repeats, as a bonus disc ripped on its own repeats the winner's
//! disc 2. A track at a position of a lined-up disc folds into the one track of the winner's there
//! it is one with, as does a track sharing a unique ID with exactly one of the winner's where
//! either has no number; the rest move. No fold joins copies a split took apart. A disc that lines
//! up nowhere declines an automatic merge; a merge a user asks for takes it as a new disc when
//! every track differs, and keeps the differing tracks of a disc beside the winner's otherwise.

use lyra_db::DbAccessMut;

use std::collections::{
    BTreeMap,
    BTreeSet,
    HashMap,
    HashSet,
    hash_map::Entry,
};

use agdb::DbId;
use lyra_db::{
    DbAccess,
    MetadataField,
};

use crate::services::metadata::merge_journal::Merge;

/// A track as planning compares it.
#[derive(Clone, Debug)]
pub(crate) struct PlannedTrack {
    pub(crate) id: DbId,
    pub(crate) disc: u32,
    pub(crate) number: Option<u32>,
    title: String,
    duration_ms: Option<u64>,
    artists: Vec<String>,
    cue_segment: bool,
    /// Values of the ID types providers declare unique to a track, as `(provider, type, value)`.
    unique_ids: BTreeSet<(String, String, String)>,
    sources: Vec<DbId>,
}

/// A release's tracks, as planning compares them.
#[derive(Clone, Debug, Default)]
pub(crate) struct Tracklist {
    pub(crate) tracks: Vec<PlannedTrack>,
    /// Pairs of sources a dismissal keeps apart, each pair both ways round.
    dismissed: HashSet<(DbId, DbId)>,
}

impl Tracklist {
    /// The tracks of `release`, with the values of `unique_pairs` they hold.
    pub(crate) fn read(
        db: &impl DbAccess,
        release: DbId,
        unique_pairs: &HashSet<(String, String)>,
    ) -> anyhow::Result<Self> {
        let mut tracklist = Self::default();
        for track in lyra_db::tracks::get_direct(db, release)? {
            let Some(id) = track.db_id.map(DbId::from) else {
                continue;
            };
            let sources = lyra_db::track_sources::primary::of_track(db, id)?;
            let mut unique_ids = BTreeSet::new();
            for external_id in lyra_db::external_ids::get_for_entity(db, id)? {
                let pair = (external_id.provider_id, external_id.id_type);
                let value = external_id.id_value.trim();
                if !value.is_empty() && unique_pairs.contains(&pair) {
                    unique_ids.insert((pair.0, pair.1, value.to_string()));
                }
            }
            for source in sources.iter().filter_map(|source| source.db_id) {
                for dismissal in lyra_db::dismissals::of_member(db, source)? {
                    for other in lyra_db::dismissals::members(db, dismissal)? {
                        if other != source {
                            tracklist.dismissed.insert((source, other));
                            tracklist.dismissed.insert((other, source));
                        }
                    }
                }
            }
            tracklist.tracks.push(PlannedTrack {
                id,
                disc: track.disc.unwrap_or(1),
                number: track.track,
                title: track.track_title,
                duration_ms: track.duration_ms,
                artists: lyra_db::artists::get(db, id)?
                    .into_iter()
                    .map(|artist| artist.artist_name)
                    .collect(),
                cue_segment: sources
                    .iter()
                    .find(|source| source.is_primary)
                    .is_some_and(lyra_db::TrackSource::is_cue_segment),
                unique_ids,
                sources: sources.iter().filter_map(|source| source.db_id).collect(),
            });
        }
        Ok(tracklist)
    }

    /// Whether a unique track ID names two of the tracks, so it can't tell which one another
    /// release's track is.
    fn ambiguous(&self) -> bool {
        let mut seen = HashSet::new();
        self.tracks
            .iter()
            .flat_map(|track| &track.unique_ids)
            .any(|id| !seen.insert(id))
    }

    fn discs(&self) -> BTreeMap<u32, Vec<&PlannedTrack>> {
        let mut discs: BTreeMap<u32, Vec<&PlannedTrack>> = BTreeMap::new();
        for track in &self.tracks {
            discs.entry(track.disc).or_default().push(track);
        }
        discs
    }
}

/// Releases' tracklists, each read once.
pub(crate) struct Tracklists<'a> {
    unique_pairs: &'a HashSet<(String, String)>,
    read: HashMap<DbId, Tracklist>,
}

impl<'a> Tracklists<'a> {
    /// Tracklists holding the values of `unique_pairs`, as [`Tracklist::read`] reads them.
    pub(crate) fn new(unique_pairs: &'a HashSet<(String, String)>) -> Self {
        Self {
            unique_pairs,
            read: HashMap::new(),
        }
    }

    pub(crate) fn get(&mut self, db: &impl DbAccess, release: DbId) -> anyhow::Result<&Tracklist> {
        Ok(match self.read.entry(release) {
            Entry::Occupied(read) => read.into_mut(),
            Entry::Vacant(unread) => {
                unread.insert(Tracklist::read(db, release, self.unique_pairs)?)
            }
        })
    }
}

/// Whether two tracks at one position are one track: a unique ID both hold says so, or differing
/// values of one say not; without one, sameness of their tags and lengths does. Copies a split
/// took apart never are.
fn same(winner: &PlannedTrack, loser: &PlannedTrack, dismissed: &HashSet<(DbId, DbId)>) -> bool {
    if split(winner, loser, dismissed) || conflict(winner, loser) {
        return false;
    }
    if share_id(winner, loser) {
        return true;
    }
    lyra_metadata::same_track(
        &lyra_metadata::TrackFacts {
            title: Some(&winner.title),
            duration_ms: winner.duration_ms,
            artists: &winner.artists,
            cue_segment: winner.cue_segment,
        },
        &lyra_metadata::TrackFacts {
            title: Some(&loser.title),
            duration_ms: loser.duration_ms,
            artists: &loser.artists,
            cue_segment: loser.cue_segment,
        },
    )
}

/// Whether a split took sources of the two tracks apart.
fn split(winner: &PlannedTrack, loser: &PlannedTrack, dismissed: &HashSet<(DbId, DbId)>) -> bool {
    winner.sources.iter().any(|&own| {
        loser
            .sources
            .iter()
            .any(|&other| dismissed.contains(&(own, other)))
    })
}

/// Whether the two tracks hold one value of a unique ID.
fn share_id(winner: &PlannedTrack, loser: &PlannedTrack) -> bool {
    let own = id_values(winner);
    id_values(loser)
        .iter()
        .any(|(pair, value)| own.get(pair) == Some(value))
}

/// Whether the two tracks hold differing values of one unique ID.
fn conflict(winner: &PlannedTrack, loser: &PlannedTrack) -> bool {
    let own = id_values(winner);
    id_values(loser)
        .iter()
        .any(|(pair, value)| own.get(pair).is_some_and(|own| own != value))
}

/// The unique ID values `track` holds, by provider and type.
fn id_values(track: &PlannedTrack) -> HashMap<(&str, &str), &str> {
    track
        .unique_ids
        .iter()
        .map(|(provider, id_type, value)| ((provider.as_str(), id_type.as_str()), value.as_str()))
        .collect()
}

/// Who asks for the merge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Deduplication, on IDs the releases share. A link through their barcode alone takes
    /// matching tracklists too.
    Automatic { barcode_only: bool },
    /// A user, who decided the releases are one.
    Manual,
}

/// A loser's track folding into the winner's track at its position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TrackFold {
    pub(crate) kept: DbId,
    pub(crate) absorbed: DbId,
    pub(crate) disc: u32,
    pub(crate) track: u32,
}

/// A loser's disc taking another number on the winner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DiscMove {
    pub(crate) from: u32,
    pub(crate) to: u32,
    /// Whether it becomes a disc of its own rather than lining up with one of the winner's.
    pub(crate) new: bool,
}

/// How a loser's tracks combine with the winner's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReleasePlan {
    pub(crate) folds: Vec<TrackFold>,
    pub(crate) discs: Vec<DiscMove>,
    /// The positions, after the discs move, where the winner and the loser each keep their own
    /// track.
    pub(crate) apart: Vec<(u32, u32)>,
}

/// Why an automatic merge declined a pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Declined {
    /// A disc of the loser holds another track than the winner at a position, and lines up with
    /// none of the winner's discs.
    DifferentTrack { disc: u32, track: u32 },
    /// A unique track ID names two tracks of one of them.
    AmbiguousTrackId,
    /// Only their barcode links them, and their tracklists differ.
    TracklistDiffers,
}

impl Declined {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::DifferentTrack { .. } => "different_track",
            Self::AmbiguousTrackId => "ambiguous_track_id",
            Self::TracklistDiffers => "tracklist_differs",
        }
    }
}

/// A loser's track at a position the winner holds: `kept` is the winner's track there it is one
/// with, when exactly one is and taking its sources keeps no split copies together.
struct Collision<'a> {
    kept: Option<&'a PlannedTrack>,
    track: &'a PlannedTrack,
}

/// The loser's tracks the plan folds into each of the winner's tracks, so a fold never joins copies
/// a split took apart, or tracks a unique ID tells apart, through another fold into the same track.
struct Joined<'a> {
    dismissed: &'a HashSet<(DbId, DbId)>,
    taken: HashMap<DbId, Vec<&'a PlannedTrack>>,
}

impl<'a> Joined<'a> {
    /// Whether `track` can fold into `kept` beside what folds into it already, and `pending`.
    fn fits(
        &self,
        kept: &PlannedTrack,
        track: &PlannedTrack,
        pending: &HashMap<DbId, Vec<&'a PlannedTrack>>,
    ) -> bool {
        let taken = [&self.taken, pending]
            .into_iter()
            .filter_map(|taken| taken.get(&kept.id))
            .flatten()
            .copied();
        std::iter::once(kept)
            .chain(taken)
            .all(|own| !split(own, track, self.dismissed) && !conflict(own, track))
    }

    fn take(&mut self, kept: &PlannedTrack, track: &'a PlannedTrack) {
        self.taken.entry(kept.id).or_default().push(track);
    }

    /// The loser's `tracks` colliding with the winner's `held` at their positions.
    fn collisions(
        &self,
        held: Option<&Vec<&'a PlannedTrack>>,
        tracks: &[&'a PlannedTrack],
    ) -> Vec<Collision<'a>> {
        let Some(held) = held else {
            return Vec::new();
        };
        let mut pending: HashMap<DbId, Vec<&'a PlannedTrack>> = HashMap::new();
        let mut collisions = Vec::new();
        for &track in tracks {
            let Some(number) = track.number else {
                continue;
            };
            let at: Vec<&PlannedTrack> = held
                .iter()
                .copied()
                .filter(|held| held.number == Some(number))
                .collect();
            if at.is_empty() {
                continue;
            }
            let mut matching = at.into_iter().filter(|kept| {
                same(kept, track, self.dismissed) && self.fits(kept, track, &pending)
            });
            let kept = match (matching.next(), matching.next()) {
                (Some(kept), None) => Some(kept),
                _ => None,
            };
            if let Some(kept) = kept {
                pending.entry(kept.id).or_default().push(track);
            }
            collisions.push(Collision { kept, track });
        }
        collisions
    }
}

/// Whether every collision folds.
fn lines_up(collisions: &[Collision<'_>]) -> bool {
    collisions.iter().all(|collision| collision.kept.is_some())
}

/// How `loser`'s tracks would combine with `winner`'s.
pub(crate) fn plan(
    winner: &Tracklist,
    loser: &Tracklist,
    mode: Mode,
) -> Result<ReleasePlan, Declined> {
    let automatic = matches!(mode, Mode::Automatic { .. });
    if automatic && (winner.ambiguous() || loser.ambiguous()) {
        return Err(Declined::AmbiguousTrackId);
    }
    let dismissed: HashSet<(DbId, DbId)> =
        winner.dismissed.union(&loser.dismissed).copied().collect();
    let mut joined = Joined {
        dismissed: &dismissed,
        taken: HashMap::new(),
    };
    let winner_discs = winner.discs();
    let mut next_disc = winner_discs
        .keys()
        .chain(loser.discs().keys())
        .max()
        .map_or(1, |disc| disc + 1);
    let mut apart: HashSet<DbId> = HashSet::new();
    let mut plan = ReleasePlan::default();

    let loser_discs = loser.discs();
    // The winner's discs each of the loser's lines up with: its own number, then those whose tracks
    // it repeats. Each takes its own where it lines up, then the first of the others no disc took.
    let lines: Vec<Vec<(u32, Vec<Collision<'_>>)>> = loser_discs
        .iter()
        .map(|(&disc, tracks)| {
            let own = (disc, joined.collisions(winner_discs.get(&disc), tracks));
            let repeated = winner_discs
                .iter()
                .filter(|&(&other, _)| other != disc)
                .map(|(&other, held)| (other, joined.collisions(Some(held), tracks)))
                .filter(|(_, repeated)| !repeated.is_empty());
            std::iter::once(own)
                .chain(repeated)
                .filter(|(_, collisions)| lines_up(collisions))
                .collect()
        })
        .collect();
    let mut targets: Vec<Option<u32>> = loser_discs
        .keys()
        .zip(&lines)
        .map(|(&disc, lines)| {
            lines
                .first()
                .map(|&(line, _)| line)
                .filter(|&line| line == disc)
        })
        .collect();
    let mut taken: HashSet<u32> = targets.iter().flatten().copied().collect();
    for (target, lines) in targets.iter_mut().zip(&lines) {
        if target.is_none() {
            *target = lines
                .iter()
                .map(|&(line, _)| line)
                .find(|&line| taken.insert(line));
        }
    }

    let mut left = Vec::new();
    for (((disc, tracks), lines), target) in loser_discs.into_iter().zip(lines).zip(targets) {
        let Some(target) = target else {
            left.push((disc, tracks));
            continue;
        };
        let (_, collisions) = lines
            .into_iter()
            .find(|&(line, _)| line == target)
            .expect("a disc takes one of the discs it lines up with");
        if target != disc {
            plan.discs.push(DiscMove {
                from: disc,
                to: target,
                new: false,
            });
        }
        for collision in collisions {
            let kept = collision
                .kept
                .expect("a disc lines up only where every track folds");
            joined.take(kept, collision.track);
            plan.folds.push(TrackFold {
                kept: kept.id,
                absorbed: collision.track.id,
                disc: target,
                track: collision.track.number.unwrap_or_default(),
            });
        }
    }

    for (disc, tracks) in left {
        let own = joined.collisions(winner_discs.get(&disc), &tracks);
        if automatic {
            let differing = own
                .iter()
                .find(|collision| collision.kept.is_none())
                .or(own.first());
            return Err(Declined::DifferentTrack {
                disc,
                track: differing
                    .and_then(|collision| collision.track.number)
                    .unwrap_or_default(),
            });
        }
        if own.iter().all(|collision| collision.kept.is_none()) {
            plan.discs.push(DiscMove {
                from: disc,
                to: next_disc,
                new: true,
            });
            next_disc += 1;
            continue;
        }
        for collision in own {
            let number = collision.track.number.unwrap_or_default();
            match collision.kept {
                Some(kept) => {
                    joined.take(kept, collision.track);
                    plan.folds.push(TrackFold {
                        kept: kept.id,
                        absorbed: collision.track.id,
                        disc,
                        track: number,
                    });
                }
                None => {
                    apart.insert(collision.track.id);
                    plan.apart.push((disc, number));
                }
            }
        }
    }

    // A track without a number has no position to line up by, nor has one beside a winner's
    // track without a number, so only a unique ID they share folds it, when it names exactly one
    // of the winner's tracks.
    let folded: HashSet<DbId> = plan.folds.iter().map(|fold| fold.absorbed).collect();
    for track in loser
        .tracks
        .iter()
        .filter(|track| !folded.contains(&track.id) && !apart.contains(&track.id))
    {
        let pending = HashMap::new();
        let mut matching = winner.tracks.iter().filter(|held| {
            (held.number.is_none() || track.number.is_none())
                && share_id(held, track)
                && joined.fits(held, track, &pending)
        });
        if let (Some(kept), None) = (matching.next(), matching.next()) {
            joined.take(kept, track);
            plan.folds.push(TrackFold {
                kept: kept.id,
                absorbed: track.id,
                disc: kept.disc,
                track: kept.number.unwrap_or_default(),
            });
        }
    }

    if mode == (Mode::Automatic { barcode_only: true }) {
        let numbered =
            |tracklist: &Tracklist| tracklist.tracks.iter().all(|track| track.number.is_some());
        let kept: HashSet<DbId> = plan.folds.iter().map(|fold| fold.kept).collect();
        let whole = numbered(winner)
            && numbered(loser)
            && plan.folds.len() == loser.tracks.len()
            && kept.len() == plan.folds.len()
            && kept.len() == winner.tracks.len();
        if !whole {
            return Err(Declined::TracklistDiffers);
        }
    }
    Ok(plan)
}

/// `winner` as it would be once `loser` merges into it by `plan`, for planning a further loser.
pub(crate) fn combined(mut winner: Tracklist, loser: Tracklist, plan: &ReleasePlan) -> Tracklist {
    let folds: HashMap<DbId, DbId> = plan
        .folds
        .iter()
        .map(|fold| (fold.absorbed, fold.kept))
        .collect();
    let moves: HashMap<u32, u32> = plan
        .discs
        .iter()
        .map(|moved| (moved.from, moved.to))
        .collect();
    winner.dismissed.extend(loser.dismissed);
    for mut track in loser.tracks {
        match folds.get(&track.id) {
            Some(kept) => {
                if let Some(kept) = winner.tracks.iter_mut().find(|held| held.id == *kept) {
                    kept.unique_ids.extend(track.unique_ids);
                    kept.sources.extend(track.sources);
                }
            }
            None => {
                if let Some(&to) = moves.get(&track.disc) {
                    track.disc = to;
                }
                winner.tracks.push(track);
            }
        }
    }
    winner
}

/// Carries out `plan`: the loser's moved discs take their numbers as manual values, the loser
/// merges into the winner, and its folded tracks then fold into the winner's as copies. Returns
/// the merges, for the transaction's owner to record once it has committed, and adds to `playlists`
/// as [`merge_release_into`](super::merge_release_into) tells.
pub(crate) fn apply(
    t: &mut impl DbAccessMut,
    winner: DbId,
    loser: DbId,
    plan: &ReleasePlan,
    playlists: &mut BTreeSet<DbId>,
) -> anyhow::Result<Vec<Merge>> {
    let absorbed: HashSet<DbId> = plan.folds.iter().map(|fold| fold.absorbed).collect();
    let moves: HashMap<u32, u32> = plan
        .discs
        .iter()
        .map(|moved| (moved.from, moved.to))
        .collect();
    if !moves.is_empty() {
        for track in lyra_db::tracks::get_direct(t, loser)? {
            let Some(id) = track.db_id.map(DbId::from) else {
                continue;
            };
            if let Some(&to) = moves.get(&track.disc.unwrap_or(1))
                && !absorbed.contains(&id)
            {
                super::tracks::set_manual_numbers(t, id, &[(MetadataField::Disc, to)])?;
            }
        }
    }
    // The release merges first: folding away a loser's last track would leave it empty for
    // orphan collection to take.
    let mut merges: Vec<Merge> = super::merge_release_into(t, winner, loser, playlists)?
        .into_iter()
        .collect();
    for fold in &plan.folds {
        merges.push(super::merge_tracks(t, fold.kept, fold.absorbed)?);
    }
    Ok(merges)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track(id: i64, disc: u32, number: u32, title: &str) -> PlannedTrack {
        PlannedTrack {
            id: DbId(id),
            disc,
            number: Some(number),
            title: title.to_string(),
            duration_ms: Some(200_000 + u64::from(number) * 1_000),
            artists: vec!["Artist".to_string()],
            cue_segment: false,
            unique_ids: BTreeSet::new(),
            sources: vec![DbId(id + 1_000)],
        }
    }

    fn tracklist(tracks: Vec<PlannedTrack>) -> Tracklist {
        Tracklist {
            tracks,
            dismissed: HashSet::new(),
        }
    }

    /// An eleven-track album with its two bonus tracks as disc 2.
    fn album_with_bonus_disc() -> Tracklist {
        let mut tracks: Vec<_> = (1..=11)
            .map(|number| track(i64::from(number), 1, number, &format!("Song {number}")))
            .collect();
        tracks.push(track(21, 2, 1, "Bonus 1"));
        tracks.push(track(22, 2, 2, "Bonus 2"));
        tracklist(tracks)
    }

    #[test]
    fn a_bonus_rip_lines_up_with_the_disc_it_repeats() {
        let rip = tracklist(vec![
            track(101, 1, 1, "Bonus 1"),
            track(102, 1, 2, "Bonus 2"),
        ]);
        let plan = plan(
            &album_with_bonus_disc(),
            &rip,
            Mode::Automatic {
                barcode_only: false,
            },
        )
        .expect("the rip repeats disc 2");
        assert_eq!(
            plan.discs,
            [DiscMove {
                from: 1,
                to: 2,
                new: false
            }]
        );
        assert_eq!(
            plan.folds
                .iter()
                .map(|fold| (fold.kept, fold.absorbed))
                .collect::<Vec<_>>(),
            [(DbId(21), DbId(101)), (DbId(22), DbId(102))]
        );
    }

    #[test]
    fn a_differing_track_declines_an_automatic_merge_and_a_user_keeps_it_apart() {
        let other = tracklist(vec![track(101, 1, 1, "Song 1"), track(102, 1, 2, "Remix")]);
        let automatic = Mode::Automatic {
            barcode_only: false,
        };
        assert_eq!(
            plan(&album_with_bonus_disc(), &other, automatic),
            Err(Declined::DifferentTrack { disc: 1, track: 2 })
        );
        let manual = plan(&album_with_bonus_disc(), &other, Mode::Manual).expect("a user merges");
        assert_eq!(manual.folds.len(), 1, "the same track folds");
        assert_eq!(
            manual.apart,
            [(1, 2)],
            "the other stays beside the winner's"
        );

        let all_new = tracklist(vec![track(101, 1, 1, "Live 1"), track(102, 1, 2, "Live 2")]);
        let manual = plan(&album_with_bonus_disc(), &all_new, Mode::Manual).expect("a user merges");
        assert_eq!(
            manual.discs,
            [DiscMove {
                from: 1,
                to: 3,
                new: true
            }],
            "a disc of other tracks becomes a disc of its own"
        );
    }

    #[test]
    fn a_shared_unique_id_folds_and_a_repeated_one_declines() {
        let id = |value: &str| {
            (
                "provider".to_string(),
                "track_id".to_string(),
                value.to_string(),
            )
        };
        let mut kept = track(1, 1, 1, "Song");
        kept.unique_ids.insert(id("a"));
        let mut retitled = track(101, 1, 1, "Song (Remastered)");
        retitled.unique_ids.insert(id("a"));
        let automatic = Mode::Automatic {
            barcode_only: false,
        };
        let folded = plan(
            &tracklist(vec![kept.clone()]),
            &tracklist(vec![retitled.clone()]),
            automatic,
        )
        .expect("a shared ID is the same track");
        assert_eq!(folded.folds.len(), 1);

        let mut twice = track(2, 1, 2, "Song Again");
        twice.unique_ids.insert(id("a"));
        assert_eq!(
            plan(
                &tracklist(vec![kept, twice]),
                &tracklist(vec![retitled]),
                automatic
            ),
            Err(Declined::AmbiguousTrackId)
        );
    }

    #[test]
    fn a_barcode_link_folds_only_matching_tracklists() {
        let barcode_only = Mode::Automatic { barcode_only: true };
        let copy = tracklist(
            (1..=11)
                .map(|number| {
                    track(
                        100 + i64::from(number),
                        1,
                        number,
                        &format!("Song {number}"),
                    )
                })
                .collect(),
        );
        assert_eq!(
            plan(&album_with_bonus_disc(), &copy, barcode_only),
            Err(Declined::TracklistDiffers)
        );
        let album = tracklist(album_with_bonus_disc().tracks[..11].to_vec());
        assert_eq!(
            plan(&album, &copy, barcode_only).map(|plan| plan.folds.len()),
            Ok(11)
        );
    }

    #[test]
    fn split_copies_never_line_up_again() {
        let kept = track(1, 1, 1, "Song");
        let split = track(101, 1, 1, "Song");
        let mut winner = tracklist(vec![kept.clone()]);
        winner.dismissed.extend([
            (kept.sources[0], split.sources[0]),
            (split.sources[0], kept.sources[0]),
        ]);
        assert_eq!(
            plan(
                &winner,
                &tracklist(vec![split]),
                Mode::Automatic {
                    barcode_only: false
                }
            ),
            Err(Declined::DifferentTrack { disc: 1, track: 1 })
        );
    }

    fn unique_id(id_type: &str, value: &str) -> (String, String, String) {
        (
            "provider".to_string(),
            id_type.to_string(),
            value.to_string(),
        )
    }

    fn split_apart(tracklist: &mut Tracklist, left: &PlannedTrack, right: &PlannedTrack) {
        tracklist.dismissed.extend([
            (left.sources[0], right.sources[0]),
            (right.sources[0], left.sources[0]),
        ]);
    }

    const AUTOMATIC: Mode = Mode::Automatic {
        barcode_only: false,
    };

    #[test]
    fn a_differing_unique_track_id_keeps_tracks_apart_whatever_they_share() {
        let mut kept = track(1, 1, 1, "Song");
        kept.unique_ids
            .extend([unique_id("track_id", "a"), unique_id("recording_id", "b")]);
        let mut other = track(101, 1, 1, "Song");
        other
            .unique_ids
            .extend([unique_id("track_id", "a"), unique_id("recording_id", "c")]);
        assert_eq!(
            plan(&tracklist(vec![kept]), &tracklist(vec![other]), AUTOMATIC),
            Err(Declined::DifferentTrack { disc: 1, track: 1 })
        );
    }

    #[test]
    fn two_discs_never_line_up_with_one() {
        let twice = tracklist(vec![
            track(101, 1, 1, "Bonus 1"),
            track(102, 1, 2, "Bonus 2"),
            track(103, 2, 1, "Bonus 1"),
            track(104, 2, 2, "Bonus 2"),
        ]);
        assert_eq!(
            plan(&album_with_bonus_disc(), &twice, AUTOMATIC),
            Err(Declined::DifferentTrack { disc: 1, track: 1 }),
            "the disc taking its own number leaves the other none"
        );
    }

    #[test]
    fn a_track_folds_only_into_the_one_track_at_its_position_it_is() {
        let first = track(1, 1, 1, "Song");
        let second = track(2, 1, 1, "Song");
        let mut winner = tracklist(vec![first.clone(), second.clone()]);
        split_apart(&mut winner, &first, &second);
        assert_eq!(
            plan(
                &winner,
                &tracklist(vec![track(101, 1, 1, "Song")]),
                AUTOMATIC
            ),
            Err(Declined::DifferentTrack { disc: 1, track: 1 }),
            "either of the split copies could take it"
        );

        let left = track(101, 1, 1, "Song");
        let right = track(102, 1, 1, "Song");
        let mut loser = tracklist(vec![left.clone(), right.clone()]);
        split_apart(&mut loser, &left, &right);
        assert_eq!(
            plan(&tracklist(vec![first]), &loser, AUTOMATIC),
            Err(Declined::DifferentTrack { disc: 1, track: 1 }),
            "folding both would join the copies a split took apart"
        );
    }

    #[test]
    fn a_barcode_link_folds_one_track_into_each() {
        let winner = tracklist(vec![track(1, 1, 1, "Song 1"), track(2, 1, 2, "Song 2")]);
        let loser = tracklist(vec![track(101, 1, 1, "Song 1"), track(102, 1, 1, "Song 1")]);
        assert_eq!(
            plan(&winner, &loser, Mode::Automatic { barcode_only: true }),
            Err(Declined::TracklistDiffers)
        );
    }

    #[test]
    fn a_shared_unique_id_folds_a_track_beside_an_unnumbered_one() {
        let mut kept = track(1, 1, 1, "Song");
        kept.number = None;
        kept.unique_ids.insert(unique_id("track_id", "a"));
        let mut numbered = track(101, 1, 3, "Song (Remastered)");
        numbered.unique_ids.insert(unique_id("track_id", "a"));
        let folded = plan(
            &tracklist(vec![kept]),
            &tracklist(vec![numbered]),
            AUTOMATIC,
        )
        .expect("nothing collides");
        assert_eq!(
            folded
                .folds
                .iter()
                .map(|fold| (fold.kept, fold.absorbed))
                .collect::<Vec<_>>(),
            [(DbId(1), DbId(101))]
        );
    }

    #[test]
    fn a_unique_id_another_contradicts_folds_no_unnumbered_track() {
        let mut kept = track(1, 1, 1, "Song");
        kept.unique_ids
            .extend([unique_id("track_id", "a"), unique_id("recording_id", "y")]);
        let mut unnumbered = track(101, 1, 1, "Song");
        unnumbered.number = None;
        unnumbered
            .unique_ids
            .extend([unique_id("track_id", "a"), unique_id("recording_id", "x")]);
        let planned = plan(
            &tracklist(vec![kept]),
            &tracklist(vec![unnumbered]),
            AUTOMATIC,
        )
        .expect("nothing collides");
        assert!(planned.folds.is_empty(), "{:?}", planned.folds);
    }

    #[test]
    fn copies_holding_differing_unique_ids_never_fold_into_one_track() {
        let kept = track(1, 1, 1, "Song");
        let mut first = track(101, 1, 1, "Song");
        first.unique_ids.insert(unique_id("track_id", "x"));
        let mut second = track(102, 1, 1, "Song");
        second.unique_ids.insert(unique_id("track_id", "y"));
        assert_eq!(
            plan(
                &tracklist(vec![kept]),
                &tracklist(vec![first, second]),
                AUTOMATIC
            ),
            Err(Declined::DifferentTrack { disc: 1, track: 1 })
        );
    }

    #[test]
    fn each_disc_lines_up_where_the_others_leave_room() {
        let winner = tracklist(vec![
            track(1, 1, 1, "Other"),
            track(2, 2, 1, "Song"),
            track(3, 3, 1, "Song"),
            track(4, 3, 2, "Second"),
        ]);
        let loser = tracklist(vec![
            track(101, 1, 1, "Song"),
            track(102, 2, 1, "Song"),
            track(103, 2, 2, "Third"),
        ]);
        let planned = plan(&winner, &loser, AUTOMATIC).expect("each disc has a disc to take");
        assert_eq!(
            planned.discs,
            [DiscMove {
                from: 1,
                to: 3,
                new: false
            }]
        );
        assert_eq!(
            planned
                .folds
                .iter()
                .map(|fold| (fold.kept, fold.absorbed))
                .collect::<Vec<_>>(),
            [(DbId(3), DbId(101)), (DbId(2), DbId(102))]
        );
    }
}
