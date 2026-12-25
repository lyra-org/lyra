// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Merges automatic merging declined or never had the evidence for, which a user can apply as a
//! release merge or dismiss. They are read when asked for rather than kept: what makes one, IDs,
//! barcodes, titles, credits and tracks, changes with every scan, refresh, edit and merge, so a
//! kept list would need invalidating on all of them, while reading costs one pass over the
//! library's releases. Only the dismissals are stored.

use std::collections::{
    BTreeMap,
    BTreeSet,
    HashMap,
};

use agdb::DbId;
use lyra_db::{
    DbAccess,
    Permission,
};
use serde::Serialize;

use super::{
    Mode,
    Pairing,
    ReleaseMergePlan,
    Tracklist,
    Tracklists,
    pair_linked,
    release_library_ids,
    release_links,
    release_merge_plans,
    select_release_merge_winner,
};
use crate::services::metadata::id_links::{
    LinkedComponent,
    LinkedIds,
};
use crate::services::{
    STATE,
    auth::{
        Principal,
        Recheck,
        access::{
            self,
            AccessError,
        },
    },
    catalog::Page,
    providers::{
        ReleaseDedupDeclarations,
        provider_registry,
    },
};

/// Why releases are suggested as one rather than merged.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SuggestionReason {
    /// Their IDs link them and their tracks agree: only a dismissal keeps them apart.
    Linked,
    /// They share an ID that names one release, while other such IDs of theirs differ.
    ConflictingIds,
    /// Their IDs link them, while a disc of one holds other tracks than the other at its
    /// positions and repeats none of its discs.
    DifferentTrack,
    /// Their IDs link them, while one unique track ID names two tracks of one of them.
    AmbiguousTrackId,
    /// Only their barcode links them, and their tracklists differ.
    TracklistDiffers,
    /// They share a title and album artists, and nothing links them.
    SameTitle,
    /// Their titles differ only by a disc number, as discs of a set scanned apart.
    DiscSet,
}

impl From<super::Declined> for SuggestionReason {
    fn from(declined: super::Declined) -> Self {
        match declined {
            super::Declined::DifferentTrack { .. } => Self::DifferentTrack,
            super::Declined::AmbiguousTrackId => Self::AmbiguousTrackId,
            super::Declined::TracklistDiffers => Self::TracklistDiffers,
        }
    }
}

/// Releases that may be one.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Serialize)]
pub(crate) struct MergeSuggestion {
    pub(crate) reason: SuggestionReason,
    /// The release a merge would keep, as automatic merging picks it: the one starting at the
    /// lowest disc, then holding the most tracks, then added first.
    pub(crate) winner_id: String,
    pub(crate) loser_ids: Vec<String>,
    /// How each loser's tracks would combine with the winner's, as a `merge` change's preview
    /// reports it.
    pub(crate) release_plans: Vec<ReleaseMergePlan>,
    /// Whether a user dismissed it.
    pub(crate) dismissed: bool,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SuggestionError {
    #[error(transparent)]
    Access(#[from] AccessError),
    #[error("{0}")]
    Forbidden(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<Recheck> for SuggestionError {
    fn from(error: Recheck) -> Self {
        match error {
            Recheck::Internal(error) => Self::Internal(error),
            other => Self::Forbidden(other.to_string()),
        }
    }
}

/// The page at `offset` of at most `limit` of the merges suggested among the releases of the
/// library `library_id` names, dismissed ones only with `include_dismissed`.
pub(crate) async fn list(
    principal: &Principal,
    library_id: &str,
    include_dismissed: bool,
    offset: u64,
    limit: u64,
) -> Result<Page<MergeSuggestion>, SuggestionError> {
    let declarations = ReleaseDedupDeclarations::of(&*provider_registry().read().await);
    STATE.db.read(|db| {
        let principal = principal.current_with(db, Permission::ManageMetadata)?;
        let library = access::resolve_library_db_id(db, &principal, library_id)?;
        Ok(suggestions(
            db,
            library,
            &declarations,
            include_dismissed,
            offset,
            limit,
        )?)
    })
}

/// A suggestion before its release plans are read, which only its page needs.
struct Found {
    reason: SuggestionReason,
    winner: DbId,
    losers: Vec<DbId>,
    winner_id: String,
    loser_ids: Vec<String>,
    dismissed: bool,
}

pub(crate) fn suggestions(
    db: &impl DbAccess,
    library: DbId,
    declarations: &ReleaseDedupDeclarations,
    include_dismissed: bool,
    offset: u64,
    limit: u64,
) -> anyhow::Result<Page<MergeSuggestion>> {
    let mut found: BTreeMap<BTreeSet<DbId>, SuggestionReason> = BTreeMap::new();
    let mut suggest = |members: BTreeSet<DbId>, reason: SuggestionReason| {
        let kept = found.entry(members).or_insert(reason);
        *kept = (*kept).min(reason);
    };
    let mut tracklists = Tracklists::new(&declarations.unique_track_id_pairs);

    for linked in release_links(db, library, &declarations.release_ids, None)?.values() {
        for (first, second) in linked.conflicting_pairs() {
            suggest(
                BTreeSet::from([first, second]),
                SuggestionReason::ConflictingIds,
            );
        }
        for component in linked.linked_components() {
            let declined = declined_pairs(db, &component, linked, &mut tracklists)?;
            for (pair, reason) in declined {
                suggest(BTreeSet::from(pair), reason);
            }
        }
    }
    for (members, reason) in titled_alike(db, library)? {
        suggest(members, reason);
    }

    let mut listed = Vec::new();
    for (members, reason) in found {
        let members: Vec<DbId> = members.into_iter().collect();
        let dismissed = lyra_db::dismissals::dismissed(db, &members)?;
        if dismissed && !include_dismissed {
            continue;
        }
        let winner = select_release_merge_winner(db, &members)?;
        let losers: Vec<DbId> = members.into_iter().filter(|&id| id != winner).collect();
        let mut loser_ids = Vec::with_capacity(losers.len());
        for &loser in &losers {
            loser_ids.push(public_id(db, loser)?);
        }
        listed.push(Found {
            reason,
            winner,
            losers,
            winner_id: public_id(db, winner)?,
            loser_ids,
            dismissed,
        });
    }
    listed.sort_by(|left, right| {
        (left.reason, &left.winner_id, &left.loser_ids).cmp(&(
            right.reason,
            &right.winner_id,
            &right.loser_ids,
        ))
    });

    let total = listed.len() as u64;
    let offset = offset.min(total);
    let mut items = Vec::new();
    for found in listed
        .into_iter()
        .skip(usize::try_from(offset).unwrap_or(usize::MAX))
        .take(usize::try_from(limit).unwrap_or(usize::MAX))
    {
        items.push(MergeSuggestion {
            reason: found.reason,
            release_plans: release_merge_plans(db, &mut tracklists, found.winner, &found.losers)?,
            winner_id: found.winner_id,
            loser_ids: found.loser_ids,
            dismissed: found.dismissed,
        });
    }
    Ok(Page {
        items,
        total,
        offset,
    })
}

/// The pairs of the linked releases of `component` automatic merging leaves apart, paired as it pairs
/// them, with the winner's tracks as the merges before would leave them, and why.
fn declined_pairs(
    db: &impl DbAccess,
    component: &LinkedComponent<'_>,
    linked: &LinkedIds,
    tracklists: &mut Tracklists<'_>,
) -> anyhow::Result<BTreeMap<[DbId; 2], SuggestionReason>> {
    let mut merged: HashMap<DbId, Tracklist> = HashMap::new();
    let mut declined: BTreeMap<[DbId; 2], SuggestionReason> = BTreeMap::new();
    let mut db = db;
    pair_linked(
        &mut db,
        component,
        linked,
        select_release_merge_winner,
        |db, group, loser, barcode_only| {
            let winner = group[0];
            let winner_tracks = match merged.remove(&winner) {
                Some(tracks) => tracks,
                None => tracklists.get(*db, winner)?.clone(),
            };
            let loser_tracks = tracklists.get(*db, loser)?.clone();
            let pair = [winner, loser];
            let pairing = match super::plan(
                &winner_tracks,
                &loser_tracks,
                Mode::Automatic { barcode_only },
            ) {
                Err(reason) => {
                    declined.insert(pair, reason.into());
                    Pairing::Apart
                }
                Ok(_) if lyra_db::dismissals::dismissed(*db, &pair)? => {
                    declined.insert(pair, SuggestionReason::Linked);
                    Pairing::Apart
                }
                Ok(plan) => {
                    declined.remove(&pair);
                    merged.insert(winner, super::combined(winner_tracks, loser_tracks, &plan));
                    return Ok(Pairing::Merged);
                }
            };
            merged.insert(winner, winner_tracks);
            Ok(pairing)
        },
    )?;
    Ok(declined)
}

fn public_id(db: &impl DbAccess, id: DbId) -> anyhow::Result<String> {
    lyra_db::lookup::find_id_by_db_id(db, id)?
        .ok_or_else(|| anyhow::anyhow!("release {} has no public id", id.0))
}

/// A title without a trailing disc number, as `Album (Disc 2)` and `Album CD2` read: the title
/// and whether it held one.
fn without_disc_number(title: &str) -> (String, bool) {
    let normalized = lyra_metadata::normalize_title(title);
    let words: Vec<&str> = normalized.split(' ').collect();
    let designator = |word: &str| matches!(word, "disc" | "disk" | "cd");
    let numbered = |word: &str| !word.is_empty() && word.bytes().all(|b| b.is_ascii_digit());
    match words.as_slice() {
        [rest @ .., word, number] if designator(word) && numbered(number) && !rest.is_empty() => {
            (rest.join(" "), true)
        }
        [rest @ .., word] if !rest.is_empty() => {
            let digits = word.trim_start_matches(|c: char| c.is_ascii_alphabetic());
            let prefix = &word[..word.len() - digits.len()];
            if designator(prefix) && numbered(digits) {
                (rest.join(" "), true)
            } else {
                (normalized.clone(), false)
            }
        }
        _ => (normalized.clone(), false),
    }
}

/// Groups of the library's releases in one set of libraries sharing a title, or a title but for
/// a disc number, and their album artists.
fn titled_alike(
    db: &impl DbAccess,
    library: DbId,
) -> anyhow::Result<Vec<(BTreeSet<DbId>, SuggestionReason)>> {
    type Key = (BTreeSet<String>, String, BTreeSet<String>);
    let mut groups: BTreeMap<Key, (BTreeSet<DbId>, bool)> = BTreeMap::new();
    for release in lyra_db::releases::get_direct(db, library)? {
        let Some(id) = release.db_id.map(DbId::from) else {
            continue;
        };
        let (title, disc_numbered) = without_disc_number(&release.release_title);
        if title.is_empty() {
            continue;
        }
        let artists: BTreeSet<String> = lyra_db::artists::get(db, id)?
            .into_iter()
            .map(|artist| lyra_metadata::normalize_title(&artist.artist_name))
            .collect();
        let libraries = release_library_ids(db, id)?;
        let group = groups.entry((libraries, title, artists)).or_default();
        group.0.insert(id);
        group.1 |= disc_numbered;
    }
    Ok(groups
        .into_values()
        .filter(|(members, _)| members.len() > 1)
        .map(|(members, disc_numbered)| {
            let reason = if disc_numbered {
                SuggestionReason::DiscSet
            } else {
                SuggestionReason::SameTitle
            };
            (members, reason)
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use lyra_db::DbAccessMut;
    use lyra_db::{
        IdSource,
        fixtures::{
            connect,
            insert_release,
            insert_track,
            link_track,
        },
        test_db::{
            insert_library,
            new_test_db,
        },
    };

    use super::*;
    use crate::services::metadata::id_links::DeclaredIds;

    /// A release of `library` titled `title`, holding tracks at disc 1 titled as `tracks` says.
    fn release(
        db: &mut impl DbAccessMut,
        library: DbId,
        title: &str,
        tracks: &[&str],
    ) -> anyhow::Result<DbId> {
        let release = insert_release(db, title)?;
        connect(db, library, release)?;
        for (number, title) in (1..).zip(tracks) {
            let track = insert_track(db, title)?;
            let mut stored = lyra_db::tracks::get_by_id(&*db, track)?.expect("track");
            stored.disc = Some(1);
            stored.track = Some(number);
            stored.duration_ms = Some(200_000 + u64::from(number) * 10_000);
            lyra_db::tracks::update(db, &stored)?;
            link_track(db, release, track)?;
        }
        Ok(release)
    }

    fn release_id(
        db: &mut impl DbAccessMut,
        release: DbId,
        id_type: &str,
        value: &str,
    ) -> anyhow::Result<()> {
        lyra_db::external_ids::upsert(db, release, "provider", id_type, value, IdSource::Resolved)?;
        Ok(())
    }

    fn declarations() -> ReleaseDedupDeclarations {
        ReleaseDedupDeclarations {
            release_ids: DeclaredIds::unique([
                ("provider", "release_id"),
                ("provider", "catalog_id"),
            ]),
            unique_track_id_pairs: Default::default(),
        }
    }

    fn reasons(
        db: &impl DbAccess,
        library: DbId,
        dismissed: bool,
    ) -> anyhow::Result<Vec<(SuggestionReason, bool)>> {
        Ok(
            suggestions(db, library, &declarations(), dismissed, 0, 100)?
                .items
                .into_iter()
                .map(|suggestion| (suggestion.reason, suggestion.dismissed))
                .collect(),
        )
    }

    #[test]
    fn releases_sharing_a_title_are_suggested_until_dismissed() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let first = release(&mut db, library, "Album", &["One"])?;
        let second = release(&mut db, library, "Album", &["Uno"])?;
        release(&mut db, library, "Other", &["One"])?;

        assert_eq!(
            reasons(&db, library, false)?,
            [(SuggestionReason::SameTitle, false)]
        );

        lyra_db::dismissals::dismiss(&mut db, &[first, second], 1)?;
        assert_eq!(reasons(&db, library, false)?, []);
        assert_eq!(
            reasons(&db, library, true)?,
            [(SuggestionReason::SameTitle, true)]
        );

        assert!(lyra_db::dismissals::restore(&mut db, &[second, first])?);
        assert_eq!(
            reasons(&db, library, false)?,
            [(SuggestionReason::SameTitle, false)]
        );
        Ok(())
    }

    #[test]
    fn discs_of_a_set_scanned_apart_are_suggested() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        release(&mut db, library, "Album (Disc 1)", &["One"])?;
        release(&mut db, library, "Album (Disc 2)", &["Two"])?;

        assert_eq!(
            reasons(&db, library, false)?,
            [(SuggestionReason::DiscSet, false)]
        );
        Ok(())
    }

    #[test]
    fn linked_releases_automatic_merging_declined_are_suggested() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let first = release(&mut db, library, "Album", &["One", "Two"])?;
        let second = release(&mut db, library, "Album Remaster", &["One", "Other"])?;
        release_id(&mut db, first, "release_id", "same")?;
        release_id(&mut db, second, "release_id", "same")?;
        let third = release(&mut db, library, "Edition", &["A"])?;
        let fourth = release(&mut db, library, "Other Edition", &["B"])?;
        release_id(&mut db, third, "release_id", "shared")?;
        release_id(&mut db, fourth, "release_id", "shared")?;
        release_id(&mut db, third, "catalog_id", "1")?;
        release_id(&mut db, fourth, "catalog_id", "2")?;

        let found = suggestions(&db, library, &declarations(), false, 0, 100)?.items;
        let reasons: Vec<SuggestionReason> = found.iter().map(|found| found.reason).collect();
        assert_eq!(
            reasons,
            [
                SuggestionReason::ConflictingIds,
                SuggestionReason::DifferentTrack
            ]
        );
        let differing = &found[1];
        assert_eq!(differing.release_plans.len(), 1);
        assert_eq!(differing.release_plans[0].folded_tracks.len(), 1);
        assert_eq!(differing.release_plans[0].kept_apart.len(), 1);

        let page = suggestions(&db, library, &declarations(), false, 1, 1)?;
        assert_eq!((page.total, page.offset), (2, 1));
        assert_eq!(
            page.items
                .iter()
                .map(|found| (found.reason, found.release_plans.len()))
                .collect::<Vec<_>>(),
            [(SuggestionReason::DifferentTrack, 1)],
            "a page reads the plans of its own suggestions"
        );
        Ok(())
    }

    #[test]
    fn releases_only_a_dismissal_keeps_apart_are_listed_with_the_dismissed() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let first = release(&mut db, library, "Album", &["One", "Two"])?;
        let second = release(&mut db, library, "Album (Copy)", &["One", "Two"])?;
        release_id(&mut db, first, "release_id", "same")?;
        release_id(&mut db, second, "release_id", "same")?;
        lyra_db::dismissals::dismiss(&mut db, &[first, second], 1)?;

        assert_eq!(reasons(&db, library, false)?, []);
        assert_eq!(
            reasons(&db, library, true)?,
            [(SuggestionReason::Linked, true)]
        );
        Ok(())
    }

    #[test]
    fn a_trailing_disc_number_comes_off_the_title() {
        assert_eq!(
            without_disc_number("Album (Disc 2)"),
            ("album".to_string(), true)
        );
        assert_eq!(
            without_disc_number("Album CD2"),
            ("album".to_string(), true)
        );
        assert_eq!(without_disc_number("Album"), ("album".to_string(), false));
        assert_eq!(without_disc_number("Disc 2"), ("disc 2".to_string(), false));
        assert_eq!(
            without_disc_number("Discord"),
            ("discord".to_string(), false)
        );
    }
}
