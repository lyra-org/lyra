// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Merging duplicate artists, releases, tracks, genres and labels by hand.

use lyra_db::DbAccessMut;

use std::collections::{
    BTreeMap,
    BTreeSet,
    HashSet,
};

use agdb::DbId;
use anyhow::Context;
use lyra_db::{
    DbAccess,
    metadata::layers::edges,
};
use serde_json::{
    Value,
    json,
};

use super::{
    ChangeContext,
    ChangeError,
    model::{
        KeptExternalId,
        ManualFill,
        MergeCounts,
        MergeKind,
        MergeOutcome,
        MergePreview,
    },
};
use crate::services::metadata::{
    cleanup::{
        merge_artist_into,
        migrate_metadata,
    },
    folding::{
        self,
        Mode,
        ReleaseMergePlan,
        Tracklist,
        Tracklists,
        release_library_ids,
        release_merge_plans,
    },
    layers::{
        MANUAL_SOURCE_ID,
        json::value_json,
    },
    merge_journal::Merge,
    merging::{
        LayerKeys,
        apply_merged_metadata_to_entity,
    },
};

impl MergeKind {
    pub(crate) fn of(db: &impl DbAccess, entity: DbId) -> anyhow::Result<Option<Self>> {
        Ok(match lyra_db::graph::element_kind(db, entity)?.as_deref() {
            Some("Artist") => Some(Self::Artist),
            Some("Release") => Some(Self::Release),
            Some("Track") => Some(Self::Track),
            Some("Genre") => Some(Self::Genre),
            Some("Label") => Some(Self::Label),
            _ => None,
        })
    }
}

/// The entities of a merge.
struct Targets {
    kind: MergeKind,
    winner: DbId,
    losers: Vec<DbId>,
}

/// The public IDs of the request's losers without repeats, once the request itself makes sense.
fn checked_loser_ids(winner_id: &str, loser_ids: &[String]) -> Result<Vec<String>, ChangeError> {
    if loser_ids.is_empty() {
        return Err(ChangeError::Invalid(
            "loser_ids must name at least one entity".to_string(),
        ));
    }
    if loser_ids.iter().any(|id| id == winner_id) {
        return Err(ChangeError::Invalid(
            "an entity can't be merged into itself".to_string(),
        ));
    }
    let mut seen = HashSet::new();
    Ok(loser_ids
        .iter()
        .filter(|id| seen.insert(id.as_str()))
        .cloned()
        .collect())
}

/// The entities of a merge, which the caller may merge, on libraries free of runs.
fn targets(
    db: &impl DbAccess,
    context: &ChangeContext,
    winner_id: &str,
    loser_ids: &[String],
) -> Result<Targets, ChangeError> {
    let loser_ids = checked_loser_ids(winner_id, loser_ids)?;
    let (winner, mut libraries) = context.reached(db, winner_id)?;
    let kind = MergeKind::of(db, winner)?.ok_or_else(|| {
        ChangeError::Invalid("only artists, releases, tracks, genres and labels merge".to_string())
    })?;
    let mut losers = Vec::with_capacity(loser_ids.len());
    for loser_id in &loser_ids {
        let (loser, loser_libraries) = context.reached(db, loser_id)?;
        if MergeKind::of(db, loser)? != Some(kind) {
            return Err(ChangeError::Invalid(format!(
                "{loser_id} is not a {}",
                kind.as_str()
            )));
        }
        libraries.extend(loser_libraries);
        losers.push(loser);
    }
    context.require_every_library(&libraries)?;
    context.check_runs(&libraries)?;
    Ok(Targets {
        kind,
        winner,
        losers,
    })
}

/// What the data itself allows of the merge.
fn check_merge(db: &impl DbAccess, targets: &Targets) -> Result<(), ChangeError> {
    match targets.kind {
        MergeKind::Release => check_release_libraries(db, targets.winner, &targets.losers),
        MergeKind::Track => check_track_libraries(db, targets.winner, &targets.losers),
        MergeKind::Genre => check_genre_name(db, targets.winner),
        MergeKind::Artist | MergeKind::Label => Ok(()),
    }
}

/// Copies of one track sit in the same libraries, as the releases holding them do.
fn check_track_libraries(
    db: &impl DbAccess,
    winner: DbId,
    losers: &[DbId],
) -> Result<(), ChangeError> {
    let libraries = |track: DbId| -> anyhow::Result<BTreeSet<String>> {
        let mut libraries = BTreeSet::new();
        for release in lyra_db::releases::get_by_track(db, track)? {
            if let Some(release) = release.db_id {
                libraries.extend(release_library_ids(db, release.into())?);
            }
        }
        Ok(libraries)
    };
    let winner_libraries = libraries(winner)?;
    for &loser in losers {
        if libraries(loser)? != winner_libraries {
            return Err(ChangeError::Conflict(
                "tracks merge only within the same libraries".to_string(),
            ));
        }
    }
    Ok(())
}

fn check_release_libraries(
    db: &impl DbAccess,
    winner: DbId,
    losers: &[DbId],
) -> Result<(), ChangeError> {
    let winner_libraries = release_library_ids(db, winner)?;
    for &loser in losers {
        if release_library_ids(db, loser)? != winner_libraries {
            return Err(ChangeError::Conflict(
                "releases merge only within the same libraries".to_string(),
            ));
        }
    }
    Ok(())
}

/// How each loser's tracks would combine with the winner's, each planned against the winner as
/// the losers before it would leave it.
fn release_plans(
    db: &impl DbAccess,
    context: &ChangeContext,
    targets: &Targets,
) -> anyhow::Result<Vec<ReleaseMergePlan>> {
    if targets.kind != MergeKind::Release {
        return Ok(Vec::new());
    }
    release_merge_plans(
        db,
        &mut Tracklists::new(&context.unique_track_ids),
        targets.winner,
        &targets.losers,
    )
}

fn public_id(db: &impl DbAccess, entity: DbId) -> anyhow::Result<String> {
    lyra_db::lookup::find_id_by_db_id(db, entity)?
        .with_context(|| format!("entity {} is gone", entity.0))
}

fn check_genre_name(db: &impl DbAccess, winner: DbId) -> Result<(), ChangeError> {
    let genre = lyra_db::genres::get_by_id(db, winner)?
        .ok_or_else(|| anyhow::anyhow!("genre {} missing", winner.0))?;
    if genre.name.trim().is_empty() {
        return Err(ChangeError::Invalid(
            "a genre with a blank name can't win a merge".to_string(),
        ));
    }
    Ok(())
}

fn counts(db: &impl DbAccess, targets: &Targets) -> anyhow::Result<MergeCounts> {
    let mut counts = MergeCounts {
        losers: targets.losers.len(),
        ..MergeCounts::default()
    };
    for &loser in &targets.losers {
        match targets.kind {
            MergeKind::Artist => {
                counts.releases += lyra_db::releases::get_by_artist(db, loser)?.len();
                counts.tracks += lyra_db::tracks::get_by_artist(db, loser)?.len();
            }
            MergeKind::Release => {
                counts.tracks += lyra_db::tracks::get_direct(db, loser)?.len();
            }
            MergeKind::Track => {
                counts.sources += lyra_db::graph::neighbor_ids(db, loser, "TrackSource")?.len();
            }
            MergeKind::Genre => {
                counts.releases += lyra_db::genres::get_releases(db, loser)?.len();
                counts.relatives += lyra_db::genres::get_parents(db, loser)?.len()
                    + lyra_db::genres::get_children(db, loser)?.len();
            }
            MergeKind::Label => {
                counts.releases += lyra_db::labels::get_releases(db, loser)?.len();
            }
        }
    }
    Ok(counts)
}

/// What a merge of `loser_ids` into `winner_id` would do to the data as `db` holds it.
pub(super) fn preview(
    db: &impl DbAccess,
    context: &ChangeContext,
    winner_id: &str,
    loser_ids: &[String],
) -> Result<MergePreview, ChangeError> {
    let targets = targets(db, context, winner_id, loser_ids)?;
    check_merge(db, &targets)?;
    Ok(MergePreview {
        outcome: MergeOutcome {
            winner_id: winner_id.to_string(),
            kind: targets.kind,
            counts: counts(db, &targets)?,
        },
        kept_external_ids: lyra_db::external_ids::absorb_plan(db, targets.winner, &targets.losers)?
            .into_iter()
            .map(|alias| KeptExternalId {
                provider_id: alias.provider_id,
                id_type: alias.id_type,
                id_value: alias.id_value,
            })
            .collect(),
        release_plans: release_plans(db, context, &targets)?,
        removed_release_ids: removed_releases(db, &targets)?,
        locked_ids: locked_ids(db, &targets)?,
        manual_fills: manual_fills(db, &targets)?,
    })
}

/// Merges each of `loser_ids` into `winner_id`: what is attached to them moves to the winner,
/// their names and differing external IDs keep finding it, and they are gone.
pub(super) fn apply(
    t: &mut impl DbAccessMut,
    context: &ChangeContext,
    winner_id: &str,
    loser_ids: &[String],
    expected: &[ManualFill],
    merges: &mut Vec<Merge>,
    playlists: &mut BTreeSet<DbId>,
) -> Result<MergeOutcome, ChangeError> {
    let targets = targets(t, context, winner_id, loser_ids)?;
    let fills = manual_fills(t, &targets)?;
    if fills != expected {
        return Err(ChangeError::stale(
            "the manual values a loser would fill changed after preview",
            &fills,
        )?);
    }
    check_merge(t, &targets)?;
    let counts = counts(t, &targets)?;
    for &loser in &targets.losers {
        if targets.kind == MergeKind::Release {
            merges.extend(merge_release(
                t,
                targets.winner,
                loser,
                &context.unique_track_ids,
                playlists,
            )?);
        } else {
            merges.extend(merge_into(t, targets.kind, targets.winner, loser)?);
        }
    }
    Ok(MergeOutcome {
        winner_id: winner_id.to_string(),
        kind: targets.kind,
        counts,
    })
}

/// For a track merge, the public IDs of the releases holding no track but losers, ordered.
fn removed_releases(db: &impl DbAccess, targets: &Targets) -> anyhow::Result<Vec<String>> {
    if targets.kind != MergeKind::Track {
        return Ok(Vec::new());
    }
    let losers: HashSet<DbId> = targets.losers.iter().copied().collect();
    let mut removed = BTreeSet::new();
    for &loser in &targets.losers {
        for release in lyra_db::graph::inbound_neighbor_ids(db, loser, "Release")? {
            let tracks = lyra_db::graph::neighbor_ids(db, release, "Track")?;
            if tracks.iter().all(|track| losers.contains(track)) {
                removed.insert(public_id(db, release)?);
            }
        }
    }
    Ok(removed.into_iter().collect())
}

fn locked_ids(db: &impl DbAccess, targets: &Targets) -> anyhow::Result<Vec<String>> {
    let mut locked = Vec::new();
    for &entity in std::iter::once(&targets.winner).chain(&targets.losers) {
        let id = match targets.kind {
            MergeKind::Artist => lyra_db::artists::get_by_id(db, entity)?
                .filter(|artist| artist.locked.unwrap_or(false))
                .map(|artist| artist.id),
            MergeKind::Release => lyra_db::releases::get_by_id(db, entity)?
                .filter(|release| release.locked.unwrap_or(false))
                .map(|release| release.id),
            MergeKind::Track => lyra_db::tracks::get_by_id(db, entity)?
                .filter(|track| track.locked.unwrap_or(false))
                .map(|track| track.id),
            MergeKind::Genre | MergeKind::Label => None,
        };
        locked.extend(id);
    }
    Ok(locked)
}

fn artist_public_id(db: &impl DbAccess, artist: DbId) -> anyhow::Result<String> {
    lyra_db::lookup::find_id_by_db_id(db, artist)?
        .with_context(|| format!("artist {} is gone", artist.0))
}

/// The manual values the losers fill in for the keys the winner leaves out, ordered by key. The
/// first loser supplying a key fills it, as the merge goes through them in order.
fn manual_fills(db: &impl DbAccess, targets: &Targets) -> anyhow::Result<Vec<ManualFill>> {
    let winner = lyra_db::metadata::layers::find(db, targets.winner, MANUAL_SOURCE_ID)?
        .as_ref()
        .map(LayerKeys::supplied_by)
        .unwrap_or_default();
    let mut fills: BTreeMap<String, Value> = BTreeMap::new();
    for &loser in &targets.losers {
        let Some(layer) = lyra_db::metadata::layers::find(db, loser, MANUAL_SOURCE_ID)? else {
            continue;
        };
        for (field, value) in &layer.fields {
            if !winner.fields.contains(field) && !fills.contains_key(&field.to_string()) {
                fills.insert(field.to_string(), value_json(db, value.as_ref())?);
            }
        }
        for (credit_type, inputs) in &layer.credits {
            if !winner.credits.contains(credit_type)
                && !fills.contains_key(&credit_type.to_string())
            {
                let credits = inputs
                    .iter()
                    .map(|input| {
                        let artist_id = artist_public_id(db, input.artist_id)?;
                        Ok(json!({"artist_id": artist_id, "detail": input.detail}))
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                fills.insert(credit_type.to_string(), Value::Array(credits));
            }
        }
        for (relation_type, inputs) in &layer.relations {
            if !winner.relations.contains(relation_type)
                && !fills.contains_key(&relation_type.to_string())
            {
                let relations = inputs
                    .iter()
                    .map(|input| {
                        let artist_id = artist_public_id(db, input.artist_id)?;
                        Ok(json!({"artist_id": artist_id, "attributes": input.attributes}))
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                fills.insert(relation_type.to_string(), Value::Array(relations));
            }
        }
    }
    Ok(fills
        .into_iter()
        .map(|(key, value)| ManualFill { key, value })
        .collect())
}

/// Merges `loser` into `winner`, a release's tracks combining as a user's merge plans them
/// without unique track IDs.
pub(crate) fn merge_into(
    t: &mut impl DbAccessMut,
    kind: MergeKind,
    winner: DbId,
    loser: DbId,
) -> anyhow::Result<Vec<Merge>> {
    match kind {
        MergeKind::Artist => {
            migrate_metadata(t, winner, loser)?;
            lyra_db::external_ids::absorb(t, winner, loser)?;
            merge_artist_into(t, winner, loser).map(|merge| vec![merge])
        }
        MergeKind::Release => {
            let mut playlists = BTreeSet::new();
            let merges = merge_release(t, winner, loser, &HashSet::new(), &mut playlists)?;
            lyra_db::covers::display::sync_playlist_covers(t, &playlists)?;
            Ok(merges)
        }
        MergeKind::Track => {
            // A release a track merge reshapes forgets its provider matches, as after a scan.
            let shapes = lyra_db::releases::Shapes::of_releases_holding(t, [winner, loser])?;
            let merge = folding::merge_tracks(t, winner, loser)?;
            crate::services::metadata::ingestion::forget_reshaped(t, shapes)?;
            Ok(vec![merge])
        }
        MergeKind::Genre => merge_genre_into(t, winner, loser).map(|()| Vec::new()),
        MergeKind::Label => merge_label_into(t, winner, loser).map(|()| Vec::new()),
    }
}

/// Merges the release `loser` into `winner`, its tracks combining as a user's merge plans them, and
/// adds to `playlists` as [`folding::merge_release_into`] tells.
fn merge_release(
    t: &mut impl DbAccessMut,
    winner: DbId,
    loser: DbId,
    unique_track_ids: &HashSet<(String, String)>,
    playlists: &mut BTreeSet<DbId>,
) -> anyhow::Result<Vec<Merge>> {
    if winner == loser {
        return Ok(Vec::new());
    }
    let plan = folding::plan(
        &Tracklist::read(t, winner, unique_track_ids)?,
        &Tracklist::read(t, loser, unique_track_ids)?,
        Mode::Manual,
    )
    .expect("a merge a user asks for always has a plan");
    folding::apply_plan(t, winner, loser, &plan, playlists)
}

/// The entities whose stored values name `loser`, by a layer or as `linked`.
fn owners(t: &impl DbAccess, loser: DbId, linked: &[DbId]) -> anyhow::Result<Vec<DbId>> {
    let mut owners = edges::referencing_owners(t, loser)?;
    for &release in linked {
        if !owners.contains(&release) {
            owners.push(release);
        }
    }
    Ok(owners)
}

fn release_locked(t: &impl DbAccess, release: DbId) -> anyhow::Result<bool> {
    Ok(lyra_db::releases::get_by_id(t, release)?
        .is_some_and(|release| release.locked.unwrap_or(false)))
}

fn merge_genre_into(t: &mut impl DbAccessMut, winner: DbId, loser: DbId) -> anyhow::Result<()> {
    let linked = lyra_db::genres::get_releases(t, loser)?;
    let owners = owners(t, loser, &linked)?;
    edges::retarget_genre(t, winner, loser)?;
    lyra_db::playbacks::retarget_sources(t, loser, winner)?;
    // A locked release keeps what is stored through the apply below, so its link moves.
    for &release in &linked {
        if release_locked(t, release)? {
            lyra_db::genres::move_release_link(t, release, winner, loser)?;
        }
    }
    for owner in owners {
        apply_merged_metadata_to_entity(t, owner)?;
    }
    lyra_db::genres::absorb_relatives(t, winner, loser)?;
    lyra_db::external_ids::absorb(t, winner, loser)?;
    lyra_db::genres::absorb_aliases(t, winner, loser)?;
    lyra_db::genres::remove(t, loser)
}

fn merge_label_into(t: &mut impl DbAccessMut, winner: DbId, loser: DbId) -> anyhow::Result<()> {
    let linked = lyra_db::labels::get_releases(t, loser)?;
    let owners = owners(t, loser, &linked)?;
    edges::retarget_label(t, winner, loser)?;
    // The apply below can collect the loser with its last link, so what it holds moves first.
    lyra_db::external_ids::absorb(t, winner, loser)?;
    lyra_db::labels::absorb_aliases(t, winner, loser)?;
    lyra_db::playbacks::retarget_sources(t, loser, winner)?;
    for &release in &linked {
        if release_locked(t, release)? {
            lyra_db::labels::move_release_link(t, release, winner, loser)?;
        }
    }
    for owner in owners {
        apply_merged_metadata_to_entity(t, owner)?;
    }
    lyra_db::labels::collect_unreferenced(t, &[loser])?;
    anyhow::ensure!(
        lyra_db::labels::get_by_id(t, loser)?.is_none(),
        "merged label {} is still referenced",
        loser.0
    );
    Ok(())
}

#[cfg(test)]
mod tests;
