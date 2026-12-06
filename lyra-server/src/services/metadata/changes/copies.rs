// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Curating a track's copies and the merges suggested between releases: choosing a track's
//! primary source, splitting a copy off, and dismissing a suggestion.

use agdb::{
    DbAnyTransactionMut,
    DbId,
};
use lyra_db::DbAccess;

use super::{
    ChangeContext,
    ChangeError,
};
use crate::services::metadata::folding::{
    self,
    CopyError,
};

impl From<CopyError> for ChangeError {
    fn from(error: CopyError) -> Self {
        match error {
            CopyError::NotTheTracks => Self::Invalid(error.to_string()),
            CopyError::OnlySource => Self::Conflict(error.to_string()),
            CopyError::Internal(error) => Self::Internal(error),
        }
    }
}

fn now_ms() -> u64 {
    lyra_db::users::now_ms().unsigned_abs()
}

/// The entity of `kind` that `public_id` names, which the caller may change, on libraries free of
/// runs.
fn reached_of_kind(
    db: &impl DbAccess,
    context: &ChangeContext,
    public_id: &str,
    kind: &str,
) -> Result<DbId, ChangeError> {
    let (entity, libraries) = context.reached(db, public_id)?;
    if !lyra_db::graph::is_kind(db, entity, kind)? {
        return Err(ChangeError::Invalid(format!(
            "{public_id} is not a {}",
            kind.to_lowercase()
        )));
    }
    context.require_every_library(&libraries)?;
    context.check_runs(&libraries)?;
    Ok(entity)
}

/// The track and, when named, the source of it a change works on.
fn track_and_source(
    db: &impl DbAccess,
    context: &ChangeContext,
    track_id: &str,
    source_id: Option<&str>,
) -> Result<(DbId, Option<DbId>), ChangeError> {
    let track = reached_of_kind(db, context, track_id, "Track")?;
    let Some(source_id) = source_id else {
        return Ok((track, None));
    };
    let source = lyra_db::lookup::find_node_id_by_id(db, source_id)?
        .filter(|&source| {
            lyra_db::graph::neighbor_ids(db, track, "TrackSource")
                .is_ok_and(|sources| sources.contains(&source))
        })
        .ok_or(ChangeError::Invalid(CopyError::NotTheTracks.to_string()))?;
    Ok((track, Some(source)))
}

/// The public ID of `track`'s primary source, and whether a user chose it.
pub(super) fn current_primary(
    db: &impl DbAccess,
    track: DbId,
) -> anyhow::Result<(Option<String>, bool)> {
    Ok(match lyra_db::track_sources::primary::get(db, track)? {
        Some(primary) => {
            let pinned = primary.is_pinned();
            (Some(primary.id), pinned)
        }
        None => (None, false),
    })
}

pub(super) fn preview_set_primary(
    db: &impl DbAccess,
    context: &ChangeContext,
    track_id: &str,
    source_id: Option<&str>,
) -> Result<(Option<String>, bool), ChangeError> {
    let (track, _) = track_and_source(db, context, track_id, source_id)?;
    Ok(current_primary(db, track)?)
}

pub(super) fn apply_set_primary(
    t: &mut DbAnyTransactionMut<'_>,
    context: &ChangeContext,
    track_id: &str,
    source_id: Option<&str>,
) -> Result<(Option<String>, bool), ChangeError> {
    let (track, source) = track_and_source(t, context, track_id, source_id)?;
    folding::pin_primary(t, track, source)?;
    Ok(current_primary(t, track)?)
}

pub(super) fn preview_split(
    db: &impl DbAccess,
    context: &ChangeContext,
    track_id: &str,
    source_id: &str,
) -> Result<(), ChangeError> {
    let (track, _) = track_and_source(db, context, track_id, Some(source_id))?;
    if lyra_db::graph::neighbor_ids(db, track, "TrackSource")?.len() < 2 {
        return Err(CopyError::OnlySource.into());
    }
    Ok(())
}

pub(super) fn apply_split(
    t: &mut DbAnyTransactionMut<'_>,
    context: &ChangeContext,
    track_id: &str,
    source_id: &str,
) -> Result<String, ChangeError> {
    let (track, source) = track_and_source(t, context, track_id, Some(source_id))?;
    let source = source.expect("a named source resolves or fails");
    let split = folding::split_source(t, track, source, now_ms())?;
    Ok(lyra_db::lookup::find_id_by_db_id(t, split)?
        .ok_or_else(|| anyhow::anyhow!("the split track has no public id"))?)
}

/// The releases a suggestion names, at least two of them.
fn suggested_releases(
    db: &impl DbAccess,
    context: &ChangeContext,
    release_ids: &[String],
) -> Result<Vec<DbId>, ChangeError> {
    let mut releases = Vec::with_capacity(release_ids.len());
    for release_id in release_ids {
        let release = reached_of_kind(db, context, release_id, "Release")?;
        if !releases.contains(&release) {
            releases.push(release);
        }
    }
    if releases.len() < 2 {
        return Err(ChangeError::Invalid(
            "release_ids must name at least two releases".to_string(),
        ));
    }
    Ok(releases)
}

pub(super) fn preview_dismiss(
    db: &impl DbAccess,
    context: &ChangeContext,
    release_ids: &[String],
) -> Result<(), ChangeError> {
    suggested_releases(db, context, release_ids).map(|_| ())
}

pub(super) fn apply_dismiss(
    t: &mut DbAnyTransactionMut<'_>,
    context: &ChangeContext,
    release_ids: &[String],
) -> Result<(), ChangeError> {
    let releases = suggested_releases(t, context, release_ids)?;
    lyra_db::dismissals::dismiss(t, &releases, now_ms())?;
    Ok(())
}

pub(super) fn preview_restore(
    db: &impl DbAccess,
    context: &ChangeContext,
    release_ids: &[String],
) -> Result<bool, ChangeError> {
    let releases = suggested_releases(db, context, release_ids)?;
    Ok(lyra_db::dismissals::dismissed(db, &releases)?)
}

pub(super) fn apply_restore(
    t: &mut DbAnyTransactionMut<'_>,
    context: &ChangeContext,
    release_ids: &[String],
) -> Result<bool, ChangeError> {
    let releases = suggested_releases(t, context, release_ids)?;
    Ok(lyra_db::dismissals::restore(t, &releases)?)
}
