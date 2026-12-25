// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Marking and removing as one write that compares every path with every missing directory, slow
//! but plain, which the plans must agree with.

use super::super::{
    clear_missing,
    load_existing,
    set_missing,
};
use super::*;

fn is_protected(path: &Path, protected: &[PathBuf]) -> bool {
    protected
        .iter()
        .any(|protected| path.starts_with(protected) || protected.starts_with(path))
}

fn ids<'a>(entries: impl IntoIterator<Item = &'a Entry>) -> Vec<DbId> {
    entries
        .into_iter()
        .filter_map(|entry| entry.db_id)
        .collect()
}

pub(super) fn mark_missing(
    db: &mut impl DbAccessMut,
    library: DbId,
    observed_paths: &HashSet<PathBuf>,
    protected: &[PathBuf],
    left_behind: impl LeftBehind,
) -> anyhow::Result<MarkCounts> {
    let existing = load_existing(db, library)?;
    let mut newly_missing = Vec::new();
    let mut revived = Vec::new();
    let mut present = Vec::new();
    for entry in &existing {
        if observed_paths.contains(&entry.full_path) {
            if entry.is_missing() {
                revived.push(entry.clone());
            }
            present.push(entry.clone());
        } else if !entry.is_missing() && !is_protected(&entry.full_path, protected) {
            newly_missing.push(entry.clone());
        }
    }
    let missing_after = |entry: &Entry| {
        !observed_paths.contains(&entry.full_path)
            && (entry.is_missing() || !is_protected(&entry.full_path, protected))
    };
    let removed_dirs = ids(existing
        .iter()
        .filter(|dir| dir.kind == EntryKind::Dir && missing_after(dir))
        .filter(|dir| {
            !existing.iter().any(|entry| {
                entry.kind == EntryKind::File && entry.full_path.starts_with(&dir.full_path)
            })
        }));

    let left = left_behind(&newly_missing, &present);
    let missing_ids = ids(&newly_missing)
        .into_iter()
        .filter(|id| !removed_dirs.contains(id))
        .collect::<Vec<_>>();
    let revived_ids = ids(&revived);
    let changed = [missing_ids.clone(), revived_ids.clone()].concat();
    let kept = missing_ids.iter().chain(&removed_dirs).copied().collect();
    unsync(db, &left, &changed, &kept)?;
    set_missing(db, &missing_ids, crate::users::now_ms().unsigned_abs())?;
    clear_missing(db, &revived_ids)?;
    crate::track_sources::primary::repick_depending_on(db, &changed)?;
    if !removed_dirs.is_empty() {
        db.exec_mut(QueryBuilder::remove().ids(&removed_dirs).query())?;
    }
    Ok(MarkCounts {
        marked: missing_ids.len(),
        revived: revived_ids.len(),
        removed_dirs: removed_dirs.len(),
    })
}

pub(super) fn remove_missing(
    db: &mut impl DbAccessMut,
    library: DbId,
    entry_ids: &[DbId],
) -> anyhow::Result<usize> {
    let existing = load_existing(db, library)?;
    let removed = ids(existing.iter().filter(|entry| entry.is_missing()))
        .into_iter()
        .filter(|id| entry_ids.contains(id))
        .collect::<HashSet<_>>();
    if removed.is_empty() {
        return Ok(0);
    }
    let emptied_dirs = ids(existing
        .iter()
        .filter(|dir| dir.kind == EntryKind::Dir && dir.is_missing())
        .filter(|dir| {
            !existing.iter().any(|entry| {
                entry.kind == EntryKind::File
                    && entry.full_path.starts_with(&dir.full_path)
                    && !entry.db_id.is_some_and(|id| removed.contains(&id))
            })
        }));
    let mut doomed = removed.clone();
    doomed.extend(emptied_dirs);
    let mut left = crate::orphans::Candidates::default();
    let mut dependents = Vec::new();
    for &entry_id in &doomed {
        for source in crate::track_sources::depending_on(db, entry_id)? {
            left.tracks
                .extend(inbound_neighbor_ids(db, source, "Track")?);
            left.cue_tracks
                .extend(neighbor_ids(db, source, "CueTrack")?);
            dependents.push(source);
        }
        for sheet in inbound_neighbor_ids(db, entry_id, "CueSheet")? {
            dependents.extend(neighbor_ids(db, sheet, "CueTrack")?);
            dependents.push(sheet);
        }
    }
    dependents.sort_unstable();
    dependents.dedup();
    crate::lyrics::remove_with_local_rows(db, &dependents)?;
    let doomed = doomed.into_iter().collect::<Vec<_>>();
    db.exec_mut(QueryBuilder::remove().ids(doomed).query())?;
    let tracks = left.tracks.clone();
    crate::orphans::collect(db, left)?;
    crate::track_sources::primary::repick_and_reread(db, &tracks)?;
    Ok(removed.len())
}
