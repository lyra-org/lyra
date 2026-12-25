// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Marking the entries a sync no longer finds as missing, and removing them in a purge.
//!
//! Each is planned on a read, as it compares every entry of the library, and written a batch at a
//! time, each batch a write of its own costing what it changes. The library's entries hold still
//! from the plan to the last batch: only a run of the library changes them, and one runs at a
//! time. A batch still skips an entry that isn't as the plan read it.
//!
//! A run can stop after any batch, so what the batches before it leave must be a state the next
//! sync or purge finishes:
//!
//! - The files to read again lose their sync first. Once an entry is marked, no later sync sees it
//!   go missing or come back, so nothing would tell the next one to read them.
//! - Entries one track depends on change in one batch, so its primary is picked knowing all of
//!   them.
//! - A missing directory never holds a present entry, and a removed one holds none, as a purge
//!   removes a missing directory whatever it holds: directories come back before the files in them
//!   and go after them.

use crate::{
    DbAccess,
    DbAccessMut,
    Library,
    graph::{
        inbound_neighbor_ids,
        neighbor_ids,
    },
};

use std::{
    collections::{
        BTreeMap,
        HashMap,
        HashSet,
    },
    path::{
        Path,
        PathBuf,
    },
};

use agdb::{
    DbId,
    QueryBuilder,
};

use super::{
    Entry,
    EntryKind,
    clear_missing,
    load_existing,
    mark_unsynced,
    parent_id,
    set_missing,
};

/// How many entries one write marks, unless more depend on one another. After each write the next
/// reader rebuilds the catalog index, and readers of different commits queue to build their own, so
/// a few large batches keep listings waiting less than many small ones.
const MARK_BATCH: usize = if cfg!(test) { 3 } else { 8192 };

/// How many entries one write removes, unless more depend on one another. Removing one takes
/// several times as long as marking it.
const REMOVAL_BATCH: usize = if cfg!(test) { 3 } else { 512 };

/// The paths a scan couldn't read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProtectedPaths {
    paths: HashSet<PathBuf>,
    /// The paths and every folder above them.
    holding: HashSet<PathBuf>,
}

impl ProtectedPaths {
    /// Whether the scan can't tell anything about `path`: when it lies under one of the paths, or
    /// one lies under it.
    pub fn cover(&self, path: &Path) -> bool {
        !self.paths.is_empty()
            && (self.holding.contains(path)
                || path.ancestors().any(|above| self.paths.contains(above)))
    }
}

impl FromIterator<PathBuf> for ProtectedPaths {
    fn from_iter<I: IntoIterator<Item = PathBuf>>(paths: I) -> Self {
        let paths = paths.into_iter().collect::<HashSet<_>>();
        let holding = holding(paths.iter().map(PathBuf::as_path))
            .into_iter()
            .map(Path::to_path_buf)
            .collect();
        Self { paths, holding }
    }
}

/// `paths` and every folder above them.
fn holding<'a>(paths: impl Iterator<Item = &'a Path>) -> HashSet<&'a Path> {
    let mut holding = HashSet::new();
    for path in paths {
        for above in path.ancestors() {
            if !holding.insert(above) {
                break;
            }
        }
    }
    holding
}

/// The album policy a [`MarkPlan`] defers to: given the entries a sync no longer finds where they
/// were and those it does find, picks the found ones that shared an album with the former, which
/// lose their sync so the next one regroups them. The cue sheet rule needs no policy and stays in
/// [`crate::cue::linked_entries`].
pub trait LeftBehind: FnOnce(&[Entry], &[Entry]) -> Vec<DbId> {}

impl<F: FnOnce(&[Entry], &[Entry]) -> Vec<DbId>> LeftBehind for F {}

/// An entry as a plan read it.
#[derive(Debug)]
struct Planned {
    db_id: DbId,
    id: String,
    path: PathBuf,
}

impl Planned {
    fn of(entry: &Entry) -> anyhow::Result<Self> {
        Ok(Self {
            db_id: entry
                .db_id
                .ok_or_else(|| anyhow::anyhow!("entry missing db_id"))?,
            id: entry.id.clone(),
            path: entry.full_path.clone(),
        })
    }
}

/// The ids of the `planned` entries stored as the plan read them, missing or not as `missing`
/// tells. agdb reuses a removed id at once, so the public id tells the entry.
fn unchanged(db: &impl DbAccess, planned: &[Planned], missing: bool) -> anyhow::Result<Vec<DbId>> {
    let ids = planned.iter().map(|entry| entry.db_id).collect::<Vec<_>>();
    let ids = crate::graph::existing_ids(db, &ids, "Entry")?;
    let stored = crate::graph::bulk_fetch_typed::<Entry>(db, ids, "Entry")?;
    Ok(planned
        .iter()
        .filter(|entry| {
            stored.get(&entry.db_id).is_some_and(|stored| {
                stored.id == entry.id
                    && stored.full_path == entry.path
                    && stored.is_missing() == missing
            })
        })
        .map(|entry| entry.db_id)
        .collect())
}

/// An entry in a plan, and when it changes: in ascending order, unless others must change with it.
struct Ordered<T> {
    entry: T,
    turn: i64,
}

/// The turn of a directory at `path` that must change after what it holds. Before it, negated.
fn after_held(path: &Path) -> i64 {
    i64::from(u32::MAX) - path.components().count() as i64
}

/// Splits `entries` into batches of `size` in the order of their turns, keeping those one track or
/// cue sheet depends on together, at the turn furthest from the others.
fn batches<T>(
    db: &impl DbAccess,
    entries: Vec<Ordered<T>>,
    size: usize,
    id_of: impl Fn(&T) -> DbId,
) -> anyhow::Result<Vec<Vec<T>>> {
    fn first(joined: &mut [usize], mut index: usize) -> usize {
        while joined[index] != index {
            joined[index] = joined[joined[index]];
            index = joined[index];
        }
        index
    }
    let mut joined = (0..entries.len()).collect::<Vec<_>>();
    let mut first_of = HashMap::new();
    for (index, ordered) in entries.iter().enumerate() {
        for shared in dependents(db, id_of(&ordered.entry))? {
            let other = *first_of.entry(shared).or_insert(index);
            let (left, right) = (first(&mut joined, index), first(&mut joined, other));
            joined[left.max(right)] = left.min(right);
        }
    }
    let mut together: BTreeMap<usize, (i64, Vec<T>)> = BTreeMap::new();
    for (index, Ordered { entry, turn }) in entries.into_iter().enumerate() {
        let (turns, entries) = together.entry(first(&mut joined, index)).or_default();
        if turn.abs() > turns.abs() {
            *turns = turn;
        }
        entries.push(entry);
    }
    let mut together = together.into_values().collect::<Vec<_>>();
    together.sort_by_key(|(turn, _)| *turn);
    // Moved from its turn by another, an entry may pass the directory holding it, so directories
    // that others move with all change at once.
    let tied = [-1, 1].map(|side| {
        together
            .iter()
            .any(|(turn, entries)| turn.signum() == side && entries.len() > 1)
            .then_some(side)
    });
    let mut batches: Vec<Vec<T>> = Vec::new();
    let mut last_side = 0;
    for (turn, entries) in together {
        let side = turn.signum();
        let at_once = side == last_side && tied.contains(&Some(side));
        last_side = side;
        match batches.last_mut() {
            Some(batch) if at_once || batch.len() + entries.len() <= size => batch.extend(entries),
            _ => batches.push(entries),
        }
    }
    Ok(batches)
}

/// What depends on `entry` and may depend on others too: the sources and tracks playing
/// it, and its cue sheets.
fn dependents(db: &impl DbAccess, entry: DbId) -> anyhow::Result<HashSet<DbId>> {
    let mut shared = HashSet::new();
    for source in crate::track_sources::depending_on(db, entry)? {
        shared.insert(source);
        shared.extend(inbound_neighbor_ids(db, source, "Track")?);
    }
    shared.extend(inbound_neighbor_ids(db, entry, "CueSheet")?);
    for cue_track in inbound_neighbor_ids(db, entry, "CueTrack")? {
        shared.extend(inbound_neighbor_ids(db, cue_track, "CueSheet")?);
    }
    Ok(shared)
}

fn split<T>(mut entries: Vec<T>) -> Vec<Vec<T>> {
    let mut batches = Vec::new();
    while !entries.is_empty() {
        let rest = entries.split_off(entries.len().min(MARK_BATCH));
        batches.push(std::mem::replace(&mut entries, rest));
    }
    batches
}

/// The entries a change leaves to read again: those `left` in the albums the `changed` ones were
/// in, and those sharing a cue sheet with a `changed` one, except the `kept` ones.
#[derive(Debug, Default)]
pub struct UnsyncPlan {
    left: Vec<DbId>,
    changed: Vec<DbId>,
    kept: HashSet<DbId>,
}

/// One write of an [`UnsyncPlan`].
#[derive(Debug)]
pub struct UnsyncBatch<'a> {
    left: &'a [DbId],
    changed: &'a [DbId],
    kept: &'a HashSet<DbId>,
}

impl UnsyncPlan {
    /// The plan for `moved_from`, the entries a sync is about to move, to apply before any of the
    /// moves is stored: once an entry is stored at its new path, no later sync sees it move. A sync
    /// that stops before storing some of them leaves those unsynced, which the next one, seeing the
    /// moves again, would do anyway.
    pub fn of_moves(moved_from: &[Entry], left: Vec<DbId>) -> anyhow::Result<Self> {
        Ok(Self {
            left,
            changed: moved_from
                .iter()
                .map(|entry| Ok(Planned::of(entry)?.db_id))
                .collect::<anyhow::Result<_>>()?,
            kept: HashSet::new(),
        })
    }

    pub fn batches(&self) -> impl Iterator<Item = UnsyncBatch<'_>> {
        let left = self.left.chunks(MARK_BATCH).map(|left| (left, &[][..]));
        let changed = self
            .changed
            .chunks(MARK_BATCH)
            .map(|changed| (&[][..], changed));
        left.chain(changed).map(|(left, changed)| UnsyncBatch {
            left,
            changed,
            kept: &self.kept,
        })
    }
}

impl UnsyncBatch<'_> {
    pub fn apply(&self, db: &mut impl DbAccessMut) -> anyhow::Result<()> {
        unsync(db, self.left, self.changed, self.kept)
    }
}

/// Removes the sync of the `left` entries and of those sharing a cue sheet with a `changed` one,
/// except the `kept` ones.
pub(super) fn unsync(
    db: &mut impl DbAccessMut,
    left: &[DbId],
    changed: &[DbId],
    kept: &HashSet<DbId>,
) -> anyhow::Result<()> {
    let mut unsynced = left.iter().copied().collect::<HashSet<_>>();
    for &entry_id in changed {
        unsynced.extend(crate::cue::linked_entries(db, entry_id)?);
    }
    unsynced.retain(|entry_id| !kept.contains(entry_id));
    mark_unsynced(db, &unsynced.into_iter().collect::<Vec<_>>())
}

/// What a sync changes of the entries it didn't find, or found again.
#[derive(Debug, Default)]
pub struct MarkPlan {
    unsync: UnsyncPlan,
    marks: Vec<Marks>,
    /// The missing directories with no file beneath them.
    removed_dirs: Vec<Vec<Planned>>,
    at_ms: u64,
}

/// The entries one write marks missing and those it revives.
#[derive(Debug, Default)]
struct Marks {
    missing: Vec<Planned>,
    revived: Vec<Planned>,
}

/// One write of a [`MarkPlan`].
#[derive(Debug)]
pub struct MarkBatch<'a>(MarkWork<'a>);

#[derive(Debug)]
enum MarkWork<'a> {
    Unsync(UnsyncBatch<'a>),
    Mark { marks: &'a Marks, at_ms: u64 },
    RemoveDirs(&'a [Planned]),
}

/// How many entries a [`MarkPlan`] changes.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct MarkCounts {
    pub marked: usize,
    pub revived: usize,
    pub removed_dirs: usize,
}

/// Plans marking the entries missing from `observed_paths` as missing, except where `protected`
/// paths leave the scan without evidence, and reviving the missing entries it observed. Missing
/// directories with no file beneath them are removed. The present entries `left_behind` picks,
/// given the newly missing ones, lose their sync so the next one reads them again, as do those a
/// newly missing or revived one shares a cue sheet with. Moves are [`UnsyncPlan::of_moves`]'s.
pub fn mark_plan(
    db: &impl DbAccess,
    library: &Library,
    observed_paths: &HashSet<PathBuf>,
    protected: &ProtectedPaths,
    left_behind: impl LeftBehind,
) -> anyhow::Result<MarkPlan> {
    let library_db_id = library
        .db_id
        .ok_or_else(|| anyhow::anyhow!("library missing db_id"))?;
    let existing = load_existing(db, library_db_id)?;
    let gone_dirs = existing
        .iter()
        .filter(|entry| {
            entry.kind == EntryKind::Dir
                && !observed_paths.contains(&entry.full_path)
                && (entry.is_missing() || !protected.cover(&entry.full_path))
        })
        .collect::<Vec<_>>();
    let mut removed_dirs = without_files(gone_dirs, existing.iter())?;
    removed_dirs.sort_by_key(|dir| after_held(&dir.path));

    let mut newly_missing = Vec::new();
    let mut revived = Vec::new();
    let mut present = Vec::new();
    for entry in existing {
        if observed_paths.contains(&entry.full_path) {
            if entry.is_missing() {
                revived.push((entry.kind, Planned::of(&entry)?));
            }
            present.push(entry);
        } else if !entry.is_missing() && !protected.cover(&entry.full_path) {
            newly_missing.push(entry);
        }
    }
    let left = left_behind(&newly_missing, &present);

    let mut kept = removed_dirs
        .iter()
        .map(|dir| dir.db_id)
        .collect::<HashSet<_>>();
    let mut missing = Vec::new();
    for entry in &newly_missing {
        let planned = Planned::of(entry)?;
        if kept.insert(planned.db_id) {
            missing.push((entry.kind, planned));
        }
    }
    let changed = missing
        .iter()
        .chain(&revived)
        .map(|(_, entry)| entry.db_id)
        .collect();

    let turn_of = |kind: &EntryKind, entry: &Planned| match kind {
        EntryKind::File => 0,
        EntryKind::Dir => after_held(&entry.path),
    };
    let entries = missing
        .into_iter()
        .map(|(kind, entry)| Ordered {
            turn: turn_of(&kind, &entry),
            entry: (entry, true),
        })
        .chain(revived.into_iter().map(|(kind, entry)| Ordered {
            turn: -turn_of(&kind, &entry),
            entry: (entry, false),
        }))
        .collect();
    let marks = batches(db, entries, MARK_BATCH, |(entry, _)| entry.db_id)?
        .into_iter()
        .map(|batch| {
            let mut marks = Marks::default();
            for (entry, missing) in batch {
                match missing {
                    true => marks.missing.push(entry),
                    false => marks.revived.push(entry),
                }
            }
            marks
        })
        .collect();
    Ok(MarkPlan {
        unsync: UnsyncPlan {
            left,
            changed,
            kept,
        },
        marks,
        removed_dirs: split(removed_dirs),
        at_ms: crate::users::now_ms().unsigned_abs(),
    })
}

/// Those of `dirs` with none of `entries` that is a file at or beneath their path.
fn without_files<'a>(
    dirs: Vec<&Entry>,
    entries: impl Iterator<Item = &'a Entry>,
) -> anyhow::Result<Vec<Planned>> {
    if dirs.is_empty() {
        return Ok(Vec::new());
    }
    let holding = holding(
        entries
            .filter(|entry| entry.kind == EntryKind::File)
            .map(|entry| entry.full_path.as_path()),
    );
    dirs.into_iter()
        .filter(|dir| !holding.contains(dir.full_path.as_path()))
        .map(Planned::of)
        .collect()
}

impl MarkPlan {
    pub fn counts(&self) -> MarkCounts {
        MarkCounts {
            marked: self.marks.iter().map(|marks| marks.missing.len()).sum(),
            revived: self.marks.iter().map(|marks| marks.revived.len()).sum(),
            removed_dirs: self.removed_dirs.iter().map(Vec::len).sum(),
        }
    }

    /// The plan's writes, to apply in order.
    pub fn batches(&self) -> impl Iterator<Item = MarkBatch<'_>> {
        let marks = self.marks.iter().map(|marks| MarkWork::Mark {
            marks,
            at_ms: self.at_ms,
        });
        self.unsync
            .batches()
            .map(MarkWork::Unsync)
            .chain(marks)
            .chain(
                self.removed_dirs
                    .iter()
                    .map(|dirs| MarkWork::RemoveDirs(dirs)),
            )
            .map(MarkBatch)
    }
}

impl MarkBatch<'_> {
    pub fn apply(&self, db: &mut impl DbAccessMut) -> anyhow::Result<()> {
        match &self.0 {
            MarkWork::Unsync(batch) => batch.apply(db),
            MarkWork::Mark { marks, at_ms } => {
                let mut changed = unchanged(db, &marks.missing, false)?;
                let revived = unchanged(db, &marks.revived, true)?;
                set_missing(db, &changed, *at_ms)?;
                clear_missing(db, &revived)?;
                changed.extend(revived);
                crate::track_sources::primary::repick_depending_on(db, &changed)
            }
            MarkWork::RemoveDirs(dirs) => {
                let missing = unchanged(db, dirs, true)?;
                let mut dirs = unchanged(db, dirs, false)?;
                dirs.extend(missing);
                if !dirs.is_empty() {
                    db.exec_mut(QueryBuilder::remove().ids(dirs).query())?;
                }
                Ok(())
            }
        }
    }
}

/// The missing entries a purge removes.
#[derive(Debug, Default)]
pub struct RemovalPlan {
    batches: Vec<Vec<Planned>>,
    /// How many of the entries asked for go.
    pub removed: usize,
}

/// One write of a [`RemovalPlan`].
#[derive(Debug)]
pub struct RemovalBatch<'a>(&'a [Planned]);

/// Plans removing the missing entries among `entry_ids`, and then the library's missing
/// directories left without a file beneath.
pub fn removal_plan(
    db: &impl DbAccess,
    library: &Library,
    entry_ids: &[DbId],
) -> anyhow::Result<RemovalPlan> {
    let library_db_id = library
        .db_id
        .ok_or_else(|| anyhow::anyhow!("library missing db_id"))?;
    if entry_ids.is_empty() {
        return Ok(RemovalPlan::default());
    }
    let wanted = entry_ids.iter().copied().collect::<HashSet<_>>();
    let existing = load_existing(db, library_db_id)?;
    let (removed, left) = existing.iter().partition::<Vec<_>, _>(|entry| {
        entry.is_missing() && entry.db_id.is_some_and(|id| wanted.contains(&id))
    });
    if removed.is_empty() {
        return Ok(RemovalPlan::default());
    }
    let missing_dirs = left
        .iter()
        .copied()
        .filter(|entry| entry.kind == EntryKind::Dir && entry.is_missing())
        .collect();
    let mut planned = without_files(missing_dirs, left.iter().copied())?;
    for entry in &removed {
        planned.push(Planned::of(entry)?);
    }
    let turns = turns_after_held(db, &planned)?;
    let entries = planned
        .into_iter()
        .map(|entry| Ordered {
            turn: turns.get(&entry.db_id).copied().unwrap_or(0),
            entry,
        })
        .collect();
    let batches = batches(db, entries, REMOVAL_BATCH, |entry| entry.db_id)?;
    Ok(RemovalPlan {
        batches,
        removed: removed.len(),
    })
}

/// The turns of those of `entries` holding others of them, each after what it holds. A file holds
/// entries too once it took the name of a folder a sync knew, and still does once it moved.
fn turns_after_held(db: &impl DbAccess, entries: &[Planned]) -> anyhow::Result<HashMap<DbId, i64>> {
    let mut parents = HashMap::with_capacity(entries.len());
    for entry in entries {
        if let Some(parent) = parent_id(db, entry.db_id)? {
            parents.insert(entry.db_id, parent);
        }
    }
    let mut turns = HashMap::new();
    for entry in entries {
        let mut held = entry.db_id;
        let mut turn = 1;
        while let Some(&holder) = parents.get(&held) {
            let holder_turn = turns.entry(holder).or_insert(0);
            if *holder_turn >= turn {
                break;
            }
            *holder_turn = turn;
            held = holder;
            turn += 1;
        }
    }
    Ok(turns)
}

impl RemovalPlan {
    /// The plan's writes, to apply in order.
    pub fn batches(&self) -> impl Iterator<Item = RemovalBatch<'_>> {
        self.batches.iter().map(|batch| RemovalBatch(batch))
    }
}

impl RemovalBatch<'_> {
    /// Removes the batch's entries, with the sources and cue sheets depending on them, and
    /// collects the tracks and cue records that leaves unreferenced.
    pub fn apply(&self, db: &mut impl DbAccessMut) -> anyhow::Result<()> {
        let entries = unchanged(db, self.0, true)?;
        if entries.is_empty() {
            return Ok(());
        }
        let mut left = crate::orphans::Candidates::default();
        let mut removed = Vec::new();
        for &entry_id in &entries {
            for source in crate::track_sources::depending_on(db, entry_id)? {
                left.tracks
                    .extend(inbound_neighbor_ids(db, source, "Track")?);
                left.cue_tracks
                    .extend(neighbor_ids(db, source, "CueTrack")?);
                removed.push(source);
            }
            for sheet in inbound_neighbor_ids(db, entry_id, "CueSheet")? {
                removed.extend(neighbor_ids(db, sheet, "CueTrack")?);
                removed.push(sheet);
            }
        }
        removed.sort_unstable();
        removed.dedup();
        crate::lyrics::remove_with_local_rows(db, &removed)?;
        db.exec_mut(QueryBuilder::remove().ids(entries).query())?;
        let tracks = left.tracks.clone();
        crate::orphans::collect(db, left)?;
        crate::track_sources::primary::repick_and_reread(db, &tracks)
    }
}

/// Applies a whole [`mark_plan`].
#[cfg(test)]
pub(crate) fn mark_missing(
    db: &mut impl DbAccessMut,
    library: &Library,
    observed_paths: &HashSet<PathBuf>,
    protected: &ProtectedPaths,
    left_behind: impl LeftBehind,
) -> anyhow::Result<MarkCounts> {
    let plan = mark_plan(db, library, observed_paths, protected, left_behind)?;
    for batch in plan.batches() {
        batch.apply(db)?;
    }
    Ok(plan.counts())
}

/// Applies a whole [`removal_plan`].
#[cfg(test)]
pub(crate) fn remove_missing(
    db: &mut impl DbAccessMut,
    library: &Library,
    entry_ids: &[DbId],
) -> anyhow::Result<usize> {
    let plan = removal_plan(db, library, entry_ids)?;
    for batch in plan.batches() {
        batch.apply(db)?;
    }
    Ok(plan.removed)
}

#[cfg(test)]
mod tests;
