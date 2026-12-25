// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

#[path = "reference.rs"]
mod reference;

use std::{
    collections::BTreeSet,
    sync::atomic::{
        AtomicUsize,
        Ordering,
    },
};

use agdb::DbAny;
use rand::{
    RngExt,
    SeedableRng,
    rngs::StdRng,
    seq::IndexedRandom,
};

use super::*;
use crate::{
    entries::{
        PurgeScope,
        StoredEntries,
        purge_plan,
        reconcile_rejected,
    },
    test_db::new_test_db,
    track_sources::{
        SourceCodec,
        SourceFormat,
        TrackSourceUpsert,
        primary,
    },
};

const ROOT: &str = "/music";

fn scanned(path: &Path, kind: EntryKind, id: String) -> Entry {
    let extension = path.extension().and_then(|extension| extension.to_str());
    Entry {
        db_id: None,
        id,
        name: path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default(),
        full_path: path.to_path_buf(),
        kind,
        file_kind: (kind == EntryKind::File).then(|| {
            if extension == Some("cue") {
                "cue"
            } else {
                "audio"
            }
            .to_string()
        }),
        hash: None,
        size: 1,
        file_modified_at_ms: 1,
        file_created_at_ms: 1,
        synced_at_ms: None,
        missing_at_ms: None,
        rejected_at_ms: None,
        lrc_size: None,
        lrc_modified_at_ms: None,
    }
}

/// The present files beside a missing one, and those of its folder's own parent.
fn neighbors(missing: &[Entry], present: &[Entry]) -> Vec<DbId> {
    let folders = missing
        .iter()
        .filter(|entry| entry.kind == EntryKind::File)
        .filter_map(|entry| entry.full_path.parent())
        .collect::<HashSet<_>>();
    present
        .iter()
        .filter(|entry| entry.kind == EntryKind::File)
        .filter(|entry| {
            entry
                .full_path
                .parent()
                .is_some_and(|parent| folders.contains(parent))
        })
        .filter_map(|entry| entry.db_id)
        .collect()
}

fn mark(
    db: &mut DbAny,
    library: &Library,
    observed: &HashSet<PathBuf>,
    protected: &[PathBuf],
    batches: usize,
) -> anyhow::Result<MarkCounts> {
    let protected = protected.iter().cloned().collect();
    let plan = mark_plan(db, library, observed, &protected, neighbors)?;
    for batch in plan.batches().take(batches) {
        db.transaction_mut(|db| batch.apply(db))?;
        assert_reachable(db, library)?;
    }
    Ok(plan.counts())
}

fn remove(
    db: &mut DbAny,
    library: &Library,
    entries: &[DbId],
    batches: usize,
) -> anyhow::Result<usize> {
    let plan = removal_plan(db, library, entries)?;
    for batch in plan.batches().take(batches) {
        db.transaction_mut(|db| batch.apply(db))?;
        assert_reachable(db, library)?;
    }
    Ok(plan.removed)
}

fn all<T: agdb::DbType<ValueType = T>>(db: &DbAny, kind: &str) -> anyhow::Result<Vec<T>> {
    Ok(db
        .exec(
            QueryBuilder::select()
                .elements::<T>()
                .search()
                .elements()
                .where_()
                .key("db_element_id")
                .value(kind)
                .query(),
        )?
        .try_into()?)
}

/// No batch leaves an entry its library can't reach.
fn assert_reachable(db: &DbAny, library: &Library) -> anyhow::Result<()> {
    let library = library.db_id.expect("library");
    for other in all::<Library>(db, "Library")? {
        if other.db_id != Some(library) {
            continue;
        }
        let reached = load_existing(db, library)?
            .into_iter()
            .map(|entry| entry.id)
            .collect::<BTreeSet<_>>();
        for entry in all::<Entry>(db, "Entry")? {
            if entry.full_path.starts_with(&other.path) {
                assert!(
                    reached.contains(&entry.id),
                    "{} is cut off",
                    entry.full_path.display()
                );
            }
        }
    }
    Ok(())
}

/// Everything marking and removing decide, by names two databases share. Entries carry whether
/// they are synced apart, as `synced` tells.
struct Stored {
    entries: BTreeSet<String>,
    synced: BTreeSet<String>,
    sources: BTreeSet<String>,
    tracks: BTreeSet<String>,
    cues: usize,
}

fn stored(db: &DbAny) -> anyhow::Result<Stored> {
    let rooted = crate::entries::missing_ids(db)?;
    assert_eq!(
        rooted.len(),
        rooted.iter().collect::<HashSet<_>>().len(),
        "an entry is missing twice"
    );
    let id_of = |id: DbId| -> anyhow::Result<String> {
        Ok(crate::lookup::find_id_by_db_id(db, id)?.unwrap_or_default())
    };
    let mut entries = BTreeSet::new();
    let mut synced = BTreeSet::new();
    for entry in all::<Entry>(db, "Entry")? {
        let id = entry.db_id.expect("entry");
        assert_eq!(rooted.contains(&id), entry.is_missing());
        if entry.synced_at_ms.is_some() {
            synced.insert(entry.id.clone());
        }
        let parent = match super::super::parent_id(db, id)? {
            Some(parent) => id_of(parent)?,
            None => "none".to_string(),
        };
        entries.insert(format!(
            "{} {:?} {} in {parent} missing {:?} rejected {}",
            entry.id,
            entry.full_path,
            entry.kind,
            entry.missing_at_ms,
            entry.is_rejected()
        ));
    }
    let mut sources = BTreeSet::new();
    for source in all::<crate::TrackSource>(db, "TrackSource")? {
        let mut plays = Vec::new();
        for entry in crate::track_sources::depended_entries(db, source.db_id.expect("source"))? {
            plays.push(id_of(entry)?);
        }
        let mut tracks = Vec::new();
        for track in inbound_neighbor_ids(db, source.db_id.expect("source"), "Track")? {
            tracks.push(
                crate::tracks::get_by_id(db, track)?
                    .expect("track")
                    .track_title,
            );
        }
        sources.insert(format!(
            "{} of {tracks:?} in {:?} primary {} pinned {} plays {plays:?}",
            source.identity,
            source.format().codec,
            source.is_primary,
            source.is_pinned()
        ));
    }
    Ok(Stored {
        entries,
        synced,
        sources,
        tracks: all::<crate::Track>(db, "Track")?
            .into_iter()
            .map(|track| track.track_title)
            .collect(),
        cues: all::<crate::CueSheet>(db, "CueSheet")?.len()
            + all::<crate::CueTrack>(db, "CueTrack")?.len(),
    })
}

/// Marking stamps the time, so databases marked apart agree on it only once it's set to `round`.
fn settle_times(db: &mut DbAny, round: u64) -> anyhow::Result<()> {
    let now = all::<Entry>(db, "Entry")?
        .into_iter()
        .filter(|entry| entry.missing_at_ms.is_some_and(|at| at > 1_000))
        .filter_map(|entry| entry.db_id)
        .collect::<Vec<_>>();
    if !now.is_empty() {
        db.exec_mut(
            QueryBuilder::insert()
                .values_uniform([("missing_at_ms", round).into()])
                .ids(now)
                .query(),
        )?;
    }
    Ok(())
}

/// The files of a library's folder, as a scan sees them.
#[derive(Clone, Default)]
struct Disk {
    files: BTreeSet<PathBuf>,
    /// Where the files moved since the last sync were, by where they are.
    moved: BTreeMap<PathBuf, PathBuf>,
}

impl Disk {
    /// The files and the folders holding them, without those under `unreadable`.
    fn seen(&self, unreadable: &[PathBuf]) -> Vec<(PathBuf, EntryKind)> {
        let mut dirs = BTreeSet::new();
        let mut seen = Vec::new();
        for file in &self.files {
            if unreadable.iter().any(|path| file.starts_with(path)) {
                continue;
            }
            seen.push((file.clone(), EntryKind::File));
            for dir in file.ancestors().skip(1) {
                if dir == Path::new(ROOT) || !dirs.insert(dir.to_path_buf()) {
                    break;
                }
            }
        }
        seen.extend(dirs.into_iter().map(|dir| (dir, EntryKind::Dir)));
        seen
    }

    fn folders(&self) -> Vec<PathBuf> {
        self.seen(&[])
            .into_iter()
            .filter(|(_, kind)| *kind == EntryKind::Dir)
            .map(|(path, _)| path)
            .collect()
    }

    fn add(&mut self, file: PathBuf) {
        let clashes = self
            .files
            .iter()
            .any(|other| other.starts_with(&file) || file.starts_with(other));
        if !clashes {
            self.files.insert(file);
        }
    }

    fn change(&mut self, rng: &mut StdRng, hidden: &mut Vec<Vec<PathBuf>>) {
        let folders = self.folders();
        match rng.random_range(0..9) {
            // A folder or a link to one goes, to come back later.
            0 | 1 => {
                if let Some(folder) = folders.choose(rng) {
                    let (gone, left) = std::mem::take(&mut self.files)
                        .into_iter()
                        .partition(|file: &PathBuf| file.starts_with(folder));
                    self.files = left;
                    hidden.push(gone.into_iter().collect());
                }
            }
            2..4 => {
                if !hidden.is_empty() {
                    let back = hidden.swap_remove(rng.random_range(0..hidden.len()));
                    for file in back {
                        self.add(file);
                    }
                }
            }
            4 => {
                let gone = self.files.iter().filter(|_| rng.random_bool(0.2));
                for file in gone.cloned().collect::<Vec<_>>() {
                    self.files.remove(&file);
                    hidden.push(vec![file]);
                }
            }
            // A folder moves into another.
            5 | 6 => {
                if let (Some(folder), Some(into)) = (folders.choose(rng), folders.choose(rng))
                    && !into.starts_with(folder)
                {
                    let (inside, rest): (BTreeSet<_>, BTreeSet<_>) =
                        std::mem::take(&mut self.files)
                            .into_iter()
                            .partition(|path| path.starts_with(folder));
                    self.files = rest;
                    for file in inside {
                        let to = into.join(file.strip_prefix(ROOT).expect("in the library"));
                        self.add(to.clone());
                        self.moved.insert(to, file);
                    }
                }
            }
            // A file and a folder swap names.
            7 => {
                let files = self.files.iter().cloned().collect::<Vec<_>>();
                if let (Some(folder), Some(file)) = (folders.choose(rng), files.choose(rng))
                    && !file.starts_with(folder)
                {
                    let (inside, mut rest): (BTreeSet<_>, BTreeSet<_>) =
                        std::mem::take(&mut self.files)
                            .into_iter()
                            .partition(|path| path.starts_with(folder));
                    rest.remove(file);
                    self.files = rest;
                    self.add(folder.clone());
                    for path in inside {
                        let below = path.strip_prefix(folder).expect("inside the folder");
                        self.add(file.join(below));
                    }
                }
            }
            _ => self.add(random_file(rng)),
        }
    }
}

const NAMES: &[&str] = &[
    "Album",
    "Album 2",
    "Album 2 (Live)",
    "Alb",
    "Björk",
    "Bjo\u{308}rk",
    "音楽",
    "CD1",
    "01.flac",
];

fn random_file(rng: &mut StdRng) -> PathBuf {
    let mut path = PathBuf::from(ROOT);
    for _ in 0..rng.random_range(0..4) {
        path.push(NAMES.choose(rng).expect("a name"));
    }
    path.push(
        [
            "01.flac",
            "02.flac",
            "Álbum.flac",
            "Album 2.flac",
            "Album.cue",
        ]
        .choose(rng)
        .expect("a name"),
    );
    path
}

/// Stores what a scan of `seen` applies, before anything is marked.
fn store(
    db: &mut DbAny,
    library: &Library,
    seen: &[(PathBuf, EntryKind)],
    moved: &BTreeMap<PathBuf, PathBuf>,
    round: u64,
) -> anyhow::Result<()> {
    let library_db_id = library.db_id.expect("library");
    let stored = StoredEntries::new(library, load_existing(db, library_db_id)?)?;
    let paths = seen.iter().map(|(path, _)| path).collect::<HashSet<_>>();
    let changes = stored.changes(
        seen.iter()
            .map(|(path, kind)| {
                let mut entry = scanned(path, *kind, format!("{round}:{}", path.display()));
                if let Some(from) = moved.get(path)
                    && !paths.contains(from)
                    && stored.at_path(path).is_none()
                    && let Some(old) = stored.at_path(from)
                    && old.kind == *kind
                {
                    entry.db_id = old.db_id;
                    entry.id = old.id.clone();
                }
                entry
            })
            .collect(),
    );
    db.transaction_mut(|db| stored.apply_entry_changes(db, changes))?;
    Ok(())
}

/// Gives the files without a source one, some sharing a track with a copy and some cut by a cue
/// sheet, which may name the other library's audio.
fn play(db: &mut DbAny, library: DbId, foreign: DbId, rng: &mut StdRng) -> anyhow::Result<()> {
    let mut files = load_existing(db, library)?
        .into_iter()
        .filter(|entry| entry.kind == EntryKind::File)
        .collect::<Vec<_>>();
    files.sort_by(|left, right| left.id.cmp(&right.id));
    let audio = files
        .iter()
        .filter(|entry| entry.file_kind.as_deref() == Some("audio"))
        .filter_map(|entry| entry.db_id)
        .chain([foreign])
        .collect::<Vec<_>>();
    let mut tracks = all::<crate::Track>(db, "Track")?;
    tracks.sort_by(|left, right| left.track_title.cmp(&right.track_title));
    let mut tracks = tracks
        .into_iter()
        .filter_map(|track| track.db_id.map(Into::into))
        .collect::<Vec<DbId>>();
    let mut synced = Vec::new();
    for file in &files {
        let id = file.db_id.expect("entry");
        if file.synced_at_ms.is_none() && rng.random_bool(0.9) {
            synced.push(id);
        }
        let is_cue = file.file_kind.as_deref() == Some("cue");
        let sources = crate::track_sources::depending_on(db, id)?;
        let own = match sources.first() {
            Some(&source) => inbound_neighbor_ids(db, source, "Track")?.first().copied(),
            None => None,
        };
        if file.is_missing() || !sources.is_empty() && !is_cue {
            continue;
        }
        // A source keeps to its track.
        let track = match own.or_else(|| tracks.choose(rng).copied()) {
            Some(track) if own.is_some() || rng.random_bool(0.4) => track,
            _ => {
                // Tracks are told apart by title.
                let title = format!("Track {} {}", file.id, rng.random::<u32>());
                let track = crate::fixtures::insert_track(db, &title)?;
                let release = crate::fixtures::insert_release(db, "Release")?;
                crate::fixtures::connect(db, library, release)?;
                crate::fixtures::link_track(db, release, track)?;
                tracks.push(track);
                track
            }
        };
        let (plays, cue_track) = if is_cue {
            let plays = *audio.choose(rng).expect("audio");
            let cue_track = db.transaction_mut(|db| -> anyhow::Result<_> {
                let sheet = crate::cue::sheets::upsert(db, id, "hash")?;
                crate::cue::tracks::upsert(db, sheet, id, 1, plays, None, 0)
            })?;
            (plays, Some(cue_track))
        } else {
            (id, None)
        };
        let source = TrackSourceUpsert {
            source_kind: "embedded_tags".to_string(),
            source_key: file.id.clone(),
            is_primary: false,
            start_ms: None,
            end_ms: None,
            format: SourceFormat {
                codec: Some(
                    *[SourceCodec::Flac, SourceCodec::Mp3]
                        .choose(rng)
                        .expect("one"),
                ),
                ..SourceFormat::default()
            },
            gain: Default::default(),
        };
        let pinned = rng.random_bool(0.1);
        db.transaction_mut(|db| -> anyhow::Result<()> {
            let source = crate::track_sources::upsert(db, track, plays, source, cue_track)?;
            if pinned {
                primary::mark(db, track, source, true)?;
            }
            primary::repick(db, track)?;
            Ok(())
        })?;
    }
    let held = files
        .iter()
        .filter(|entry| !entry.is_missing() && rng.random_bool(0.05))
        .filter_map(|entry| entry.db_id)
        .filter(|id| synced.contains(id))
        .collect::<Vec<_>>();
    db.exec_mut(
        QueryBuilder::insert()
            .values_uniform([("synced_at_ms", 1_u64).into()])
            .ids(&synced)
            .query(),
    )?;
    db.transaction_mut(|db| reconcile_rejected(db, &synced, &held))
}

fn purge(
    db: &mut DbAny,
    library: &Library,
    scope: &PurgeScope,
    remove: impl FnOnce(&mut DbAny, &[DbId]) -> anyhow::Result<usize>,
) -> anyhow::Result<usize> {
    let mut plan = purge_plan(db, library, scope)?;
    db.transaction_mut(|db| crate::metadata::cascade_remove_entities(db, &plan.tracks))?;
    let removed = remove(db, &plan.entries)?;
    // Releasing fails on an entry the purge just removed, which isn't what is compared here.
    plan.released.reread = crate::graph::existing_ids(db, &plan.released.reread, "Entry")?;
    db.transaction_mut(|db| crate::entries::release_rejected(db, &plan.released))?;
    Ok(removed)
}

struct Copy {
    db: DbAny,
    library: Library,
    foreign: DbId,
    rng: StdRng,
}

impl Copy {
    fn new(seed: u64) -> anyhow::Result<Self> {
        let mut db = new_test_db()?;
        let library = crate::test_db::insert_library(&mut db, "Music", ROOT)?;
        let other = crate::test_db::insert_library(&mut db, "Other", "/music 2")?;
        let library = crate::libraries::get_by_id(&db, library)?.expect("library");
        let other = crate::libraries::get_by_id(&db, other)?.expect("library");
        store(
            &mut db,
            &other,
            &[(PathBuf::from("/music 2/01.flac"), EntryKind::File)],
            &BTreeMap::new(),
            0,
        )?;
        let foreign = load_existing(&db, other.db_id.expect("library"))?[0]
            .db_id
            .expect("entry");
        // The nanoid of a library is random, and names the parent of its entries.
        for (id, name) in [(library.db_id, "library"), (other.db_id, "other")] {
            db.exec_mut(
                QueryBuilder::insert()
                    .values_uniform([("id", name).into()])
                    .ids(id.expect("library"))
                    .query(),
            )?;
        }
        Ok(Self {
            db,
            library,
            foreign,
            rng: StdRng::seed_from_u64(seed),
        })
    }

    fn sync(
        &mut self,
        seen: &[(PathBuf, EntryKind)],
        moved: &BTreeMap<PathBuf, PathBuf>,
        round: u64,
    ) -> anyhow::Result<()> {
        store(&mut self.db, &self.library, seen, moved, round)
    }

    fn play(&mut self) -> anyhow::Result<()> {
        let library = self.library.db_id.expect("library");
        play(&mut self.db, library, self.foreign, &mut self.rng)
    }
}

/// Runs the same syncs and purges on two databases, one marking and removing as the reference
/// does, and one by plan. `interrupt` stops some of the plans after a few batches, for the next
/// run to finish.
fn compare(seed: u64, interrupt: bool) -> anyhow::Result<[usize; 4]> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut expected = Copy::new(seed)?;
    let mut planned = Copy::new(seed)?;
    let mut disk = Disk::default();
    for _ in 0..rng.random_range(5..40) {
        disk.add(random_file(&mut rng));
    }
    let mut hidden = Vec::new();
    let mut changes = [0; 4];
    for round in 1..8 {
        for _ in 0..rng.random_range(0..4) {
            disk.change(&mut rng, &mut hidden);
        }
        let mut unreadable = Vec::new();
        for folder in disk.folders() {
            if rng.random_bool(0.05) {
                unreadable.push(folder);
            }
        }
        let seen = disk.seen(&unreadable);
        let moved = std::mem::take(&mut disk.moved);
        // A state no scan leaves, where a folder can go without the files in it, or stay so.
        let arbitrary = !interrupt && rng.random_bool(0.2);
        let observed = seen
            .iter()
            .filter(|_| !arbitrary || rng.random_bool(0.7))
            .map(|(path, _)| path.clone())
            .collect::<HashSet<_>>();
        let stops = if interrupt {
            rng.random_range(0..6)
        } else {
            usize::MAX
        };

        expected.sync(&seen, &moved, round)?;
        let library = expected.library.db_id.expect("library");
        let counts = expected.db.transaction_mut(|db| {
            reference::mark_missing(db, library, &observed, &unreadable, neighbors)
        })?;
        planned.sync(&seen, &moved, round)?;
        let Copy { db, library, .. } = &mut planned;
        if arbitrary {
            let protected = unreadable.iter().cloned().collect();
            let plan = mark_plan(db, library, &observed, &protected, neighbors)?;
            for batch in plan.batches() {
                db.transaction_mut(|db| batch.apply(db))?;
            }
            assert_eq!(plan.counts(), counts, "seed {seed} round {round}");
        } else {
            if interrupt {
                mark(db, library, &observed, &unreadable, stops)?;
            }
            let marked = mark(db, library, &observed, &unreadable, usize::MAX)?;
            if !interrupt {
                assert_eq!(marked, counts, "seed {seed} round {round}");
            }
        }
        changes[0] += counts.marked;
        changes[1] += counts.revived;
        changes[2] += counts.removed_dirs;
        assert_same(&mut expected.db, &mut planned.db, round, interrupt, seed)?;
        if arbitrary || rng.random_bool(0.4) {
            let scope = match rng.random_range(0..2) {
                0 => PurgeScope::All,
                _ => PurgeScope::Expired {
                    missing_before_ms: rng.random_range(0..=round),
                    protected: unreadable.iter().cloned().collect(),
                },
            };
            let library = expected.library.db_id.expect("library");
            let removed = purge(
                &mut expected.db,
                &expected.library,
                &scope,
                |db, entries| {
                    db.transaction_mut(|db| reference::remove_missing(db, library, entries))
                },
            )?;
            let Copy { db, library, .. } = &mut planned;
            if interrupt {
                let plan = purge_plan(db, library, &scope)?;
                db.transaction_mut(|db| {
                    crate::metadata::cascade_remove_entities(db, &plan.tracks)
                })?;
                remove(db, library, &plan.entries, stops)?;
            }
            let purged = purge(db, library, &scope, |db, entries| {
                if arbitrary {
                    let plan = removal_plan(db, library, entries)?;
                    for batch in plan.batches() {
                        db.transaction_mut(|db| batch.apply(db))?;
                    }
                    return Ok(plan.removed);
                }
                remove(db, library, entries, usize::MAX)
            })?;
            if !interrupt {
                assert_eq!(purged, removed, "seed {seed} round {round}");
            }
            changes[3] += removed;
            if interrupt {
                // A purge stopped past its files leaves emptied folders to the next sync.
                expected.sync(&seen, &moved, round)?;
                planned.sync(&seen, &moved, round)?;
                let library = expected.library.db_id.expect("library");
                expected.db.transaction_mut(|db| {
                    reference::mark_missing(db, library, &observed, &unreadable, neighbors)
                })?;
                let Copy { db, library, .. } = &mut planned;
                mark(db, library, &observed, &unreadable, usize::MAX)?;
                // Planned again once the tracks are gone, a release no longer knows every file
                // they played.
                for db in [&mut expected.db, &mut planned.db] {
                    unsync_all(db)?;
                }
            }
            assert_same(&mut expected.db, &mut planned.db, round, false, seed)?;
        }
        if arbitrary {
            // What it cut off no later sync finds.
            return Ok(changes);
        }
        if interrupt {
            // What an interrupted plan reads again besides is settled by now.
            for db in [&mut expected.db, &mut planned.db] {
                unsync_all(db)?;
            }
        }
        expected.play()?;
        planned.play()?;
        assert_same(&mut expected.db, &mut planned.db, round, false, seed)?;
    }
    Ok(changes)
}

fn unsync_all(db: &mut DbAny) -> anyhow::Result<()> {
    let ids = all::<Entry>(db, "Entry")?
        .into_iter()
        .filter_map(|entry| entry.db_id)
        .collect::<Vec<_>>();
    mark_unsynced(db, &ids)
}

fn assert_same(
    expected: &mut DbAny,
    planned: &mut DbAny,
    round: u64,
    reads_more: bool,
    seed: u64,
) -> anyhow::Result<()> {
    settle_times(expected, round)?;
    settle_times(planned, round)?;
    let (expected, mut planned) = (stored(expected)?, stored(planned)?);
    if reads_more {
        assert!(
            planned.synced.is_subset(&expected.synced),
            "seed {seed} round {round}: a file isn't read again"
        );
        planned.synced = expected.synced.clone();
    }
    for (expected, planned) in [
        (&expected.entries, &planned.entries),
        (&expected.synced, &planned.synced),
        (&expected.sources, &planned.sources),
        (&expected.tracks, &planned.tracks),
    ] {
        let missing = expected.difference(planned).collect::<Vec<_>>();
        let extra = planned.difference(expected).collect::<Vec<_>>();
        assert!(
            missing.is_empty() && extra.is_empty(),
            "seed {seed} round {round}: without {missing:#?} but with {extra:#?}"
        );
    }
    assert_eq!(expected.cues, planned.cues, "seed {seed} round {round}");
    Ok(())
}

fn compare_many(seeds: impl IntoIterator<Item = u64>, interrupt: bool) -> anyhow::Result<()> {
    let mut total = [0; 4];
    for seed in seeds {
        for (total, changed) in total.iter_mut().zip(compare(seed, interrupt)?) {
            *total += changed;
        }
    }
    assert!(total.iter().all(|&changed| changed > 5), "{total:?}");
    Ok(())
}

#[test]
fn plans_change_what_comparing_every_path_with_every_folder_does() -> anyhow::Result<()> {
    compare_many(0..40, false)
}

#[test]
fn a_plan_stopped_between_batches_is_finished_by_the_next() -> anyhow::Result<()> {
    // The last one purges what a file holds after taking a folder's name and moving away.
    compare_many((1_000..1_030).chain([10_251]), true)
}

/// A database that counts the elements its queries return.
struct Counting {
    db: DbAny,
    elements: AtomicUsize,
}

impl Counting {
    fn count(
        &self,
        result: Result<agdb::QueryResult, agdb::DbError>,
    ) -> Result<agdb::QueryResult, agdb::DbError> {
        if let Ok(result) = &result {
            self.elements
                .fetch_add(result.elements.len(), Ordering::Relaxed);
        }
        result
    }
}

impl DbAccess for Counting {
    fn exec_wrapped(
        &self,
        query: &mut dyn crate::WrappedQuery,
    ) -> Result<agdb::QueryResult, agdb::DbError> {
        self.count(self.db.exec_wrapped(query))
    }
}

impl DbAccessMut for Counting {
    fn exec_mut<T: agdb::QueryMut>(
        &mut self,
        query: T,
    ) -> Result<agdb::QueryResult, agdb::DbError> {
        let result = DbAccessMut::exec_mut(&mut self.db, query);
        self.count(result)
    }
}

/// What the writes marking one album of a library of `albums` missing read and change, then
/// those reviving it, and those purging it.
fn writes_for_one_album(albums: usize) -> anyhow::Result<[usize; 3]> {
    let mut copy = Copy::new(0)?;
    let album = |album: usize| PathBuf::from(format!("{ROOT}/Album {album}"));
    let seen = (0..albums)
        .flat_map(|number| {
            [
                (album(number), EntryKind::Dir),
                (album(number).join("01.flac"), EntryKind::File),
                (album(number).join("02.flac"), EntryKind::File),
            ]
        })
        .collect::<Vec<_>>();
    copy.sync(&seen, &BTreeMap::new(), 1)?;
    let Copy { db, library, .. } = copy;
    let mut db = Counting {
        db,
        elements: AtomicUsize::new(0),
    };
    let all = seen
        .iter()
        .map(|(path, _)| path.clone())
        .collect::<HashSet<_>>();
    let left = all
        .iter()
        .filter(|path| !path.starts_with(album(0)))
        .cloned()
        .collect::<HashSet<_>>();
    let mut costs = Vec::new();
    for observed in [&left, &all] {
        let plan = mark_plan(
            &db,
            &library,
            observed,
            &ProtectedPaths::default(),
            neighbors,
        )?;
        db.elements.store(0, Ordering::Relaxed);
        for batch in plan.batches() {
            batch.apply(&mut db)?;
        }
        costs.push(db.elements.load(Ordering::Relaxed));
    }
    mark_missing(
        &mut db,
        &library,
        &left,
        &ProtectedPaths::default(),
        neighbors,
    )?;
    let missing = crate::entries::missing_ids(&db)?;
    assert_eq!(missing.len(), 3);
    let plan = removal_plan(&db, &library, &missing)?;
    db.elements.store(0, Ordering::Relaxed);
    for batch in plan.batches() {
        batch.apply(&mut db)?;
    }
    costs.push(db.elements.load(Ordering::Relaxed));
    Ok(costs.try_into().expect("three costs"))
}

#[test]
fn the_writes_cost_what_changes_and_not_the_library() -> anyhow::Result<()> {
    let small = writes_for_one_album(2)?;
    assert!(small.iter().all(|&cost| cost > 0));
    assert_eq!(small, writes_for_one_album(100)?);
    Ok(())
}
