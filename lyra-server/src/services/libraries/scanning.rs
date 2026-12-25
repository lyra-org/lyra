// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::{
        HashMap,
        HashSet,
    },
    ffi::OsString,
    fs::File,
    io::Read,
    path::{
        Path,
        PathBuf,
    },
    time::{
        self,
        Duration,
        Instant,
    },
};

use anyhow::Context;
use blake3::Hasher;
use lyra_db::nanoid;
use tokio_util::sync::CancellationToken;
use walkdir::{
    DirEntry,
    WalkDir,
};

use crate::services::{
    file_work,
    libraries::{
        MediaRoots,
        RealRoots,
        is_media_file,
    },
    metadata::ingestion::{
        SourceDirGroup,
        albums_left_by,
        group_by_source_dir,
    },
    playback_sources::SourceVersion,
};
use lyra_db::{
    Entry,
    Library,
    entries::{
        EntryKind,
        FileStamp,
        ProtectedPaths,
        StoredEntries,
        UnsyncPlan,
        classify_file_kind,
    },
    is_supported_extension,
};

#[derive(Debug)]
pub(crate) struct EntryScanPlan {
    /// The directories scanned, shallowest first, each after the ones holding it.
    pub(crate) dirs: Vec<Entry>,
    /// The files scanned, by source directory.
    pub(crate) groups: Vec<SourceDirGroup>,
    /// What the scan was compared against.
    pub(crate) stored: StoredEntries,
    pub(crate) observed_paths: HashSet<PathBuf>,
    /// The files the moved entries leave to read again.
    pub(crate) moves_unsync: UnsyncPlan,
    pub(crate) gaps: ScanGaps,
    pub(crate) lrc_files: LrcFiles,
}

/// The `.lrc` files a scan saw, regular files only, by path.
pub(crate) type LrcFiles = HashMap<PathBuf, FileStamp>;

/// What a scan left out.
#[derive(Debug, Default)]
pub(crate) struct ScanGaps {
    /// The paths the scan couldn't read, with why. What lies under them is no evidence either way.
    pub(crate) unlistable: Vec<(PathBuf, String)>,
    /// The links the scan left out, with why. Unlike unlistable paths, they protect nothing.
    pub(crate) skipped_links: Vec<(PathBuf, String)>,
    /// The folders the scan left to the other libraries rooted at them. They protect nothing
    /// either.
    pub(crate) other_libraries: Vec<PathBuf>,
}

impl ScanGaps {
    /// The paths the scan left out on purpose: other libraries' roots and the links it skipped.
    fn left_out(&self) -> impl Iterator<Item = &Path> {
        self.other_libraries
            .iter()
            .map(PathBuf::as_path)
            .chain(self.skipped_links.iter().map(|(path, _)| path.as_path()))
    }

    pub(crate) fn protected_paths(&self) -> ProtectedPaths {
        self.unlistable
            .iter()
            .map(|(path, _)| path.clone())
            .collect()
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ScanError {
    #[error("library root has no supported files")]
    EmptyRoot { gaps: ScanGaps },
    #[error("library root can't be listed: {0}")]
    UnlistableRoot(String),
}

pub(crate) struct ScanResult {
    pub(crate) entries: Vec<Entry>,
    pub(crate) gaps: ScanGaps,
    pub(crate) lrc_files: LrcFiles,
}

/// The libraries a scan runs among, and whether it follows links.
pub(crate) struct ScanScope {
    roots: MediaRoots,
    /// The scanned library's place among the roots, if it is among them.
    own: Option<usize>,
    follow_links: bool,
}

impl ScanScope {
    /// A scan of `library` among the libraries of `roots`, which should show every library.
    pub(crate) fn new(roots: MediaRoots, library: &Library) -> Self {
        Self {
            own: library.db_id.and_then(|id| roots.position(id)),
            roots,
            follow_links: library.follows_links(),
        }
    }
}

#[cfg(test)]
impl ScanScope {
    /// A scan among no other library, skipping links.
    pub(crate) fn alone() -> Self {
        Self {
            roots: MediaRoots::around([]),
            own: None,
            follow_links: false,
        }
    }

    /// A scan of the library at `root` among the libraries of `roots`.
    pub(crate) fn at(roots: MediaRoots, root: &Path, follow_links: bool) -> Self {
        Self {
            own: roots.position_at(root),
            roots,
            follow_links,
        }
    }
}

/// What a scan leaves to other libraries and how it follows links, judged against where the
/// libraries' roots led when it began.
struct ScanBounds {
    real: RealRoots,
    own: Option<usize>,
    /// The names of the roots, as only a folder named as one can be one.
    root_names: HashSet<OsString>,
    /// The folders followed links led to so far, while the scan follows links.
    followed: Option<Vec<PathBuf>>,
}

impl ScanBounds {
    fn new(scope: ScanScope) -> Self {
        let real = scope.roots.real_roots();
        let root_names = real
            .paths()
            .filter_map(|path| path.file_name().map(OsString::from))
            .collect();
        Self {
            real,
            own: scope.own,
            root_names,
            followed: scope.follow_links.then(Vec::new),
        }
    }

    /// Whether another library holds `real`.
    fn held_by_another(&self, real: &Path) -> bool {
        self.real
            .holder(real)
            .is_some_and(|holder| Some(holder) != self.own)
    }

    /// Whether the scan leaves the folder `entry` to another library: the root itself when another
    /// library holds it, or a folder below that is another library's root.
    fn left_to_another(&self, entry: &DirEntry) -> bool {
        (entry.depth() == 0 || self.root_names.contains(entry.file_name()))
            && std::fs::canonicalize(entry.path()).is_ok_and(|real| self.held_by_another(&real))
    }

    /// Why the scan leaves out the link `entry`, if it does. A folder it keeps counts as followed.
    fn link_refusal(&mut self, entry: &DirEntry) -> std::io::Result<Option<&'static str>> {
        let Some(followed) = self.followed.as_mut() else {
            return Ok(Some("symbolic links are not followed in this library"));
        };
        let target = std::fs::canonicalize(entry.path())?;
        if self.real.holder(&target).is_some() {
            return Ok(Some("the link leads into a library"));
        }
        if entry.file_type().is_dir() {
            if followed.iter().any(|folder| target.starts_with(folder)) {
                return Ok(Some("the link leads into a folder already followed"));
            }
            followed.push(target);
            return Ok(None);
        }
        if !entry.file_type().is_file() {
            return Ok(Some("the link's target is not a regular file"));
        }
        if !is_media_file(&target) {
            return Ok(Some(
                "the link's target is not audio, a cue sheet or a cover",
            ));
        }
        Ok(None)
    }
}

/// Scans `root`, the root of the library `scope` scans, leaving to other libraries what they hold
/// and following links as the library does. Fails once `stop` is cancelled.
pub(crate) fn scan_fs(
    root: &Path,
    scope: ScanScope,
    stop: &CancellationToken,
) -> anyhow::Result<ScanResult> {
    let mut entries = Vec::new();
    let mut gaps = ScanGaps::default();
    let mut lrc_files = LrcFiles::new();
    let mut bounds = ScanBounds::new(scope);

    let following = bounds.followed.is_some();
    let walker = WalkDir::new(root).follow_links(following);
    // Which of two links to one folder is followed shouldn't change between syncs.
    let mut walker = if following {
        walker.sort_by_file_name()
    } else {
        walker
    }
    .into_iter();
    while let Some(entry) = walker.next() {
        anyhow::ensure!(!stop.is_cancelled(), "library scan stopped");
        let de = match entry {
            Ok(de) => de,
            Err(err) => {
                let message = err.to_string();
                match err.path() {
                    Some(path) if path != root => {
                        gaps.unlistable.push((path.to_path_buf(), message))
                    }
                    _ => return Err(ScanError::UnlistableRoot(message).into()),
                }
                continue;
            }
        };

        // A stored path is text, so one that isn't would never match itself again.
        if de.path().to_str().is_none() {
            gaps.unlistable.push((
                de.path().to_path_buf(),
                "the path is not valid UTF-8".to_string(),
            ));
            if de.file_type().is_dir() {
                walker.skip_current_dir();
            }
            continue;
        }

        if de.depth() > 0 && de.path_is_symlink() {
            let left_out = match bounds.link_refusal(&de) {
                Ok(None) => false,
                Ok(Some(reason)) => {
                    gaps.skipped_links
                        .push((de.path().to_path_buf(), reason.to_string()));
                    true
                }
                Err(err) => {
                    gaps.unlistable
                        .push((de.path().to_path_buf(), err.to_string()));
                    true
                }
            };
            if left_out {
                if de.file_type().is_dir() {
                    walker.skip_current_dir();
                }
                continue;
            }
        }

        if (de.depth() == 0 || de.file_type().is_dir()) && bounds.left_to_another(&de) {
            gaps.other_libraries.push(de.path().to_path_buf());
            if de.depth() == 0 {
                break;
            }
            walker.skip_current_dir();
            continue;
        }

        let md = match de.metadata() {
            Ok(md) => md,
            Err(err) => {
                if de.path() == root {
                    return Err(ScanError::UnlistableRoot(err.to_string()).into());
                }
                gaps.unlistable
                    .push((de.path().to_path_buf(), err.to_string()));
                if de.file_type().is_dir() {
                    walker.skip_current_dir();
                }
                continue;
            }
        };

        let is_file = md.is_file();
        if is_file && !is_supported_extension(de.path()) {
            if de.path().extension() == Some("lrc".as_ref())
                && !de.path_is_symlink()
                && let Some(modified_at_ms) = modified_ms(&md)
            {
                lrc_files.insert(
                    de.path().to_path_buf(),
                    FileStamp {
                        size: md.len(),
                        modified_at_ms,
                    },
                );
            }
            continue;
        }
        let file_kind = if is_file {
            classify_file_kind(de.path())
        } else {
            None
        };

        let size = if is_file { md.len() } else { 0 };
        let file_modified_at_ms = match modified_ms(&md) {
            Some(modified) => modified,
            None => {
                gaps.unlistable.push((
                    de.path().to_path_buf(),
                    "failed to read the modification time".to_string(),
                ));
                // Entries under a folder that has none would have no parent to go under.
                if md.is_dir() && de.path() != root {
                    walker.skip_current_dir();
                }
                continue;
            }
        };

        let file_created_at_ms = md
            .created()
            .ok()
            .and_then(|created| created.duration_since(time::UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as u64)
            .unwrap_or(file_modified_at_ms);

        entries.push(Entry {
            db_id: None,
            id: nanoid(),
            full_path: de.path().to_path_buf(),
            name: de.file_name().to_string_lossy().into(),
            kind: if is_file {
                EntryKind::File
            } else {
                EntryKind::Dir
            },
            file_kind: file_kind.map(str::to_string),
            hash: None,
            size,
            file_modified_at_ms,
            file_created_at_ms,
            synced_at_ms: None,
            missing_at_ms: None,
            rejected_at_ms: None,
            lrc_size: None,
            lrc_modified_at_ms: None,
        });
    }

    if !gaps.unlistable.is_empty() {
        tracing::warn!(
            path = %gaps.unlistable[0].0.display(),
            error = %gaps.unlistable[0].1,
            count = gaps.unlistable.len(),
            "filesystem scan could not read some paths"
        );
    }
    if let Some((path, reason)) = gaps.skipped_links.first() {
        tracing::warn!(
            path = %path.display(),
            reason,
            count = gaps.skipped_links.len(),
            "filesystem scan skipped symbolic links"
        );
    }
    if let Some(path) = gaps.other_libraries.first() {
        tracing::warn!(
            path = %path.display(),
            count = gaps.other_libraries.len(),
            "filesystem scan left folders to the other libraries rooted at them"
        );
    }

    // prune empty folders that contain no supported files
    let mut valid_dirs: HashSet<PathBuf> = HashSet::new();
    for entry in &entries {
        if entry.kind == EntryKind::File {
            let mut current = entry.full_path.parent();
            while let Some(p) = current {
                valid_dirs.insert(p.to_path_buf());
                current = p.parent();
            }
        }
    }

    let entries = entries
        .into_iter()
        .filter(|entry| entry.kind == EntryKind::File || valid_dirs.contains(&entry.full_path))
        .collect();
    Ok(ScanResult {
        entries,
        gaps,
        lrc_files,
    })
}

fn modified_ms(md: &std::fs::Metadata) -> Option<u64> {
    md.modified()
        .ok()
        .and_then(|modified| modified.duration_since(time::UNIX_EPOCH).ok())
        .map(|modified| modified.as_millis() as u64)
}

/// The scanned entries with what the library already knows of them: the stored ids of those at a
/// known path, and the hash a file keeps while its size and modification time do. A file at a new
/// path takes over the entry of a file the scan no longer sees, one outside the protected paths,
/// when exactly one such entry and exactly one new file share their content. An entry gone before
/// its file was hashed goes by the file's size and modification time instead, or, in the first scan
/// that no longer sees it, by size and name.
struct MoveMatch {
    entries: Vec<Entry>,
    /// The indices of the files at a new path.
    new_files: Vec<usize>,
    /// The files the scan no longer sees.
    gone: Vec<Entry>,
}

impl MoveMatch {
    fn new(scanned: Vec<Entry>, stored: &StoredEntries, protected: &ProtectedPaths) -> Self {
        let scanned_paths = scanned
            .iter()
            .map(|entry| entry.full_path.clone())
            .collect::<HashSet<_>>();
        let gone = stored
            .entries()
            .filter(|entry| {
                entry.kind == EntryKind::File
                    && !scanned_paths.contains(&entry.full_path)
                    && !protected.cover(&entry.full_path)
            })
            .cloned()
            .collect();

        let mut entries = Vec::with_capacity(scanned.len());
        let mut new_files = Vec::new();
        for mut e in scanned.into_iter() {
            match stored.at_path(&e.full_path) {
                Some(old) => {
                    e.db_id = old.db_id;
                    e.id = old.id.clone();
                    if old.stamp() == e.stamp() {
                        e.hash = old.hash.clone();
                    }
                }
                None if e.kind == EntryKind::File => new_files.push(entries.len()),
                None => {}
            }
            entries.push(e);
        }
        Self {
            entries,
            new_files,
            gone,
        }
    }

    /// The entries and, as they were, those that moved, hashing the new files that a hashed entry
    /// the scan no longer sees could have moved to: those of its size.
    async fn resolve(self) -> anyhow::Result<(Vec<Entry>, Vec<Entry>)> {
        let Self {
            mut entries,
            new_files,
            gone,
        } = self;
        let mut moved_from = Vec::new();
        if gone.is_empty() || new_files.is_empty() {
            return Ok((entries, moved_from));
        }
        let gone_sizes = gone
            .iter()
            .filter(|entry| entry.hash.is_some())
            .map(|entry| entry.size)
            .collect::<HashSet<_>>();
        let to_hash = new_files
            .iter()
            .map(|&index| &entries[index])
            .filter(|entry| gone_sizes.contains(&entry.size))
            .cloned()
            .collect();
        let mut hashes = hash_files(to_hash).await?;
        for &index in &new_files {
            let entry = &mut entries[index];
            entry.hash = hashes.remove(&entry.full_path);
        }

        let pairs =
            |key: &dyn Fn(&Entry) -> Option<MoveKey>| sole_pairs(&gone, &entries, &new_files, key);
        let by_hash = pairs(&|entry| entry.hash.clone().map(MoveKey::Hash));
        // The strongest evidence first. Moving a folder keeps its files' names, which tell apart
        // files of one size written at once, and stand in for times the move didn't keep.
        let unhashed =
            pairs(&|entry| Some(MoveKey::NameAndStamp(entry.name.clone(), entry.stamp())))
                .into_iter()
                .chain(pairs(&|entry| Some(MoveKey::Stamp(entry.stamp()))))
                .chain(
                    pairs(&|entry| Some(MoveKey::NameAndSize(entry.name.clone(), entry.size)))
                        .into_iter()
                        // Over time, other files come to share a missing one's name and size.
                        .filter(|(old, _)| !old.is_missing()),
                )
                .filter(|(old, _)| old.hash.is_none());
        let pairs = by_hash.into_iter().chain(unhashed).collect::<Vec<_>>();
        let mut matched = HashSet::new();
        for (old, index) in pairs {
            let entry = &mut entries[index];
            if entry.file_kind != old.file_kind || entry.db_id.is_some() || !matched.insert(&old.id)
            {
                continue;
            }
            entry.db_id = old.db_id;
            entry.id = old.id.clone();
            moved_from.push(old.clone());
        }
        Ok((entries, moved_from))
    }
}

/// What a file at a new path shares with the entry it is taken for.
#[derive(PartialEq, Eq, Hash)]
enum MoveKey {
    Hash(String),
    NameAndStamp(String, FileStamp),
    Stamp(FileStamp),
    NameAndSize(String, u64),
}

/// The gone entries and the indices of the new files that share a key no other gone entry or new
/// file has.
fn sole_pairs<'a>(
    gone: &'a [Entry],
    entries: &[Entry],
    new_files: &[usize],
    key: &dyn Fn(&Entry) -> Option<MoveKey>,
) -> Vec<(&'a Entry, usize)> {
    let mut sharing: HashMap<MoveKey, (Vec<&Entry>, Vec<usize>)> = HashMap::new();
    for old in gone {
        if let Some(key) = key(old) {
            sharing.entry(key).or_default().0.push(old);
        }
    }
    for &index in new_files {
        if let Some((_, indices)) = key(&entries[index]).and_then(|key| sharing.get_mut(&key)) {
            indices.push(index);
        }
    }
    sharing
        .into_values()
        .filter_map(
            |(old, indices)| match (old.as_slice(), indices.as_slice()) {
                ([old], [index]) => Some((*old, *index)),
                _ => None,
            },
        )
        .collect()
}

/// Hashes the cue sheets among `entries`, whose stored tracks record it. The other files, which
/// can be large, are hashed after the scan listed them, by [`super::hashing`].
pub(crate) async fn hash_cue_sheets(mut entries: Vec<Entry>) -> anyhow::Result<Vec<Entry>> {
    let to_hash = entries
        .iter()
        .filter(|entry| entry.file_kind.as_deref() == Some("cue") && entry.hash.is_none())
        .cloned()
        .collect();
    let mut hashes = hash_files(to_hash).await?;
    for entry in &mut entries {
        if entry.hash.is_none() {
            entry.hash = hashes.remove(&entry.full_path);
        }
    }
    Ok(entries)
}

/// The content hash of each of `files` that could be read as scanned, by path.
async fn hash_files(files: Vec<Entry>) -> anyhow::Result<HashMap<PathBuf, String>> {
    let hashed = file_work::map(files, |file| match hash_file(&file, |_| true) {
        Ok(hash) => Some((file.full_path, hash)),
        Err(err) => {
            tracing::warn!(
                path = %file.full_path.display(),
                error = %err,
                "failed to hash file"
            );
            None
        }
    })
    .await
    .context("file hashing task panicked")?;
    Ok(hashed.into_iter().flatten().collect())
}

/// How much of a file each read takes while hashing. Large sequential reads keep storage busy
/// with only a few files read at once.
const HASH_READ_BYTES: usize = 1 << 20;

/// Why a file has no hash.
#[derive(Debug, thiserror::Error)]
pub(super) enum HashError {
    #[error("the file is not as the last scan saw it, or changed while it was read")]
    Changed,
    #[error("stopped")]
    Stopped,
    #[error(transparent)]
    Unreadable(#[from] std::io::Error),
}

/// The content hash of the file of `entry`, while it is the version the entry records from the
/// first byte read to the last. `go_on` is asked after each read, with how long reading and
/// hashing it took.
pub(super) fn hash_file(
    entry: &Entry,
    mut go_on: impl FnMut(Duration) -> bool,
) -> Result<String, HashError> {
    let version = SourceVersion::read(entry.id.clone(), &entry.full_path)?;
    let modified_at_ms = u64::try_from(version.modified_ns / 1_000_000).ok();
    if version.size != entry.size || modified_at_ms != Some(entry.file_modified_at_ms) {
        return Err(HashError::Changed);
    }
    let mut file = File::open(&entry.full_path)?;
    let mut hasher = Hasher::new();
    let mut buffer = vec![0; HASH_READ_BYTES];
    loop {
        let started = Instant::now();
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => {
                hasher.update(&buffer[..read]);
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err.into()),
        }
        if !go_on(started.elapsed()) {
            return Err(HashError::Stopped);
        }
    }
    if SourceVersion::of(entry.id.clone(), &file.metadata()?)? != version {
        return Err(HashError::Changed);
    }
    Ok(hasher.finalize().to_hex().to_string())
}

/// Scans the library as [`scan_fs`] does with `scope`, and plans what changed. Fails closed when
/// the scan finds no supported file while the library has a present file outside what the scan
/// left out on purpose, as on an unmounted share: nothing then counts as gone. Dropping the future
/// stops the scan.
pub(crate) async fn prepare_entry_scan_plan(
    library: &Library,
    existing: Vec<Entry>,
    scope: ScanScope,
) -> anyhow::Result<EntryScanPlan> {
    let scanned_library = library.clone();
    let stop = CancellationToken::new();
    let _stop_on_drop = stop.clone().drop_guard();
    let (moves, stored, gaps, lrc_files) =
        tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let ScanResult {
                entries: scanned,
                gaps,
                lrc_files,
            } = scan_fs(&scanned_library.path, scope, &stop)?;
            let stored = StoredEntries::new(&scanned_library, existing)?;
            let unexplained = stored.entries().any(|entry| {
                entry.kind == EntryKind::File
                    && !entry.is_missing()
                    && !gaps
                        .left_out()
                        .any(|path| entry.full_path.starts_with(path))
            });
            if unexplained && !scanned.iter().any(|entry| entry.kind == EntryKind::File) {
                return Err(ScanError::EmptyRoot { gaps }.into());
            }
            let moves = MoveMatch::new(scanned, &stored, &gaps.protected_paths());
            Ok((moves, stored, gaps, lrc_files))
        })
        .await
        .context("library scan task panicked")??;
    let (enriched, moved_from) = moves.resolve().await?;
    let root = library.path.clone();
    tokio::task::spawn_blocking(move || {
        let observed_paths = enriched
            .iter()
            .map(|entry| entry.full_path.clone())
            .collect::<HashSet<_>>();
        let moves_unsync = unsync_left_by_moves(&root, &stored, &observed_paths, &moved_from)?;
        let (mut dirs, files): (Vec<_>, Vec<_>) = enriched
            .into_iter()
            .partition(|entry| entry.kind == EntryKind::Dir);
        dirs.sort_by_key(|dir| dir.full_path.components().count());
        Ok(EntryScanPlan {
            dirs,
            groups: group_by_source_dir(&root, files),
            stored,
            observed_paths,
            moves_unsync,
            gaps,
            lrc_files,
        })
    })
    .await
    .context("library scan task panicked")?
}

/// The files of the albums `moved_from`, the entries that moved as they were before, were in, and
/// those sharing a cue sheet with one.
fn unsync_left_by_moves(
    library_root: &Path,
    stored: &StoredEntries,
    observed_paths: &HashSet<PathBuf>,
    moved_from: &[Entry],
) -> anyhow::Result<UnsyncPlan> {
    if moved_from.is_empty() {
        return Ok(UnsyncPlan::default());
    }
    let present = stored
        .entries()
        .filter(|entry| observed_paths.contains(&entry.full_path))
        .cloned()
        .collect::<Vec<_>>();
    UnsyncPlan::of_moves(
        moved_from,
        albums_left_by(library_root, moved_from, &present),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::fs;
    use std::time::{
        SystemTime,
        UNIX_EPOCH,
    };

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::services::libraries::hashing::{
        Hashed,
        hash_library,
    };
    use crate::services::libraries::sync::{
        mark_missing_entries_for_scan,
        sync_entries_incremental,
        sync_entry_dirs,
    };
    use lyra_db::DbAsync;
    use lyra_db::entries::EntryKind;
    use lyra_db::test_db::TestDb;

    fn temp_path(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock drift")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "lyra-items-{}-{}-{}",
            name,
            std::process::id(),
            nanos
        ))
    }

    fn new_db() -> anyhow::Result<DbAsync> {
        Ok(DbAsync::new(TestDb::initialized()?.into_inner()))
    }

    async fn new_library(db: &DbAsync, root: &Path) -> anyhow::Result<Library> {
        db.write(|db| lyra_db::test_db::insert_test_library_node(db, "Test", root.to_path_buf()))
            .await
    }

    async fn load_existing(db: &DbAsync, library: &Library) -> anyhow::Result<Vec<Entry>> {
        db.read(|db| lyra_db::entries::load_existing(db, library.db_id.unwrap()))
    }

    async fn full_sync(db: &DbAsync, library: &Library) -> anyhow::Result<()> {
        let observation = sync_entries_incremental(
            db,
            library,
            crate::services::libraries::SyncRunProgress::unreported_for_test(),
        )
        .await?;
        mark_missing_entries_for_scan(
            db,
            library,
            &observation,
            crate::services::libraries::SyncRunProgress::unreported_for_test(),
        )
        .await
    }

    /// Hashes what the scans so far left, as the server does in the background.
    async fn hash(db: &DbAsync, library: &Library) -> anyhow::Result<Hashed> {
        hash_library(db, library.db_id.unwrap(), &CancellationToken::new()).await
    }

    async fn entry_at(db: &DbAsync, library: &Library, path: &Path) -> anyhow::Result<Entry> {
        load_existing(db, library)
            .await?
            .into_iter()
            .find(|entry| entry.full_path == path)
            .with_context(|| format!("no entry at {}", path.display()))
    }

    fn digest(bytes: &[u8]) -> String {
        blake3::hash(bytes).to_hex().to_string()
    }

    #[tokio::test]
    async fn full_sync_marks_a_deleted_directory_subtree_missing() -> anyhow::Result<()> {
        let root = temp_path("dir-delete");
        let album_dir = root.join("album");
        let disc_dir = album_dir.join("disc1");
        fs::create_dir_all(&disc_dir)?;
        fs::write(album_dir.join("track1.mp3"), b"track1")?;
        fs::write(disc_dir.join("track2.mp3"), b"track2")?;
        let kept = root.join("kept.mp3");
        fs::write(&kept, b"kept")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;

        full_sync(&db, &library).await?;
        let existing = load_existing(&db, &library).await?;
        assert_eq!(existing.len(), 5);

        fs::remove_dir_all(&album_dir)?;
        full_sync(&db, &library).await?;
        let remaining = load_existing(&db, &library).await?;
        assert_eq!(remaining.len(), 5);
        let present = remaining
            .iter()
            .filter(|entry| !entry.is_missing())
            .map(|entry| entry.full_path.clone())
            .collect::<Vec<_>>();
        assert_eq!(present, vec![kept]);

        fs::create_dir_all(&disc_dir)?;
        fs::write(album_dir.join("track1.mp3"), b"track1")?;
        fs::write(disc_dir.join("track2.mp3"), b"track2")?;
        full_sync(&db, &library).await?;
        let revived = load_existing(&db, &library).await?;
        assert_eq!(revived.len(), 5);
        assert!(revived.iter().all(|entry| !entry.is_missing()));

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn full_sync_marks_only_the_missing_file() -> anyhow::Result<()> {
        let root = temp_path("file-delete");
        let album_dir = root.join("album");
        fs::create_dir_all(&album_dir)?;
        let track1 = album_dir.join("track1.mp3");
        let track2 = album_dir.join("track2.mp3");
        fs::write(&track1, b"track1")?;
        fs::write(&track2, b"track2")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;

        full_sync(&db, &library).await?;
        fs::remove_file(&track1)?;
        full_sync(&db, &library).await?;

        let remaining = load_existing(&db, &library)
            .await?
            .into_iter()
            .filter(|entry| !entry.is_missing())
            .collect::<Vec<_>>();
        let paths: HashSet<PathBuf> = remaining
            .iter()
            .map(|entry| entry.full_path.clone())
            .collect();
        assert_eq!(remaining.len(), 2);
        assert!(paths.contains(&album_dir));
        assert!(paths.contains(&track2));
        assert!(remaining.iter().any(|entry| entry.kind == EntryKind::Dir));
        assert!(remaining.iter().any(|entry| entry.kind == EntryKind::File));

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn full_sync_updates_modified_file() -> anyhow::Result<()> {
        let root = temp_path("file-update");
        let album_dir = root.join("album");
        fs::create_dir_all(&album_dir)?;
        let track = album_dir.join("track1.mp3");
        fs::write(&track, b"track1")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;

        full_sync(&db, &library).await?;
        hash(&db, &library).await?;
        let entry = entry_at(&db, &library, &track).await?;
        let entry_db_id = entry.db_id.unwrap();
        assert_eq!(entry.hash, Some(digest(b"track1")));

        fs::write(&track, b"track1-updated")?;

        full_sync(&db, &library).await?;
        let updated_entry = entry_at(&db, &library, &track).await?;
        assert_eq!(updated_entry.hash, None, "the old content's hash stayed");
        hash(&db, &library).await?;
        assert_eq!(
            entry_at(&db, &library, &track).await?.hash,
            Some(digest(b"track1-updated"))
        );

        assert_eq!(updated_entry.db_id, Some(entry_db_id));
        assert!(
            updated_entry.synced_at_ms.is_none(),
            "the changed entry kept its sync"
        );

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn a_scan_preserves_disc_directories_for_metadata_grouping() -> anyhow::Result<()> {
        let root = temp_path("disc-group");
        let album = root.join("album");
        let discs = [album.join("Disc 1"), album.join("Disc 2")];
        for disc in &discs {
            fs::create_dir_all(disc)?;
            fs::write(disc.join("01.mp3"), b"track-one")?;
            fs::write(disc.join("02.mp3"), b"track-two")?;
        }

        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        let plan = prepare_entry_scan_plan(&library, Vec::new(), ScanScope::alone()).await?;
        assert_eq!(plan.groups.len(), 1);
        full_sync(&db, &library).await?;

        let entries = load_existing(&db, &library).await?;
        for disc in &discs {
            assert!(entries.iter().any(|entry| &entry.full_path == disc));
        }
        let groups = crate::services::metadata::ingestion::metadata_groups(
            &library.path,
            entries,
            &Default::default(),
            &std::sync::Arc::new(crate::services::libraries::MediaRoots::around([library
                .path
                .clone()])),
        )
        .await;
        assert_eq!(groups.len(), 1, "disc tracks must share one metadata group");
        assert_eq!(
            groups[0]
                .entries
                .iter()
                .filter(|entry| entry.kind == EntryKind::File)
                .count(),
            4,
        );

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn applying_a_group_defers_missing_entry_marking() -> anyhow::Result<()> {
        let root = temp_path("group-prune");
        let album_a = root.join("album-a");
        let album_b = root.join("album-b");
        fs::create_dir_all(&album_a)?;
        fs::create_dir_all(&album_b)?;
        let track_a = album_a.join("track-a.mp3");
        let track_b = album_b.join("track-b.mp3");
        fs::write(&track_a, b"track-a")?;
        fs::write(&track_b, b"track-b")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;

        sync_entries_incremental(
            &db,
            &library,
            crate::services::libraries::SyncRunProgress::unreported_for_test(),
        )
        .await?;
        let first_entries = load_existing(&db, &library).await?;
        assert!(first_entries.iter().any(|entry| entry.full_path == track_a));
        assert!(first_entries.iter().any(|entry| entry.full_path == track_b));

        fs::remove_dir_all(&album_a)?;
        let observation = sync_entries_incremental(
            &db,
            &library,
            crate::services::libraries::SyncRunProgress::unreported_for_test(),
        )
        .await?;

        let before_prune = load_existing(&db, &library).await?;
        assert!(
            before_prune.iter().any(|entry| entry.full_path == track_a),
            "group sync should not delete entries missing from other groups"
        );

        mark_missing_entries_for_scan(
            &db,
            &library,
            &observation,
            crate::services::libraries::SyncRunProgress::unreported_for_test(),
        )
        .await?;
        let after_prune = load_existing(&db, &library).await?;
        assert!(
            after_prune
                .iter()
                .any(|entry| entry.full_path == track_a && entry.is_missing())
        );
        assert!(after_prune.iter().any(|entry| entry.full_path == track_b));

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn siblings_share_one_new_ancestor_and_files_go_under_their_folders() -> anyhow::Result<()>
    {
        let root = temp_path("shared-ancestor");
        let artist = root.join("artist");
        let albums = [artist.join("one"), artist.join("two")];
        for album in &albums {
            fs::create_dir_all(album)?;
            fs::write(album.join("track.mp3"), album.to_string_lossy().as_bytes())?;
        }

        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        let plan = prepare_entry_scan_plan(&library, Vec::new(), ScanScope::alone()).await?;
        assert_eq!(plan.groups.len(), 2);
        assert!(
            plan.groups
                .iter()
                .flat_map(|group| &group.entries)
                .all(|entry| entry.kind == EntryKind::File),
            "directories go ahead of the groups"
        );
        assert_eq!(plan.dirs.first().map(|dir| &dir.full_path), Some(&root));
        assert_eq!(plan.dirs[1].full_path, artist);

        full_sync(&db, &library).await?;
        let entries = load_existing(&db, &library).await?;
        let id_of = |path: &Path| {
            let found = entries
                .iter()
                .filter(|entry| entry.full_path == path)
                .collect::<Vec<_>>();
            assert_eq!(found.len(), 1, "{} stored once", path.display());
            found[0].db_id.expect("entry db_id")
        };
        assert_eq!(entries.len(), 5);
        db.read(|db| -> anyhow::Result<()> {
            let parent_of = |entry| lyra_db::entries::parent_id(db, entry);
            assert_eq!(parent_of(id_of(&artist))?, library.db_id);
            for album in &albums {
                assert_eq!(parent_of(id_of(album))?, Some(id_of(&artist)));
                assert_eq!(
                    parent_of(id_of(&album.join("track.mp3")))?,
                    Some(id_of(album))
                );
            }
            Ok(())
        })?;

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn a_new_directory_kept_without_its_files_is_the_next_syncs() -> anyhow::Result<()> {
        let root = temp_path("dirs-only");
        let kept = root.join("kept");
        let gone = root.join("gone");
        for album in [&kept, &gone] {
            fs::create_dir_all(album)?;
            fs::write(album.join("track.mp3"), album.to_string_lossy().as_bytes())?;
        }

        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        let EntryScanPlan {
            dirs, mut stored, ..
        } = prepare_entry_scan_plan(&library, Vec::new(), ScanScope::alone()).await?;
        sync_entry_dirs(&db, &mut stored, dirs).await?;
        assert_eq!(load_existing(&db, &library).await?.len(), 2);

        fs::remove_dir_all(&gone)?;
        full_sync(&db, &library).await?;

        let entries = load_existing(&db, &library).await?;
        let paths = entries
            .iter()
            .map(|entry| entry.full_path.clone())
            .collect::<HashSet<_>>();
        assert_eq!(
            paths,
            HashSet::from([kept.clone(), kept.join("track.mp3")]),
            "the kept folder got its file, and the gone one went without a trace"
        );
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|entry| !entry.is_missing()));

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    /// Gives `dir` a modification time before the epoch, or returns false when this filesystem
    /// keeps none.
    fn age_past_the_epoch(dir: &Path) -> anyhow::Result<bool> {
        let before_epoch = UNIX_EPOCH - std::time::Duration::from_secs(86_400);
        fs::File::open(dir)?.set_modified(before_epoch)?;
        Ok(fs::metadata(dir)?.modified()? < UNIX_EPOCH)
    }

    #[tokio::test]
    async fn a_folder_without_an_entry_keeps_the_scan_out_and_its_entries() -> anyhow::Result<()> {
        let root = temp_path("no-mtime");
        let old = root.join("old");
        let open = root.join("open");
        fs::create_dir_all(old.join("nested"))?;
        fs::create_dir_all(&open)?;
        fs::write(old.join("nested/a.mp3"), b"a")?;
        fs::write(open.join("b.mp3"), b"b")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        full_sync(&db, &library).await?;
        if !age_past_the_epoch(&old)? {
            let _ = fs::remove_dir_all(&root);
            return Ok(());
        }
        let late = old.join("nested/late.mp3");
        fs::write(&late, b"late")?;

        let plan = prepare_entry_scan_plan(
            &library,
            load_existing(&db, &library).await?,
            ScanScope::alone(),
        )
        .await?;
        assert_eq!(
            plan.gaps.protected_paths(),
            [old.clone()].into_iter().collect()
        );
        full_sync(&db, &library).await?;

        let entries = load_existing(&db, &library).await?;
        assert_eq!(entries.len(), 5, "nothing new came from under the folder");
        assert!(entries.iter().all(|entry| !entry.is_missing()));

        let fresh = temp_path("no-mtime-fresh");
        fs::create_dir_all(fresh.join("old"))?;
        fs::create_dir_all(fresh.join("open"))?;
        fs::write(fresh.join("old/a.mp3"), b"a")?;
        fs::write(fresh.join("open/b.mp3"), b"b")?;
        age_past_the_epoch(&fresh.join("old"))?;
        let library = db
            .write(|db| lyra_db::test_db::insert_test_library_node(db, "Fresh", fresh.clone()))
            .await?;
        full_sync(&db, &library).await?;
        let paths = load_existing(&db, &library)
            .await?
            .into_iter()
            .map(|entry| entry.full_path)
            .collect::<HashSet<_>>();
        assert_eq!(
            paths,
            HashSet::from([fresh.join("open"), fresh.join("open/b.mp3")]),
            "a first scan with such a folder still finishes"
        );

        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&fresh);
        Ok(())
    }

    #[tokio::test]
    async fn a_path_that_is_not_text_is_reported_and_left_out() -> anyhow::Result<()> {
        use std::{
            ffi::OsStr,
            os::unix::ffi::OsStrExt,
        };

        let root = temp_path("not-text");
        let folder = root.join(OsStr::from_bytes(b"folder\xff"));
        let file = root.join(OsStr::from_bytes(b"file\xfe.mp3"));
        fs::create_dir_all(&folder)?;
        fs::write(folder.join("inside.mp3"), b"inside")?;
        fs::write(&file, b"file")?;
        let plain = root.join("plain.mp3");
        fs::write(&plain, b"plain")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        for _ in 0..2 {
            full_sync(&db, &library).await?;
            let entries = load_existing(&db, &library).await?;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].full_path, plain);
        }
        let plan = prepare_entry_scan_plan(&library, Vec::new(), ScanScope::alone()).await?;
        assert_eq!(
            plan.gaps.protected_paths(),
            ProtectedPaths::from_iter([folder, file])
        );

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn an_emptied_root_fails_closed() -> anyhow::Result<()> {
        let root = temp_path("empty-root");
        let album_dir = root.join("album");
        fs::create_dir_all(&album_dir)?;
        fs::write(album_dir.join("track1.mp3"), b"track1")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        full_sync(&db, &library).await?;

        fs::remove_dir_all(&album_dir)?;
        let err = full_sync(&db, &library)
            .await
            .expect_err("an emptied root syncs nothing");
        assert!(matches!(
            err.downcast_ref::<ScanError>(),
            Some(ScanError::EmptyRoot { .. })
        ));
        assert_eq!(load_existing(&db, &library).await?.len(), 2);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn links_go_unfollowed_and_reported_apart_from_unlistable_paths() -> anyhow::Result<()> {
        let root = temp_path("links-off");
        let outside = temp_path("links-off-outside");
        fs::create_dir_all(&root)?;
        fs::create_dir_all(&outside)?;
        fs::write(root.join("song.mp3"), b"song")?;
        fs::write(outside.join("elsewhere.mp3"), b"elsewhere")?;
        fs::write(outside.join("config.json"), b"secret")?;
        let linked_folder = root.join("linked");
        let linked_file = root.join("x.flac");
        let broken = root.join("broken.flac");
        std::os::unix::fs::symlink(&outside, &linked_folder)?;
        std::os::unix::fs::symlink(outside.join("config.json"), &linked_file)?;
        std::os::unix::fs::symlink(root.join("nothing"), &broken)?;

        let ScanResult { entries, gaps, .. } =
            scan_fs(&root, ScanScope::alone(), &CancellationToken::new())?;

        let paths = entries
            .iter()
            .map(|entry| entry.full_path.clone())
            .collect::<HashSet<_>>();
        assert_eq!(paths, HashSet::from([root.clone(), root.join("song.mp3")]));
        assert!(gaps.unlistable.is_empty());
        let skipped = gaps
            .skipped_links
            .into_iter()
            .map(|(path, _)| path)
            .collect::<HashSet<_>>();
        assert_eq!(skipped, HashSet::from([linked_folder, linked_file, broken]));

        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&outside);
        Ok(())
    }

    #[tokio::test]
    async fn a_file_replaced_by_a_link_counts_as_gone() -> anyhow::Result<()> {
        let root = temp_path("link-replaces");
        fs::create_dir_all(&root)?;
        let song = root.join("song.mp3");
        fs::write(&song, b"song")?;
        fs::write(root.join("kept.mp3"), b"kept")?;
        let outside = temp_path("link-replaces-outside");
        fs::write(&outside, b"secret")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        full_sync(&db, &library).await?;
        fs::remove_file(&song)?;
        std::os::unix::fs::symlink(&outside, &song)?;
        full_sync(&db, &library).await?;

        let entries = load_existing(&db, &library).await?;
        let entry = entries
            .iter()
            .find(|entry| entry.full_path == song)
            .expect("the entry stays");
        assert!(entry.is_missing());

        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_file(&outside);
        Ok(())
    }

    #[test]
    fn a_stopped_scan_ends_before_its_next_entry() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        fs::write(root.path().join("song.mp3"), b"song")?;
        let stop = CancellationToken::new();
        assert_eq!(
            scan_fs(root.path(), ScanScope::alone(), &stop)?
                .entries
                .len(),
            2
        );

        stop.cancel();
        assert!(scan_fs(root.path(), ScanScope::alone(), &stop).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn a_root_that_is_a_link_still_scans_as_named() -> anyhow::Result<()> {
        let real = temp_path("link-root-real");
        fs::create_dir_all(&real)?;
        fs::write(real.join("song.mp3"), b"song")?;
        let root = temp_path("link-root");
        std::os::unix::fs::symlink(&real, &root)?;

        let ScanResult { entries, gaps, .. } =
            scan_fs(&root, ScanScope::alone(), &CancellationToken::new())?;

        assert!(gaps.skipped_links.is_empty());
        assert!(
            entries
                .iter()
                .any(|entry| entry.full_path == root.join("song.mp3"))
        );

        let _ = fs::remove_file(&root);
        let _ = fs::remove_dir_all(&real);
        Ok(())
    }

    /// `root` and `outside` for a test of following links, removed when the test is over.
    fn following_layout(name: &str) -> anyhow::Result<(tempfile::TempDir, PathBuf, PathBuf)> {
        let dir = tempfile::Builder::new().prefix(name).tempdir()?;
        let base = fs::canonicalize(dir.path())?;
        let (root, outside) = (base.join("library"), base.join("outside"));
        fs::create_dir_all(&root)?;
        fs::create_dir_all(outside.join("album/disc"))?;
        fs::write(outside.join("album/song.mp3"), b"song")?;
        fs::write(outside.join("album/disc/deep.mp3"), b"deep")?;
        fs::write(outside.join("album/notes.txt"), b"notes")?;
        fs::write(outside.join("config.json"), b"secret")?;
        Ok((dir, root, outside))
    }

    fn scan_following(root: &Path, others: &[PathBuf]) -> anyhow::Result<ScanResult> {
        let roots =
            MediaRoots::around(others.iter().cloned().chain([root.to_path_buf()])).following(root);
        scan_fs(
            root,
            ScanScope::at(roots, root, true),
            &CancellationToken::new(),
        )
    }

    fn scanned(result: &ScanResult) -> HashSet<PathBuf> {
        result
            .entries
            .iter()
            .map(|entry| entry.full_path.clone())
            .collect()
    }

    fn skipped(result: &ScanResult) -> HashSet<PathBuf> {
        result
            .gaps
            .skipped_links
            .iter()
            .map(|(path, _)| path.clone())
            .collect()
    }

    #[test]
    fn a_followed_folder_keeps_its_lexical_paths() -> anyhow::Result<()> {
        let (_dir, root, outside) = following_layout("follow-folder")?;
        let linked = root.join("linked");
        std::os::unix::fs::symlink(outside.join("album"), &linked)?;

        let result = scan_following(&root, &[])?;

        assert_eq!(
            scanned(&result),
            HashSet::from([
                root.clone(),
                linked.clone(),
                linked.join("song.mp3"),
                linked.join("disc"),
                linked.join("disc/deep.mp3"),
            ])
        );
        assert!(result.gaps.skipped_links.is_empty());
        assert!(result.gaps.unlistable.is_empty());
        Ok(())
    }

    #[test]
    fn a_file_link_is_indexed_only_for_a_media_target() -> anyhow::Result<()> {
        let (_dir, root, outside) = following_layout("follow-file")?;
        let (audio, secret) = (root.join("a.mp3"), root.join("x.flac"));
        std::os::unix::fs::symlink(outside.join("album/song.mp3"), &audio)?;
        std::os::unix::fs::symlink(outside.join("config.json"), &secret)?;
        let fifo = outside.join("fifo.flac");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()?
                .success()
        );
        let piped = root.join("piped.flac");
        std::os::unix::fs::symlink(&fifo, &piped)?;

        let result = scan_following(&root, &[])?;

        assert_eq!(scanned(&result), HashSet::from([root.clone(), audio]));
        assert_eq!(skipped(&result), HashSet::from([secret, piped]));
        Ok(())
    }

    #[test]
    fn a_link_into_a_library_is_skipped() -> anyhow::Result<()> {
        let (_dir, root, outside) = following_layout("follow-library")?;
        let other = outside.join("album");
        let (folder, own, file, own_file) = (
            root.join("other"),
            root.join("own"),
            root.join("song.mp3"),
            root.join("again.mp3"),
        );
        fs::create_dir_all(root.join("real"))?;
        fs::write(root.join("real/kept.mp3"), b"kept")?;
        std::os::unix::fs::symlink(&other, &folder)?;
        std::os::unix::fs::symlink(root.join("real"), &own)?;
        std::os::unix::fs::symlink(other.join("song.mp3"), &file)?;
        std::os::unix::fs::symlink(root.join("real/kept.mp3"), &own_file)?;

        let result = scan_following(&root, std::slice::from_ref(&other))?;

        assert_eq!(
            skipped(&result),
            HashSet::from([folder, own, file, own_file])
        );
        assert_eq!(
            scanned(&result),
            HashSet::from([root.clone(), root.join("real"), root.join("real/kept.mp3"),])
        );
        Ok(())
    }

    #[test]
    fn another_librarys_root_is_left_to_it() -> anyhow::Result<()> {
        for follow_links in [false, true] {
            let (_dir, root, outside) = following_layout("nested-root")?;
            fs::write(root.join("own.mp3"), b"own")?;
            let nested = root.join("nested");
            fs::create_dir_all(nested.join("disc"))?;
            fs::write(nested.join("disc/inner.mp3"), b"inner")?;
            // Named as the nested root without being it.
            let namesake = root.join("album/nested");
            fs::create_dir_all(&namesake)?;
            fs::write(namesake.join("kept.mp3"), b"kept")?;
            let link = outside.join("link");
            std::os::unix::fs::symlink(&root, &link)?;
            let roots = MediaRoots::around([link.clone(), nested.clone()]).following(&link);

            let result = scan_fs(
                &link,
                ScanScope::at(roots, &link, follow_links),
                &CancellationToken::new(),
            )?;

            assert_eq!(result.gaps.other_libraries, vec![link.join("nested")]);
            assert_eq!(
                scanned(&result),
                HashSet::from([
                    link.clone(),
                    link.join("own.mp3"),
                    link.join("album"),
                    link.join("album/nested"),
                    link.join("album/nested/kept.mp3"),
                ]),
                "follow_links {follow_links}"
            );
            assert_eq!(result.gaps.protected_paths(), ProtectedPaths::default());
        }
        Ok(())
    }

    #[test]
    fn of_libraries_at_one_root_only_the_earliest_scans_it() -> anyhow::Result<()> {
        let (_dir, first, outside) = following_layout("one-root")?;
        fs::write(first.join("song.mp3"), b"song")?;
        let second = outside.join("alias");
        std::os::unix::fs::symlink(&first, &second)?;

        let roots = || MediaRoots::around([first.clone(), second.clone()]);
        let earliest = scan_fs(
            &first,
            ScanScope::at(roots(), &first, false),
            &CancellationToken::new(),
        )?;
        assert!(scanned(&earliest).contains(&first.join("song.mp3")));
        assert!(earliest.gaps.other_libraries.is_empty());

        let later = scan_fs(
            &second,
            ScanScope::at(roots(), &second, false),
            &CancellationToken::new(),
        )?;
        assert!(later.entries.is_empty());
        assert_eq!(later.gaps.other_libraries, vec![second.clone()]);
        Ok(())
    }

    #[test]
    fn a_library_root_in_a_followed_folder_is_left_to_it() -> anyhow::Result<()> {
        let (_dir, root, outside) = following_layout("follow-into-root")?;
        let linked = root.join("linked");
        std::os::unix::fs::symlink(outside.join("album"), &linked)?;

        let result = scan_following(&root, &[outside.join("album/disc")])?;

        assert_eq!(result.gaps.other_libraries, vec![linked.join("disc")]);
        assert_eq!(
            scanned(&result),
            HashSet::from([root.clone(), linked.clone(), linked.join("song.mp3")])
        );
        Ok(())
    }

    #[test]
    fn a_folder_already_followed_is_read_once() -> anyhow::Result<()> {
        let (_dir, root, outside) = following_layout("follow-twice")?;
        let album = outside.join("album");
        let (first, same, under, file) = (
            root.join("a"),
            root.join("b"),
            root.join("c"),
            root.join("d.mp3"),
        );
        std::os::unix::fs::symlink(&album, &first)?;
        std::os::unix::fs::symlink(&album, &same)?;
        std::os::unix::fs::symlink(album.join("disc"), &under)?;
        std::os::unix::fs::symlink(album.join("song.mp3"), &file)?;

        let result = scan_following(&root, &[])?;

        assert_eq!(skipped(&result), HashSet::from([same, under]));
        let paths = scanned(&result);
        assert!(paths.contains(&first.join("song.mp3")));
        assert!(paths.contains(&file), "a file link is read regardless");
        Ok(())
    }

    #[test]
    fn broken_links_and_loops_are_unlistable_while_following() -> anyhow::Result<()> {
        let (_dir, root, _outside) = following_layout("follow-broken")?;
        fs::write(root.join("song.mp3"), b"song")?;
        let (broken, up, spin) = (
            root.join("broken.flac"),
            root.join("up"),
            root.join("spin.flac"),
        );
        std::os::unix::fs::symlink(root.join("nothing"), &broken)?;
        std::os::unix::fs::symlink(&root, &up)?;
        std::os::unix::fs::symlink(&spin, &spin)?;

        let result = scan_following(&root, &[])?;

        let unlistable = result
            .gaps
            .unlistable
            .iter()
            .map(|(path, _)| path.clone())
            .collect::<HashSet<_>>();
        assert_eq!(unlistable, HashSet::from([broken, up, spin]));
        Ok(())
    }

    #[test]
    fn a_link_for_a_root_is_followed_as_the_root() -> anyhow::Result<()> {
        let (_dir, real, outside) = following_layout("follow-root")?;
        fs::write(real.join("song.mp3"), b"song")?;
        let root = outside.join("alias");
        std::os::unix::fs::symlink(&real, &root)?;

        let result = scan_following(&root, &[])?;

        assert!(result.gaps.skipped_links.is_empty());
        assert!(scanned(&result).contains(&root.join("song.mp3")));
        Ok(())
    }

    #[test]
    fn a_file_hashed_in_chunks_keeps_its_blake3_digest() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("long.flac");
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let bytes = (0..2 * HASH_READ_BYTES + 12_345)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect::<Vec<_>>();
        std::fs::write(&path, &bytes)?;

        assert_eq!(hash_file(&scanned_file(&path)?, |_| true)?, digest(&bytes));
        Ok(())
    }

    /// The entry a scan makes of the one file beside `path`.
    fn scanned_file(path: &Path) -> anyhow::Result<Entry> {
        scan_fs(
            path.parent().expect("parent"),
            ScanScope::alone(),
            &CancellationToken::new(),
        )?
        .entries
        .into_iter()
        .find(|entry| entry.full_path == path)
        .context("the file is scanned")
    }

    #[cfg(unix)]
    #[test]
    fn a_file_changed_while_it_is_read_has_no_hash() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("long.flac");
        fs::write(&path, vec![1; 2 * HASH_READ_BYTES])?;
        let entry = scanned_file(&path)?;
        let modified = fs::metadata(&path)?.modified()?;

        // As a tag editor that keeps the file's size and modification time.
        let rewrite = |_| {
            use std::os::unix::fs::FileExt;
            let file = fs::OpenOptions::new().write(true).open(&path);
            file.and_then(|file| {
                file.write_all_at(b"tag", 0)?;
                file.set_modified(modified)
            })
            .is_ok()
        };
        assert!(matches!(
            hash_file(&entry, rewrite),
            Err(HashError::Changed)
        ));
        assert!(hash_file(&entry, |_| true).is_ok(), "it is hashed later");

        fs::write(&path, b"another version")?;
        assert!(matches!(
            hash_file(&entry, |_| panic!("the changed file was read")),
            Err(HashError::Changed)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn a_scan_hashes_only_cue_sheets_and_what_may_have_moved() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let at = |name: &str| dir.path().join(name);
        fs::write(at("one.flac"), b"one")?;
        fs::write(at("one.cue"), b"sheet")?;
        let db = new_db()?;
        let library = new_library(&db, dir.path()).await?;
        full_sync(&db, &library).await?;
        let hash_of = async |name: &str| {
            entry_at(&db, &library, &at(name))
                .await
                .map(|entry| entry.hash)
        };
        assert_eq!(hash_of("one.flac").await?, None, "read before it is listed");
        assert_eq!(hash_of("one.cue").await?, Some(digest(b"sheet")));
        hash(&db, &library).await?;

        fs::remove_file(at("one.flac"))?;
        fs::write(at("two.flac"), b"another size")?;
        fs::write(at("three.flac"), b"3rd")?;
        full_sync(&db, &library).await?;
        assert_eq!(
            hash_of("two.flac").await?,
            None,
            "its size rules out a move"
        );
        assert_eq!(hash_of("three.flac").await?, Some(digest(b"3rd")));
        Ok(())
    }

    #[tokio::test]
    async fn a_file_moved_before_it_was_hashed_goes_by_size_with_time_or_name() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let at = |name: &str| dir.path().join(name);
        let time = |seconds| UNIX_EPOCH + time::Duration::from_secs(seconds);
        let write = |name: &str, bytes: &[u8], seconds| -> anyhow::Result<()> {
            fs::write(at(name), bytes)?;
            fs::File::options()
                .write(true)
                .open(at(name))?
                .set_modified(time(seconds))?;
            Ok(())
        };
        write("moved.flac", b"aa", 100)?;
        write("touched.flac", b"bbb", 100)?;
        write("copied.flac", b"cccc", 100)?;
        fs::create_dir(at("folder"))?;
        write("folder/untimed.flac", b"ffffff", 100)?;
        write("twin 1.flac", b"ddddd", 100)?;
        write("twin 2.flac", b"eeeee", 100)?;
        let db = new_db()?;
        let library = new_library(&db, dir.path()).await?;
        full_sync(&db, &library).await?;
        let id_of = async |name: &str| {
            entry_at(&db, &library, &at(name))
                .await
                .map(|entry| (entry.id.clone(), entry.is_missing()))
        };
        let moved = id_of("moved.flac").await?.0;
        let untimed = id_of("folder/untimed.flac").await?.0;

        for name in ["moved", "touched", "copied", "twin 1", "twin 2"] {
            fs::rename(at(&format!("{name}.flac")), at(&format!("new {name}.flac")))?;
        }
        fs::rename(at("folder"), at("new folder"))?;
        write("new folder/untimed.flac", b"ffffff", 200)?;
        write("new touched.flac", b"bbb", 200)?;
        write("new copied again.flac", b"cccc", 100)?;
        full_sync(&db, &library).await?;

        assert_eq!(id_of("new moved.flac").await?, (moved, false));
        assert!(id_of("moved.flac").await.is_err());
        assert_eq!(id_of("new folder/untimed.flac").await?, (untimed, false));
        for name in ["touched.flac", "copied.flac", "twin 1.flac", "twin 2.flac"] {
            assert!(id_of(name).await?.1, "{name} was matched on a guess");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_file_missing_before_it_was_hashed_is_not_taken_for_a_later_one() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let at = |name: &str| dir.path().join(name);
        fs::create_dir(at("album"))?;
        fs::write(at("album/01.flac"), b"one")?;
        fs::write(at("kept.flac"), b"kept")?;
        let db = new_db()?;
        let library = new_library(&db, dir.path()).await?;
        full_sync(&db, &library).await?;
        let id = entry_at(&db, &library, &at("album/01.flac")).await?.id;

        fs::remove_dir_all(at("album"))?;
        full_sync(&db, &library).await?;
        fs::create_dir(at("other album"))?;
        fs::write(at("other album/01.flac"), b"two")?;
        fs::File::options()
            .write(true)
            .open(at("other album/01.flac"))?
            .set_modified(UNIX_EPOCH + time::Duration::from_secs(100))?;
        full_sync(&db, &library).await?;

        let gone = entry_at(&db, &library, &at("album/01.flac")).await?;
        assert_eq!((&gone.id, gone.is_missing()), (&id, true));
        assert_ne!(
            entry_at(&db, &library, &at("other album/01.flac"))
                .await?
                .id,
            id
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_hashed_file_moves_whatever_its_modification_time() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let (old, new) = (dir.path().join("old.flac"), dir.path().join("new.flac"));
        fs::write(&old, b"content")?;
        let db = new_db()?;
        let library = new_library(&db, dir.path()).await?;
        full_sync(&db, &library).await?;
        hash(&db, &library).await?;
        let id = entry_at(&db, &library, &old).await?.id;

        fs::rename(&old, &new)?;
        fs::File::options()
            .write(true)
            .open(&new)?
            .set_modified(UNIX_EPOCH + time::Duration::from_secs(100))?;
        full_sync(&db, &library).await?;
        let moved = entry_at(&db, &library, &new).await?;
        assert_eq!((moved.id, moved.hash), (id, Some(digest(b"content"))));
        Ok(())
    }

    #[tokio::test]
    async fn a_sync_leaves_a_nested_librarys_files_to_it() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = fs::canonicalize(dir.path())?;
        let (album, nested) = (root.join("album"), root.join("nested"));
        fs::create_dir_all(&album)?;
        fs::create_dir_all(&nested)?;
        fs::write(album.join("a.mp3"), b"a")?;
        fs::write(nested.join("b.mp3"), b"b")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        full_sync(&db, &library).await?;
        assert!(
            load_existing(&db, &library)
                .await?
                .iter()
                .any(|entry| entry.full_path == nested.join("b.mp3") && !entry.is_missing())
        );

        db.write(|db| lyra_db::test_db::insert_library(db, "Nested", &nested.to_string_lossy()))
            .await?;
        full_sync(&db, &library).await?;

        let missing = load_existing(&db, &library)
            .await?
            .into_iter()
            .map(|entry| (entry.full_path.clone(), entry.is_missing()))
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(missing.get(&album.join("a.mp3")), Some(&false));
        assert_eq!(missing.get(&nested), Some(&true));
        assert_eq!(missing.get(&nested.join("b.mp3")), Some(&true));
        Ok(())
    }

    #[tokio::test]
    async fn a_root_left_holding_only_another_librarys_root_still_fails_closed()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = fs::canonicalize(dir.path())?;
        let nested = root.join("nested");
        fs::create_dir_all(&nested)?;
        fs::write(root.join("own.mp3"), b"own")?;
        fs::write(nested.join("inner.mp3"), b"inner")?;
        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        db.write(|db| lyra_db::test_db::insert_library(db, "Nested", &nested.to_string_lossy()))
            .await?;
        full_sync(&db, &library).await?;

        fs::remove_file(root.join("own.mp3"))?;
        let err = full_sync(&db, &library)
            .await
            .expect_err("a root that lost its own files syncs nothing");
        assert!(matches!(
            err.downcast_ref::<ScanError>(),
            Some(ScanError::EmptyRoot { .. })
        ));
        let entries = load_existing(&db, &library).await?;
        let own = entries
            .iter()
            .find(|entry| entry.full_path == root.join("own.mp3"))
            .expect("the entry stays");
        assert!(!own.is_missing());
        Ok(())
    }

    #[tokio::test]
    async fn file_links_no_longer_followed_go_missing() -> anyhow::Result<()> {
        let (_dir, root, outside) = following_layout("links-turned-off")?;
        let link = root.join("song.mp3");
        std::os::unix::fs::symlink(outside.join("album/song.mp3"), &link)?;
        let db = new_db()?;
        let mut library = new_library(&db, &root).await?;
        library.follow_links = Some(true);
        full_sync(&db, &library).await?;
        assert!(
            load_existing(&db, &library)
                .await?
                .iter()
                .any(|entry| entry.full_path == link && !entry.is_missing())
        );

        library.follow_links = None;
        full_sync(&db, &library).await?;
        let entries = load_existing(&db, &library).await?;
        let entry = entries
            .iter()
            .find(|entry| entry.full_path == link)
            .expect("the entry stays");
        assert!(entry.is_missing());
        Ok(())
    }

    #[tokio::test]
    async fn a_file_already_missing_doesnt_hold_back_links_no_longer_followed() -> anyhow::Result<()>
    {
        let (_dir, root, outside) = following_layout("missing-and-links")?;
        let own = root.join("own.mp3");
        fs::write(&own, b"own")?;
        let link = root.join("song.mp3");
        std::os::unix::fs::symlink(outside.join("album/song.mp3"), &link)?;
        let db = new_db()?;
        let mut library = new_library(&db, &root).await?;
        library.follow_links = Some(true);
        full_sync(&db, &library).await?;
        fs::remove_file(&own)?;
        full_sync(&db, &library).await?;

        library.follow_links = None;
        full_sync(&db, &library).await?;
        let entries = load_existing(&db, &library).await?;
        for path in [&own, &link] {
            let entry = entries
                .iter()
                .find(|entry| &entry.full_path == path)
                .expect("the entry stays");
            assert!(entry.is_missing(), "{}", path.display());
        }
        Ok(())
    }

    #[tokio::test]
    async fn an_empty_new_library_scans() -> anyhow::Result<()> {
        let root = temp_path("empty-new");
        fs::create_dir_all(&root)?;
        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        full_sync(&db, &library).await?;
        assert!(load_existing(&db, &library).await?.is_empty());
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[tokio::test]
    async fn an_unlistable_folder_keeps_its_entries() -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let root = temp_path("unlistable");
        let locked = root.join("locked");
        let open = root.join("open");
        fs::create_dir_all(&locked)?;
        fs::create_dir_all(&open)?;
        fs::write(locked.join("a.mp3"), b"a")?;
        fs::write(open.join("b.mp3"), b"b")?;
        fs::write(open.join("c.mp3"), b"c")?;

        let db = new_db()?;
        let library = new_library(&db, &root).await?;
        full_sync(&db, &library).await?;

        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000))?;
        if fs::read_dir(&locked).is_ok() {
            // Running with privileges that ignore permissions.
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o755))?;
            let _ = fs::remove_dir_all(&root);
            return Ok(());
        }
        fs::remove_file(open.join("c.mp3"))?;
        let plan = prepare_entry_scan_plan(
            &library,
            load_existing(&db, &library).await?,
            ScanScope::alone(),
        )
        .await?;
        assert_eq!(
            plan.gaps.protected_paths(),
            [locked.clone()].into_iter().collect()
        );
        let result = full_sync(&db, &library).await;
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755))?;
        result?;

        let missing = load_existing(&db, &library)
            .await?
            .into_iter()
            .map(|entry| (entry.full_path.clone(), entry.is_missing()))
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(missing.get(&locked), Some(&false));
        assert_eq!(missing.get(&locked.join("a.mp3")), Some(&false));
        assert_eq!(missing.get(&open.join("b.mp3")), Some(&false));
        assert_eq!(missing.get(&open.join("c.mp3")), Some(&true));

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }
}
