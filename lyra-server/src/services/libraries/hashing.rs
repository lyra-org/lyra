// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Hashes library files in the background, after the scan that found them listed their music, as
//! reading a large library in full takes hours on slow storage. What is left to hash is whatever
//! file has no stored hash, so nothing but the hashes needs to survive a restart.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        Mutex,
        MutexGuard,
    },
    time::{
        Duration,
        Instant,
    },
};

use agdb::DbId;
use lyra_db::{
    DbAsync,
    Entry,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::scanning::{
    HashError,
    hash_file,
};
use crate::services::{
    STATE,
    file_work,
};

/// How many hashes, and how long, one write waits for, so that a pass over many small files
/// makes few writes and a killed server repeats little.
const WRITE_BATCH: usize = 256;
const WRITE_INTERVAL: Duration = Duration::from_secs(5);

/// The longest pause after a read, so that a stalled disk doesn't hold up the pass as long again.
const MAX_PAUSE: Duration = Duration::from_secs(1);

/// The libraries whose files wait to be hashed, which happens while no scan reads files.
#[derive(Default)]
pub(crate) struct HashQueue {
    state: Mutex<QueueState>,
    changed: Notify,
}

#[derive(Default)]
struct QueueState {
    /// How many scans are reading files.
    scans: usize,
    /// The libraries to hash, each unless its token is cancelled by then.
    due: BTreeMap<DbId, CancellationToken>,
    current: Option<Pass>,
}

/// A pass over a library's files.
#[derive(Clone)]
struct Pass {
    library_db_id: DbId,
    /// Ends the pass for good.
    cancel: CancellationToken,
    /// Ends the pass for a scan, and with `cancel`.
    stop: CancellationToken,
}

impl HashQueue {
    fn lock(&self) -> MutexGuard<'_, QueueState> {
        self.state.lock().expect("hash queue poisoned")
    }

    /// Hashes the library's files once no scan reads files, until `cancel` is cancelled.
    fn add(&self, library_db_id: DbId, cancel: CancellationToken) {
        self.lock().due.insert(library_db_id, cancel);
        self.changed.notify_one();
    }

    fn begin_scan(&self, library_db_id: DbId) {
        let mut state = self.lock();
        state.scans += 1;
        if let Some(pass) = state.current.take() {
            pass.stop.cancel();
            state.due.entry(pass.library_db_id).or_insert(pass.cancel);
        }
        // The scan adds its library again.
        state.due.remove(&library_db_id);
    }

    fn end_pass(&self) {
        self.lock().current = None;
    }

    fn end_scan(&self) {
        self.lock().scans -= 1;
        self.changed.notify_one();
    }

    /// The next pass, once there is one to start.
    async fn next(&self) -> Pass {
        loop {
            let changed = self.changed.notified();
            {
                let mut state = self.lock();
                state.due.retain(|_, cancel| !cancel.is_cancelled());
                if state.scans == 0
                    && let Some((library_db_id, cancel)) = state.due.pop_first()
                {
                    let pass = Pass {
                        library_db_id,
                        stop: cancel.child_token(),
                        cancel,
                    };
                    state.current = Some(pass.clone());
                    return pass;
                }
            }
            changed.await;
        }
    }
}

/// Holds hashing back while a scan reads a library's files. Dropping it has the library's files
/// hashed, unless the scan was cancelled.
pub(super) struct ScanReads {
    queue: Arc<HashQueue>,
    library_db_id: DbId,
    cancel: CancellationToken,
}

/// Stops hashing until the returned guard drops. `cancel` is the scan's, and stops the hashing
/// that follows it as well.
pub(super) fn hold_for_scan(library_db_id: DbId, cancel: &CancellationToken) -> ScanReads {
    let queue = Arc::clone(&STATE.generation().hash_queue);
    queue.begin_scan(library_db_id);
    ScanReads {
        queue,
        library_db_id,
        cancel: cancel.clone(),
    }
}

impl Drop for ScanReads {
    fn drop(&mut self) {
        if !self.cancel.is_cancelled() {
            self.queue.add(self.library_db_id, self.cancel.clone());
        }
        self.queue.end_scan();
    }
}

/// Hashes the files a previous run left without a hash, then those each scan adds or finds
/// changed, until `shutdown`.
pub(crate) async fn run(shutdown: CancellationToken) {
    let queue = Arc::clone(&STATE.generation().hash_queue);
    match STATE.db.read(|db| lyra_db::libraries::get(db)) {
        Ok(libraries) => {
            for library_db_id in libraries.into_iter().filter_map(|library| library.db_id) {
                queue.add(library_db_id, shutdown.child_token());
            }
        }
        Err(err) => tracing::error!(
            error = %format_args!("{err:#}"),
            "libraries with files left to hash could not be listed"
        ),
    }
    loop {
        let pass = tokio::select! {
            pass = queue.next() => pass,
            () = shutdown.cancelled() => return,
        };
        let library_db_id = pass.library_db_id;
        // Its own task, so a pass that panics leaves the next one to run.
        let result =
            tokio::spawn(
                async move { hash_library(&STATE.db.get(), library_db_id, &pass.stop).await },
            )
            .await
            .map_err(anyhow::Error::from)
            .flatten();
        queue.end_pass();
        if let Err(err) = result {
            tracing::error!(
                library_db_id = library_db_id.0,
                error = %format_args!("{err:#}"),
                "library files could not be hashed"
            );
        }
    }
}

/// What a pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Hashed {
    pub(super) stored: usize,
    /// Files that changed since the last scan or while they were read; the next scan sees them.
    pub(super) changed: usize,
    pub(super) unreadable: usize,
}

/// Hashes the library's files that have no stored hash, one at a time, until `stop`.
pub(super) async fn hash_library(
    db: &DbAsync,
    library_db_id: DbId,
    stop: &CancellationToken,
) -> anyhow::Result<Hashed> {
    let mut done = Hashed::default();
    let files = db.read(|db| lyra_db::entries::unhashed_files(db, library_db_id))?;
    if files.is_empty() {
        return Ok(done);
    }
    let started = Instant::now();
    tracing::info!(
        library_db_id = library_db_id.0,
        file_count = files.len(),
        "hashing library files in the background"
    );
    let mut first_unreadable = None;
    let mut unstored = Vec::new();
    let mut last_write = Instant::now();
    for entry_id in files {
        // Read only now: the entry may have moved, changed or gone since the pass began.
        let Some(entry) = db
            .read(|db| lyra_db::entries::get_by_id(db, entry_id))?
            .filter(|entry| entry.hash.is_none() && !entry.is_missing())
        else {
            continue;
        };
        match hash_gently(&entry, stop).await? {
            Ok(hash) => unstored.push((entry, hash)),
            Err(HashError::Changed) => done.changed += 1,
            Err(HashError::Stopped) => break,
            Err(HashError::Unreadable(err)) => {
                done.unreadable += 1;
                first_unreadable.get_or_insert((entry.full_path, err));
            }
        }
        if unstored.len() >= WRITE_BATCH || last_write.elapsed() >= WRITE_INTERVAL {
            done.stored += store(db, &mut unstored).await?;
            last_write = Instant::now();
        }
    }
    done.stored += store(db, &mut unstored).await?;
    if let Some((path, err)) = first_unreadable {
        tracing::warn!(
            path = %path.display(),
            error = %err,
            count = done.unreadable,
            "library files could not be read for hashing"
        );
    }
    tracing::info!(
        library_db_id = library_db_id.0,
        hashed = done.stored,
        changed = done.changed,
        unreadable = done.unreadable,
        stopped = stop.is_cancelled(),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "background hashing of library files ended"
    );
    Ok(done)
}

/// Stores the hashes outside the catalog, which doesn't read them, so its index stays current.
async fn store(db: &DbAsync, hashed: &mut Vec<(Entry, String)>) -> anyhow::Result<usize> {
    if hashed.is_empty() {
        return Ok(0);
    }
    let hashed = std::mem::take(hashed);
    db.write_outside_catalog(|db| lyra_db::entries::set_hashes(db, &hashed))
        .await
}

/// Hashes the file of `entry`, pausing after each read for as long as it took, so that half of
/// the storage's time, and more of it the busier it is, stays free for playback.
async fn hash_gently(
    entry: &Entry,
    stop: &CancellationToken,
) -> anyhow::Result<Result<String, HashError>> {
    let (entry, stopped) = (entry.clone(), stop.clone());
    let hashing = file_work::run(move || {
        hash_file(&entry, |elapsed| {
            if !stopped.is_cancelled() {
                std::thread::sleep(elapsed.min(MAX_PAUSE));
            }
            !stopped.is_cancelled()
        })
    });
    tokio::select! {
        biased;
        () = stop.cancelled() => Ok(Err(HashError::Stopped)),
        hash = hashing => Ok(hash?),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use futures::FutureExt;
    use lyra_db::{
        DbAccess,
        test_db::TestDb,
    };

    use super::*;
    use crate::services::libraries::{
        SyncRunProgress,
        sync::sync_entries_incremental,
    };

    fn library(id: i64) -> DbId {
        DbId(id)
    }

    /// The library of the pass the queue starts now, if it does.
    fn started(queue: &HashQueue) -> Option<Pass> {
        queue.next().now_or_never()
    }

    fn scan(queue: &Arc<HashQueue>, library_db_id: DbId, cancel: &CancellationToken) -> ScanReads {
        queue.begin_scan(library_db_id);
        ScanReads {
            queue: Arc::clone(queue),
            library_db_id,
            cancel: cancel.clone(),
        }
    }

    #[test]
    fn a_scan_stops_hashing_until_it_read_its_files() {
        let queue = Arc::new(HashQueue::default());
        let shutdown = CancellationToken::new();
        queue.add(library(1), shutdown.child_token());
        let first = started(&queue).expect("a pass starts");
        assert_eq!(first.library_db_id, library(1));

        let cancel = CancellationToken::new();
        let reading = scan(&queue, library(2), &cancel);
        assert!(first.stop.is_cancelled(), "hashing goes on beside a scan");
        assert!(started(&queue).is_none());
        drop(reading);

        let resumed = started(&queue).expect("the stopped pass resumes");
        assert_eq!(resumed.library_db_id, library(1));
        queue.end_pass();
        let scanned = started(&queue).expect("the scanned library follows");
        assert_eq!(scanned.library_db_id, library(2));
        queue.end_pass();
        assert!(started(&queue).is_none());

        cancel.cancel();
        assert!(
            scanned.stop.is_cancelled(),
            "cancelling the run goes on hashing"
        );
    }

    #[test]
    fn a_cancelled_scan_leaves_its_library_for_later() {
        let queue = Arc::new(HashQueue::default());
        queue.add(library(1), CancellationToken::new());
        let pass = started(&queue).expect("a pass starts");
        let cancel = CancellationToken::new();
        let reading = scan(&queue, library(1), &cancel);
        cancel.cancel();
        drop(reading);
        assert!(pass.stop.is_cancelled());
        assert!(started(&queue).is_none());

        drop(scan(&queue, library(1), &CancellationToken::new()));
        assert!(started(&queue).is_some(), "the next scan has it hashed");
    }

    /// A library over `dir`, scanned once holding `files`, each with its name for content.
    async fn library_of(dir: &Path, files: &[&str]) -> anyhow::Result<(DbAsync, DbId)> {
        for name in files {
            std::fs::write(dir.join(name), name)?;
        }
        let db = DbAsync::new(TestDb::initialized()?.into_inner());
        let library = db
            .write(|db| lyra_db::test_db::insert_test_library_node(db, "Test", dir.to_path_buf()))
            .await?;
        sync_entries_incremental(&db, &library, SyncRunProgress::unreported_for_test()).await?;
        Ok((db, library.db_id.expect("library")))
    }

    #[tokio::test]
    async fn a_pass_stores_the_missing_hashes_and_keeps_the_catalog_current() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let at = |name: &str| dir.path().join(name);
        let (db, library) = library_of(dir.path(), &["a.flac", "bb.flac", "ccc.flac"]).await?;
        let hash_of = |name: &str| -> anyhow::Result<Option<String>> {
            let entries = db.read(|db| lyra_db::entries::load_existing(db, library))?;
            let entry = entries.into_iter().find(|entry| entry.name == name);
            Ok(entry.expect("entry").hash)
        };
        std::fs::rename(at("a.flac"), at("away"))?;
        std::fs::write(at("bb.flac"), "changed since")?;
        let stamp = db.read(|db| db.catalog_stamp());

        let hashed = hash_library(&db, library, &CancellationToken::new()).await?;
        let expected = Hashed {
            stored: 1,
            changed: 1,
            unreadable: 1,
        };
        assert_eq!(hashed, expected);
        assert_eq!(hash_of("a.flac")?, None);
        assert_eq!(hash_of("bb.flac")?, None);
        let digest = blake3::hash(b"ccc.flac").to_hex().to_string();
        assert_eq!(hash_of("ccc.flac")?, Some(digest));
        assert_eq!(db.read(|db| db.catalog_stamp()), stamp);

        // As on a share that returned.
        std::fs::rename(at("away"), at("a.flac"))?;
        let hashed = hash_library(&db, library, &CancellationToken::new()).await?;
        assert_eq!((hashed.stored, hashed.unreadable), (1, 0));
        Ok(())
    }

    #[tokio::test]
    async fn a_stopped_pass_leaves_the_rest_to_the_next() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let (db, library) = library_of(dir.path(), &["a.flac", "bb.flac"]).await?;
        let stop = CancellationToken::new();
        stop.cancel();
        assert_eq!(hash_library(&db, library, &stop).await?, Hashed::default());
        let hashed = hash_library(&db, library, &CancellationToken::new()).await?;
        assert_eq!(hashed.stored, 2);
        Ok(())
    }
}
