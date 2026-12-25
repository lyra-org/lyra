// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Transcodes are encoded into files under the cache directory and served from there, so a
//! finished transcode answers range requests, reports its length, and survives a reconnect.
//!
//! A key names everything that decides a transcode's bytes. At most one encode runs per key:
//! requests that arrive while it runs read the same file as it grows. An encode writes to a
//! uniquely named part file and is renamed, to a name of its key and encode, only once it
//! succeeds; a failed or abandoned encode removes its part file. Because the output is seekable,
//! muxers that finish their header at the end, such as FLAC's STREAMINFO, leave a complete header
//! in the cached file.
//!
//! Finished and running transcodes together stay within the configured size where they can:
//! running encodes evict finished ones as they grow, and a transcode larger than the size is
//! served to its readers but not kept. An encode that stops making progress is stopped, and its
//! source gets no new encode for a while, since its encode thread may still be stuck reading it. No
//! encode starts while the cache's disk is nearly full.
//!
//! Every method here does blocking file I/O; call them off the async workers.

use crate::services::delivery::tags::DownloadTags;
use std::{
    collections::HashMap,
    fmt::Debug,
    fs::{
        File,
        OpenOptions,
    },
    io::{
        self,
        Read,
        Seek,
        SeekFrom,
        Write,
    },
    path::{
        Path,
        PathBuf,
    },
    sync::{
        Arc,
        Condvar,
        Mutex,
        MutexGuard,
        RwLock,
        Weak,
        atomic::{
            AtomicBool,
            AtomicU64,
            Ordering,
        },
    },
    time::{
        Duration,
        Instant,
    },
};

use bytes::Bytes;
use futures::Stream;
use lyra_transcode::{
    Output,
    Transcode,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::capacity::{
    Saturated,
    TranscodePermit,
};
use crate::services::auth::caller::Caller;

const ENCODE_POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How long an encode nobody reads or waits on keeps running, and holds its transcoding permit, so
/// a client that drops and reconnects or retries picks it up again.
const ABANDONED_ENCODE_GRACE: Duration = Duration::from_secs(5);
const SWEEP_INTERVAL: Duration = Duration::from_secs(60);
/// How long an encode may neither decode nor write anything before it is taken for stalled, such
/// as on a hung network mount, and stopped.
const STALLED_ENCODE_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a source whose encode stalled gets no new one.
const STALLED_SOURCE_COOLDOWN: Duration = Duration::from_secs(300);
/// The free space the cache's disk must have for an encode to start or keep writing. The data
/// directory also holds the database, which must not be starved by transcodes.
const MIN_FREE_DISK_BYTES: u64 = 1024 * 1024 * 1024;
/// How much a running encode writes between checks of its disk's free space.
const FREE_SPACE_CHECK_BYTES: u64 = 8 * 1024 * 1024;
/// How long a request refused for one of the reasons above is told to wait.
pub(crate) const UNAVAILABLE_RETRY_AFTER: Duration = Duration::from_secs(30);
const READ_CHUNK_SIZE: u64 = 64 * 1024;

/// Names a transcode by everything that decides its bytes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct CacheKey(String);

impl CacheKey {
    /// `parts` is formatted with `Debug`, so it must spell out every input of the encode.
    pub(crate) fn of(parts: &impl Debug) -> Self {
        Self(
            blake3::hash(format!("{parts:?}").as_bytes())
                .to_hex()
                .to_string(),
        )
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// One encode's random identity. Re-encodes of a key aren't guaranteed to write the same bytes,
/// so a finished transcode is named by its key and the encode that wrote it, never by its key
/// alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct EncodeId(pub(crate) [u8; 16]);

impl EncodeId {
    fn random() -> Self {
        Self(rand::random())
    }

    fn hex(&self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

/// The encode to run when a key has no cached or running transcode.
pub(crate) struct EncodeSpec {
    pub(crate) tags: Option<DownloadTags>,
    pub(crate) copy_file: bool,
    pub(crate) input_path: String,
    pub(crate) start_ms: Option<u64>,
    pub(crate) end_ms: Option<u64>,
    pub(crate) extension: &'static str,
    /// Completes the output, whose writes already land in the cache.
    pub(crate) configure: Box<dyn FnOnce(Output) -> Output + Send>,
    /// Whether the input is still the file the key was made for. Checked once the encode
    /// finishes, so output of a file replaced meanwhile is never cached under the old key.
    pub(crate) input_unchanged: Box<dyn Fn() -> bool + Send>,
}

/// How long finished transcodes are kept and how many bytes the cache may hold.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Budget {
    pub(crate) ttl: Duration,
    pub(crate) max_bytes: u64,
}

impl Budget {
    fn configured() -> Self {
        let config = crate::services::STATE.config();
        Self {
            ttl: Duration::from_secs(config.transcoding.cache_ttl_seconds),
            max_bytes: config.transcoding.cache_max_bytes,
        }
    }
}

pub(crate) struct TranscodeCache {
    entries: Mutex<HashMap<CacheKey, Entry>>,
    next_part_id: AtomicU64,
    /// The bytes of finished entries; changed only under `entries`.
    ready_bytes: AtomicU64,
    /// The bytes running encodes have written so far.
    encoding_bytes: AtomicU64,
    /// `None` reads the configured budget each time.
    budget: Option<Budget>,
    abandoned_grace: Duration,
    stalled_timeout: Duration,
    /// How long a stopped encode's thread gets to exit: an abort waits this long before the
    /// encode fails anyway, and a caller at its own limit this long for the permit of the
    /// encode it stopped.
    abort_timeout: Duration,
    /// Sources whose last encode stalled, with when it did.
    stalled_sources: Mutex<HashMap<String, Instant>>,
    min_free_bytes: u64,
    /// `None` follows the server's shutdown.
    shutdown: Option<CancellationToken>,
}

impl Default for TranscodeCache {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
            next_part_id: AtomicU64::new(0),
            ready_bytes: AtomicU64::new(0),
            encoding_bytes: AtomicU64::new(0),
            budget: None,
            abandoned_grace: ABANDONED_ENCODE_GRACE,
            stalled_timeout: STALLED_ENCODE_TIMEOUT,
            abort_timeout: crate::services::shutdown::TRANSCODE_ABORT_TIMEOUT,
            stalled_sources: Mutex::default(),
            min_free_bytes: MIN_FREE_DISK_BYTES,
            shutdown: None,
        }
    }
}

enum Entry {
    Encoding(Arc<Job>),
    Ready(ReadyEntry),
}

struct ReadyEntry {
    path: PathBuf,
    size: u64,
    encode: EncodeId,
    last_access: Instant,
}

#[derive(Clone, Debug)]
enum Progress {
    Encoding { written: u64 },
    Ready { size: u64 },
    Failed(TranscodeFailed),
}

struct Job {
    encode: EncodeId,
    part_path: PathBuf,
    progress: watch::Sender<Progress>,
    readers: Mutex<Readers>,
    abort: AtomicBool,
    accounting: Mutex<Accounting>,
    /// Held until the encode's thread exits, however long it outlives an abort, so an encode
    /// stuck where it never sees one still counts against the limits.
    permit: Mutex<Option<TranscodePermit>>,
    /// Notified, under `permit`, when the encode is asked to stop and when its permit goes.
    permit_changed: Condvar,
    /// Read while a reader reads the part file, and written while the encode rewrites bytes it
    /// wrote before, such as a header, so no reader gets them half rewritten. Only held over
    /// blocking file I/O, never across an await, so a reader that stops polling holds up no one.
    rewrite: RwLock<()>,
}

impl Job {
    /// Asks the encode to stop; a new request for its key starts afresh from here on. Its permit
    /// goes once its thread exits.
    fn stop(&self) {
        self.abort.store(true, Ordering::Release);
        let _permit = self.permit.lock().expect("transcode permit poisoned");
        self.permit_changed.notify_all();
    }

    /// Refuses further writes, and hands back the bytes it counted.
    fn settle(&self) -> u64 {
        let mut accounting = self
            .accounting
            .lock()
            .expect("transcode accounting poisoned");
        accounting.settled = true;
        std::mem::take(&mut accounting.bytes)
    }

    fn release_permit(&self) {
        let mut permit = self.permit.lock().expect("transcode permit poisoned");
        drop(permit.take());
        self.permit_changed.notify_all();
    }

    /// Waits up to `timeout` for the encode to give up its permit, and tells whether it has.
    fn wait_for_permit_release(&self, timeout: Duration) -> bool {
        let permit = self.permit.lock().expect("transcode permit poisoned");
        let (permit, _) = self
            .permit_changed
            .wait_timeout_while(permit, timeout, |permit| permit.is_some())
            .expect("transcode permit poisoned");
        permit.is_none()
    }
}

/// Held until both the encoder thread and any download tagging have finished.
struct ThreadPermit(Arc<Job>);

impl Drop for ThreadPermit {
    fn drop(&mut self) {
        self.0.release_permit();
    }
}

/// An encode's share of the cache's `encoding_bytes`. A write grows it, and the cache's count
/// with it, under the same lock its end settles it under, so a write racing that end, from an
/// encode thread that outlived its abort, is either counted before it is taken back or refused.
#[derive(Default)]
struct Accounting {
    bytes: u64,
    /// Set once the encode is finished or failed; writes after that are refused.
    settled: bool,
}

#[derive(Default)]
struct Readers {
    count: usize,
    /// Bumped whenever the last reader leaves, so a pending abandonment check can tell whether a
    /// reader came and went in the meantime.
    abandoned: u64,
}

/// What a lookup found for a key.
pub(crate) enum Lookup {
    Ready(ReadyTranscode),
    Encoding(EncodingTranscode),
}

/// A finished transcode, opened for one request.
pub(crate) struct ReadyTranscode {
    pub(crate) file: tokio::fs::File,
    pub(crate) size: u64,
    /// The encode that wrote it.
    pub(crate) encode: EncodeId,
}

/// A running encode, opened for one request. Reading follows the encode as it writes, or waits for
/// it to finish, and the encode stops a short while after its last reader is dropped.
pub(crate) struct EncodingTranscode {
    file: File,
    progress: watch::Receiver<Progress>,
    reader: ReaderGuard,
}

#[derive(Clone, Debug, thiserror::Error)]
pub(crate) enum TranscodeFailed {
    #[error("transcode failed: {0}")]
    Encode(Arc<str>),
    /// The source was no longer the file the transcode's key was made for once it was encoded,
    /// so its output is nobody's.
    #[error("the track's source changed while it was being transcoded; retry")]
    SourceChanged,
}

impl TranscodeFailed {
    fn encode(message: impl Into<Arc<str>>) -> Self {
        Self::Encode(message.into())
    }
}

/// A new encode cannot start for now; retry after [`UNAVAILABLE_RETRY_AFTER`].
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct TranscodeUnavailable(&'static str);

/// The bytes free for unprivileged use on the filesystem holding `dir`.
#[cfg(unix)]
fn free_bytes(dir: &Path) -> io::Result<u64> {
    let stat = rustix::fs::statvfs(dir)?;
    Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
}

#[cfg(not(unix))]
fn free_bytes(_dir: &Path) -> io::Result<u64> {
    Ok(u64::MAX)
}

impl TranscodeCache {
    /// A cache that reads no server state: its budget is unbounded and its shutdown its own.
    #[cfg(test)]
    fn isolated() -> Self {
        Self {
            budget: Some(Budget {
                ttl: Duration::MAX,
                max_bytes: u64::MAX,
            }),
            shutdown: Some(CancellationToken::new()),
            ..Self::default()
        }
    }

    #[cfg(test)]
    fn with_budget(budget: Budget, abandoned_grace: Duration) -> Self {
        Self {
            budget: Some(budget),
            abandoned_grace,
            ..Self::isolated()
        }
    }

    #[cfg(test)]
    fn with_min_free_bytes(min_free_bytes: u64) -> Self {
        Self {
            min_free_bytes,
            ..Self::isolated()
        }
    }

    #[cfg(all(test, unix, not(target_vendor = "apple")))]
    fn with_stalled_timeout(stalled_timeout: Duration) -> Self {
        Self {
            stalled_timeout,
            ..Self::isolated()
        }
    }

    fn budget(&self) -> Budget {
        self.budget.unwrap_or_else(Budget::configured)
    }

    fn shutdown(&self) -> CancellationToken {
        self.shutdown
            .clone()
            .unwrap_or_else(crate::services::shutdown::token)
    }

    fn entries(&self) -> MutexGuard<'_, HashMap<CacheKey, Entry>> {
        self.entries.lock().expect("transcode cache poisoned")
    }

    /// The finished transcode for `key`, if there is one. Never starts or joins an encode, nor
    /// delays the stop of one its readers left.
    pub(crate) fn find_ready(
        self: &Arc<Self>,
        key: &CacheKey,
    ) -> io::Result<Option<ReadyTranscode>> {
        self.open_ready(&mut self.entries(), key)
    }

    /// The finished or running transcode for `key`, starting `spec`'s encode into `dir` when
    /// there is neither. Starting needs a permit from `admit`. When it refuses a caller at its own
    /// limit, that caller's encodes nobody reads or waits on are stopped to make room, one at a
    /// time, each given a while to exit and free its permit; any other refusal is the error and
    /// nothing starts.
    pub(crate) fn get_or_start(
        self: &Arc<Self>,
        key: CacheKey,
        dir: &Path,
        spec: EncodeSpec,
        admit: impl Fn() -> Result<TranscodePermit, Saturated>,
    ) -> anyhow::Result<Lookup> {
        let (job, write_file, reader) = loop {
            let mut entries = self.entries();
            if let Some(found) = self.open(&mut entries, &key)? {
                return Ok(found);
            }
            let permit = match admit() {
                Ok(permit) => permit,
                Err(refused) => {
                    let stopped = (refused.at_own_limit.as_ref())
                        .and_then(|caller| stop_unread_encode(&entries, caller));
                    let Some(stopped) = stopped else {
                        return Err(refused.into());
                    };
                    // Its permit comes free once its thread exits. One stuck where it never
                    // sees the abort keeps it, and the next turn stops another or refuses.
                    drop(entries);
                    stopped.wait_for_permit_release(self.abort_timeout);
                    continue;
                }
            };
            std::fs::create_dir_all(dir)?;
            self.refuse_unless_startable(dir, &spec.input_path)?;
            let part_id = self.next_part_id.fetch_add(1, Ordering::Relaxed);
            let part_path = dir.join(format!("{}-{part_id}.part", key.0));
            let write_file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&part_path)?;
            let job = Arc::new(Job {
                encode: EncodeId::random(),
                part_path,
                progress: watch::Sender::new(Progress::Encoding { written: 0 }),
                readers: Mutex::default(),
                abort: AtomicBool::new(false),
                accounting: Mutex::default(),
                permit: Mutex::new(Some(permit)),
                permit_changed: Condvar::new(),
                rewrite: RwLock::new(()),
            });
            let reader =
                EncodingTranscode::attach(self, &job)?.expect("a new encode is not stopping");
            // An entry still here is an encode being stopped; it cleans up after itself.
            entries.insert(key.clone(), Entry::Encoding(Arc::clone(&job)));
            break (job, write_file, reader);
        };

        // Named by its encode too, so removing an evicted transcode of the key, which happens
        // once the entries lock is let go, never removes its re-encode.
        let final_path = dir.join(format!("{}-{}.{}", key.0, job.encode.hex(), spec.extension));
        let input_unchanged = spec.input_unchanged;
        let input_path = spec.input_path.clone();
        #[cfg(test)]
        let encode_input =
            super::testing::take_fed_input(&spec.input_path).unwrap_or(spec.input_path);
        #[cfg(not(test))]
        let encode_input = spec.input_path;
        let writer = PartWriter {
            file: write_file,
            position: 0,
            written: 0,
            job: Arc::clone(&job),
            cache: Arc::downgrade(self),
        };
        let audio = if spec.copy_file {
            AudioWork::Copy(writer)
        } else {
            let output = (spec.configure)(Output::seekable(writer));
            AudioWork::Encode(
                Transcode::new(encode_input, output)
                    .start_ms(spec.start_ms)
                    .end_ms(spec.end_ms),
            )
        };
        let outcome = EncodeOutcome {
            cache: Arc::downgrade(self),
            key,
            job,
            settled: false,
        };
        let stop = EncodeStop {
            stalled_timeout: self.stalled_timeout,
            abort_timeout: self.abort_timeout,
            shutdown: self.shutdown(),
        };
        tokio::task::spawn_blocking(move || {
            run_encode(
                outcome,
                audio,
                spec.tags,
                final_path,
                input_unchanged,
                stop,
                input_path,
            )
        });
        Ok(Lookup::Encoding(reader))
    }

    /// Refuses a new encode of `input_path` while its last encode's stall cools down, or while the
    /// disk holding `dir` is nearly full.
    fn refuse_unless_startable(&self, dir: &Path, input_path: &str) -> anyhow::Result<()> {
        {
            let mut stalled = self
                .stalled_sources
                .lock()
                .expect("stalled sources poisoned");
            stalled.retain(|_, since| since.elapsed() < STALLED_SOURCE_COOLDOWN);
            if stalled.contains_key(input_path) {
                return Err(TranscodeUnavailable(
                    "the track's source stopped responding; retry later",
                )
                .into());
            }
        }
        if free_bytes(dir)? < self.min_free_bytes {
            tracing::warn!(
                path = %dir.display(),
                min_free_bytes = self.min_free_bytes,
                "refusing a transcode: the transcode cache's disk is nearly full"
            );
            return Err(
                TranscodeUnavailable("the server is low on disk space; retry later").into(),
            );
        }
        Ok(())
    }

    fn record_stalled(&self, input_path: String) {
        self.stalled_sources
            .lock()
            .expect("stalled sources poisoned")
            .insert(input_path, Instant::now());
    }

    fn open(
        self: &Arc<Self>,
        entries: &mut HashMap<CacheKey, Entry>,
        key: &CacheKey,
    ) -> io::Result<Option<Lookup>> {
        if let Some(ready) = self.open_ready(entries, key)? {
            return Ok(Some(Lookup::Ready(ready)));
        }
        match entries.get(key) {
            Some(Entry::Encoding(job)) => {
                Ok(EncodingTranscode::attach(self, job)?.map(Lookup::Encoding))
            }
            Some(Entry::Ready(_)) | None => Ok(None),
        }
    }

    fn open_ready(
        &self,
        entries: &mut HashMap<CacheKey, Entry>,
        key: &CacheKey,
    ) -> io::Result<Option<ReadyTranscode>> {
        let Some(Entry::Ready(ready)) = entries.get_mut(key) else {
            return Ok(None);
        };
        match File::open(&ready.path) {
            Ok(file) => {
                ready.last_access = Instant::now();
                Ok(Some(ReadyTranscode {
                    file: file.into(),
                    size: ready.size,
                    encode: ready.encode,
                }))
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if let Some(Entry::Ready(entry)) = entries.remove(key) {
                    self.ready_bytes.fetch_sub(entry.size, Ordering::Relaxed);
                }
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    /// Settles `job` and releases its bytes in the running encodes' count. Its permit is its
    /// thread's to release.
    fn release(&self, job: &Job) {
        self.encoding_bytes
            .fetch_sub(job.settle(), Ordering::AcqRel);
    }

    /// Hands the finished file to `job`'s readers, and keeps it when it fits the cache.
    fn finish(&self, key: &CacheKey, job: &Arc<Job>, final_path: PathBuf) {
        let size = match std::fs::metadata(&job.part_path) {
            Ok(metadata) => metadata.len(),
            Err(err) => return self.fail(key, job, TranscodeFailed::encode(err.to_string())),
        };
        let keep = size <= self.budget().max_bytes;
        {
            let mut entries = self.entries();
            self.release(job);
            let current =
                matches!(entries.get(key), Some(Entry::Encoding(entry)) if Arc::ptr_eq(entry, job));
            if current && !keep {
                entries.remove(key);
                remove_file(&job.part_path);
            } else if current {
                match std::fs::rename(&job.part_path, &final_path) {
                    Ok(()) => {
                        self.ready_bytes.fetch_add(size, Ordering::Relaxed);
                        entries.insert(
                            key.clone(),
                            Entry::Ready(ReadyEntry {
                                path: final_path,
                                size,
                                encode: job.encode,
                                last_access: Instant::now(),
                            }),
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            path = %final_path.display(),
                            error = %err,
                            "failed to move a finished transcode into the cache"
                        );
                        entries.remove(key);
                        remove_file(&job.part_path);
                    }
                }
            } else {
                remove_file(&job.part_path);
            }
        }
        // Readers hold their own descriptors, so they finish reading even when the file is gone.
        job.progress.send_replace(Progress::Ready { size });
        self.sweep();
    }

    fn fail(&self, key: &CacheKey, job: &Arc<Job>, failure: TranscodeFailed) {
        {
            let mut entries = self.entries();
            self.release(job);
            if matches!(entries.get(key), Some(Entry::Encoding(entry)) if Arc::ptr_eq(entry, job)) {
                entries.remove(key);
            }
        }
        remove_file(&job.part_path);
        job.progress.send_replace(Progress::Failed(failure));
    }

    /// Counts `grown` more bytes written by `job`, evicting finished transcodes to make room.
    /// Refuses writes from a job already settled, and from one whose disk runs low on space.
    fn grow(&self, job: &Job, grown: u64) -> io::Result<()> {
        let (accounted, encoding) = {
            let mut accounting = job
                .accounting
                .lock()
                .expect("transcode accounting poisoned");
            if accounting.settled {
                return Err(io::Error::other("the transcode has already ended"));
            }
            let accounted = accounting.bytes;
            accounting.bytes += grown;
            let encoding = self.encoding_bytes.fetch_add(grown, Ordering::AcqRel) + grown;
            (accounted, encoding)
        };
        if accounted / FREE_SPACE_CHECK_BYTES != (accounted + grown) / FREE_SPACE_CHECK_BYTES
            && let Some(dir) = job.part_path.parent()
        {
            self.keep_free_space(dir)?;
        }
        let budget = self.budget();
        // Running encodes that alone exceed the size will not be kept, so evicting finished
        // transcodes for them would gain nothing.
        if encoding <= budget.max_bytes
            && self.ready_bytes.load(Ordering::Relaxed) + encoding > budget.max_bytes
        {
            self.sweep_with(Budget {
                max_bytes: budget.max_bytes - encoding,
                ..budget
            });
        }
        Ok(())
    }

    /// Evicts finished transcodes, least recently used first, until the disk holding `dir` has
    /// the free space it must keep; fails when evicting all of them leaves it short.
    fn keep_free_space(&self, dir: &Path) -> io::Result<()> {
        while free_bytes(dir)? < self.min_free_bytes {
            let oldest = {
                let mut entries = self.entries();
                let oldest = entries
                    .iter()
                    .filter_map(|(key, entry)| match entry {
                        Entry::Ready(ready) => Some((key.clone(), ready.last_access)),
                        Entry::Encoding(_) => None,
                    })
                    .min_by_key(|(_, last_access)| *last_access)
                    .map(|(key, _)| key);
                match oldest.and_then(|key| entries.remove(&key)) {
                    Some(Entry::Ready(entry)) => {
                        self.ready_bytes.fetch_sub(entry.size, Ordering::Relaxed);
                        Some(entry.path)
                    }
                    _ => None,
                }
            };
            let Some(path) = oldest else {
                tracing::warn!(
                    path = %dir.display(),
                    min_free_bytes = self.min_free_bytes,
                    "stopping a transcode: the transcode cache's disk is nearly full"
                );
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "the server is low on disk space",
                ));
            };
            remove_file(&path);
        }
        Ok(())
    }

    /// Removes finished transcodes unused for longer than the configured lifetime, then the least
    /// recently used until they and the running encodes fit the configured size. Running encodes
    /// are never removed.
    pub(crate) fn sweep(&self) {
        let budget = self.budget();
        let encoding = self.encoding_bytes.load(Ordering::Acquire);
        self.sweep_with(Budget {
            max_bytes: budget.max_bytes.saturating_sub(encoding),
            ..budget
        });
    }

    /// Readers that already opened a removed transcode keep reading it through their descriptor.
    fn sweep_with(&self, budget: Budget) {
        let now = Instant::now();
        let removed = {
            let mut entries = self.entries();
            let mut ready = entries
                .iter()
                .filter_map(|(key, entry)| match entry {
                    Entry::Ready(ready) => Some((key.clone(), ready.last_access)),
                    Entry::Encoding(_) => None,
                })
                .collect::<Vec<_>>();
            ready.sort_by_key(|(_, last_access)| *last_access);
            let mut removed = Vec::new();
            for (key, last_access) in ready {
                if self.ready_bytes.load(Ordering::Relaxed) <= budget.max_bytes
                    && now.duration_since(last_access) < budget.ttl
                {
                    continue;
                }
                if let Some(Entry::Ready(entry)) = entries.remove(&key) {
                    self.ready_bytes.fetch_sub(entry.size, Ordering::Relaxed);
                    removed.push(entry.path);
                }
            }
            removed
        };
        for path in removed {
            remove_file(&path);
        }
    }
}

/// Stops one of `caller`'s running encodes that nobody reads or waits on, the one with the least
/// written, and returns it; its permit goes once its thread exits. Readers attach only under the
/// entries lock, so none can reach it meanwhile.
fn stop_unread_encode(entries: &HashMap<CacheKey, Entry>, caller: &Caller) -> Option<Arc<Job>> {
    let unread = entries
        .iter()
        .filter_map(|(key, entry)| match entry {
            Entry::Encoding(job) if !job.abort.load(Ordering::Acquire) => Some((key, job)),
            Entry::Encoding(_) | Entry::Ready(_) => None,
        })
        .filter(|(_, job)| {
            job.readers
                .lock()
                .expect("transcode readers poisoned")
                .count
                == 0
                && job
                    .permit
                    .lock()
                    .expect("transcode permit poisoned")
                    .as_ref()
                    .is_some_and(|permit| permit.is_charged_to(caller))
        })
        .min_by_key(|(key, job)| (written(job), &key.0));
    let (_, job) = unread?;
    tracing::debug!("stopping an unread transcode to make room for its caller's next one");
    job.stop();
    Some(Arc::clone(job))
}

/// Sweeps `cache` periodically for as long as it lives.
pub(crate) fn spawn_sweeper(cache: &Arc<TranscodeCache>) {
    let cache = Arc::downgrade(cache);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(SWEEP_INTERVAL).await;
            let Some(cache) = cache.upgrade() else {
                return;
            };
            if let Err(err) = tokio::task::spawn_blocking(move || cache.sweep()).await {
                tracing::warn!(error = %err, "transcode cache sweep failed");
            }
        }
    });
}

fn remove_file(path: &Path) {
    if let Err(err) = std::fs::remove_file(path)
        && err.kind() != io::ErrorKind::NotFound
    {
        tracing::warn!(path = %path.display(), error = %err, "failed to remove a cached transcode");
    }
}

/// Where the encoder's writes land: the part file, with the furthest byte written published to
/// readers. Muxers that finish their header seek back to rewrite it, which never moves that mark.
struct PartWriter {
    file: File,
    position: u64,
    written: u64,
    job: Arc<Job>,
    cache: Weak<TranscodeCache>,
}

impl Write for PartWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let end = self.position + buf.len() as u64;
        if end > self.written {
            let cache = self
                .cache
                .upgrade()
                .ok_or_else(|| io::Error::other("transcode cache was replaced"))?;
            cache.grow(&self.job, end - self.written)?;
        }
        if self.position < self.written {
            let _rewriting = self.job.rewrite.write().expect("transcode cache poisoned");
            self.file.write_all(buf)?;
        } else {
            self.file.write_all(buf)?;
        }
        self.position = end;
        if self.position > self.written {
            self.written = self.position;
            let written = self.written;
            self.job.progress.send_modify(|progress| {
                if let Progress::Encoding { written: published } = progress {
                    *published = written;
                }
            });
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for PartWriter {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        self.position = self.file.seek(to)?;
        Ok(self.position)
    }
}

enum AudioWork {
    Copy(PartWriter),
    Encode(Transcode),
}

/// Settles an encode's entry exactly once: finished, failed, or, if the encode thread unwinds
/// before either, failed on drop so readers and the entry are not left waiting forever.
struct EncodeOutcome {
    cache: Weak<TranscodeCache>,
    key: CacheKey,
    job: Arc<Job>,
    settled: bool,
}

impl EncodeOutcome {
    fn finish(mut self, final_path: PathBuf) {
        self.settled = true;
        match self.cache.upgrade() {
            Some(cache) => cache.finish(&self.key, &self.job, final_path),
            None => self.orphan(),
        }
    }

    fn fail(mut self, failure: TranscodeFailed) {
        self.settled = true;
        match self.cache.upgrade() {
            Some(cache) => cache.fail(&self.key, &self.job, failure),
            None => self.orphan(),
        }
    }

    fn orphan(&self) {
        // The cache whose count holds the bytes is gone.
        self.job.settle();
        remove_file(&self.job.part_path);
        self.job
            .progress
            .send_replace(Progress::Failed(TranscodeFailed::encode(
                "transcode cache was replaced",
            )));
    }
}

impl Drop for EncodeOutcome {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        match self.cache.upgrade() {
            Some(cache) => cache.fail(
                &self.key,
                &self.job,
                TranscodeFailed::encode("transcode crashed"),
            ),
            None => self.orphan(),
        }
    }
}

fn written(job: &Job) -> u64 {
    match *job.progress.borrow() {
        Progress::Encoding { written } => written,
        Progress::Ready { size } => size,
        Progress::Failed(_) => 0,
    }
}

/// When a running encode is stopped, and how long its stop may take.
struct EncodeStop {
    /// How long the encode may go without progress.
    stalled_timeout: Duration,
    abort_timeout: Duration,
    shutdown: CancellationToken,
}

fn run_encode(
    outcome: EncodeOutcome,
    audio: AudioWork,
    tags: Option<DownloadTags>,
    final_path: PathBuf,
    input_unchanged: Box<dyn Fn() -> bool + Send>,
    stop: EncodeStop,
    input_path: String,
) {
    let job = Arc::clone(&outcome.job);
    let shutdown = stop.shutdown.clone();
    let permit = Arc::new(ThreadPermit(Arc::clone(&job)));
    let copied = matches!(audio, AudioWork::Copy(_));
    let result = match audio {
        AudioWork::Copy(mut writer) => File::open(&input_path)
            .and_then(|mut file| io::copy(&mut file, &mut writer))
            .map(|_| ())
            .map_err(|err| err.to_string()),
        AudioWork::Encode(transcode) => {
            encode_audio(&outcome, transcode, stop, &input_path, Arc::clone(&permit))
        }
    }
    .and_then(|()| {
        if job.abort.load(Ordering::Acquire) || shutdown.is_cancelled() {
            return Err("transcode stopped".to_string());
        }
        if let Some(tags) = tags {
            tags.write(&input_path, &job.part_path, copied)
                .map_err(|err| format!("writing download metadata: {err:#}"))?;
        }
        Ok(())
    });
    drop(permit);
    match result {
        Ok(()) if input_unchanged() => outcome.finish(final_path),
        // The output may be of the file that replaced the source, which the key doesn't name.
        Ok(()) => outcome.fail(TranscodeFailed::SourceChanged),
        Err(message) => {
            let stopped = job.abort.load(Ordering::Acquire) || shutdown.is_cancelled();
            if stopped {
                outcome.fail(TranscodeFailed::encode(message));
            } else if !input_unchanged() {
                // The encode may have failed for the file that replaced the source.
                outcome.fail(TranscodeFailed::SourceChanged);
            } else {
                tracing::warn!(error = %message, "transcode failed");
                outcome.fail(TranscodeFailed::encode(message));
            }
        }
    }
}

fn encode_audio(
    outcome: &EncodeOutcome,
    transcode: Transcode,
    stop: EncodeStop,
    input_path: &str,
    permit: Arc<ThreadPermit>,
) -> Result<(), String> {
    let job = Arc::clone(&outcome.job);
    let EncodeStop {
        stalled_timeout,
        abort_timeout,
        shutdown,
    } = stop;

    let mut progress = ((written(&job), 0), Instant::now());
    let started = transcode.start();
    if let Ok(handle) = &started {
        handle.hold_until_exit(permit);
    }
    match started {
        Ok(mut handle) => loop {
            // An MP4 download writes nothing until its encode ends, but decodes all along.
            let now = (written(&job), handle.frames_decoded());
            if now != progress.0 {
                progress = (now, Instant::now());
            }
            let stalled = progress.1.elapsed() >= stalled_timeout;
            if shutdown.is_cancelled() || job.abort.load(Ordering::Acquire) || stalled {
                if let Err(err) = handle.abort_with_timeout(abort_timeout) {
                    tracing::debug!(error = %err, "stopped transcode reported an error");
                }
                if stalled && let Some(cache) = outcome.cache.upgrade() {
                    cache.record_stalled(input_path.to_owned());
                }
                break Err(if stalled {
                    "the transcode stopped making progress".to_string()
                } else {
                    "transcode stopped".to_string()
                });
            }
            if let Some(result) = handle.wait_completion_timeout(ENCODE_POLL_INTERVAL) {
                break result.map_err(|err| err.to_string());
            }
        },
        Err(err) => Err(err.to_string()),
    }
}

struct ReaderGuard {
    job: Arc<Job>,
    abandoned_grace: Duration,
}

impl ReaderGuard {
    /// A reader of `job`, or `None` once it is asked to stop. It is counted under the lock the
    /// abandonment check stops the job under, so it never joins an encode stopped for having none.
    fn new(cache: &TranscodeCache, job: &Arc<Job>) -> Option<Self> {
        let mut readers = job.readers.lock().expect("transcode readers poisoned");
        if job.abort.load(Ordering::Acquire) {
            return None;
        }
        readers.count += 1;
        Some(Self {
            job: Arc::clone(job),
            abandoned_grace: cache.abandoned_grace,
        })
    }
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        let abandoned = {
            let mut readers = self.job.readers.lock().expect("transcode readers poisoned");
            readers.count -= 1;
            if readers.count > 0 {
                return;
            }
            readers.abandoned += 1;
            readers.abandoned
        };
        if !matches!(*self.job.progress.borrow(), Progress::Encoding { .. }) {
            return;
        }
        let job = Arc::clone(&self.job);
        let abort_if_still_abandoned = move || {
            let readers = job.readers.lock().expect("transcode readers poisoned");
            if readers.count == 0 && readers.abandoned == abandoned {
                job.stop();
            }
        };
        let grace = self.abandoned_grace;
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    tokio::time::sleep(grace).await;
                    abort_if_still_abandoned();
                });
            }
            Err(_) => abort_if_still_abandoned(),
        }
    }
}

impl EncodingTranscode {
    /// A reader of `job`, or `None` when it is being stopped: it is about to fail, so a new
    /// request starts afresh instead of reading a truncated file. Its part file stays while its
    /// entry is in the cache, under whose lock this is called.
    fn attach(cache: &TranscodeCache, job: &Arc<Job>) -> io::Result<Option<Self>> {
        let file = File::open(&job.part_path)?;
        Ok(ReaderGuard::new(cache, job).map(|reader| Self {
            file,
            progress: job.progress.subscribe(),
            reader,
        }))
    }

    /// The encode being read, which also names the file it finishes as.
    pub(crate) fn encode(&self) -> EncodeId {
        self.reader.job.encode
    }

    /// Waits until the encode has written something, so a failure to start is reported before a
    /// response commits to success.
    pub(crate) async fn started(&mut self) -> Result<(), TranscodeFailed> {
        loop {
            match &*self.progress.borrow_and_update() {
                Progress::Encoding { written: 0 } => {}
                Progress::Encoding { .. } | Progress::Ready { .. } => return Ok(()),
                Progress::Failed(failure) => return Err(failure.clone()),
            }
            if self.progress.changed().await.is_err() {
                return Err(TranscodeFailed::encode("transcode ended unexpectedly"));
            }
        }
    }

    /// Waits for the encode to finish and hands back the finished file.
    pub(crate) async fn finished(mut self) -> Result<ReadyTranscode, TranscodeFailed> {
        loop {
            match &*self.progress.borrow_and_update() {
                Progress::Encoding { .. } => {}
                Progress::Ready { size } => {
                    return Ok(ReadyTranscode {
                        file: self.file.into(),
                        size: *size,
                        encode: self.reader.job.encode,
                    });
                }
                Progress::Failed(failure) => return Err(failure.clone()),
            }
            if self.progress.changed().await.is_err() {
                return Err(TranscodeFailed::encode("transcode ended unexpectedly"));
            }
        }
    }

    /// The transcode's bytes from the start, as the encode writes them.
    pub(crate) fn into_stream(self) -> impl Stream<Item = io::Result<Bytes>> + Send {
        futures::stream::unfold(Some((self, 0_u64)), |state| async move {
            let (mut this, position) = state?;
            loop {
                let progress = this.progress.borrow_and_update().clone();
                let available = match &progress {
                    Progress::Encoding { written } => *written,
                    Progress::Ready { size } => *size,
                    Progress::Failed(failure) => {
                        return Some((Err(io::Error::other(failure.to_string())), None));
                    }
                };
                if position < available {
                    let len = (available - position).min(READ_CHUNK_SIZE);
                    let job = Arc::clone(&this.reader.job);
                    let mut file = this.file;
                    let read = tokio::task::spawn_blocking(move || {
                        let mut chunk = vec![0; len as usize];
                        let read = {
                            let _reading = job.rewrite.read().expect("transcode cache poisoned");
                            file.read_exact(&mut chunk)
                        };
                        (file, read.map(|()| chunk))
                    })
                    .await;
                    return match read {
                        Ok((file, Ok(chunk))) => {
                            this.file = file;
                            Some((Ok(Bytes::from(chunk)), Some((this, position + len))))
                        }
                        Ok((_, Err(err))) => Some((Err(err), None)),
                        Err(err) => Some((Err(io::Error::other(err)), None)),
                    };
                }
                if matches!(progress, Progress::Ready { .. }) {
                    return None;
                }
                if this.progress.changed().await.is_err() {
                    return Some((Err(io::Error::other("transcode ended unexpectedly")), None));
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::transcoding::{
        capacity::{
            Limits,
            TranscodeCapacity,
        },
        testing::{
            Codec,
            Container,
            Fidelity,
            Length,
            MAX_PRIMING,
            gated_input,
            held_from,
            sweep_wav,
        },
    };
    use lyra_transcode::{
        AudioCodec,
        AudioFormat,
    };
    use tokio::io::AsyncReadExt;

    const LARGE: Budget = Budget {
        ttl: Duration::MAX,
        max_bytes: u64::MAX,
    };

    fn fixture() -> String {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/assets/metadata/integration_track.flac")
            .to_string_lossy()
            .into_owned()
    }

    fn mp3_spec(input_path: String, bitrate_kbps: u32) -> EncodeSpec {
        EncodeSpec {
            input_path,
            start_ms: None,
            end_ms: None,
            extension: "mp3",
            configure: Box::new(move |output| {
                output
                    .audio_format(AudioFormat::Mp3)
                    .codec(AudioCodec::Mp3)
                    .audio_bitrate_kbps(bitrate_kbps)
            }),
            tags: None,
            copy_file: false,
            input_unchanged: Box::new(|| true),
        }
    }

    fn flac_spec(input_path: String) -> EncodeSpec {
        EncodeSpec {
            extension: "flac",
            configure: Box::new(|output| {
                output
                    .audio_format(AudioFormat::Flac)
                    .codec(AudioCodec::Flac)
            }),
            ..mp3_spec(input_path, 128)
        }
    }

    fn dir_entries(dir: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .filter_map(|entry| Some(entry.ok()?.path()))
                    .filter(|path| path.extension().is_none_or(|extension| extension != "wav"))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn start(
        cache: &Arc<TranscodeCache>,
        dir: &Path,
        key: &str,
        spec: EncodeSpec,
    ) -> EncodingTranscode {
        start_with(cache, dir, key, spec, admit)
    }

    fn start_with(
        cache: &Arc<TranscodeCache>,
        dir: &Path,
        key: &str,
        spec: EncodeSpec,
        admit: impl Fn() -> Result<TranscodePermit, Saturated>,
    ) -> EncodingTranscode {
        match cache
            .get_or_start(CacheKey::of(&key), dir, spec, admit)
            .expect("lookup")
        {
            Lookup::Encoding(encoding) => encoding,
            Lookup::Ready(_) => panic!("a new key must start an encode"),
        }
    }

    async fn encode(
        cache: &Arc<TranscodeCache>,
        dir: &Path,
        key: &str,
        spec: EncodeSpec,
    ) -> Result<ReadyTranscode, TranscodeFailed> {
        start(cache, dir, key, spec).finished().await
    }

    async fn read_all(lookup: Lookup) -> io::Result<Vec<u8>> {
        use futures::TryStreamExt;

        match lookup {
            Lookup::Encoding(encoding) => {
                encoding
                    .into_stream()
                    .try_fold(Vec::new(), |mut all, chunk| async move {
                        all.extend_from_slice(&chunk);
                        Ok(all)
                    })
                    .await
            }
            Lookup::Ready(mut ready) => {
                let mut all = Vec::new();
                ready.file.read_to_end(&mut all).await?;
                Ok(all)
            }
        }
    }

    fn test_job(dir: &Path, name: &str) -> anyhow::Result<Arc<Job>> {
        let part_path = dir.join(name);
        std::fs::write(&part_path, b"")?;
        Ok(Arc::new(Job {
            encode: EncodeId::random(),
            part_path,
            progress: watch::Sender::new(Progress::Encoding { written: 0 }),
            readers: Mutex::default(),
            abort: AtomicBool::new(false),
            accounting: Mutex::default(),
            permit: Mutex::new(None),
            permit_changed: Condvar::new(),
            rewrite: RwLock::new(()),
        }))
    }

    /// A reader of `job`, which is running.
    fn attached(cache: &TranscodeCache, job: &Arc<Job>) -> EncodingTranscode {
        EncodingTranscode::attach(cache, job)
            .expect("the part file opens")
            .expect("the encode is running")
    }

    fn admit() -> Result<TranscodePermit, Saturated> {
        Arc::new(TranscodeCapacity::default()).try_acquire(
            Limits {
                global: 0,
                per_user: 0,
            },
            &Caller::User("listener".to_string()),
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_encode_leaves_nothing_behind() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));

        let missing = dir.path().join("missing.flac");
        let result = encode(
            &cache,
            dir.path(),
            "missing",
            mp3_spec(missing.to_string_lossy().into_owned(), 128),
        )
        .await;

        assert!(result.is_err());
        assert!(cache.find_ready(&CacheKey::of(&"missing"))?.is_none());
        assert!(cache.entries().is_empty());
        assert_eq!(cache.encoding_bytes.load(Ordering::Acquire), 0);
        assert_eq!(dir_entries(dir.path()), Vec::<PathBuf>::new());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sweeping_removes_expired_and_least_recently_used_transcodes() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));

        let older = encode(&cache, dir.path(), "older", mp3_spec(fixture(), 96)).await?;
        let newer = encode(&cache, dir.path(), "newer", mp3_spec(fixture(), 128)).await?;
        assert_eq!(dir_entries(dir.path()).len(), 2);

        cache.sweep_with(Budget {
            ttl: Duration::MAX,
            max_bytes: older.size.max(newer.size),
        });
        assert!(cache.find_ready(&CacheKey::of(&"older"))?.is_none());
        assert!(cache.find_ready(&CacheKey::of(&"newer"))?.is_some());
        assert_eq!(dir_entries(dir.path()).len(), 1);

        cache.sweep_with(Budget {
            ttl: Duration::ZERO,
            max_bytes: u64::MAX,
        });
        assert!(cache.entries().is_empty());
        assert_eq!(cache.ready_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(dir_entries(dir.path()), Vec::<PathBuf>::new());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_second_request_joins_the_running_encode() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let (_, wav) = sweep_wav(10);
        let mut input = gated_input(&dir.path().join("shared.wav"), wav, held_from(7));
        let key = CacheKey::of(&"shared");

        let first = start(&cache, dir.path(), "shared", flac_spec(input.path()));
        let joined = cache.get_or_start(key.clone(), dir.path(), flac_spec(input.path()), admit)?;
        assert!(
            matches!(joined, Lookup::Encoding(_)),
            "the held encode is still running, so the second request joins it"
        );
        assert_eq!(
            cache.next_part_id.load(Ordering::Relaxed),
            1,
            "one encode ran"
        );
        input.release();

        let (first, joined) = tokio::join!(read_all(Lookup::Encoding(first)), read_all(joined));
        let (first, joined) = (first?, joined?);
        assert!(!first.is_empty());
        assert_eq!(first, joined);
        let Some(ready) = cache.find_ready(&key)? else {
            panic!("the finished encode is cached");
        };
        assert_eq!(ready.size, first.len() as u64);
        let entries = dir_entries(dir.path());
        assert_eq!(entries.len(), 1, "no part files left: {entries:?}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_transcode_keeps_the_encode_that_wrote_it_and_a_re_encode_is_another()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let key = CacheKey::of(&"named");

        let finished = encode(&cache, dir.path(), "named", mp3_spec(fixture(), 128)).await?;
        let Some(found) = cache.find_ready(&key)? else {
            panic!("the finished encode is cached");
        };
        assert_eq!(found.encode, finished.encode);

        cache.sweep_with(Budget {
            ttl: Duration::ZERO,
            max_bytes: u64::MAX,
        });
        let again = encode(&cache, dir.path(), "named", mp3_spec(fixture(), 128)).await?;
        assert_ne!(
            again.encode, finished.encode,
            "a re-encode is another encode"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn removing_an_evicted_transcode_leaves_its_re_encode() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let key = CacheKey::of(&"evicted");
        encode(&cache, dir.path(), "evicted", mp3_spec(fixture(), 128)).await?;

        // An eviction takes the entry under the lock, and removes its file once it lets go,
        // after a re-encode of the key may have finished.
        let Some(Entry::Ready(evicted)) = cache.entries().remove(&key) else {
            panic!("the finished encode is cached");
        };
        cache.ready_bytes.fetch_sub(evicted.size, Ordering::Relaxed);
        let again = encode(&cache, dir.path(), "evicted", mp3_spec(fixture(), 128)).await?;
        remove_file(&evicted.path);

        let Some(found) = cache.find_ready(&key)? else {
            panic!("the re-encode is still cached");
        };
        assert_eq!(found.encode, again.encode);
        assert_eq!(dir_entries(dir.path()).len(), 1);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_open_transcode_keeps_serving_after_it_is_swept() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let finished = encode(&cache, dir.path(), "swept", mp3_spec(fixture(), 128)).await?;

        let Some(open) = cache.find_ready(&CacheKey::of(&"swept"))? else {
            panic!("finished transcode is cached");
        };
        cache.sweep_with(Budget {
            ttl: Duration::ZERO,
            max_bytes: 0,
        });
        assert_eq!(dir_entries(dir.path()), Vec::<PathBuf>::new());

        let bytes = read_all(Lookup::Ready(open)).await?;
        assert_eq!(bytes.len() as u64, finished.size);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_transcode_larger_than_the_cache_is_served_but_not_kept() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(
            Budget {
                ttl: Duration::MAX,
                max_bytes: 1_000,
            },
            ABANDONED_ENCODE_GRACE,
        ));

        let streamed = read_all(Lookup::Encoding(start(
            &cache,
            dir.path(),
            "huge",
            mp3_spec(fixture(), 128),
        )))
        .await?;
        let downloaded = encode(
            &cache,
            dir.path(),
            "huge-download",
            mp3_spec(fixture(), 128),
        )
        .await?;

        assert!(streamed.len() > 1_000);
        assert_eq!(downloaded.size, streamed.len() as u64);
        assert!(cache.entries().is_empty());
        assert_eq!(cache.encoding_bytes.load(Ordering::Acquire), 0);
        assert_eq!(cache.ready_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(dir_entries(dir.path()), Vec::<PathBuf>::new());
        Ok(())
    }

    #[test]
    fn a_settled_encode_refuses_further_writes() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE);
        let job = test_job(dir.path(), "settled.part")?;
        cache.grow(&job, 10)?;
        cache.release(&job);

        assert!(cache.grow(&job, 10).is_err());
        assert_eq!(cache.encoding_bytes.load(Ordering::Acquire), 0);
        Ok(())
    }

    /// Whichever way writes from an encode thread that outlived its abort interleave with the
    /// encode's end, the running count never dips below what is written, and ends at nothing.
    #[test]
    fn writes_racing_an_encodes_end_leave_nothing_counted() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = TranscodeCache::with_min_free_bytes(0);
        for round in 0..200 {
            let job = test_job(dir.path(), &format!("{round}.part"))?;
            let started = std::sync::Barrier::new(4);
            let writing = AtomicU64::new(2);
            std::thread::scope(|scope| {
                for _ in 0..2 {
                    scope.spawn(|| {
                        started.wait();
                        while cache.grow(&job, 1).is_ok() {}
                        writing.fetch_sub(1, Ordering::AcqRel);
                    });
                }
                scope.spawn(|| {
                    started.wait();
                    while writing.load(Ordering::Acquire) > 0 {
                        let counted = cache.encoding_bytes.load(Ordering::Acquire);
                        assert!(
                            counted < u64::MAX / 2,
                            "round {round}: wrapped to {counted}"
                        );
                    }
                });
                started.wait();
                cache.release(&job);
            });
            assert_eq!(
                cache.encoding_bytes.load(Ordering::Acquire),
                0,
                "round {round}"
            );
        }
        Ok(())
    }

    #[cfg(all(unix, not(target_vendor = "apple")))]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_encode_is_stopped() -> anyhow::Result<()> {
        use rustix::fs::{
            CWD,
            Mode,
        };

        let dir = tempfile::tempdir()?;
        let fifo = dir.path().join("stalled.wav");
        rustix::fs::mkfifoat(CWD, &fifo, Mode::RUSR | Mode::WUSR)?;
        let cache = Arc::new(TranscodeCache::with_stalled_timeout(Duration::from_millis(
            200,
        )));

        let encoding = start(
            &cache,
            dir.path(),
            "stalled",
            mp3_spec(fifo.to_string_lossy().into_owned(), 128),
        );
        let result = tokio::time::timeout(Duration::from_secs(10), encoding.finished()).await?;
        // Unblock the encode's open of the input so its thread can end.
        drop(std::fs::OpenOptions::new().write(true).open(&fifo));

        assert!(
            result.is_err(),
            "a stalled encode fails rather than waiting forever"
        );
        assert!(cache.entries().is_empty());

        let retried = cache.get_or_start(
            CacheKey::of(&"stalled-again"),
            dir.path(),
            mp3_spec(fifo.to_string_lossy().into_owned(), 128),
            admit,
        );
        assert!(
            retried.is_err_and(|err| err.is::<TranscodeUnavailable>()),
            "a stalled source gets no new encode while it cools down"
        );
        encode(&cache, dir.path(), "other", mp3_spec(fixture(), 128)).await?;
        Ok(())
    }

    #[cfg(all(unix, not(target_vendor = "apple")))]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_download_written_only_at_its_end_is_not_stalled_while_it_decodes()
    -> anyhow::Result<()> {
        use rustix::fs::{
            CWD,
            Mode,
        };

        let dir = tempfile::tempdir()?;
        let fifo = dir.path().join("slow.wav");
        rustix::fs::mkfifoat(CWD, &fifo, Mode::RUSR | Mode::WUSR)?;
        let cache = Arc::new(TranscodeCache::with_stalled_timeout(Duration::from_millis(
            400,
        )));
        // Half a second of mono audio arrives every 100 ms, for 1.5 s; an M4A writes nothing
        // until its encode ends.
        let rate = 44_100_u32;
        let chunk = vec![0_u8; rate as usize];
        let chunks = 15_u32;
        let feeder = {
            let fifo = fifo.clone();
            std::thread::spawn(move || -> io::Result<()> {
                let mut pipe = std::fs::OpenOptions::new().write(true).open(fifo)?;
                let data_len = chunks * rate;
                let mut header = b"RIFF".to_vec();
                header.extend((36 + data_len).to_le_bytes());
                header.extend(b"WAVEfmt ");
                header.extend(16_u32.to_le_bytes());
                header.extend(1_u16.to_le_bytes());
                header.extend(1_u16.to_le_bytes());
                header.extend(rate.to_le_bytes());
                header.extend((rate * 2).to_le_bytes());
                header.extend(2_u16.to_le_bytes());
                header.extend(16_u16.to_le_bytes());
                header.extend(b"data");
                header.extend(data_len.to_le_bytes());
                pipe.write_all(&header)?;
                for _ in 0..chunks {
                    pipe.write_all(&chunk)?;
                    std::thread::sleep(Duration::from_millis(100));
                }
                Ok(())
            })
        };
        let spec = EncodeSpec {
            input_path: fifo.to_string_lossy().into_owned(),
            start_ms: None,
            end_ms: None,
            extension: "m4a",
            configure: Box::new(|output| {
                output
                    .audio_format(AudioFormat::M4a)
                    .codec(AudioCodec::Alac)
            }),
            tags: None,
            copy_file: false,
            input_unchanged: Box::new(|| true),
        };

        let encoding = start(&cache, dir.path(), "slow", spec);
        let result = tokio::time::timeout(Duration::from_secs(10), encoding.finished()).await?;
        feeder.join().expect("feeder")?;

        assert!(result.is_ok(), "{:?}", result.err());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_encode_starts_on_a_nearly_full_disk() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let roomy = Arc::new(TranscodeCache::with_min_free_bytes(0));
        encode(&roomy, dir.path(), "cached", mp3_spec(fixture(), 128)).await?;
        let full = Arc::new(TranscodeCache {
            entries: Mutex::new(std::mem::take(&mut *roomy.entries())),
            ready_bytes: AtomicU64::new(roomy.ready_bytes.load(Ordering::Relaxed)),
            ..TranscodeCache::with_min_free_bytes(u64::MAX)
        });

        let refused = full.get_or_start(
            CacheKey::of(&"new"),
            dir.path(),
            mp3_spec(fixture(), 96),
            admit,
        );
        assert!(refused.is_err_and(|err| err.is::<TranscodeUnavailable>()));
        assert!(
            full.find_ready(&CacheKey::of(&"cached"))?.is_some(),
            "finished transcodes are still served"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_running_encode_stops_once_the_disk_runs_low() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let roomy = Arc::new(TranscodeCache::with_min_free_bytes(0));
        encode(&roomy, dir.path(), "cached", mp3_spec(fixture(), 128)).await?;
        let full = Arc::new(TranscodeCache {
            entries: Mutex::new(std::mem::take(&mut *roomy.entries())),
            ready_bytes: AtomicU64::new(roomy.ready_bytes.load(Ordering::Relaxed)),
            ..TranscodeCache::with_min_free_bytes(u64::MAX)
        });
        let job = test_job(dir.path(), "growing.part")?;

        full.grow(&job, FREE_SPACE_CHECK_BYTES - 1)?;
        let refused = full
            .grow(&job, 1)
            .expect_err("the disk is too full to keep writing");

        assert_eq!(refused.kind(), io::ErrorKind::StorageFull);
        assert!(
            full.find_ready(&CacheKey::of(&"cached"))?.is_none(),
            "finished transcodes are evicted to make room first"
        );
        assert_eq!(full.ready_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(
            dir_entries(dir.path()),
            vec![dir.path().join("growing.part")]
        );

        full.fail(
            &CacheKey::of(&"growing"),
            &job,
            TranscodeFailed::encode("the disk is full"),
        );
        assert_eq!(full.encoding_bytes.load(Ordering::Acquire), 0);
        assert_eq!(dir_entries(dir.path()), Vec::<PathBuf>::new());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_encode_already_too_large_to_keep_evicts_nothing() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let small = {
            let probe = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
            let probe_dir = tempfile::tempdir()?;
            encode(&probe, probe_dir.path(), "probe", mp3_spec(fixture(), 128))
                .await?
                .size
        };
        let cache = Arc::new(TranscodeCache::with_budget(
            Budget {
                ttl: Duration::MAX,
                max_bytes: small * 2,
            },
            ABANDONED_ENCODE_GRACE,
        ));
        encode(&cache, dir.path(), "small", mp3_spec(fixture(), 128)).await?;
        let job = test_job(dir.path(), "large.part")?;

        cache.grow(&job, small * 2 + 1)?;
        cache.grow(&job, small)?;

        assert!(
            cache.find_ready(&CacheKey::of(&"small"))?.is_some(),
            "an encode that will not be kept does not evict the transcodes that are"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn running_encodes_evict_finished_ones_to_fit() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let size = {
            let probe = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
            let probe_dir = tempfile::tempdir()?;
            encode(&probe, probe_dir.path(), "probe", mp3_spec(fixture(), 128))
                .await?
                .size
        };
        let cache = Arc::new(TranscodeCache::with_budget(
            Budget {
                ttl: Duration::MAX,
                max_bytes: size + size / 2,
            },
            ABANDONED_ENCODE_GRACE,
        ));

        encode(&cache, dir.path(), "first", mp3_spec(fixture(), 128)).await?;
        encode(&cache, dir.path(), "second", mp3_spec(fixture(), 128)).await?;

        assert!(cache.find_ready(&CacheKey::of(&"first"))?.is_none());
        assert!(cache.find_ready(&CacheKey::of(&"second"))?.is_some());
        assert_eq!(cache.ready_bytes.load(Ordering::Relaxed), size);
        assert_eq!(dir_entries(dir.path()).len(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn an_encode_left_by_its_readers_and_waiters_stops_after_a_grace() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE);
        let capacity = Arc::new(TranscodeCapacity::default());
        let running = |name: &str| -> anyhow::Result<Arc<Job>> {
            let job = test_job(dir.path(), name)?;
            *job.permit.lock().expect("permit") = Some(capacity.try_acquire(
                Limits {
                    global: 0,
                    per_user: 0,
                },
                &user("listener"),
            )?);
            Ok(job)
        };
        let stopped = |job: &Job| job.abort.load(Ordering::Acquire);

        let followed = running("followed")?;
        drop(attached(&cache, &followed));
        let waited = running("waited")?;
        {
            let mut waiting = std::pin::pin!(attached(&cache, &waited).finished());
            assert!(futures::poll!(waiting.as_mut()).is_pending());
        }
        let returned = running("returned")?;
        drop(attached(&cache, &returned));
        tokio::task::yield_now().await;

        tokio::time::advance(ABANDONED_ENCODE_GRACE - Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        let reader = attached(&cache, &returned);
        for job in [&followed, &waited, &returned] {
            assert!(!stopped(job), "{}", job.part_path.display());
        }

        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(stopped(&followed));
        assert!(
            stopped(&waited),
            "a request that gave up waiting holds the encode no longer than a reader"
        );
        assert!(!stopped(&returned), "a reader that came back keeps it");

        drop(reader);
        tokio::task::yield_now().await;
        tokio::time::advance(ABANDONED_ENCODE_GRACE).await;
        tokio::task::yield_now().await;
        assert!(stopped(&returned));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn looking_for_a_finished_transcode_leaves_an_abandoned_encode_to_its_grace()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let key = CacheKey::of(&"abandoned");
        let job = test_job(dir.path(), "abandoned.part")?;
        cache
            .entries()
            .insert(key.clone(), Entry::Encoding(Arc::clone(&job)));
        drop(attached(&cache, &job));
        tokio::task::yield_now().await;

        tokio::time::advance(ABANDONED_ENCODE_GRACE - Duration::from_millis(1)).await;
        assert!(cache.find_ready(&key)?.is_none());
        tokio::task::yield_now().await;
        assert!(!job.abort.load(Ordering::Acquire));

        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(
            job.abort.load(Ordering::Acquire),
            "a HEAD request doesn't keep the encode running"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_request_for_a_stopping_encode_starts_a_new_one() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let stopping = test_job(dir.path(), "stopping.part")?;
        stopping.abort.store(true, Ordering::Release);
        cache
            .entries()
            .insert(CacheKey::of(&"key"), Entry::Encoding(Arc::clone(&stopping)));
        assert!(EncodingTranscode::attach(&cache, &stopping)?.is_none());
        {
            let readers = stopping.readers.lock().expect("readers");
            assert_eq!(
                (readers.count, readers.abandoned),
                (0, 0),
                "a refused reader was never counted"
            );
        }

        let bytes = read_all(Lookup::Encoding(start(
            &cache,
            dir.path(),
            "key",
            mp3_spec(fixture(), 128),
        )))
        .await?;

        assert!(!bytes.is_empty());
        assert!(cache.find_ready(&CacheKey::of(&"key"))?.is_some());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_that_stops_reading_holds_up_no_rewrite() -> anyhow::Result<()> {
        use futures::StreamExt;

        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let job = test_job(dir.path(), "stalled.part")?;
        std::fs::write(&job.part_path, [0; 16])?;
        job.progress
            .send_replace(Progress::Encoding { written: 16 });
        let mut stream = Box::pin(attached(&cache, &job).into_stream());

        // The reader starts a read, then is never polled again.
        let _ = futures::poll!(stream.next());
        let rewrite = tokio::task::spawn_blocking(move || {
            drop(job.rewrite.write().expect("transcode cache poisoned"));
        });

        tokio::time::timeout(Duration::from_secs(5), rewrite).await??;
        drop(stream);
        Ok(())
    }

    #[tokio::test]
    async fn an_encode_that_never_settles_fails_its_readers() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let job = test_job(dir.path(), "crashed.part")?;
        let key = CacheKey::of(&"crashed");
        cache
            .entries()
            .insert(key.clone(), Entry::Encoding(Arc::clone(&job)));
        let reader = attached(&cache, &job);

        drop(EncodeOutcome {
            cache: Arc::downgrade(&cache),
            key,
            job,
            settled: false,
        });

        assert!(reader.finished().await.is_err());
        assert!(cache.entries().is_empty());
        assert_eq!(dir_entries(dir.path()), Vec::<PathBuf>::new());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_encode_of_a_changed_input_fails_its_readers() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let changed = || EncodeSpec {
            input_unchanged: Box::new(|| false),
            ..mp3_spec(fixture(), 128)
        };

        let waited = encode(&cache, dir.path(), "changed", changed()).await;
        assert!(
            matches!(waited, Err(TranscodeFailed::SourceChanged)),
            "a reader waiting for the file gets no transcode"
        );
        let followed = read_all(Lookup::Encoding(start(
            &cache,
            dir.path(),
            "changed",
            changed(),
        )))
        .await;
        assert!(
            followed.is_err(),
            "a reader following the encode sees it fail"
        );
        assert!(cache.entries().is_empty());
        assert_eq!(dir_entries(dir.path()), Vec::<PathBuf>::new());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_encode_of_a_changed_input_fails_as_changed() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let missing = dir
            .path()
            .join("missing.wav")
            .to_string_lossy()
            .into_owned();
        let spec = |unchanged: bool| EncodeSpec {
            input_unchanged: Box::new(move || unchanged),
            ..mp3_spec(missing.clone(), 128)
        };

        let changed = encode(&cache, dir.path(), "changed", spec(false)).await;
        assert!(matches!(changed, Err(TranscodeFailed::SourceChanged)));
        let failed = encode(&cache, dir.path(), "failed", spec(true)).await;
        assert!(matches!(failed, Err(TranscodeFailed::Encode(_))));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_encode_holds_its_permit_only_while_it_runs() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let capacity = Arc::new(TranscodeCapacity::default());
        let one = Limits {
            global: 1,
            per_user: 0,
        };
        let (_, wav) = sweep_wav(10);
        let mut input = gated_input(&dir.path().join("running.wav"), wav, held_from(7));

        let running = cache.get_or_start(
            CacheKey::of(&"running"),
            dir.path(),
            flac_spec(input.path()),
            || capacity.try_acquire(one, &Caller::User("listener".to_string())),
        )?;
        let refused = cache.get_or_start(
            CacheKey::of(&"refused"),
            dir.path(),
            mp3_spec(fixture(), 128),
            || capacity.try_acquire(one, &Caller::User("listener".to_string())),
        );
        assert!(refused.is_err_and(|err| err.is::<Saturated>()));
        assert!(cache.find_ready(&CacheKey::of(&"refused"))?.is_none());

        let Lookup::Encoding(running) = running else {
            panic!("a new key starts an encode");
        };
        input.release();
        running.finished().await?;
        drop(capacity.try_acquire(one, &Caller::User("listener".to_string()))?);

        let failed = cache.get_or_start(
            CacheKey::of(&"failed"),
            dir.path(),
            mp3_spec(
                dir.path().join("missing").to_string_lossy().into_owned(),
                128,
            ),
            || capacity.try_acquire(one, &Caller::User("listener".to_string())),
        )?;
        let Lookup::Encoding(failed) = failed else {
            panic!("a new key starts an encode");
        };
        assert!(failed.finished().await.is_err());
        drop(capacity.try_acquire(one, &Caller::User("listener".to_string()))?);
        Ok(())
    }

    type StreamedOutput = (
        AudioFormat,
        AudioCodec,
        Container,
        Codec,
        u32,
        Length,
        Fidelity,
    );

    /// Checks that what a stream of each output reads as it is written decodes as the kept
    /// transcode, and as the input.
    async fn check_streamed(outputs: &[StreamedOutput]) -> anyhow::Result<()> {
        use futures::StreamExt;

        use crate::services::transcoding::testing::{
            assert_audio,
            decode,
            read,
        };

        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let (input, wav) = sweep_wav(10);
        for &(format, codec, container, probed_codec, rate, length, fidelity) in outputs {
            let key = format!("{format:?}-{codec:?}");
            let fifo = dir.path().join(format!("{key}.wav"));
            // Enough audio for the encode to start writing before it waits for the rest.
            let release = gated_input(&fifo, wav.clone(), held_from(7));
            let spec = EncodeSpec {
                extension: format.extension(),
                configure: Box::new(move |output| {
                    output.streaming().audio_format(format).codec(codec)
                }),
                ..mp3_spec(fifo.to_string_lossy().into_owned(), 128)
            };
            let mut encoding = start(&cache, dir.path(), &key, spec);
            tokio::time::timeout(Duration::from_secs(30), encoding.started()).await??;
            let job = Arc::clone(&encoding.reader.job);
            let mut stream = Box::pin(encoding.into_stream());
            let mut streamed = tokio::time::timeout(Duration::from_secs(30), stream.next())
                .await?
                .expect("the stream has a first chunk")?
                .to_vec();
            assert!(
                matches!(*job.progress.borrow(), Progress::Encoding { .. }),
                "{key}: the encode waits for the rest of its input"
            );

            drop(release);
            while let Some(chunk) =
                tokio::time::timeout(Duration::from_secs(30), stream.next()).await?
            {
                streamed.extend_from_slice(&chunk?);
            }
            let mut kept = Vec::new();
            cache
                .find_ready(&CacheKey::of(&key))?
                .expect("the transcode is kept")
                .file
                .read_to_end(&mut kept)
                .await?;
            let streamed_path = dir.path().join(format!("{key}-streamed"));
            std::fs::write(&streamed_path, &streamed)?;
            let kept_path = dir.path().join(format!("{key}-kept"));
            std::fs::write(&kept_path, &kept)?;

            let (probed, kept) = read(&kept_path, None);
            assert_eq!(
                (
                    probed.container,
                    probed.codec,
                    probed.sample_rate,
                    probed.channels
                ),
                (container, probed_codec, rate, 2),
                "{key}"
            );
            assert_audio(
                &key,
                &kept,
                &input,
                (0, input.clip.frames),
                length,
                fidelity,
            );
            let streamed = decode(&streamed_path, None);
            assert!(
                streamed.samples == kept.samples,
                "{key}: what was read as it was written decodes to {} frames, the kept \
                 transcode to {}",
                streamed.frames(),
                kept.frames()
            );
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_stream_reads_as_it_is_written_decodes_as_the_kept_transcode()
    -> anyhow::Result<()> {
        check_streamed(&[
            (
                AudioFormat::Mp3,
                AudioCodec::Mp3,
                Container::Mp3,
                Codec::Mp3,
                44_100,
                Length::Padded(MAX_PRIMING),
                Fidelity::Lossy(25.0),
            ),
            (
                AudioFormat::Flac,
                AudioCodec::Flac,
                Container::Flac,
                Codec::Flac,
                44_100,
                Length::Exact,
                Fidelity::Exact(16),
            ),
            (
                AudioFormat::Wav,
                AudioCodec::PcmS16Le,
                Container::Wav,
                Codec::PcmS16Le,
                44_100,
                Length::Exact,
                Fidelity::Exact(16),
            ),
            (
                AudioFormat::Opus,
                AudioCodec::Opus,
                Container::Ogg,
                Codec::Opus,
                48_000,
                Length::Exact,
                Fidelity::Lossy(30.0),
            ),
            (
                AudioFormat::Aac,
                AudioCodec::Aac,
                Container::Adts,
                Codec::Aac,
                44_100,
                Length::Padded(MAX_PRIMING),
                Fidelity::Lossy(30.0),
            ),
            (
                AudioFormat::M4a,
                AudioCodec::Aac,
                Container::Mp4,
                Codec::Aac,
                44_100,
                Length::Padded(0),
                Fidelity::Lossy(30.0),
            ),
            (
                AudioFormat::M4a,
                AudioCodec::Alac,
                Container::Mp4,
                Codec::Alac,
                44_100,
                Length::Exact,
                Fidelity::Exact(16),
            ),
        ])
        .await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_stream_reads_of_vorbis_decodes_as_the_kept_transcode() -> anyhow::Result<()> {
        check_streamed(&[(
            AudioFormat::Ogg,
            AudioCodec::Vorbis,
            Container::Ogg,
            Codec::Vorbis,
            44_100,
            Length::Exact,
            Fidelity::Lossy(30.0),
        )])
        .await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_encode_whose_write_fails_ends_and_leaves_nothing_behind() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let capacity = Arc::new(TranscodeCapacity::default());
        let one = Limits {
            global: 1,
            per_user: 0,
        };
        let (_, wav) = sweep_wav(10);
        let fifo = dir.path().join("failing.wav");
        // Enough audio for the encode to start writing before it waits for the rest.
        let release = gated_input(&fifo, wav, held_from(7));
        let mut encoding = start_with(
            &cache,
            dir.path(),
            "failing",
            flac_spec(fifo.to_string_lossy().into_owned()),
            || capacity.try_acquire(one, &Caller::User("listener".to_string())),
        );
        tokio::time::timeout(Duration::from_secs(30), encoding.started()).await??;
        let job = Arc::clone(&encoding.reader.job);
        assert!(matches!(*job.progress.borrow(), Progress::Encoding { .. }));

        // The cache refuses every write that grows the file from here on.
        job.accounting.lock().expect("accounting").settled = true;
        drop(release);

        let result = tokio::time::timeout(Duration::from_secs(30), encoding.finished()).await?;
        assert!(result.is_err(), "the encode fails once a write does");
        assert!(cache.entries().is_empty());
        assert!(!job.part_path.exists());
        assert_eq!(cache.encoding_bytes.load(Ordering::Acquire), 0);
        drop(capacity.try_acquire(one, &Caller::User("listener".to_string()))?);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_encode_stuck_past_its_abort_keeps_its_permit_until_its_thread_exits()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache {
            abort_timeout: Duration::ZERO,
            ..TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE)
        });
        let capacity = Arc::new(TranscodeCapacity::default());
        let one = Limits {
            global: 1,
            per_user: 0,
        };
        let acquire = || capacity.try_acquire(one, &user("listener"));
        // Held after its header, so the encode's thread waits on a read that sees no abort.
        let (_, wav) = sweep_wav(1);
        let mut input = gated_input(&dir.path().join("stuck.wav"), wav, held_from(0));
        let Lookup::Encoding(stuck) = cache.get_or_start(
            CacheKey::of(&"stuck"),
            dir.path(),
            flac_spec(input.path()),
            acquire,
        )?
        else {
            panic!("a new key starts an encode");
        };
        input.opened().await;
        let job = Arc::clone(&stuck.reader.job);

        job.stop();

        assert!(
            stuck.finished().await.is_err(),
            "its readers learn it failed"
        );
        assert!(acquire().is_err(), "its permit still counts");
        input.release();
        let exited = tokio::task::spawn_blocking(move || {
            job.wait_for_permit_release(Duration::from_secs(60))
        });
        assert!(exited.await?, "its permit goes once its thread exits");
        drop(acquire()?);
        Ok(())
    }

    /// Holds `job`'s permit as its encode's thread would, giving it up once the encode is asked
    /// to stop.
    fn exits_once_stopped(job: &Arc<Job>) {
        let job = Arc::clone(job);
        std::thread::spawn(move || {
            let permit = job.permit.lock().expect("permit");
            let permit = job
                .permit_changed
                .wait_while(permit, |_| !job.abort.load(Ordering::Acquire))
                .expect("permit");
            drop(permit);
            job.release_permit();
        });
    }

    /// A running encode of `key` charged to `caller`, with `written` bytes so far, whose waiting
    /// request has gone. Its grace, in `cache`, is to outlast the test.
    fn left_behind(
        cache: &Arc<TranscodeCache>,
        dir: &Path,
        key: &str,
        permit: TranscodePermit,
        written: u64,
    ) -> anyhow::Result<Arc<Job>> {
        let job = test_job(dir, &format!("{key}.part"))?;
        *job.permit.lock().expect("permit") = Some(permit);
        job.progress.send_replace(Progress::Encoding { written });
        cache
            .entries()
            .insert(CacheKey::of(&key), Entry::Encoding(Arc::clone(&job)));
        drop(attached(cache, &job));
        Ok(job)
    }

    fn user(name: &str) -> Caller {
        Caller::User(name.to_string())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_caller_out_of_slots_stops_its_own_unread_encode_with_the_least_written()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, Duration::MAX));
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = Limits {
            global: 0,
            per_user: 3,
        };
        let acquire = || capacity.try_acquire(limits, &user("amy"));
        let further = left_behind(&cache, dir.path(), "further", acquire()?, 200)?;
        let least = left_behind(&cache, dir.path(), "least", acquire()?, 10)?;
        let middle = left_behind(&cache, dir.path(), "middle", acquire()?, 100)?;
        for job in [&further, &least, &middle] {
            exits_once_stopped(job);
        }

        let next = cache.get_or_start(
            CacheKey::of(&"next"),
            dir.path(),
            mp3_spec(fixture(), 128),
            acquire,
        )?;

        assert!(least.abort.load(Ordering::Acquire));
        assert!(least.permit.lock().expect("permit").is_none());
        for kept in [&further, &middle] {
            assert!(!kept.abort.load(Ordering::Acquire));
            assert!(kept.permit.lock().expect("permit").is_some());
        }
        let Lookup::Encoding(next) = next else {
            panic!("a new key starts an encode");
        };
        next.finished().await?;
        further.stop();
        middle.stop();
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn encodes_still_read_or_charged_to_others_are_never_stopped_for_room()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, Duration::MAX));
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = Limits {
            global: 0,
            per_user: 1,
        };
        let read = left_behind(
            &cache,
            dir.path(),
            "read",
            capacity.try_acquire(limits, &user("amy"))?,
            0,
        )?;
        let reader = attached(&cache, &read);
        let others = left_behind(
            &cache,
            dir.path(),
            "others",
            capacity.try_acquire(limits, &user("bob"))?,
            0,
        )?;

        let refused = cache.get_or_start(
            CacheKey::of(&"next"),
            dir.path(),
            mp3_spec(fixture(), 128),
            || capacity.try_acquire(limits, &user("amy")),
        );

        assert!(refused.is_err_and(|err| err.is::<Saturated>()));
        assert!(!read.abort.load(Ordering::Acquire));
        assert!(!others.abort.load(Ordering::Acquire));
        drop(reader);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_global_limit_stops_no_unread_encode() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, Duration::MAX));
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = Limits {
            global: 1,
            per_user: 0,
        };
        let unread = left_behind(
            &cache,
            dir.path(),
            "unread",
            capacity.try_acquire(limits, &user("amy"))?,
            0,
        )?;

        let refused = cache.get_or_start(
            CacheKey::of(&"next"),
            dir.path(),
            mp3_spec(fixture(), 128),
            || capacity.try_acquire(limits, &user("amy")),
        );

        assert!(refused.is_err_and(|err| err.is::<Saturated>()));
        assert!(!unread.abort.load(Ordering::Acquire));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stopped_unread_encode_is_cleaned_up_like_an_abandoned_one() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache {
            abort_timeout: Duration::from_secs(60),
            ..TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE)
        });
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = Limits {
            global: 0,
            per_user: 1,
        };
        let acquire = move || capacity.try_acquire(limits, &user("amy"));
        let (_, wav) = sweep_wav(10);
        let mut input = gated_input(&dir.path().join("waited.wav"), wav, held_from(7));
        let waiting = start_with(
            &cache,
            dir.path(),
            "waited",
            flac_spec(input.path()),
            acquire.clone(),
        );
        let waited = Arc::clone(&waiting.reader.job);
        drop(waiting);

        let next = tokio::task::spawn_blocking({
            let (cache, dir) = (Arc::clone(&cache), dir.path().to_path_buf());
            move || start_with(&cache, &dir, "next", mp3_spec(fixture(), 128), acquire)
        });
        let stopping = Arc::clone(&waited);
        tokio::task::spawn_blocking(move || {
            let permit = stopping.permit.lock().expect("permit");
            drop(
                stopping
                    .permit_changed
                    .wait_while(permit, |_| !stopping.abort.load(Ordering::Acquire))
                    .expect("permit"),
            );
        })
        .await?;

        // The held encode is stopped for the next one, which starts once it has exited.
        assert!(!next.is_finished());
        input.release();
        next.await?.finished().await?;
        let mut progress = waited.progress.subscribe();
        tokio::time::timeout(
            Duration::from_secs(10),
            progress.wait_for(|progress| matches!(progress, Progress::Failed(_))),
        )
        .await??;
        assert!(cache.find_ready(&CacheKey::of(&"waited"))?.is_none());
        assert!(!waited.part_path.exists());
        assert_eq!(cache.encoding_bytes.load(Ordering::Acquire), 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_encode_a_request_waits_on_is_never_stopped_for_room() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Arc::new(TranscodeCache::with_budget(LARGE, ABANDONED_ENCODE_GRACE));
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = Limits {
            global: 0,
            per_user: 1,
        };
        let acquire = || capacity.try_acquire(limits, &user("amy"));
        let (_, wav) = sweep_wav(10);
        let mut input = gated_input(&dir.path().join("waited.wav"), wav, held_from(7));
        let waiting = start_with(
            &cache,
            dir.path(),
            "waited",
            flac_spec(input.path()),
            acquire,
        );
        let waited = Arc::clone(&waiting.reader.job);
        let mut finished = std::pin::pin!(waiting.finished());
        assert!(futures::poll!(finished.as_mut()).is_pending());

        let refused = cache.get_or_start(
            CacheKey::of(&"next"),
            dir.path(),
            mp3_spec(fixture(), 128),
            acquire,
        );

        assert!(refused.is_err_and(|err| err.is::<Saturated>()));
        assert!(!waited.abort.load(Ordering::Acquire));
        input.release();
        tokio::time::timeout(Duration::from_secs(60), finished).await??;
        Ok(())
    }
}
