// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use base64::{
    Engine,
    alphabet,
    engine::{
        GeneralPurpose,
        general_purpose,
    },
};
use lyra_transcode::Transcode;
use rand::{
    Rng,
    rand_core::UnwrapErr,
    rngs::SysRng,
};
use std::{
    collections::{
        HashMap,
        HashSet,
    },
    future::Future,
    io::ErrorKind,
    path::{
        Path as FsPath,
        PathBuf,
    },
    sync::{
        Arc,
        LazyLock,
        atomic::{
            AtomicUsize,
            Ordering,
        },
    },
    time::{
        Duration,
        Instant,
    },
};
use tokio::{
    sync::{
        Mutex,
        Notify,
        RwLock,
        watch,
    },
    task::JoinHandle,
};
use tokio_util::{
    sync::CancellationToken,
    task::TaskTracker,
};

use super::HlsError;
use super::codec::{
    HlsCodecProfile,
    HlsOutputConfig,
    build_hls_output,
};
use super::driver::{
    DRIVER_STOP_TIMEOUT,
    HlsEncode,
    Restarts,
    StartEncode,
    drive_hls_encode,
};
use super::pace::{
    Demand,
    Pace,
};
use super::progress::{
    EncodeState,
    HlsProgress,
};
use crate::services::{
    auth::caller::Caller,
    playback_sources::SourceVersion,
    transcoding::capacity::{
        TranscodePermit,
        acquire_for_new_job,
    },
};

pub(crate) const HLS_JOB_TEMP_DIR_PREFIX: &str = "lyra-hls-job-";

type HlsSessions = Arc<RwLock<HashMap<String, HlsSession>>>;
type HlsJobs = Arc<RwLock<HashMap<HlsJobKey, HlsJob>>>;
type HlsJobWaiters = Arc<Mutex<HashMap<HlsJobKey, Arc<Notify>>>>;

pub(crate) static HLS_SESSIONS: LazyLock<HlsSessions> =
    LazyLock::new(|| Arc::new(RwLock::new(HashMap::new())));
pub(crate) static HLS_JOBS: LazyLock<HlsJobs> =
    LazyLock::new(|| Arc::new(RwLock::new(HashMap::new())));
pub(crate) static HLS_JOB_CREATING: LazyLock<HlsJobWaiters> =
    LazyLock::new(|| Arc::new(Mutex::new(HashMap::new())));
/// Wakes the requests waiting for a permit to create a job as the creation of any job ends: it may
/// be theirs.
static CREATION_ENDED: Notify = Notify::const_new();

#[derive(Clone)]
pub(crate) struct HlsSession {
    pub(crate) playlist_segment_count: u64,
    pub(crate) job_key: HlsJobKey,
    pub(crate) holder: HlsSessionHolder,
    /// Whom the encodes the session asks for are charged to.
    pub(crate) caller: Caller,
    pub(crate) activity: Arc<SessionActivity>,
}

/// When a session was last used, and how many segment requests are using it now.
#[derive(Debug)]
pub(crate) struct SessionActivity {
    last_access: std::sync::Mutex<Instant>,
    in_use: AtomicUsize,
}

impl SessionActivity {
    pub(crate) fn since(last_access: Instant) -> Arc<Self> {
        Arc::new(Self {
            last_access: std::sync::Mutex::new(last_access),
            in_use: AtomicUsize::new(0),
        })
    }

    pub(crate) fn last_access(&self) -> Instant {
        *self
            .last_access
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    fn touch(&self) {
        *self
            .last_access
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Instant::now();
    }

    /// Whether the session went unused for `ttl` before `now`, with no request using it.
    pub(crate) fn is_stale(&self, now: Instant, ttl: Duration) -> bool {
        self.in_use.load(Ordering::Acquire) == 0
            && now.saturating_duration_since(self.last_access()) >= ttl
    }

    /// Marks the session used by a request until the returned guard drops, and as accessed when
    /// the request begins and when it ends. Call it while holding [`HLS_SESSIONS`] with the
    /// session in it, so cleanup, which removes stale sessions under the write lock, sees it.
    pub(crate) fn begin_use(self: &Arc<Self>) -> SessionUse {
        self.in_use.fetch_add(1, Ordering::AcqRel);
        self.touch();
        SessionUse(Arc::clone(self))
    }
}

/// A request using a session, which keeps cleanup from removing the session, and with it the
/// session's job, however long the request waits for a segment.
pub(crate) struct SessionUse(Arc<SessionActivity>);

impl Drop for SessionUse {
    fn drop(&mut self) {
        self.0.touch();
        self.0.in_use.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Who an HLS session was created for. Segments are only served while they still may be.
#[derive(Clone, Debug)]
pub(crate) enum HlsSessionHolder {
    Credential(crate::services::auth::CredentialHolder),
    /// A public plugin route, which serves anyone.
    Public,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct HlsJobKey {
    track_public_id: String,
    source: SourceVersion,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
    output: HlsOutputConfig,
}

pub(crate) struct HlsJob {
    pub(crate) dir_path: PathBuf,
    /// What the job's encode has completed and whether it still runs, which segment requests
    /// wait on.
    pub(crate) progress: watch::Sender<HlsProgress>,
    /// What segment requests ask of the job's encode.
    pub(crate) demand: Demand,
    /// Stops the job's driver, and with it the encode.
    stop: CancellationToken,
    driver: Option<JoinHandle<()>>,
    pub(crate) session_ids: HashSet<String>,
    pub(crate) idle_since: Option<Instant>,
}

impl HlsJob {
    fn failed(&self) -> bool {
        self.progress.borrow().state == EncodeState::Failed
    }
}

pub(crate) fn generate_hls_session_id() -> String {
    let mut bytes = [0u8; 16];
    UnwrapErr(SysRng).fill_bytes(&mut bytes);

    let base = GeneralPurpose::new(&alphabet::URL_SAFE, general_purpose::NO_PAD);
    base.encode(bytes)
}

impl HlsJobKey {
    pub(crate) fn new(
        track_public_id: String,
        source: SourceVersion,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
        output: HlsOutputConfig,
    ) -> Self {
        Self {
            track_public_id,
            source,
            start_ms,
            end_ms,
            output,
        }
    }

    pub(crate) fn track_public_id(&self) -> &str {
        &self.track_public_id
    }

    pub(crate) fn profile(&self) -> HlsCodecProfile {
        self.output.profile
    }
}

pub(crate) async fn cleanup_hls_dir(dir_path: &FsPath) {
    if let Err(err) = tokio::fs::remove_dir_all(dir_path).await
        && err.kind() != ErrorKind::NotFound
    {
        tracing::warn!(
            path = %dir_path.display(),
            error = %err,
            "failed to clean up HLS temp directory"
        );
    }
}

/// The tasks that hold jobs outside the registry, registering them or stopping their drivers and
/// removing their files, which the server's shutdown waits for.
static HLS_JOB_TASKS: LazyLock<TaskTracker> = LazyLock::new(TaskTracker::new);

/// Takes `jobs`, already out of the registry, out of service. Before it returns, it wakes the
/// requests waiting on them and tells their encodes to stop; stopping their drivers and removing
/// their files runs in a task of its own, which the returned future waits for and which runs to
/// the end whether or not that future is awaited, so a cancelled caller leaves nothing behind.
/// Call it under the registry guard that took the jobs out: the server's shutdown drains the
/// registry under that guard and then waits for these tasks, so one started after the guard is
/// let go could outlive the drain.
pub(crate) fn teardown_hls_jobs(
    jobs: impl IntoIterator<Item = HlsJob>,
) -> impl Future<Output = ()> + Send + 'static {
    let teardown = stop_hls_jobs(jobs);
    async move {
        if let Err(err) = teardown.await {
            tracing::warn!(error = %err, "HLS job teardown failed");
        }
    }
}

/// [`teardown_hls_jobs`], returning its task.
fn stop_hls_jobs(jobs: impl IntoIterator<Item = HlsJob>) -> JoinHandle<Vec<()>> {
    let stopping = jobs
        .into_iter()
        .map(|job| {
            job.progress
                .send_modify(|progress| progress.state = EncodeState::TornDown);
            job.stop.cancel();
            stop_hls_job(job.driver, job.dir_path)
        })
        .collect::<Vec<_>>();
    HLS_JOB_TASKS.spawn(futures::future::join_all(stopping))
}

async fn stop_hls_job(driver: Option<JoinHandle<()>>, dir_path: PathBuf) {
    if let Some(mut driver) = driver {
        match tokio::time::timeout(DRIVER_STOP_TIMEOUT, &mut driver).await {
            Ok(Err(err)) if !err.is_cancelled() => {
                tracing::warn!(error = %err, "HLS job driver failed");
            }
            Ok(_) => {}
            Err(_) => {
                tracing::warn!(
                    timeout_ms = DRIVER_STOP_TIMEOUT.as_millis() as u64,
                    "HLS job driver did not stop in time; cutting it off"
                );
                driver.abort();
            }
        }
    }
    cleanup_hls_dir(&dir_path).await;
}

/// How many sweeps for the jobs of removed tracks were requested, and whether a task runs them.
struct RemovedTrackSweeps {
    requested: u64,
    running: bool,
}

static REMOVED_TRACK_SWEEPS: std::sync::Mutex<RemovedTrackSweeps> =
    std::sync::Mutex::new(RemovedTrackSweeps {
        requested: 0,
        running: false,
    });
/// The last sweep request a finished sweep covered.
static REMOVED_TRACKS_SWEPT: LazyLock<watch::Sender<u64>> = LazyLock::new(|| watch::Sender::new(0));

/// A sweep for the jobs of removed tracks, which [`Self::wait`] waits for.
pub(crate) struct RemovedTrackSweep(Option<u64>);

impl RemovedTrackSweep {
    /// Waits until the sweep has ended the sessions and taken the jobs of the removed tracks out
    /// of the registries, so none serves them; stopping their encodes and removing their files
    /// may still run. Call it without holding the turn to write, which the sweep waits for. The
    /// sweep runs whether or not this is awaited.
    pub(crate) async fn wait(self) {
        let Some(request) = self.0 else {
            return;
        };
        // The sender is static, so this ends only once a sweep covers the request.
        let _ = REMOVED_TRACKS_SWEPT
            .subscribe()
            .wait_for(|swept| *swept >= request)
            .await;
    }
}

/// Ends the sessions and tears down the jobs whose track or source is gone from the server's
/// database, as a write that removes tracks leaves them. Call it in that write, while still
/// holding its turn, or with a read after it: the sweep runs in a task of its own, which reads
/// the database once the turn to write is free, so it sees the removing write in each case, and
/// runs to the end whatever becomes of the caller, so a cancelled caller never leaves a session
/// serving a removed track. Requests made while a sweep waits to begin or runs share the one
/// sweep that follows it. Registration checks the same, so no job for a removed track registers
/// after the write. Only a view of the server's database requests a sweep; a view of another
/// database, such as a test's own, leaves the jobs as they are.
pub(crate) fn teardown_hls_jobs_of_removed_tracks(
    db: &(impl lyra_db::DbAccess + ?Sized),
) -> RemovedTrackSweep {
    if !crate::services::STATE
        .get()
        .is_some_and(|state| state.db.get().is_database_of(db))
    {
        return RemovedTrackSweep(None);
    }
    let (request, start) = {
        let mut sweeps = REMOVED_TRACK_SWEEPS
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        sweeps.requested += 1;
        (
            sweeps.requested,
            !std::mem::replace(&mut sweeps.running, true),
        )
    };
    if start {
        HLS_JOB_TASKS.spawn(sweep_removed_tracks(SweepRunning));
    }
    RemovedTrackSweep(Some(request))
}

/// Lets the next request start a sweep when the sweeping task ends early, by a panic or with
/// its runtime, including a runtime that drops the task before it first runs.
struct SweepRunning;

impl Drop for SweepRunning {
    fn drop(&mut self) {
        REMOVED_TRACK_SWEEPS
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .running = false;
    }
}

/// Sweeps until every request is covered, each sweep covering the requests made before it began.
async fn sweep_removed_tracks(running: SweepRunning) {
    loop {
        let covered = {
            let mut sweeps = REMOVED_TRACK_SWEEPS
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if *REMOVED_TRACKS_SWEPT.borrow() == sweeps.requested {
                sweeps.running = false;
                std::mem::forget(running);
                return;
            }
            sweeps.requested
        };
        remove_jobs_of_removed_tracks().await;
        REMOVED_TRACKS_SWEPT.send_replace(covered);
    }
}

/// Checks the registered jobs once the writes before it are done, leaving the job registry to
/// segment requests meanwhile, then ends the sessions and tears down the jobs found gone.
async fn remove_jobs_of_removed_tracks() {
    let keys = HLS_JOBS.read().await.keys().cloned().collect::<Vec<_>>();
    if keys.is_empty() {
        return;
    }
    drop(crate::services::STATE.db.writer().await);
    let gone = crate::services::STATE.db.read(|db| {
        keys.into_iter()
            .filter(|key| match job_source_exists(db, key) {
                Ok(exists) => !exists,
                Err(err) => {
                    tracing::warn!(error = %err, "checking an HLS job's track failed");
                    false
                }
            })
            .collect::<HashSet<_>>()
    });
    if gone.is_empty() {
        return;
    }
    let mut jobs = HLS_JOBS.write().await;
    HLS_SESSIONS
        .write()
        .await
        .retain(|_, session| !gone.contains(&session.job_key));
    stop_hls_jobs(gone.iter().filter_map(|key| jobs.remove(key)));
}

/// Tears down every job, and waits for the tasks already holding jobs outside the registry too.
/// Call it once the server's shutdown has begun, which registration checks for under the job
/// registry, so no job is registered after the drain.
pub(crate) async fn teardown_all_hls_jobs() {
    let teardown = {
        let mut jobs = HLS_JOBS.write().await;
        teardown_hls_jobs(jobs.drain().map(|(_, job)| job))
    };
    HLS_SESSIONS.write().await.clear();
    let creating_notifies = {
        let mut creating = HLS_JOB_CREATING.lock().await;
        creating
            .drain()
            .map(|(_, notify)| notify)
            .collect::<Vec<_>>()
    };
    for notify in creating_notifies {
        notify.notify_waiters();
    }

    teardown.await;
    HLS_JOB_TASKS.close();
    HLS_JOB_TASKS.wait().await;
    HLS_JOB_TASKS.reopen();
}

pub(crate) async fn hls_registry_counts() -> (usize, usize) {
    let job_count = HLS_JOBS.read().await.len();
    let session_count = HLS_SESSIONS.read().await.len();
    (job_count, session_count)
}

/// A transcode of the file at `input_path` to `output`, which fails, noted in `progress`, where
/// the file it opens isn't `version` of the source: a job's encodes each open the file, and the
/// segments of two files don't join.
fn transcode_of_source(
    input_path: &str,
    output: lyra_transcode::Output,
    version: &SourceVersion,
    progress: &watch::Sender<HlsProgress>,
) -> Transcode {
    #[cfg(test)]
    if let Some(fed) = crate::services::transcoding::testing::take_fed_input(input_path) {
        return Transcode::new(fed, output);
    }
    let (version, progress) = (version.clone(), progress.clone());
    Transcode::new(input_path, output).input_as_expected(move |metadata| {
        let expected = SourceVersion::of(version.source_public_id.clone(), metadata)
            .is_ok_and(|opened| opened == version);
        if !expected {
            progress.send_modify(|progress| progress.source_changed = true);
        }
        expected
    })
}

/// Starts the job for `job_key`, as `session` asks for it.
async fn create_hls_job(
    input_path: &str,
    job_key: &HlsJobKey,
    session: &NewHlsSession,
    permit: TranscodePermit,
) -> Result<HlsJob, HlsError> {
    let job_id = generate_hls_session_id();
    let job_dir = crate::services::STATE.boot.get().hls_dir.join(format!(
        "{HLS_JOB_TEMP_DIR_PREFIX}{}-{}-{job_id}",
        job_key.track_public_id, job_key.source.source_public_id
    ));
    tokio::fs::create_dir_all(&job_dir)
        .await
        .map_err(anyhow::Error::from)?;

    let progress = watch::Sender::new(HlsProgress::running());
    let starts_within = build_hls_output(&job_dir, job_key.output).starts_within();
    let demand = Demand::new(
        session.caller.clone(),
        starts_within.then(|| job_key.profile().segments_to_start()),
    );
    let segments = session.playlist_segment_count;
    let start: Box<StartEncode> = Box::new({
        let (demand, progress, job_dir) = (demand.clone(), progress.clone(), job_dir.clone());
        let (input_path, job_key) = (input_path.to_string(), job_key.clone());
        move |first, permit| {
            let aborted = CancellationToken::new();
            let pace = Pace::new(&demand, permit, progress.clone(), aborted.clone(), segments);
            let output = build_hls_output(&job_dir, job_key.output)
                .on_hls_file(move |file| pace.completed(file));
            let transcode = transcode_of_source(&input_path, output, &job_key.source, &progress)
                .start_ms(job_key.start_ms)
                .end_ms(job_key.end_ms)
                .first_segment(first);
            let handle = transcode.start().map_err(|err| err.to_string())?;
            Ok(HlsEncode::transcode(handle, aborted))
        }
    });
    let encode = match start(0, permit) {
        Ok(encode) => encode,
        Err(err) => {
            cleanup_hls_dir(&job_dir).await;
            return Err(anyhow::anyhow!(err).into());
        }
    };

    let restarts = Restarts {
        demand: demand.clone(),
        segments,
        start,
    };
    let stop = CancellationToken::new();
    let driver = tokio::spawn(tracing::Instrument::instrument(
        drive_hls_encode(encode, restarts, progress.clone(), stop.clone()),
        tracing::warn_span!("hls_job", track_public_id = %job_key.track_public_id),
    ));
    Ok(HlsJob {
        dir_path: job_dir,
        progress,
        demand,
        stop,
        driver: Some(driver),
        session_ids: HashSet::new(),
        idle_since: Some(Instant::now()),
    })
}

/// Marks a key's job as being created. Dropping it clears the marker and wakes the requests
/// waiting on it, however creation ends, so a creator cancelled mid-way, such as by its client
/// disconnecting, never leaves them waiting forever.
struct CreationGuard {
    job_key: HlsJobKey,
}

impl Drop for CreationGuard {
    fn drop(&mut self) {
        let notify = match HLS_JOB_CREATING.try_lock() {
            Ok(mut creating) => creating.remove(&self.job_key),
            Err(_) => {
                let job_key = self.job_key.clone();
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    runtime.spawn(async move { finish_hls_job_creation(&job_key).await });
                }
                return;
            }
        };
        if let Some(notify) = notify {
            notify.notify_waiters();
        }
        CREATION_ENDED.notify_waiters();
    }
}

async fn finish_hls_job_creation(job_key: &HlsJobKey) {
    let notify = {
        let mut creating = HLS_JOB_CREATING.lock().await;
        creating.remove(job_key)
    };
    if let Some(notify) = notify {
        notify.notify_waiters();
    }
    CREATION_ENDED.notify_waiters();
}

/// A session a playlist request opens on the job for its rendition.
pub(crate) struct NewHlsSession {
    pub(crate) id: String,
    pub(crate) playlist_segment_count: u64,
    pub(crate) holder: HlsSessionHolder,
    pub(crate) caller: Caller,
}

/// Opens `session` on the job for `job_key`, starting the job when there is none or its encode
/// failed, and returns whether it joined a running one. The session joins the job in the same
/// step that finds or registers it, so no job sits in the registry without its first session,
/// where cleanup would take it for idle.
///
/// It waits for the job's permit before it marks the job as being created, so a caller without
/// room for an encode holds off no other, and joins the job if another creates it meanwhile.
pub(crate) async fn open_hls_session(
    job_key: &HlsJobKey,
    input_path: &str,
    session: NewHlsSession,
) -> Result<bool, HlsError> {
    let asked_at = tokio::time::Instant::now();
    let mut permit = None;
    loop {
        // Waiting from before the registry is looked at, so no job registered since goes unseen.
        let mut ended = std::pin::pin!(CREATION_ENDED.notified());
        ended.as_mut().enable();
        if attach_to_registered_job(job_key, &session).await? {
            return Ok(true);
        }

        let mut creating = HLS_JOB_CREATING.lock().await;
        if let Some(notify) = creating.get(job_key).map(Arc::clone) {
            // Waiting from before the marker is let go, so the creator's wake can't come first.
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            drop(creating);
            permit = None;
            notified.await;
            continue;
        }
        let Some(permit) = permit.take() else {
            drop(creating);
            permit = tokio::select! {
                biased;
                () = ended => None,
                acquired = acquire_for_new_job(&session.caller, asked_at) => {
                    Some(acquired.map_err(|_| HlsError::Saturated)?)
                }
            };
            continue;
        };
        creating.insert(job_key.clone(), Arc::new(Notify::new()));
        drop(creating);
        let creation = CreationGuard {
            job_key: job_key.clone(),
        };

        // A creator that finished since the check above has registered its job, which this
        // joins rather than starting another.
        if attach_to_registered_job(job_key, &session).await? {
            return Ok(true);
        }
        let job = create_hls_job(input_path, job_key, &session, permit).await?;
        // Registering runs to the end even if this request is cancelled, so a started job is
        // either registered or torn down, never dropped with its transcode still running.
        return HLS_JOB_TASKS
            .spawn(register_hls_job(job_key.clone(), job, session, creation))
            .await
            .map_err(anyhow::Error::from)?;
    }
}

/// Whether the track and source `job_key` encodes still exist.
fn job_source_exists(db: &impl lyra_db::DbAccess, job_key: &HlsJobKey) -> Result<bool, HlsError> {
    Ok(
        lyra_db::lookup::find_node_id_by_id(db, job_key.track_public_id())?.is_some()
            && lyra_db::lookup::find_node_id_by_id(db, &job_key.source.source_public_id)?.is_some(),
    )
}

/// Attaches `session` to the registered job for `job_key`, returning whether there is one whose
/// encode hasn't failed.
async fn attach_to_registered_job(
    job_key: &HlsJobKey,
    session: &NewHlsSession,
) -> Result<bool, HlsError> {
    // Held through attaching, so a removal of the track or its source commits either before the
    // check or after the session is attached, where its sweep finds the session.
    let _turn = crate::services::STATE.db.writer().await;
    let mut jobs = HLS_JOBS.write().await;
    let Some(job) = jobs.get_mut(job_key).filter(|job| !job.failed()) else {
        return Ok(false);
    };
    if !crate::services::STATE
        .db
        .read(|db| job_source_exists(db, job_key))?
    {
        return Err(HlsError::JobNotFound);
    }
    attach_session(job, job_key, session, &mut *HLS_SESSIONS.write().await);
    Ok(true)
}

/// Adds `session` to `job`, the registered job for `job_key`, while its caller holds the job
/// registry and `sessions`. It awaits nothing, so a cancelled request never leaves the job
/// holding a session that isn't registered.
fn attach_session(
    job: &mut HlsJob,
    job_key: &HlsJobKey,
    session: &NewHlsSession,
    sessions: &mut HashMap<String, HlsSession>,
) {
    job.session_ids.insert(session.id.clone());
    job.idle_since = None;
    sessions.insert(
        session.id.clone(),
        HlsSession {
            playlist_segment_count: session.playlist_segment_count,
            job_key: job_key.clone(),
            holder: session.holder.clone(),
            caller: session.caller.clone(),
            activity: SessionActivity::since(Instant::now()),
        },
    );
}

/// Registers `job` for `job_key` with `session` on it, in place of a job whose encode failed,
/// and returns whether the session joined a running job instead: one registered since `job` was
/// started, which stays and takes the session, while `job` is torn down.
async fn register_hls_job(
    job_key: HlsJobKey,
    mut job: HlsJob,
    session: NewHlsSession,
    _creation: CreationGuard,
) -> Result<bool, HlsError> {
    let (teardown, joined) = {
        // Held through registering, so a removal of the track or its source commits either
        // before the check or after the job is registered, where its sweep finds the job.
        let turn = crate::services::STATE.db.writer().await;
        if !matches!(
            crate::services::STATE
                .db
                .read(|db| job_source_exists(db, &job_key)),
            Ok(true)
        ) {
            drop(turn);
            teardown_hls_jobs([job]).await;
            return Err(HlsError::JobNotFound);
        }
        let mut jobs = HLS_JOBS.write().await;
        // Shutdown begins before it drains the registry under this lock, so a job registered
        // once it has begun would outlive the drain.
        if crate::services::shutdown::token().is_cancelled() {
            drop((jobs, turn));
            teardown_hls_jobs([job]).await;
            return Err(HlsError::ShuttingDown);
        }
        let mut sessions = HLS_SESSIONS.write().await;
        match jobs.get_mut(&job_key) {
            Some(running) if !running.failed() => {
                attach_session(running, &job_key, &session, &mut sessions);
                (teardown_hls_jobs(Some(job)), true)
            }
            failed => {
                // The failed job's sessions move to the new one, which encodes the same segments.
                if let Some(failed) = failed {
                    job.session_ids.extend(failed.session_ids.drain());
                }
                attach_session(&mut job, &job_key, &session, &mut sessions);
                (teardown_hls_jobs(jobs.insert(job_key, job)), false)
            }
        }
    };
    teardown.await;
    Ok(joined)
}

pub(crate) fn mark_job_session_detached(job: &mut HlsJob, session_id: &str, now: Instant) {
    if job.session_ids.remove(session_id) && job.session_ids.is_empty() {
        job.idle_since.get_or_insert(now);
    }
}

/// Detaches the sessions unused for `ttl` before `now`, leaving their jobs idle when no session is
/// left on them.
pub(crate) async fn detach_stale_hls_sessions(now: Instant, ttl: Duration) {
    let stale = {
        let mut sessions = HLS_SESSIONS.write().await;
        let stale_ids = sessions
            .iter()
            .filter(|(_, session)| session.activity.is_stale(now, ttl))
            .map(|(session_id, _)| session_id.clone())
            .collect::<Vec<_>>();
        stale_ids
            .into_iter()
            .filter_map(|session_id| {
                let session = sessions.remove(&session_id)?;
                Some((session_id, session.job_key))
            })
            .collect::<Vec<_>>()
    };

    let mut jobs = HLS_JOBS.write().await;
    for (session_id, job_key) in stale {
        if let Some(job) = jobs.get_mut(&job_key) {
            mark_job_session_detached(job, &session_id, now);
        }
    }
}

#[cfg(test)]
pub(crate) mod test_helpers {
    use super::*;
    use crate::services::delivery::decision::{
        EncoderSettings,
        RateControl,
    };
    use std::{
        path::PathBuf,
        time::{
            SystemTime,
            UNIX_EPOCH,
        },
    };

    pub(crate) fn unique_test_dir(prefix: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "{prefix}-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("valid timestamp")
                .as_nanos()
        ))
    }

    /// Empties the process-wide HLS registries. Call while holding
    /// [`crate::services::testing::runtime_test_lock`], which every test that starts the runtime,
    /// and with it the HLS cleanup worker, holds too.
    pub(crate) async fn reset_hls_state_for_test() {
        teardown_all_hls_jobs().await;
    }

    /// Stores nodes with the public ids of `job_key`'s track and source, so jobs for it may take
    /// sessions.
    pub(crate) async fn insert_test_source(job_key: &HlsJobKey) {
        use lyra_db::DbAccessMut;

        crate::services::STATE
            .db
            .write(|db| {
                for id in [job_key.track_public_id(), &job_key.source.source_public_id] {
                    db.exec_mut(
                        agdb::QueryBuilder::insert()
                            .nodes()
                            .values([[("id", id).into()]])
                            .query(),
                    )?;
                }
                Ok::<_, agdb::DbError>(())
            })
            .await
            .expect("nodes inserted");
    }

    pub(crate) fn public_session(id: &str, playlist_segment_count: u64) -> NewHlsSession {
        NewHlsSession {
            id: id.to_string(),
            playlist_segment_count,
            holder: HlsSessionHolder::Public,
            caller: test_caller(),
        }
    }

    pub(crate) fn test_caller() -> Caller {
        Caller::User("listener".to_string())
    }

    /// Registers `job` for `job_key` as a new playlist's job does, opening `session_id` on it
    /// in place of the failed job registered before.
    pub(crate) async fn replace_with_test_job(job_key: &HlsJobKey, job: HlsJob, session_id: &str) {
        register_hls_job(
            job_key.clone(),
            job,
            public_session(session_id, 1),
            CreationGuard {
                job_key: job_key.clone(),
            },
        )
        .await
        .expect("job registered");
    }

    /// A job over `dir_path` whose progress the test publishes, with no encode of its own.
    pub(crate) fn build_test_job(dir_path: PathBuf) -> HlsJob {
        HlsJob {
            dir_path,
            progress: watch::Sender::new(HlsProgress::running()),
            demand: Demand::new(test_caller(), None),
            stop: CancellationToken::new(),
            driver: None,
            session_ids: HashSet::new(),
            idle_since: None,
        }
    }

    /// A job over `dir_path` driving `encode`.
    pub(crate) fn build_driven_test_job(
        dir_path: PathBuf,
        encode: crate::services::hls::driver::HlsEncode,
    ) -> HlsJob {
        let mut job = build_test_job(dir_path);
        job.driver = Some(tokio::spawn(drive_hls_encode(
            encode,
            crate::services::hls::driver::test_encode::no_restarts(),
            job.progress.clone(),
            job.stop.clone(),
        )));
        job
    }

    /// A public session on `job_key` for a playlist of `playlist_segment_count` segments.
    pub(crate) fn test_session(job_key: HlsJobKey, playlist_segment_count: u64) -> HlsSession {
        HlsSession {
            playlist_segment_count,
            job_key,
            holder: HlsSessionHolder::Public,
            caller: test_caller(),
            activity: SessionActivity::since(Instant::now()),
        }
    }

    pub(crate) fn aac_job_key(track_public_id: &str, source_public_id: &str) -> HlsJobKey {
        let profile = HlsCodecProfile::from_requested(Some(lyra_transcode::AudioCodec::Aac))
            .expect("aac profile");
        HlsJobKey::new(
            track_public_id.to_string(),
            crate::services::playback_sources::SourceVersion::fixed(source_public_id),
            None,
            None,
            HlsOutputConfig {
                profile,
                encoder: EncoderSettings {
                    rate_control: Some(RateControl::TargetBitrate { bitrate_kbps: 192 }),
                    ..EncoderSettings::default()
                },
            },
        )
    }

    /// Registers a job encoding `track_public_id` from `source_public_id`, with a public session
    /// on it, as a playlist request starts one. Returns the job's progress and the session's id.
    pub(crate) async fn register_test_session(
        track_public_id: &str,
        source_public_id: &str,
    ) -> (watch::Receiver<HlsProgress>, String) {
        let job_key = aac_job_key(track_public_id, source_public_id);
        let session_id = generate_hls_session_id();
        let mut job = build_test_job(unique_test_dir("lyra-hls-registered-test"));
        job.session_ids.insert(session_id.clone());
        let progress = job.progress.subscribe();
        HLS_JOBS.write().await.insert(job_key.clone(), job);
        HLS_SESSIONS
            .write()
            .await
            .insert(session_id.clone(), test_session(job_key, 1));
        (progress, session_id)
    }

    /// Waits, a minute at most, for the job behind `progress` to be torn down, then asserts that
    /// `session_id` ended with it.
    pub(crate) async fn assert_torn_down(
        mut progress: watch::Receiver<HlsProgress>,
        session_id: &str,
    ) {
        tokio::time::timeout(
            Duration::from_secs(60),
            progress.wait_for(|progress| progress.state == EncodeState::TornDown),
        )
        .await
        .expect("the job was torn down in time")
        .expect("the job keeps its sender");
        assert!(
            !HLS_SESSIONS.read().await.contains_key(session_id),
            "the session outlived its job"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::test_helpers::*;
    use super::*;

    #[tokio::test]
    async fn concurrent_sessions_share_one_job() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;

        let test_dir = unique_test_dir("lyra-hls-shared-job-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        let job_key = aac_job_key("track-pub-601", "source-pub-6011");
        insert_test_source(&job_key).await;
        HLS_JOBS
            .write()
            .await
            .insert(job_key.clone(), build_test_job(test_dir.clone()));

        let open = |id: &'static str| {
            let job_key = job_key.clone();
            tokio::spawn(async move {
                open_hls_session(&job_key, "unused", public_session(id, 1)).await
            })
        };
        let (a, b) = (open("session-a"), open("session-b"));
        assert!(matches!(a.await.expect("session-a opened"), Ok(true)));
        assert!(matches!(b.await.expect("session-b opened"), Ok(true)));

        let jobs = HLS_JOBS.read().await;
        assert_eq!(jobs.len(), 1, "job registry should still contain one job");
        let shared_job = jobs.get(&job_key).expect("shared job should exist");
        assert_eq!(shared_job.session_ids.len(), 2);
        assert!(shared_job.session_ids.contains("session-a"));
        assert!(shared_job.session_ids.contains("session-b"));
        drop(jobs);

        let sessions = HLS_SESSIONS.read().await;
        assert_eq!(sessions.len(), 2, "two sessions should be tracked");
        assert_eq!(sessions["session-a"].job_key, job_key);
        drop(sessions);

        reset_hls_state_for_test().await;
    }

    /// A request that finds another creating the job waits for it, and joins the job once its
    /// creator registers it and lets the marker go.
    #[tokio::test]
    async fn a_request_waiting_on_a_creator_joins_its_job() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;

        let test_dir = unique_test_dir("lyra-hls-creation-wait-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        let job_key = aac_job_key("track-pub-604", "source-pub-6041");
        insert_test_source(&job_key).await;
        HLS_JOB_CREATING
            .lock()
            .await
            .insert(job_key.clone(), Arc::new(Notify::new()));

        let mut follower = std::pin::pin!(open_hls_session(
            &job_key,
            "unused",
            public_session("follower", 1)
        ));
        assert!(futures::poll!(follower.as_mut()).is_pending());

        HLS_JOBS
            .write()
            .await
            .insert(job_key.clone(), build_test_job(test_dir.clone()));
        finish_hls_job_creation(&job_key).await;
        assert!(matches!(follower.await, Ok(true)));
        assert!(
            HLS_JOBS.read().await[&job_key]
                .session_ids
                .contains("follower")
        );

        reset_hls_state_for_test().await;
    }

    /// A request that found no job, then became the creator after another had registered one and
    /// let the marker go, joins that job rather than starting a second.
    #[tokio::test]
    async fn a_creator_joins_a_job_registered_since_it_looked() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;

        let test_dir = unique_test_dir("lyra-hls-late-creator-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        let job_key = aac_job_key("track-pub-605", "source-pub-6051");
        insert_test_source(&job_key).await;
        // Starting a second job would wait for a permit, then fail.
        let global = crate::services::STATE.config().transcoding.max_concurrent;
        let held = (0..global)
            .map_while(|holder| {
                crate::services::transcoding::capacity::try_acquire_for(
                    &crate::services::auth::caller::Caller::User(format!("holder-{holder}")),
                )
                .ok()
            })
            .collect::<Vec<_>>();
        assert_eq!(held.len(), global as usize);

        let creating = HLS_JOB_CREATING.lock().await;
        let mut late = std::pin::pin!(open_hls_session(
            &job_key,
            "unused",
            public_session("late", 1)
        ));
        assert!(
            futures::poll!(late.as_mut()).is_pending(),
            "the request found no job and waits for the creation markers"
        );
        HLS_JOBS
            .write()
            .await
            .insert(job_key.clone(), build_test_job(test_dir.clone()));
        drop(creating);

        let (late, ()) = tokio::join!(late, finish_hls_job_creation(&job_key));
        assert!(matches!(late, Ok(true)), "the registered job was joined");
        let jobs = HLS_JOBS.read().await;
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[&job_key].dir_path, test_dir);
        assert!(jobs[&job_key].session_ids.contains("late"));
        drop(jobs);
        assert!(HLS_JOB_CREATING.lock().await.is_empty());
        drop(held);

        reset_hls_state_for_test().await;
    }

    /// A request whose caller has no room for an encode holds no one else's off, and joins the job
    /// another starts meanwhile, which is charged to that one alone.
    #[tokio::test]
    async fn a_request_waiting_for_a_permit_holds_off_no_other() {
        use crate::services::transcoding::{
            capacity::{
                PERMIT_WAITS,
                try_acquire_for,
            },
            testing::{
                feed_next_encode,
                gated_input,
                held_from,
                sweep_wav,
            },
        };

        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;

        let dir = tempfile::tempdir().expect("a scratch directory");
        let source = dir.path().join("source.wav");
        std::fs::write(&source, "").expect("the source exists");
        let (_, wav) = sweep_wav(2);
        let input = gated_input(&dir.path().join("held.wav"), wav, held_from(1));
        feed_next_encode(&source, &input);
        let source = source.to_string_lossy();
        let job_key = aac_job_key("track-pub-607", "source-pub-6071");
        insert_test_source(&job_key).await;
        let fill = |name: &str| {
            let caller = Caller::User(name.to_string());
            std::iter::from_fn(|| try_acquire_for(&caller).ok()).collect::<Vec<_>>()
        };
        let open = |name: &str| {
            let session = NewHlsSession {
                caller: Caller::User(name.to_string()),
                ..public_session(name, 1)
            };
            tokio::time::timeout(
                Duration::from_secs(5),
                open_hls_session(&job_key, &source, session),
            )
        };

        let amys = fill("amy");
        let mut waits = PERMIT_WAITS.subscribe();
        waits.mark_unchanged();
        let mut amy = std::pin::pin!(open("amy"));
        tokio::select! {
            _ = &mut amy => panic!("amy has no room"),
            waiting = waits.changed() => waiting.expect("waits are counted"),
        }
        let bob = open("bob").await.expect("bob waits for no one's permit");
        assert!(matches!(bob, Ok(false)));
        let amy = amy.await.expect("amy waits no longer than the job takes");
        assert!(matches!(amy, Ok(true)));
        let room = amys.len();
        drop(amys);
        assert_eq!(fill("amy").len(), room);
        assert_eq!(fill("bob").len(), room - 1);

        drop(input);
        reset_hls_state_for_test().await;
    }

    /// A new job registered where a running one already is gives way to it: the session joins
    /// the running job and the new one is torn down.
    #[tokio::test]
    async fn registering_over_a_running_job_keeps_the_running_one() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;

        let running_dir = unique_test_dir("lyra-hls-kept-running-test");
        let duplicate_dir = unique_test_dir("lyra-hls-duplicate-job-test");
        for dir in [&running_dir, &duplicate_dir] {
            tokio::fs::create_dir_all(dir)
                .await
                .expect("test dir created");
        }
        let job_key = aac_job_key("track-pub-606", "source-pub-6061");
        insert_test_source(&job_key).await;
        HLS_JOBS
            .write()
            .await
            .insert(job_key.clone(), build_test_job(running_dir.clone()));

        let joined = register_hls_job(
            job_key.clone(),
            build_test_job(duplicate_dir.clone()),
            public_session("duplicate", 1),
            CreationGuard {
                job_key: job_key.clone(),
            },
        )
        .await
        .expect("registered");

        assert!(joined);
        let jobs = HLS_JOBS.read().await;
        assert_eq!(jobs[&job_key].dir_path, running_dir);
        assert!(jobs[&job_key].session_ids.contains("duplicate"));
        drop(jobs);
        assert!(!duplicate_dir.exists(), "the duplicate job was torn down");
        assert!(running_dir.exists());

        reset_hls_state_for_test().await;
    }

    /// A request cancelled while joining a job, as a client going away cancels it, leaves the
    /// job without its session rather than holding one that was never registered, which would
    /// keep cleanup from ever taking the job.
    #[tokio::test]
    async fn a_cancelled_join_leaves_the_job_as_it_was() {
        use futures::FutureExt;

        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;

        let test_dir = unique_test_dir("lyra-hls-cancelled-join-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        let job_key = aac_job_key("track-pub-603", "source-pub-6031");
        insert_test_source(&job_key).await;
        let mut job = build_test_job(test_dir);
        let idle_since = Instant::now();
        job.idle_since = Some(idle_since);
        HLS_JOBS.write().await.insert(job_key.clone(), job);

        let sessions = HLS_SESSIONS.write().await;
        let joined =
            open_hls_session(&job_key, "unused", public_session("cancelled", 1)).now_or_never();
        assert!(joined.is_none(), "the join waited for the session registry");
        drop(sessions);

        let jobs = HLS_JOBS.read().await;
        let job = &jobs[&job_key];
        assert!(job.session_ids.is_empty());
        assert_eq!(job.idle_since, Some(idle_since));
        drop(jobs);
        assert!(HLS_SESSIONS.read().await.is_empty());

        reset_hls_state_for_test().await;
    }

    /// A new job joins the registry with the session that started it, so the disk budget, which
    /// evicts jobs without sessions, can't take it before the session attaches.
    #[tokio::test]
    async fn a_new_job_is_registered_with_its_first_session() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;

        let test_dir = unique_test_dir("lyra-hls-new-job-session-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        tokio::fs::write(test_dir.join("segment-00000.ts"), vec![0u8; 64])
            .await
            .expect("segment written");
        let job_key = aac_job_key("track-pub-602", "source-pub-6021");
        insert_test_source(&job_key).await;
        let mut job = build_test_job(test_dir.clone());
        job.idle_since = Some(Instant::now());

        register_hls_job(
            job_key.clone(),
            job,
            public_session("first-session", 1),
            CreationGuard {
                job_key: job_key.clone(),
            },
        )
        .await
        .expect("job registered");
        super::super::cleanup::enforce_hls_temp_disk_budget_with_limit(Some(1)).await;

        let jobs = HLS_JOBS.read().await;
        let job = jobs.get(&job_key).expect("the new job was not evicted");
        assert!(job.session_ids.contains("first-session"));
        assert!(job.idle_since.is_none());
        drop(jobs);
        assert!(HLS_SESSIONS.read().await.contains_key("first-session"));

        reset_hls_state_for_test().await;
    }

    /// A write that removes a track tears down its jobs once it is over, even though its caller
    /// never waits for the teardown and still holds the write when it asks for it: the track's
    /// sessions end and its jobs are taken out of service, while the jobs of a track that stays
    /// keep running.
    #[tokio::test(start_paused = true)]
    async fn a_removed_tracks_jobs_are_torn_down_once_the_write_is_over() {
        use super::super::driver::test_encode::{
            test_encode,
            test_encode_ignoring_abort,
        };

        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;

        let mut jobs = Vec::new();
        for (index, (encode, control)) in [test_encode_ignoring_abort(), test_encode()]
            .into_iter()
            .enumerate()
        {
            let dir = unique_test_dir(&format!("lyra-hls-removed-track-{index}-test"));
            tokio::fs::create_dir_all(&dir)
                .await
                .expect("test dir created");
            let job_key = aac_job_key("track-pub-607", &format!("source-pub-607{index}"));
            let session_id = format!("removed-track-{index}");
            let mut job = build_driven_test_job(dir.clone(), encode);
            job.session_ids.insert(session_id.clone());
            jobs.push((job.progress.subscribe(), session_id.clone(), control, dir));
            HLS_JOBS.write().await.insert(job_key.clone(), job);
            HLS_SESSIONS
                .write()
                .await
                .insert(session_id, test_session(job_key, 1));
        }
        let kept_key = aac_job_key("track-pub-609", "source-pub-6091");
        insert_test_source(&kept_key).await;
        let (kept, kept_session) = register_test_session("track-pub-609", "source-pub-6091").await;

        {
            crate::services::STATE
                .db
                .read(|db| teardown_hls_jobs_of_removed_tracks(db));
        }

        for (progress, session_id, _, _) in &jobs {
            assert_torn_down(progress.clone(), session_id).await;
        }
        assert_eq!(kept.borrow().state, EncodeState::Running);
        assert!(HLS_SESSIONS.read().await.contains_key(&kept_session));
        assert_eq!(HLS_JOBS.read().await.len(), 1);
        teardown_all_hls_jobs().await;
        for (_, _, control, dir) in &jobs {
            assert!(*control.aborted().borrow(), "an encode was left running");
            assert!(!dir.exists(), "a job's files were left behind");
            control.finish(Err("aborted at last".to_string()));
        }
    }

    /// Removals asked for while a sweep waits on their write share the one task sweeping for
    /// them, and each waits only until a sweep that saw its write has taken the gone jobs out.
    #[tokio::test]
    async fn removals_asked_for_while_a_sweep_waits_share_its_task() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;
        let (job, session) = register_test_session("track-pub-610", "source-pub-6101").await;

        let turn = crate::services::STATE.db.writer().await;
        let sweep = || {
            crate::services::STATE
                .db
                .read(|db| teardown_hls_jobs_of_removed_tracks(db))
        };
        let mut sweeps = vec![sweep()];
        tokio::task::yield_now().await;
        sweeps.extend((0..2).map(|_| sweep()));
        assert_eq!(HLS_JOB_TASKS.len(), 1, "a task was started per removal");
        drop(turn);
        tokio::time::timeout(
            Duration::from_secs(60),
            futures::future::join_all(sweeps.into_iter().map(RemovedTrackSweep::wait)),
        )
        .await
        .expect("the sweeps ended in time");

        assert_eq!(job.borrow().state, EncodeState::TornDown);
        assert!(!HLS_SESSIONS.read().await.contains_key(&session));
        reset_hls_state_for_test().await;
    }

    /// A sweep that finds every job's track still there leaves the job registry to the segment
    /// requests reading it, rather than waiting to lock it.
    #[tokio::test]
    async fn a_sweep_finding_nothing_gone_leaves_the_job_registry_to_its_readers() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;
        insert_test_source(&aac_job_key("track-pub-611", "source-pub-6111")).await;
        let (job, session) = register_test_session("track-pub-611", "source-pub-6111").await;

        let reading = HLS_JOBS.read().await;
        let sweep = crate::services::STATE
            .db
            .read(|db| teardown_hls_jobs_of_removed_tracks(db));
        tokio::time::timeout(Duration::from_secs(60), sweep.wait())
            .await
            .expect("the sweep ended while the registry was being read");
        drop(reading);

        assert_eq!(job.borrow().state, EncodeState::Running);
        assert!(HLS_SESSIONS.read().await.contains_key(&session));
        reset_hls_state_for_test().await;
    }

    /// A job whose registration waits through the start of shutdown and the registry's drain is
    /// torn down rather than registered, and the drain waits for it: the registration is held
    /// until the drain waits on the job tasks, and the job is gone once the drain returns.
    #[tokio::test]
    async fn a_job_registered_after_the_shutdown_drain_is_torn_down() {
        use super::super::driver::test_encode::test_encode;

        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        crate::services::shutdown::reset();
        reset_hls_state_for_test().await;

        let dir = unique_test_dir("lyra-hls-late-registration-test");
        tokio::fs::create_dir_all(&dir)
            .await
            .expect("test dir created");
        let job_key = aac_job_key("track-pub-608", "source-pub-6081");
        insert_test_source(&job_key).await;
        let (encode, control) = test_encode();
        let job = build_driven_test_job(dir.clone(), encode);

        let turn = crate::services::STATE.db.writer().await;
        let registration = HLS_JOB_TASKS.spawn(register_hls_job(
            job_key.clone(),
            job,
            public_session("late", 1),
            CreationGuard {
                job_key: job_key.clone(),
            },
        ));
        crate::services::shutdown::cancel();
        let mut drain = Box::pin(teardown_all_hls_jobs());
        // The drain closes the job tasks once it waits on them.
        tokio::time::timeout(Duration::from_secs(60), async {
            while !HLS_JOB_TASKS.is_closed() {
                assert!(
                    futures::poll!(drain.as_mut()).is_pending(),
                    "the drain ended before the registration"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the drain waited on the job tasks in time");
        assert!(!registration.is_finished());
        drop(turn);
        tokio::time::timeout(Duration::from_secs(60), drain)
            .await
            .expect("the drain ended in time");

        assert!(
            registration.is_finished(),
            "the drain left the registration"
        );
        assert!(*control.aborted().borrow(), "the encode was left running");
        assert!(!dir.exists(), "the job's files were left behind");
        assert!(HLS_JOBS.read().await.is_empty());
        assert!(HLS_SESSIONS.read().await.is_empty());
        assert!(matches!(
            registration.await.expect("registration ran"),
            Err(HlsError::ShuttingDown)
        ));

        crate::services::shutdown::reset();
    }

    /// A driver that doesn't end once stopped holds teardown up only so long, and is cut off.
    #[tokio::test(start_paused = true)]
    async fn teardown_cuts_off_a_driver_that_does_not_stop() {
        let (alive, mut driver_ended) = tokio::sync::oneshot::channel::<()>();
        let mut job = build_test_job(unique_test_dir("lyra-hls-stuck-driver-test"));
        job.driver = Some(tokio::spawn(async move {
            let _alive = alive;
            std::future::pending::<()>().await;
        }));
        let started = tokio::time::Instant::now();

        teardown_hls_jobs([job]).await;

        assert_eq!(started.elapsed(), DRIVER_STOP_TIMEOUT);
        tokio::task::yield_now().await;
        assert!(matches!(
            driver_ended.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
    }
}
