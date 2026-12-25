// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_transcode::{
    HlsFile,
    TranscodeHandle,
};
use std::{
    future::Future,
    pin::Pin,
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{
        Instant,
        sleep_until,
    },
};
use tokio_util::sync::CancellationToken;

use super::{
    pace::Demand,
    progress::{
        EncodeState,
        HlsProgress,
    },
};
use crate::services::{
    shutdown::TRANSCODE_ABORT_TIMEOUT,
    transcoding::capacity::TranscodePermit,
};

/// How long a running encode may complete no segment before it counts as stuck and is stopped.
/// A segment holds a few seconds of audio, so an encode this slow to complete one has stopped
/// working, or is too slow to play from.
pub(crate) const HLS_STALL_WINDOW: Duration = Duration::from_secs(15);

/// How long an encode may take to complete its first file. Opening the input, reading its
/// headers and seeking to the start can wait on a disk spinning up or a network share waking.
pub(crate) const HLS_STARTUP_WINDOW: Duration = Duration::from_secs(30);

/// How long a stopped job's driver may take to end, past the abort timeout it already bounds
/// itself by, before it is cut off.
pub(crate) const DRIVER_STOP_TIMEOUT: Duration =
    TRANSCODE_ABORT_TIMEOUT.saturating_add(Duration::from_secs(1));

type Finished = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

/// A running encode, which a job's driver watches over.
pub(crate) struct HlsEncode {
    /// Completes once the encode has stopped, with whether it encoded the whole rendition.
    finished: Finished,
    abort: Box<dyn Fn() + Send>,
}

impl HlsEncode {
    /// The transcode in `handle`, which `aborted` tells of an abort where its pace holds it back.
    pub(crate) fn transcode(handle: TranscodeHandle, aborted: CancellationToken) -> Self {
        let (completion, abort) = handle.detach();
        Self {
            finished: Box::pin(async move { completion.await.map_err(|err| err.to_string()) }),
            abort: Box::new(move || {
                abort.abort();
                aborted.cancel();
            }),
        }
    }
}

/// Publishes `file` of a job's rendition to `progress` as its transcode completes it.
pub(crate) fn publish_file(progress: &watch::Sender<HlsProgress>, file: HlsFile) {
    // Read under the lock the driver checks for a stall under, so a file published after that
    // check is late by the clock the check used.
    progress.send_if_modified(|progress| progress.complete(file, Instant::now()));
}

/// How a driver starts another encode of its job's rendition.
pub(crate) struct Restarts {
    /// What decides when, and where.
    pub(crate) demand: Demand,
    /// The segments of the rendition's playlist.
    pub(crate) segments: u64,
    /// Starts an encode at a segment.
    pub(crate) start: Box<StartEncode>,
}

pub(crate) type StartEncode =
    dyn Fn(u64, TranscodePermit) -> Result<HlsEncode, String> + Send + Sync;

enum End {
    Encoded(Result<(), String>),
    Stalled,
    Stopped,
    /// The encode is retired, or requests want another elsewhere.
    Left,
}

/// Watches over a job's encode until it stops. It stops an encode that completes no file for
/// [`HLS_STARTUP_WINDOW`] from this call, made as the encode launches, or [`HLS_STALL_WINDOW`]
/// from when it last completed one or went on after a pause, but not one that is paused,
/// and gives a stopped encode up to [`TRANSCODE_ABORT_TIMEOUT`] to end before publishing how it
/// ended to `progress`. The encode publishes the files it completes there itself, before it ends.
/// It stops an encode that is retired or that requests want elsewhere too, and starts another with
/// `restarts` once a request waits for it, until every segment is completed: one at a time, as
/// they write the same files, so the job fails where one left doesn't stop.
/// Cancelling `stop` stops the encode for whoever cancelled it, who publishes its end first.
///
/// The encode is aborted and its end published as failed if the returned future is dropped
/// before it ends, polled or not.
pub(crate) fn drive_hls_encode(
    encode: HlsEncode,
    restarts: Restarts,
    progress: watch::Sender<HlsProgress>,
    stop: CancellationToken,
) -> impl Future<Output = ()> + Send + 'static {
    let HlsEncode { finished, abort } = encode;
    // Taken as the encode launches, not when the driver is first polled.
    let mut started = Instant::now();
    let ending = Ending {
        progress: progress.clone(),
        abort: Some(abort),
        state: EncodeState::Failed,
    };
    async move {
        let (mut ending, mut finished) = (ending, finished);
        let mut first = 0;
        loop {
            match watch(&mut finished, started, &restarts.demand, &progress, &stop).await {
                End::Encoded(result) => {
                    ending.abort = None;
                    if let Err(err) = result {
                        tracing::warn!(error = %err, "HLS transcode failed");
                        break;
                    }
                    if first == 0 {
                        ending.state = EncodeState::Finished;
                        break;
                    }
                }
                End::Stalled => {
                    tracing::warn!(
                        stall_window_secs = HLS_STALL_WINDOW.as_secs(),
                        startup_window_secs = HLS_STARTUP_WINDOW.as_secs(),
                        "HLS transcode stopped making progress; stopping it"
                    );
                    ending.abort_now();
                    stopped(finished).await;
                    break;
                }
                End::Stopped => {
                    ending.abort_now();
                    stopped(finished).await;
                    break;
                }
                End::Left => {
                    ending.abort_now();
                    if !stopped(finished).await {
                        break;
                    }
                }
            }

            if progress.borrow().ready.contains_all(restarts.segments) {
                ending.state = EncodeState::Finished;
                break;
            }
            let permit;
            (first, permit) = tokio::select! {
                biased;
                () = stop.cancelled() => break,
                start = restarts.demand.next_start(&progress) => start,
            };
            // Before the encode starts, which publishes there from then on.
            progress.send_modify(HlsProgress::start_over);
            started = Instant::now();
            match (restarts.start)(first, permit) {
                Ok(encode) => {
                    finished = encode.finished;
                    ending.abort = Some(encode.abort);
                }
                Err(err) => {
                    tracing::warn!(error = %err, "HLS transcode failed to start");
                    break;
                }
            }
        }
        drop(ending);
    }
}

/// Waits for the encode started at `started` that `finished` tells the end of to end, or for a
/// reason to stop it.
async fn watch(
    finished: &mut Finished,
    started: Instant,
    demand: &Demand,
    progress: &watch::Sender<HlsProgress>,
    stop: &CancellationToken,
) -> End {
    let mut updates = progress.subscribe();
    // Ordered so the encode's end and a stop win over a deadline falling due with them.
    loop {
        let deadline = stall_deadline(&updates.borrow_and_update(), started);
        tokio::select! {
            biased;
            result = &mut *finished => return End::Encoded(result),
            () = stop.cancelled() => return End::Stopped,
            () = demand.leaves(progress) => return End::Left,
            // A completed file moves the deadline, which the next round recomputes.
            Ok(()) = updates.changed() => {}
            () = sleep_until_due(deadline) => {
                // Checked under the lock files are published under, so a file published in
                // time, even while the deadline was falling due, moves the deadline first.
                let progress = progress.borrow();
                if stall_deadline(&progress, started).is_some_and(|due| due <= Instant::now()) {
                    return End::Stalled;
                }
            }
        }
    }
}

/// When an encode started at `started` that has made `progress` counts as stalled: never while it
/// is paused.
fn stall_deadline(progress: &HlsProgress, started: Instant) -> Option<Instant> {
    let due = progress
        .last_active_at
        .map_or(started + HLS_STARTUP_WINDOW, |active_at| {
            active_at + HLS_STALL_WINDOW
        });
    (!progress.paused).then_some(due)
}

async fn sleep_until_due(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// Stops the encode and publishes how it ended when the driver ends, however it does, so
/// neither the encode nor a request waiting on it outlives a driver that panicked or was
/// dropped.
struct Ending {
    progress: watch::Sender<HlsProgress>,
    /// `None` once the encode has stopped.
    abort: Option<Box<dyn Fn() + Send>>,
    state: EncodeState,
}

impl Ending {
    fn abort_now(&mut self) {
        if let Some(abort) = self.abort.take() {
            abort();
        }
    }
}

impl Drop for Ending {
    fn drop(&mut self) {
        self.abort_now();
        let state = self.state;
        self.progress.send_if_modified(|progress| {
            let running = progress.state == EncodeState::Running;
            if running {
                progress.state = state;
            }
            running
        });
    }
}

/// Waits for an aborted encode to stop, and tells whether it did. One that doesn't within the
/// abort timeout, such as one stuck where it never checks for the abort, is left to stop on its
/// own: its completion is dropped, while its thread keeps what it holds until it exits.
async fn stopped(finished: Finished) -> bool {
    let stopped = tokio::time::timeout(TRANSCODE_ABORT_TIMEOUT, finished)
        .await
        .is_ok();
    if !stopped {
        tracing::warn!(
            timeout_ms = TRANSCODE_ABORT_TIMEOUT.as_millis() as u64,
            "HLS transcode did not stop cleanly; leaving it to stop on its own"
        );
    }
    stopped
}

#[cfg(test)]
pub(crate) mod test_encode {
    use super::*;
    use std::sync::{
        Arc,
        Mutex,
    };

    type Held = Arc<Mutex<Option<Vec<Box<dyn Send>>>>>;

    /// Ends a test encode, as its work does.
    #[derive(Clone)]
    pub(crate) struct EncodeControl {
        end: watch::Sender<Option<Result<(), String>>>,
        aborted: watch::Sender<bool>,
        /// What the encode holds until it ends; `None` once it has.
        held: Held,
    }

    impl EncodeControl {
        /// Ends the encode with `result`, unless it has already ended, letting go of what it
        /// holds first.
        pub(crate) fn finish(&self, result: Result<(), String>) {
            let held = self.held.lock().expect("held values lock").take();
            if held.is_none() {
                return;
            }
            drop(held);
            self.end.send_replace(Some(result));
        }

        pub(crate) fn aborted(&self) -> watch::Receiver<bool> {
            self.aborted.subscribe()
        }

        /// Keeps `value` until the encode ends, as an encode's thread holds its permit.
        pub(crate) fn hold_until_exit(&self, value: impl Send + 'static) {
            if let Some(held) = self.held.lock().expect("held values lock").as_mut() {
                held.push(Box::new(value));
            }
        }
    }

    fn encode(stops_when_aborted: bool) -> (HlsEncode, EncodeControl) {
        let control = EncodeControl {
            end: watch::Sender::new(None),
            aborted: watch::Sender::new(false),
            held: Arc::new(Mutex::new(Some(Vec::new()))),
        };
        let mut ended = control.end.subscribe();
        let abort = control.clone();
        let encode = HlsEncode {
            finished: Box::pin(async move {
                ended.wait_for(Option::is_some).await.map_or_else(
                    |_| Err("dropped".to_string()),
                    |end| end.clone().unwrap_or(Ok(())),
                )
            }),
            abort: Box::new(move || {
                abort.aborted.send_replace(true);
                if stops_when_aborted {
                    abort.finish(Err("aborted".to_string()));
                }
            }),
        };
        (encode, control)
    }

    /// An encode the test ends through the returned control, and completes files of by
    /// publishing them to its job's progress, as a transcode does.
    pub(crate) fn test_encode() -> (HlsEncode, EncodeControl) {
        encode(true)
    }

    /// The restarts of a job whose encode is never left.
    pub(crate) fn no_restarts() -> Restarts {
        let caller = crate::services::auth::caller::Caller::User("amy".to_string());
        Restarts {
            demand: Demand::new(caller, None),
            segments: 1,
            start: Box::new(|_, _| Err("no encode was to be started".to_string())),
        }
    }

    /// [`test_encode`], stuck where it never sees an abort.
    pub(crate) fn test_encode_ignoring_abort() -> (HlsEncode, EncodeControl) {
        encode(false)
    }
}

#[cfg(test)]
mod tests {
    use super::test_encode::*;
    use super::*;
    use crate::services::auth::caller::Caller;
    use std::sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering,
        },
    };
    use tokio::sync::oneshot;

    fn released(permit: &mut oneshot::Receiver<()>) -> bool {
        matches!(permit.try_recv(), Err(oneshot::error::TryRecvError::Closed))
    }

    /// Drives `encode`, which `control` hands a stand-in permit whose receiver is returned.
    fn start(
        encode: HlsEncode,
        control: &EncodeControl,
    ) -> (
        watch::Sender<HlsProgress>,
        CancellationToken,
        oneshot::Receiver<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let progress = watch::Sender::new(HlsProgress::running());
        let stop = CancellationToken::new();
        let (held, permit) = oneshot::channel::<()>();
        control.hold_until_exit(held);
        let driver = tokio::spawn(drive_hls_encode(
            encode,
            no_restarts(),
            progress.clone(),
            stop.clone(),
        ));
        (progress, stop, permit, driver)
    }

    async fn ended(progress: &watch::Sender<HlsProgress>) -> HlsProgress {
        progress
            .subscribe()
            .wait_for(|progress| progress.state != EncodeState::Running)
            .await
            .expect("the driver keeps its sender")
            .clone()
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_encode_releases_its_permit_before_it_is_published() {
        let (encode, control) = test_encode();
        let (progress, _stop, mut permit, driver) = start(encode, &control);

        publish_file(&progress, HlsFile::Segment(1));
        control.finish(Ok(()));
        let end = ended(&progress).await;

        assert_eq!(end.state, EncodeState::Finished);
        assert!(end.ready.contains(HlsFile::Segment(1)));
        assert!(released(&mut permit), "the permit outlived the encode");
        driver.await.expect("driver ended");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_encode_is_published_as_failed() {
        let (encode, control) = test_encode();
        let (progress, _stop, mut permit, driver) = start(encode, &control);

        control.finish(Err("broken input".to_string()));

        assert_eq!(ended(&progress).await.state, EncodeState::Failed);
        assert!(released(&mut permit));
        driver.await.expect("driver ended");
    }

    #[tokio::test(start_paused = true)]
    async fn an_encode_that_never_starts_is_stopped_after_the_startup_window() {
        let (encode, control) = test_encode();
        let (progress, _stop, mut permit, driver) = start(encode, &control);
        let started = Instant::now();

        let end = ended(&progress).await;
        assert_eq!(end.state, EncodeState::Failed);
        assert_eq!(started.elapsed(), HLS_STARTUP_WINDOW);
        assert!(*control.aborted().borrow());
        assert!(released(&mut permit));
        driver.await.expect("driver ended");
    }

    /// Once an encode has completed a file, the stall window, not the longer startup one,
    /// bounds how long it may go without completing another.
    #[tokio::test(start_paused = true)]
    async fn an_encode_that_stops_completing_files_is_stopped_a_stall_window_later() {
        let (encode, control) = test_encode();
        let (progress, _stop, mut permit, driver) = start(encode, &control);
        let publish = |file| publish_file(&progress, file);

        tokio::time::sleep(Duration::from_secs(1)).await;
        publish(HlsFile::Init);
        tokio::time::sleep(HLS_STALL_WINDOW - Duration::from_secs(1)).await;
        publish(HlsFile::Segment(0));
        let last = Instant::now();
        assert!(
            !*control.aborted().borrow(),
            "an encode completing files was stopped"
        );

        let end = ended(&progress).await;
        assert_eq!(end.state, EncodeState::Failed);
        assert_eq!(last.elapsed(), HLS_STALL_WINDOW);
        assert!(*control.aborted().borrow());
        assert!(released(&mut permit));
        driver.await.expect("driver ended");
    }

    /// A file completed before the driver first looks is progress, so an encode that then stops
    /// gets only the stall window.
    #[tokio::test(start_paused = true)]
    async fn a_file_completed_before_the_drivers_first_look_counts_as_progress() {
        let (encode, control) = test_encode();
        let progress = watch::Sender::new(HlsProgress::running());
        publish_file(&progress, HlsFile::Init);
        let started = Instant::now();
        let driver = tokio::spawn(drive_hls_encode(
            encode,
            no_restarts(),
            progress.clone(),
            CancellationToken::new(),
        ));

        assert_eq!(ended(&progress).await.state, EncodeState::Failed);
        assert_eq!(started.elapsed(), HLS_STALL_WINDOW);
        assert!(*control.aborted().borrow());
        driver.await.expect("driver ended");
    }

    /// The startup window runs from when the encode launched, however late its driver first
    /// runs.
    #[tokio::test(start_paused = true)]
    async fn the_startup_window_runs_from_the_launch() {
        let (encode, control) = test_encode();
        let progress = watch::Sender::new(HlsProgress::running());
        let launched = Instant::now();
        let driver = drive_hls_encode(
            encode,
            no_restarts(),
            progress.clone(),
            CancellationToken::new(),
        );

        tokio::time::advance(Duration::from_secs(10)).await;
        driver.await;
        assert_eq!(launched.elapsed(), HLS_STARTUP_WINDOW);
        assert!(*control.aborted().borrow());
        assert_eq!(progress.borrow().state, EncodeState::Failed);
    }

    /// A file completed just before the deadline counts.
    #[tokio::test(start_paused = true)]
    async fn a_file_completed_just_before_the_deadline_keeps_the_encode() {
        let (encode, control) = test_encode();
        let (progress, _stop, _permit, driver) = start(encode, &control);

        tokio::time::sleep(HLS_STARTUP_WINDOW - Duration::from_millis(1)).await;
        publish_file(&progress, HlsFile::Segment(0));
        tokio::time::sleep(HLS_STALL_WINDOW / 2).await;

        assert!(!*control.aborted().borrow(), "the file went unseen");
        assert_eq!(progress.borrow().state, EncodeState::Running);
        control.finish(Ok(()));
        driver.await.expect("driver ended");
    }

    /// The stall window runs from when the encode completed its last file, however late the
    /// driver gets to look.
    #[tokio::test(start_paused = true)]
    async fn the_stall_window_runs_from_when_the_last_file_was_completed() {
        let (encode, control) = test_encode();
        let progress = watch::Sender::new(HlsProgress::running());
        let mut driver = Box::pin(drive_hls_encode(
            encode,
            no_restarts(),
            progress.clone(),
            CancellationToken::new(),
        ));
        assert!(futures::poll!(driver.as_mut()).is_pending());

        tokio::time::advance(Duration::from_secs(1)).await;
        publish_file(&progress, HlsFile::Init);
        let completed = Instant::now();
        tokio::time::advance(HLS_STALL_WINDOW - Duration::from_secs(2)).await;
        assert!(futures::poll!(driver.as_mut()).is_pending());

        driver.await;
        assert_eq!(completed.elapsed(), HLS_STALL_WINDOW);
        assert!(*control.aborted().borrow());
        assert_eq!(progress.borrow().state, EncodeState::Failed);
    }

    /// A paused encode completes nothing for as long as it is paused, and has a stall window from
    /// when it goes on.
    #[tokio::test(start_paused = true)]
    async fn a_paused_encode_is_not_stalled() {
        let (encode, control) = test_encode();
        let (progress, _stop, _permit, driver) = start(encode, &control);
        publish_file(&progress, HlsFile::Segment(0));
        progress.send_modify(HlsProgress::pause);
        tokio::time::sleep(HLS_STALL_WINDOW * 20).await;
        assert!(!*control.aborted().borrow(), "a paused encode was stopped");

        progress.send_modify(|progress| progress.resume(Instant::now()));
        let resumed = Instant::now();
        assert_eq!(ended(&progress).await.state, EncodeState::Failed);
        assert_eq!(resumed.elapsed(), HLS_STALL_WINDOW);
        driver.await.expect("driver ended");
    }

    /// An encode that ends at the instant its deadline falls due ended; it didn't stall.
    #[tokio::test(start_paused = true)]
    async fn an_encode_ending_as_its_deadline_falls_due_is_finished() {
        let ends_at = Instant::now() + HLS_STARTUP_WINDOW;
        let aborted = Arc::new(AtomicUsize::new(0));
        let encode = HlsEncode {
            finished: Box::pin(async move {
                sleep_until(ends_at).await;
                Ok(())
            }),
            abort: Box::new({
                let aborted = Arc::clone(&aborted);
                move || {
                    aborted.fetch_add(1, Ordering::Relaxed);
                }
            }),
        };
        let progress = watch::Sender::new(HlsProgress::running());
        let driver = tokio::spawn(drive_hls_encode(
            encode,
            no_restarts(),
            progress.clone(),
            CancellationToken::new(),
        ));

        assert_eq!(ended(&progress).await.state, EncodeState::Finished);
        assert_eq!(Instant::now(), ends_at);
        assert_eq!(
            aborted.load(Ordering::Relaxed),
            0,
            "an ended encode was aborted"
        );
        driver.await.expect("driver ended");
    }

    /// An encode stuck where it never sees its abort is left behind after the abort timeout, its
    /// waiters told it failed, and holds its permit until it does end.
    #[tokio::test(start_paused = true)]
    async fn a_stuck_encode_is_left_behind_holding_its_permit() {
        let (encode, control) = test_encode_ignoring_abort();
        let (progress, _stop, mut permit, driver) = start(encode, &control);
        let started = Instant::now();

        let end = ended(&progress).await;
        assert_eq!(end.state, EncodeState::Failed);
        assert_eq!(
            started.elapsed(),
            HLS_STARTUP_WINDOW + TRANSCODE_ABORT_TIMEOUT
        );
        assert!(*control.aborted().borrow());
        driver.await.expect("driver ended");
        assert!(
            !released(&mut permit),
            "a running encode's permit was released"
        );

        control.finish(Err("aborted at last".to_string()));
        assert!(released(&mut permit));
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_a_stuck_encode_ends_the_driver_after_the_abort_timeout() {
        let (encode, control) = test_encode_ignoring_abort();
        let (progress, stop, mut permit, driver) = start(encode, &control);
        let started = Instant::now();

        progress.send_modify(|progress| progress.state = EncodeState::TornDown);
        stop.cancel();
        driver.await.expect("driver ended");

        assert_eq!(started.elapsed(), TRANSCODE_ABORT_TIMEOUT);
        assert!(*control.aborted().borrow());
        assert!(
            !released(&mut permit),
            "a running encode's permit was released"
        );
        control.finish(Err("aborted at last".to_string()));
        assert!(released(&mut permit));
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_a_job_aborts_its_encode_and_keeps_the_stoppers_end() {
        let (encode, control) = test_encode();
        let (progress, stop, mut permit, driver) = start(encode, &control);

        progress.send_modify(|progress| progress.state = EncodeState::TornDown);
        stop.cancel();
        driver.await.expect("driver ended");

        assert!(*control.aborted().borrow());
        assert!(released(&mut permit));
        assert_eq!(progress.borrow().state, EncodeState::TornDown);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_driver_aborts_its_encode_and_fails_its_waiters() {
        let (encode, control) = test_encode();
        let (progress, _stop, mut permit, driver) = start(encode, &control);
        tokio::task::yield_now().await;

        driver.abort();
        assert!(driver.await.expect_err("driver aborted").is_cancelled());

        assert!(*control.aborted().borrow());
        assert!(released(&mut permit));
        assert_eq!(progress.borrow().state, EncodeState::Failed);
    }

    #[test]
    fn a_driver_dropped_before_it_runs_aborts_its_encode_and_fails_its_waiters() {
        let (encode, control) = test_encode();
        let progress = watch::Sender::new(HlsProgress::running());
        let (held, mut permit) = oneshot::channel::<()>();
        control.hold_until_exit(held);

        drop(drive_hls_encode(
            encode,
            no_restarts(),
            progress.clone(),
            CancellationToken::new(),
        ));

        assert!(*control.aborted().borrow());
        assert!(released(&mut permit));
        assert_eq!(progress.borrow().state, EncodeState::Failed);
    }

    /// The files a transcode completes after its job has ended, as a stuck one left behind may,
    /// are not published.
    #[tokio::test(start_paused = true)]
    async fn files_completed_after_the_encode_failed_are_not_published() {
        let (encode, control) = test_encode_ignoring_abort();
        let (progress, _stop, _permit, driver) = start(encode, &control);
        assert_eq!(ended(&progress).await.state, EncodeState::Failed);

        publish_file(&progress, HlsFile::Segment(0));

        assert!(!progress.borrow().ready.contains(HlsFile::Segment(0)));
        control.finish(Err("aborted at last".to_string()));
        driver.await.expect("driver ended");
    }

    /// Drives `encode` of a rendition of 20 segments, returning what its job's requests ask through, the job's progress and the
    /// encodes started after it, each with the segment it starts at.
    async fn start_restartable(
        encode: HlsEncode,
    ) -> (
        crate::services::testing::RuntimeTestGuard,
        Demand,
        watch::Sender<HlsProgress>,
        tokio::sync::mpsc::UnboundedReceiver<(u64, EncodeControl)>,
    ) {
        let guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        let demand = Demand::new(Caller::User("amy".to_string()), Some(3));
        let (started, starts) = tokio::sync::mpsc::unbounded_channel();
        let restarts = Restarts {
            demand: demand.clone(),
            segments: 20,
            start: Box::new(move |first, permit| {
                let (encode, control) = test_encode();
                control.hold_until_exit(permit);
                let _ = started.send((first, control));
                Ok(encode)
            }),
        };
        let progress = watch::Sender::new(HlsProgress::running());
        let stop = CancellationToken::new();
        tokio::spawn(drive_hls_encode(encode, restarts, progress.clone(), stop));
        (guard, demand, progress, starts)
    }

    /// A retired encode is stopped, and another started only once a request waits for a file it
    /// left missing, whose end then is the job's.
    #[tokio::test(start_paused = true)]
    async fn a_retired_encode_is_replaced_once_a_request_waits() {
        let (encode, first) = test_encode();
        let (_guard, demand, progress, mut starts) = start_restartable(encode).await;
        let caller = Caller::User("amy".to_string());
        publish_file(&progress, HlsFile::Segment(0));

        demand.retire();
        let mut aborted = first.aborted();
        aborted.wait_for(|aborted| *aborted).await.expect("aborted");
        demand.ask(HlsFile::Segment(0), &caller).served();
        tokio::time::sleep(HLS_STARTUP_WINDOW * 2).await;
        assert!(starts.is_empty(), "an encode was started for nothing");
        assert_eq!(progress.borrow().state, EncodeState::Running);

        let _next = demand.ask(HlsFile::Segment(1), &caller);
        let (at, second) = starts.recv().await.expect("an encode starts");
        assert_eq!(at, 1);
        // Going over what the first completed keeps it from counting as stalled.
        for _ in 0..3 {
            tokio::time::sleep(HLS_STALL_WINDOW - Duration::from_secs(1)).await;
            publish_file(&progress, HlsFile::Segment(0));
        }
        assert_eq!(progress.borrow().state, EncodeState::Running);
        for index in 1..20 {
            publish_file(&progress, HlsFile::Segment(index));
        }
        second.finish(Ok(()));
        assert_eq!(ended(&progress).await.state, EncodeState::Finished);
        assert!(starts.recv().await.is_none(), "another encode was started");
    }

    /// Two encodes would write to the same files, so the job of a retired one that doesn't stop
    /// fails.
    #[tokio::test(start_paused = true)]
    async fn no_encode_starts_beside_one_that_does_not_stop() {
        let (encode, stuck) = test_encode_ignoring_abort();
        let (_guard, demand, progress, mut starts) = start_restartable(encode).await;
        demand.retire();
        let _next = demand.ask(HlsFile::Segment(1), &Caller::User("amy".to_string()));
        assert_eq!(ended(&progress).await.state, EncodeState::Failed);
        assert!(starts.recv().await.is_none(), "another encode was started");
        stuck.finish(Err("aborted at last".to_string()));
    }

    /// A driver leaves an encode for a segment past its reach, starting another there, waits for
    /// a request once one has ended short of the whole rendition, and ends once it is whole.
    #[tokio::test]
    async fn an_encode_is_started_where_a_request_waits() {
        let (encode, first) = test_encode();
        let (_guard, demand, progress, mut starts) = start_restartable(encode).await;
        let caller = Caller::User("amy".to_string());
        let publish = |segments: std::ops::Range<u64>| {
            for index in segments {
                publish_file(&progress, HlsFile::Segment(index));
            }
        };

        publish(0..1);
        let seek = demand.ask(HlsFile::Segment(15), &caller);
        let (at, second) = starts.recv().await.expect("an encode starts");
        assert_eq!(at, 15);
        assert!(*first.aborted().borrow(), "the first runs on");
        publish(15..20);
        seek.served();
        second.finish(Ok(()));

        let back = demand.ask(HlsFile::Segment(1), &caller);
        let (at, third) = starts.recv().await.expect("an encode starts");
        assert_eq!(at, 1);
        assert_eq!(progress.borrow().state, EncodeState::Running);
        publish(1..15);
        back.served();
        third.finish(Ok(()));
        assert_eq!(ended(&progress).await.state, EncodeState::Finished);
        assert!(starts.recv().await.is_none(), "another encode was started");
    }

    /// A seek given up while the encode it stopped still ends, before that one wrote the init
    /// segment, leaves the request for it to start an encode.
    #[tokio::test]
    async fn an_encode_is_started_for_the_init_segment_alone() {
        let (encode, first) = test_encode_ignoring_abort();
        let (_guard, demand, progress, mut starts) = start_restartable(encode).await;
        let caller = Caller::User("amy".to_string());
        let seek = demand.ask(HlsFile::Segment(15), &caller);
        let mut aborted = first.aborted();
        aborted.wait_for(|aborted| *aborted).await.expect("aborted");
        let init = demand.ask(HlsFile::Init, &caller);
        drop(seek);
        first.finish(Err("aborted".to_string()));

        let started = tokio::time::timeout(Duration::from_secs(60), starts.recv()).await;
        let (at, second) = started.expect("in time").expect("an encode starts");
        assert_eq!(at, 0);
        publish_file(&progress, HlsFile::Init);
        init.served();
        second.finish(Ok(()));
        assert_eq!(ended(&progress).await.state, EncodeState::Finished);
    }
}
