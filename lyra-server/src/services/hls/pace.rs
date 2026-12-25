// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Keeps an HLS encode near what its listeners ask for. An encode pauses once it is
//! [`RUN_AHEAD`] segments past the furthest one asked for, on its own thread and between two
//! segments, so it goes on from there when a listener comes nearer, with nothing encoded twice
//! and no join in the audio. A paused encode holds no transcoding permit, and one more than
//! [`KEEP_AHEAD`] segments ahead lets others take the one it holds. A listener that left asks
//! for nothing more, so its encode pauses too, until its session ends.
//!
//! Where a request waits for a segment the encode won't reach soon, as a seek's does, the job's
//! [`driver`](super::driver) stops the encode and starts another there, whose segments join the
//! others. An encode that reaches segments completed before is stopped too, and another started
//! once a request waits for a segment still missing. A job has one encode at a time, so one for
//! listeners apart goes between them, completing what each waits for before it leaves, or
//! [`TURN`] segments where one keeps asking for more. A codec whose encodes only join from the
//! rendition's start is encoded from there on instead.
//!
//! An encode is charged to someone it encodes for. Once whoever its permit is charged to neither
//! waits for it nor is within [`KEEP_AHEAD`] segments of it, it is charged to someone waiting
//! instead, or with no one waiting to the listener it runs ahead of. Where none of them has room
//! for another encode it pauses until one has, so that no one runs more than their limit on
//! another's permit.
//!
//! A paused encode still holds a thread, its source file and its codec's state, so only
//! [`MAX_PAUSED`] of them are kept. Past that one is retired: it ends, and the job's
//! driver starts another once a request waits for a file still missing.

use std::{
    cell::RefCell,
    cmp::Reverse,
    collections::BTreeMap,
    ops::Range,
    sync::Mutex,
};

use lyra_transcode::HlsFile;
use tokio::{
    sync::watch,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::{
    driver::publish_file,
    progress::{
        HlsProgress,
        ReadySegments,
    },
};
use crate::services::{
    auth::caller::Caller,
    transcoding::capacity::{
        self,
        TranscodePermit,
    },
};

/// How many segments past the furthest asked for an encode completes before it pauses: five
/// minutes of audio, so most tracks are encoded whole in one go.
const RUN_AHEAD: u64 = 50;
/// How many segments past the furthest asked for an encode completes before others may take its
/// permit.
const KEEP_AHEAD: u64 = 3;
/// How many segments an encode completes before it goes to a segment elsewhere waited for longer
/// than any it completes soon: few, so the wait is short, and more than starting another costs.
const TURN: u64 = 8;
/// How many paused encodes are kept, of all jobs together. Whoever plays a track longer than
/// [`RUN_AHEAD`] has one most of the time.
pub(crate) const MAX_PAUSED: usize = 16;

/// What a job's listeners asked for, which its encode is paced by.
#[derive(Clone)]
pub(crate) struct Demand(watch::Sender<Asked>);

struct Asked {
    /// Whom each request waiting is for, by the file it waits for and its number.
    waiting: BTreeMap<(HlsFile, u64), Caller>,
    /// How many requests were made.
    requests: u64,
    /// When the last was made.
    asked_at: Instant,
    /// The furthest segment served since the encode started, and to whom.
    served: u64,
    listener: Caller,
    /// How far each listener was served since the encode started, of those it may still be near.
    reached: Vec<(Caller, u64)>,
    /// The segments completed by the job's encode since it started, with the next it completes at
    /// their end; `None` where it completes no more, as one retired doesn't.
    run: Option<Range<u64>>,
    /// How many segments past the next one the encode is left to complete for a request, rather
    /// than another started there; `None` where one starts only at the rendition's start.
    reach: Option<u64>,
}

impl Asked {
    fn furthest(&self) -> u64 {
        let waiting = match self.waiting.last_key_value() {
            Some(((HlsFile::Segment(index), _), _)) => *index,
            Some(((HlsFile::Init, _), _)) | None => 0,
        };
        waiting.max(self.served)
    }

    /// The requests waiting for files missing from `ready`, in the files' order.
    fn missing(&self, ready: &ReadySegments) -> impl Iterator<Item = (HlsFile, &Caller)> {
        (self.waiting.iter())
            .map(|(&(file, _), caller)| (file, caller))
            .filter(|&(file, _)| !ready.contains(file))
    }

    /// Whether an encode about to complete segment `next` stays charged as `permit` is: whoever it
    /// is charged to waits for a file of it, or is just behind it, or is the one it runs ahead of
    /// while no one waits for it to go on.
    fn keeps(&self, permit: &TranscodePermit, next: u64, ready: &ReadySegments) -> bool {
        (self.waiting.values()).any(|caller| permit.is_charged_to(caller))
            || (self.reached.iter())
                .any(|(caller, at)| next <= at + KEEP_AHEAD && permit.is_charged_to(caller))
            || (self.missing(ready).next().is_none() && permit.is_charged_to(&self.listener))
    }

    /// The segments missing from `ready` that requests wait for, in order, with the requests'
    /// numbers.
    fn missing_segments(&self, ready: &ReadySegments) -> impl Iterator<Item = (u64, u64)> {
        (self.waiting.keys()).filter_map(|&(file, number)| match file {
            HlsFile::Segment(index) if !ready.contains(file) => Some((index, number)),
            _ => None,
        })
    }

    /// Whether the encode running is to stop: it completes no more, or a request waits for a
    /// segment missing from `ready`, and none for a file the encode completes soon, as it does the
    /// init segment first of all. Those that do hold it for [`TURN`] segments, and then only while
    /// they wait longer.
    fn leaves(&self, ready: &ReadySegments) -> bool {
        let Some(run) = &self.run else { return true };
        let Some(reach) = self.reach else {
            return false;
        };
        let soon = run.end..=run.end + reach;
        if (self.missing(ready)).any(|(file, _)| file == HlsFile::Init) {
            return false;
        }
        let longest = (self.missing_segments(ready)).min_by_key(|&(_, number)| number);
        longest.is_some_and(|(index, _)| {
            !soon.contains(&index)
                && (run.end - run.start >= TURN
                    || !(self.missing_segments(ready)).any(|(index, _)| soon.contains(&index)))
        })
    }

    /// The segment to start an encode at for the requests waiting for files missing from `ready`:
    /// the one waited for longest, or the first the encode reaches it from soon. Each encode
    /// completes the init segment too.
    fn start(&self, ready: &ReadySegments) -> Option<u64> {
        self.missing(ready).next()?;
        let longest = (self.missing_segments(ready)).min_by_key(|&(_, number)| number);
        let (Some(reach), Some((longest, _))) = (self.reach, longest) else {
            return Some(0);
        };
        (self.missing_segments(ready))
            .map(|(index, _)| index)
            .find(|index| (*index..=index + reach).contains(&longest))
    }

    /// Whom an encode may be charged to when it needs a permit to go on: whoever waits for a file
    /// missing from `ready`, or with no one waiting, the listener it runs ahead of.
    fn payers(&self, ready: &ReadySegments) -> Vec<Caller> {
        let mut payers = Vec::new();
        for (_, caller) in self.missing(ready) {
            if !payers.contains(caller) {
                payers.push(caller.clone());
            }
        }
        if payers.is_empty() {
            payers.push(self.listener.clone());
        }
        payers
    }
}

impl Demand {
    /// The demand of a new playlist, whose listener starts at its first segment, and whose encode
    /// completes `reach` segments about as soon as another starts within the rendition; `None`
    /// where none can.
    pub(crate) fn new(caller: Caller, reach: Option<u64>) -> Self {
        Self(watch::Sender::new(Asked {
            waiting: BTreeMap::new(),
            requests: 0,
            asked_at: Instant::now(),
            served: 0,
            reached: vec![(caller.clone(), 0)],
            listener: caller,
            run: Some(0..0),
            reach,
        }))
    }

    /// Asks for `file` on behalf of `caller` until the returned request is served or dropped: a
    /// request given up, as by a seek elsewhere, leaves nothing for the encode to run to.
    pub(crate) fn ask(&self, file: HlsFile, caller: &Caller) -> SegmentRequest {
        let mut key = (file, 0);
        self.0.send_modify(|asked| {
            asked.requests += 1;
            key.1 = asked.requests;
            asked.waiting.insert(key, caller.clone());
            asked.asked_at = Instant::now();
        });
        SegmentRequest {
            demand: self.0.clone(),
            key,
        }
    }

    /// Waits until the job's encode is to stop: it is retired, it reached segments completed
    /// before, or a request waits for a segment it doesn't complete soon.
    pub(crate) async fn leaves(&self, progress: &watch::Sender<HlsProgress>) {
        // The sender is held here, so this never fails.
        let _ = (self.0.subscribe())
            .wait_for(|asked| asked.leaves(&progress.borrow().ready))
            .await;
    }

    /// Waits, with no encode running, until a request waits for a file missing from `progress`,
    /// and for the permit of the encode to start for it, charged to whoever of those waiting has
    /// room first. Returns the segment to start at too.
    pub(crate) async fn next_start(
        &self,
        progress: &watch::Sender<HlsProgress>,
    ) -> (u64, TranscodePermit) {
        let mut demand = self.0.subscribe();
        loop {
            let next = {
                let asked = demand.borrow_and_update();
                let ready = &progress.borrow().ready;
                (asked.start(ready)).map(|first| (first, asked.payers(ready)))
            };
            let start = async {
                match &next {
                    Some((first, callers)) => {
                        (*first, capacity::acquire_to_resume(callers, false).await)
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                // A request given up goes before the permit that comes free to it.
                biased;
                Ok(()) = demand.changed() => {}
                (first, permit) = start => {
                    let payer = (next.iter().flat_map(|(_, callers)| callers))
                        .find(|caller| permit.is_charged_to(caller));
                    self.0.send_modify(|asked| {
                        asked.run = Some(first..first);
                        asked.served = first;
                        asked.reached.clear();
                        if let Some(payer) = payer {
                            asked.listener = payer.clone();
                        }
                    });
                    return (first, permit);
                }
            }
        }
    }
}

/// A request waiting for a segment.
pub(crate) struct SegmentRequest {
    demand: watch::Sender<Asked>,
    /// The file it is for, and its number.
    key: (HlsFile, u64),
}

impl SegmentRequest {
    /// Counts the segment as reached by its listener, whom the encode then runs ahead of where
    /// none is further: not one another encode completed.
    pub(crate) fn served(self) {
        let HlsFile::Segment(index) = self.key.0 else {
            return;
        };
        self.demand.send_modify(|asked| {
            if !(asked.run.as_ref()).is_some_and(|run| run.start <= index && index <= run.end) {
                return;
            }
            let Some(caller) = asked.waiting.get(&self.key).cloned() else {
                return;
            };
            if index >= asked.served {
                asked.served = index;
                asked.listener = caller.clone();
            }
            match (asked.reached.iter_mut()).find(|(listener, _)| *listener == caller) {
                Some((_, at)) => *at = index.max(*at),
                None => asked.reached.push((caller, index)),
            }
            // The encode is past the furthest served, so it never comes near these again.
            let served = asked.served;
            asked.reached.retain(|(_, at)| at + KEEP_AHEAD >= served);
        });
    }
}

impl Drop for SegmentRequest {
    fn drop(&mut self) {
        self.demand.send_modify(|asked| {
            asked.waiting.remove(&self.key);
        });
    }
}

/// The paused encodes, by the demand of each one's job.
static PAUSED: Mutex<Vec<watch::Sender<Asked>>> = Mutex::new(Vec::new());

fn paused_encodes() -> std::sync::MutexGuard<'static, Vec<watch::Sender<Asked>>> {
    PAUSED.lock().unwrap_or_else(|err| err.into_inner())
}

/// Counts a job's encode among the paused until dropped. Past [`MAX_PAUSED`] of them it retires
/// one, which may be this one.
struct PausedEncode(watch::Sender<Asked>);

impl PausedEncode {
    fn count(demand: &watch::Sender<Asked>) -> Self {
        let mut paused = paused_encodes();
        paused.push(demand.clone());
        if paused.len() > MAX_PAUSED {
            let retired = to_retire(&paused);
            (paused.swap_remove(retired)).send_modify(|asked| asked.run = None);
        }
        Self(demand.clone())
    }
}

impl Drop for PausedEncode {
    fn drop(&mut self) {
        paused_encodes().retain(|demand| !demand.same_channel(&self.0));
    }
}

/// Which of the `paused` encodes to retire: of the listener with the most, so that no one's many
/// cost another's, the one asked for anything longest ago, before any that a request waits for.
fn to_retire(paused: &[watch::Sender<Asked>]) -> usize {
    let paused = (paused.iter())
        .map(|demand| {
            let asked = demand.borrow();
            (
                asked.listener.clone(),
                !asked.waiting.is_empty(),
                asked.asked_at,
            )
        })
        .collect::<Vec<_>>();
    let held = |listener| (paused.iter()).filter(|(of, ..)| of == listener).count();
    (0..paused.len())
        .min_by_key(|&index| {
            let (listener, waited_for, asked_at) = &paused[index];
            (Reverse(held(listener)), *waited_for, *asked_at)
        })
        .expect("a paused encode")
}

/// Paces one encode, on its thread.
pub(crate) struct Pace {
    demand: watch::Sender<Asked>,
    /// The encode's permit, until it is given up or taken. Dropped with the encode, so an encode
    /// stuck where it never sees an abort keeps counting against the limits.
    permit: RefCell<Option<TranscodePermit>>,
    progress: watch::Sender<HlsProgress>,
    aborted: CancellationToken,
    /// The segments of the playlist, after the last of which there is nothing to hold back.
    segments: u64,
}

impl Pace {
    /// The pace of an encode of `segments` segments that holds `permit`, publishes to `progress`
    /// and stops once `aborted`.
    pub(crate) fn new(
        demand: &Demand,
        permit: TranscodePermit,
        progress: watch::Sender<HlsProgress>,
        aborted: CancellationToken,
        segments: u64,
    ) -> Self {
        Self {
            demand: demand.0.clone(),
            permit: RefCell::new(Some(permit)),
            progress,
            aborted,
            segments,
        }
    }

    /// Publishes `file` as completed, then holds the encode's thread back until the segment after
    /// it is to be encoded, or the encode is aborted, as one that completes no more is.
    pub(crate) fn completed(&self, file: HlsFile) {
        publish_file(&self.progress, file);
        if let HlsFile::Segment(index) = file
            && index + 1 < self.segments
        {
            futures::executor::block_on(self.hold(index + 1));
        }
    }

    async fn hold(&self, next: u64) {
        // Another encode completed the segments from there on.
        let joined = (self.progress.borrow().ready).contains(HlsFile::Segment(next));
        let mut demand = self.demand.subscribe();
        self.demand.send_modify(|asked| {
            // One aborted is no longer the job's encode.
            if !self.aborted.is_cancelled() {
                let done = joined && asked.reach.is_some();
                asked.run = (asked.run.take())
                    .filter(|_| !done)
                    .map(|run| run.start..next);
            }
        });
        let mut counted = None;
        let mut paused = false;
        while !self.aborted.is_cancelled() {
            let (running, ahead, payers, keeps) = {
                let asked = demand.borrow_and_update();
                let ready = &self.progress.borrow().ready;
                (
                    asked.run.is_some(),
                    next.saturating_sub(asked.furthest()),
                    asked.payers(ready),
                    (self.permit.borrow().as_ref())
                        .is_some_and(|permit| asked.keeps(permit, next, ready)),
                )
            };
            if !running {
                self.permit.take();
                return self.aborted.cancelled().await;
            }
            let spare = ahead > KEEP_AHEAD;
            // One not kept here, given up or taken by another encode, is let go at once.
            let held = (self.permit.take())
                .filter(|_| ahead <= RUN_AHEAD)
                .and_then(|permit| match keeps {
                    true => Some(permit),
                    false => permit.charged_to_one_of(&payers),
                })
                .filter(|permit| permit.set_spare(spare));
            if held.is_some() {
                self.permit.replace(held);
                break;
            }
            if !paused {
                paused = true;
                self.progress.send_modify(HlsProgress::pause);
            }
            if counted.is_none() {
                counted = Some(PausedEncode::count(&self.demand));
            }
            let permit = async {
                if ahead > RUN_AHEAD {
                    std::future::pending().await
                } else {
                    capacity::acquire_to_resume(&payers, spare).await
                }
            };
            tokio::select! {
                // A request given up goes before the permit that comes free to it.
                biased;
                () = self.aborted.cancelled() => {}
                // The demand's sender is held here, so this never fails.
                Ok(()) = demand.changed() => {}
                permit = permit => {
                    self.permit.replace(Some(permit));
                    // No longer counted, it can't be retired from here on, but may have been.
                    counted = None;
                }
            }
        }
        if paused {
            self.progress
                .send_modify(|progress| progress.resume(Instant::now()));
        }
    }
}

#[cfg(test)]
impl Demand {
    /// Retires the job's encode, as having too many paused does.
    pub(crate) fn retire(&self) {
        self.0.send_modify(|asked| asked.run = None);
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::progress::EncodeState,
        *,
    };
    use crate::services::transcoding::capacity::{
        Limits,
        TranscodeCapacity,
    };
    use std::{
        sync::Arc,
        time::Duration,
    };

    const REACH: u64 = 3;

    fn user(name: &str) -> Caller {
        Caller::User(name.to_string())
    }

    /// An encode of `segments` segments on a thread of its own, which completes them as fast as
    /// its pace lets it.
    struct Paced {
        demand: Demand,
        progress: watch::Sender<HlsProgress>,
        aborted: CancellationToken,
        thread: std::thread::JoinHandle<u64>,
    }

    fn encode(segments: u64, permit: TranscodePermit) -> Paced {
        let demand = Demand::new(user("amy"), Some(REACH));
        let progress = watch::Sender::new(HlsProgress::running());
        let aborted = CancellationToken::new();
        let pace = Pace::new(&demand, permit, progress.clone(), aborted.clone(), segments);
        let stopped = aborted.clone();
        let thread = std::thread::spawn(move || {
            pace.completed(HlsFile::Init);
            let mut completed = 0;
            while completed < segments && !stopped.is_cancelled() {
                pace.completed(HlsFile::Segment(completed));
                completed += 1;
            }
            completed
        });
        Paced {
            demand,
            progress,
            aborted,
            thread,
        }
    }

    impl Paced {
        /// Waits for the encode to pause once it completed segment `last`, and none after it.
        async fn paused_after(&self, last: u64) {
            let progress = tokio::time::timeout(
                Duration::from_secs(60),
                self.progress.subscribe().wait_for(|progress| {
                    progress.paused && progress.ready.contains(HlsFile::Segment(last))
                }),
            )
            .await
            .expect("the encode paused")
            .expect("the progress is published")
            .clone();
            assert_eq!(progress.state, EncodeState::Running);
            assert!(!progress.ready.contains(HlsFile::Segment(last + 1)));
        }

        fn join(self) -> u64 {
            self.thread.join().expect("the encode's thread ended")
        }
    }

    /// The permits of `capacity` free to `caller`, under a limit of `global`.
    fn free(capacity: &Arc<TranscodeCapacity>, global: u32) -> usize {
        let limits = Limits {
            global,
            per_user: 0,
        };
        let held = std::iter::from_fn(|| capacity.try_acquire(limits, &user("bob")).ok())
            .collect::<Vec<_>>();
        held.len()
    }

    fn permit(capacity: &Arc<TranscodeCapacity>) -> TranscodePermit {
        let limits = Limits {
            global: 1,
            per_user: 0,
        };
        capacity
            .try_acquire(limits, &user("amy"))
            .expect("a permit")
    }

    async fn reset() -> crate::services::testing::RuntimeTestGuard {
        let guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        guard
    }

    #[tokio::test]
    async fn an_encode_runs_a_bounded_way_ahead_and_goes_on_as_it_is_asked() {
        let _guard = reset().await;
        let capacity = Arc::new(TranscodeCapacity::default());
        let encode = encode(1_000, permit(&capacity));
        encode.paused_after(RUN_AHEAD).await;
        assert_eq!(free(&capacity, 1), 1, "a paused encode holds no permit");

        // A segment served moves the encode on by as many.
        let caller = user("amy");
        encode.demand.ask(HlsFile::Segment(10), &caller).served();
        encode.paused_after(RUN_AHEAD + 10).await;
        // One already served, as a listener going back asks for, doesn't.
        encode.demand.ask(HlsFile::Segment(2), &caller).served();
        encode.paused_after(RUN_AHEAD + 10).await;

        // A request ahead of the encode takes it there, and on only once served.
        let seek = encode.demand.ask(HlsFile::Segment(300), &caller);
        encode.paused_after(300 + RUN_AHEAD).await;
        drop(seek);
        encode.aborted.cancel();
        assert_eq!(encode.join(), 300 + RUN_AHEAD + 1);
    }

    #[tokio::test]
    async fn an_encode_near_its_end_is_not_held_back_past_it() {
        let _guard = reset().await;
        let capacity = Arc::new(TranscodeCapacity::default());
        let encode = encode(RUN_AHEAD + 1, permit(&capacity));
        assert_eq!(encode.join(), RUN_AHEAD + 1);
        assert_eq!(free(&capacity, 1), 1);
    }

    #[test]
    fn a_request_given_up_asks_for_nothing() {
        let demand = Demand::new(user("amy"), Some(REACH));
        demand.0.send_modify(|asked| asked.run = Some(0..20));
        let furthest = || demand.0.borrow().furthest();
        let seek = demand.ask(HlsFile::Segment(500), &user("bob"));
        let next = demand.ask(HlsFile::Segment(3), &user("amy"));
        assert_eq!(furthest(), 500);
        drop(seek);
        assert_eq!(furthest(), 3);
        next.served();
        assert_eq!(furthest(), 3);
        demand.ask(HlsFile::Init, &user("amy")).served();
        assert_eq!(furthest(), 3);
    }

    /// An encode is charged to whoever waits for what it has yet to complete, and with no one
    /// waiting to its furthest listener: not to whoever asks for a segment it completed.
    #[test]
    fn an_encode_is_charged_to_those_it_goes_on_for() {
        let demand = Demand::new(user("amy"), Some(REACH));
        let mut ready = ReadySegments::default();
        for index in 0..10 {
            ready.mark_ready(HlsFile::Segment(index));
        }
        demand.0.send_modify(|asked| asked.run = Some(0..20));
        let payers = || demand.0.borrow().payers(&ready);
        assert_eq!(payers(), [user("amy")]);

        demand.ask(HlsFile::Segment(5), &user("bob")).served();
        assert_eq!(payers(), [user("bob")]);
        demand.ask(HlsFile::Segment(3), &user("amy")).served();
        assert_eq!(payers(), [user("bob")]);

        let cached = demand.ask(HlsFile::Segment(4), &user("cat"));
        assert_eq!(payers(), [user("bob")]);
        let waiting = [(12, "dan"), (10, "amy"), (11, "dan")]
            .map(|(index, name)| demand.ask(HlsFile::Segment(index), &user(name)));
        assert_eq!(payers(), [user("amy"), user("dan")]);
        drop((cached, waiting));
        assert_eq!(payers(), [user("bob")]);
    }

    #[tokio::test]
    async fn an_encode_pauses_when_its_spare_permit_is_taken() {
        let _guard = reset().await;
        let limits = Limits {
            global: 1,
            per_user: 0,
        };
        let capacity = Arc::new(TranscodeCapacity::default());
        let demand = Demand::new(user("amy"), Some(REACH));
        let progress = watch::Sender::new(HlsProgress::running());
        let aborted = CancellationToken::new();
        let pace = Pace::new(
            &demand,
            permit(&capacity),
            progress.clone(),
            aborted.clone(),
            1_000,
        );
        for index in 0..KEEP_AHEAD {
            pace.completed(HlsFile::Segment(index));
            assert!(
                capacity.try_acquire(limits, &user("bob")).is_err(),
                "an encode {} segments ahead keeps its permit",
                index + 1
            );
        }
        pace.completed(HlsFile::Segment(KEEP_AHEAD));
        let taken = capacity
            .try_acquire(limits, &user("bob"))
            .expect("the spare permit is taken");
        assert!(!progress.borrow().paused, "until the encode checks");

        // The encode goes on with a permit of the server's own pool, which this test leaves free.
        pace.completed(HlsFile::Segment(KEEP_AHEAD + 1));
        let resumed = progress.borrow().clone();
        assert!(!resumed.paused);
        assert_eq!(free(&capacity, 1), 0, "the taker holds the only permit");
        drop(taken);
        assert_eq!(free(&capacity, 1), 1);
    }

    /// Every permit `name` may hold of the server's own pool.
    fn fill(name: &str) -> Vec<TranscodePermit> {
        std::iter::from_fn(|| capacity::try_acquire_for(&user(name)).ok()).collect()
    }

    /// A paused encode goes on once anyone waiting for it has room, whoever else asked it for
    /// what it completed long before.
    #[tokio::test]
    async fn a_paused_encode_goes_on_with_a_permit_of_whoever_waits_for_it() {
        let _guard = reset().await;
        let capacity = Arc::new(TranscodeCapacity::default());
        let encode = encode(1_000, permit(&capacity));
        encode.paused_after(RUN_AHEAD).await;
        let (amys, bobs) = (fill("amy"), fill("bob"));
        let went_on = async |last| {
            tokio::time::timeout(
                Duration::from_secs(60),
                (encode.progress.subscribe())
                    .wait_for(|progress| progress.ready.contains(HlsFile::Segment(last))),
            )
            .await
            .expect("the encode went on")
            .expect("the progress is published");
        };

        let next = encode
            .demand
            .ask(HlsFile::Segment(RUN_AHEAD + 1), &user("amy"));
        encode
            .demand
            .ask(HlsFile::Segment(0), &user("bob"))
            .served();
        drop(amys);
        went_on(RUN_AHEAD + 1).await;
        next.served();
        encode.paused_after(2 * RUN_AHEAD + 1).await;

        let _amys = fill("amy");
        let far = 2 * RUN_AHEAD + 2;
        let _waiting =
            ["amy", "bob"].map(|name| encode.demand.ask(HlsFile::Segment(far), &user(name)));
        drop(bobs);
        went_on(far).await;
        encode.aborted.cancel();
        encode.join();
    }

    /// A running encode is charged to someone it still encodes for: with others waiting for
    /// missing segments, not to a listener it has left behind.
    #[tokio::test]
    async fn a_running_encode_is_charged_to_whoever_waits_once_its_payer_needs_it_no_more() {
        let _guard = reset().await;
        let room = fill("amy").len();
        let demand = Demand::new(user("amy"), None);
        let progress = watch::Sender::new(HlsProgress::running());
        let aborted = CancellationToken::new();
        let permit = capacity::try_acquire_for(&user("amy")).expect("amy has room");
        let pace = Pace::new(&demand, permit, progress.clone(), aborted.clone(), 1_000);

        let _seek = demand.ask(HlsFile::Segment(500), &user("bob"));
        for index in 0..KEEP_AHEAD {
            pace.completed(HlsFile::Segment(index));
            assert_eq!(fill("amy").len(), room - 1, "amy is just behind it");
        }
        pace.completed(HlsFile::Segment(KEEP_AHEAD));
        assert_eq!(fill("amy").len(), room, "amy pays no more");
        assert_eq!(fill("bob").len(), room - 1, "bob does");
        assert!(!progress.borrow().paused);
    }

    /// Nor is it charged to one it has left behind for a listener who waits for each segment only
    /// until it completes, so that no one waits as it checks.
    #[tokio::test]
    async fn a_running_encode_is_charged_to_a_listener_who_keeps_up_with_it() {
        let _guard = reset().await;
        let room = fill("amy").len();
        let demand = Demand::new(user("amy"), None);
        let progress = watch::Sender::new(HlsProgress::running());
        let permit = capacity::try_acquire_for(&user("amy")).expect("amy has room");
        let pace = Pace::new(
            &demand,
            permit,
            progress.clone(),
            CancellationToken::new(),
            1_000,
        );
        for index in 0..=KEEP_AHEAD {
            assert_eq!(fill("amy").len(), room - 1, "amy is just behind it");
            let next = demand.ask(HlsFile::Segment(index), &user("bob"));
            pace.completed(HlsFile::Segment(index));
            next.served();
        }
        assert_eq!(fill("amy").len(), room, "amy pays no more");
        assert_eq!(fill("bob").len(), room - 1, "bob does");
        assert!(!progress.borrow().paused);
    }

    /// With no room for anyone waiting, an encode its payer needs no more pauses until there is.
    #[tokio::test]
    async fn an_encode_no_one_waiting_has_room_for_pauses_until_one_has() {
        let _guard = reset().await;
        let bobs = fill("bob");
        let demand = Demand::new(user("amy"), None);
        let progress = watch::Sender::new(HlsProgress::running());
        let permit = capacity::try_acquire_for(&user("amy")).expect("amy has room");
        let pace = Pace::new(
            &demand,
            permit,
            progress.clone(),
            CancellationToken::new(),
            1_000,
        );
        let _seek = demand.ask(HlsFile::Segment(500), &user("bob"));
        let thread = std::thread::spawn(move || {
            for index in 0..=KEEP_AHEAD + 1 {
                pace.completed(HlsFile::Segment(index));
            }
            pace
        });
        let mut updates = progress.subscribe();
        let paused = tokio::time::timeout(
            Duration::from_secs(5),
            updates.wait_for(|progress| progress.paused),
        );
        paused
            .await
            .expect("the encode paused")
            .expect("the progress is published");
        assert!(!(progress.borrow().ready).contains(HlsFile::Segment(KEEP_AHEAD + 1)));

        drop(bobs);
        let pace = thread.join().expect("the encode went on");
        assert!(
            (pace.permit.borrow().as_ref())
                .is_some_and(|permit| permit.is_charged_to(&user("bob")))
        );
    }

    /// The permit of an encode to start is waited for on behalf of the requests waiting now.
    #[tokio::test]
    async fn a_start_looks_again_as_requests_change() {
        let _guard = reset().await;
        let demand = Demand::new(user("amy"), Some(REACH));
        let progress = watch::Sender::new(HlsProgress::running());
        demand.retire();
        let _amys = fill("amy");
        let mut start = std::pin::pin!(demand.next_start(&progress));
        assert!(futures::poll!(start.as_mut()).is_pending());
        let given_up = demand.ask(HlsFile::Segment(5), &user("amy"));
        assert!(futures::poll!(start.as_mut()).is_pending());

        drop(given_up);
        let _wanted = demand.ask(HlsFile::Init, &user("bob"));
        let (first, permit) = tokio::time::timeout(Duration::from_secs(60), start)
            .await
            .expect("bob has room");
        assert!(permit.is_charged_to(&user("bob")));
        assert_eq!(demand.0.borrow().listener, user("bob"));
        assert_eq!(first, 0, "the init segment comes with the first");
        assert_eq!(demand.0.borrow().run, Some(0..0));
    }

    /// Of too many paused encodes, one of the listener with the most is retired, asked longest
    /// ago and waited for by no one.
    #[test]
    fn the_encode_retired_is_one_of_the_listener_with_the_most() {
        let paused =
            ["amy", "bob", "bob", "amy", "bob"].map(|name| Demand::new(user(name), Some(REACH)).0);
        let start = Instant::now();
        for (index, demand) in paused.iter().enumerate() {
            let asked_at = start + Duration::from_secs(index as u64);
            demand.send_modify(|asked| asked.asked_at = asked_at);
        }
        assert_eq!(to_retire(&paused), 1);

        let waiting = Demand(paused[1].clone()).ask(HlsFile::Segment(1), &user("bob"));
        assert_eq!(to_retire(&paused), 2);
        drop(waiting);
        assert_eq!(to_retire(&paused[..2]), 0, "none has more than another");
    }

    /// An encode is left for a segment waited for past its reach, and not for a file it completes
    /// soon, whoever else waits.
    #[test]
    fn an_encode_is_left_for_a_segment_past_its_reach() {
        let demand = Demand::new(user("amy"), Some(REACH));
        let mut ready = ReadySegments::default();
        for index in 100..104 {
            ready.mark_ready(HlsFile::Segment(index));
        }
        demand.0.send_modify(|asked| asked.run = Some(100..104));
        let leaves = |ready: &ReadySegments| demand.0.borrow().leaves(ready);
        let start = |ready: &ReadySegments| demand.0.borrow().start(ready);
        let ask = |file| demand.ask(file, &user("amy"));
        let completed = ask(HlsFile::Segment(102));
        assert!(!leaves(&ready));
        assert_eq!(start(&ready), None);

        let init = ask(HlsFile::Init);
        assert_eq!(start(&ready), Some(0));
        let far = ask(HlsFile::Segment(104 + REACH + 1));
        assert!(!leaves(&ready), "the init segment comes first");
        assert_eq!(start(&ready), Some(104 + REACH + 1));
        ready.mark_ready(HlsFile::Init);
        assert!(leaves(&ready));
        let before = ask(HlsFile::Segment(99));
        assert_eq!(
            start(&ready),
            Some(104 + REACH + 1),
            "the one waited for longest goes first"
        );
        let just_before = ask(HlsFile::Segment(105));
        assert_eq!(start(&ready), Some(105), "from where it is reached soon");
        drop(just_before);
        let near = ask(HlsFile::Segment(104 + REACH));
        assert!(!leaves(&ready), "the encode completes what it is about to");
        demand.0.send_modify(|asked| asked.reach = None);
        drop(near);
        assert!(!leaves(&ready), "no other encode gets there sooner");
        assert_eq!(start(&ready), Some(0));

        drop((init, far, before, completed));
        assert!(!leaves(&ready));
        demand.retire();
        assert!(leaves(&ready));
    }

    /// Requests that keep coming within an encode's reach hold it off a segment past it only for so
    /// long, and it then stays there as long too.
    #[test]
    fn a_segment_past_an_encodes_reach_gets_its_turn() {
        let demand = Demand::new(user("amy"), Some(REACH));
        let mut ready = ReadySegments::default();
        ready.mark_ready(HlsFile::Init);
        let run = |run| demand.0.send_modify(|asked| asked.run = Some(run));
        let leaves = || demand.0.borrow().leaves(&ready);
        let start = || demand.0.borrow().start(&ready);
        let ask = |index, name| demand.ask(HlsFile::Segment(index), &user(name));

        run(0..20);
        let before = ask(21, "amy");
        let far = ask(500, "bob");
        let after = ask(22, "amy");
        assert!(!leaves(), "one asked for before goes first");
        drop(before);
        assert!(leaves());
        assert_eq!(start(), Some(500));

        run(500..501);
        drop(far);
        let mut next = ask(501, "bob");
        assert!(!leaves(), "it has only just come");
        run(500..500 + TURN);
        drop(std::mem::replace(&mut next, ask(500 + TURN, "bob")));
        assert!(leaves(), "amy waits longer");
        assert_eq!(start(), Some(22));
        drop(after);
        assert!(!leaves());
    }

    /// Segments served of those another encode completed before don't move the one running on.
    #[test]
    fn only_segments_of_the_encode_running_count_as_reached() {
        let demand = Demand::new(user("amy"), Some(REACH));
        demand.0.send_modify(|asked| {
            asked.run = Some(10..14);
            asked.served = 10;
        });
        for (index, reached) in [(300, 10), (12, 12), (2, 12), (14, 14)] {
            demand.ask(HlsFile::Segment(index), &user("amy")).served();
            assert_eq!(demand.0.borrow().served, reached, "{index}");
        }
    }

    /// An encode that reaches segments completed before lets its permit go and completes no more,
    /// however far its listener is, unless it is one that starts only at the rendition's start.
    #[tokio::test]
    async fn an_encode_stops_at_segments_completed_before() {
        let _guard = reset().await;
        let capacity = Arc::new(TranscodeCapacity::default());
        let progress = watch::Sender::new(HlsProgress::running());
        publish_file(&progress, HlsFile::Segment(2));
        let aborted = CancellationToken::new();
        let paced = |demand: &Demand| {
            let permit = permit(&capacity);
            Pace::new(demand, permit, progress.clone(), aborted.clone(), 1_000)
        };
        let linear = paced(&Demand::new(user("amy"), None));
        linear.completed(HlsFile::Segment(0));
        linear.completed(HlsFile::Segment(1));
        linear.completed(HlsFile::Segment(2));
        drop(linear);

        let demand = Demand::new(user("amy"), Some(REACH));
        let pace = paced(&demand);
        let thread = std::thread::spawn(move || pace.completed(HlsFile::Segment(1)));
        tokio::time::timeout(Duration::from_secs(60), demand.leaves(&progress))
            .await
            .expect("the encode is to stop");
        aborted.cancel();
        thread.join().expect("the encode's thread ended");
        assert_eq!(free(&capacity, 1), 1, "its permit is let go");
    }
}
