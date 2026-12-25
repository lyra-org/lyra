// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A transcode: a file's audio from one frame to another, decoded, mixed to the output's
//! channels, resampled to its rate and written through its encoder, on a thread of its own.

use std::{
    fs::Metadata,
    future::Future,
    num::NonZeroU32,
    panic::{
        AssertUnwindSafe,
        catch_unwind,
    },
    path::{
        Path,
        PathBuf,
    },
    pin::Pin,
    sync::{
        Arc,
        Condvar,
        Mutex,
        MutexGuard,
        atomic::{
            AtomicBool,
            AtomicU64,
            Ordering,
        },
    },
    task::{
        Context,
        Poll,
        Waker,
    },
    thread::JoinHandle,
    time::{
        Duration,
        Instant,
    },
};

use chelys::aac::Framing;

use crate::{
    Error,
    Result,
    encode::{
        self,
        EncodedPacket,
        PacketEncoder,
        Settings,
        aac::Aac,
        alac::{
            self,
            Alac,
        },
        flac::{
            self,
            Flac,
        },
        mp3::Mp3,
        opus::{
            self,
            Opus,
        },
    },
    format::{
        AudioCodec,
        AudioFormat,
    },
    input::Source,
    layout::{
        Layout,
        Remix,
    },
    mux::{
        AudioWriter,
        hls::{
            Fmp4Segmenter,
            HlsWriter,
            SegmentFiles,
            Segmenter,
            Timeline,
            TsSegmenter,
        },
        mp4::{
            Mp4Encoder,
            Mp4File,
            Mp4Writer,
        },
        ogg,
        pcm::{
            Container,
            PcmWriter,
        },
        raw::{
            FramedFile,
            FramedWriter,
        },
        ts::StreamType,
    },
    output::{
        HlsSegmentType,
        HlsTarget,
        Output,
        Target,
        hls_segment_count,
    },
    resample::{
        Quality,
        Resampler,
        gcd,
        resampled_frames,
        start_before,
    },
    sink::ByteSink,
};

/// The frames a run of silence is written in.
const SILENCE_FRAMES: u64 = 4_096;
/// The most silence a transcode writes for audio missing within the source, in seconds: in a gap
/// its packets leave, as where they fail to decode. Past it the source is taken as broken.
pub(crate) const MAX_GAP_SILENCE_SECONDS: u64 = 6;
/// The most silence a transcode writes after the source's audio, where it ends short of the
/// length the caller gave, in seconds: as where that length was estimated from a bitrate. Past
/// it the length is taken as wrong.
pub(crate) const MAX_TAIL_SILENCE_SECONDS: u64 = 60;

pub struct Transcode {
    input: PathBuf,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
    expected: Box<ExpectedInput>,
    first_segment: u64,
    output: Output,
}

type ExpectedInput = dyn FnOnce(&Metadata) -> bool + Send;

impl Transcode {
    pub fn new(input: impl Into<PathBuf>, output: Output) -> Self {
        Self {
            input: input.into(),
            start_ms: None,
            end_ms: None,
            expected: Box::new(|_| true),
            first_segment: 0,
            output,
        }
    }

    /// Fails the transcode with [`Error::InputChanged`] unless `expected` takes the file it opened
    /// at its input's path, by its metadata. It reads no other.
    pub fn input_as_expected(
        mut self,
        expected: impl FnOnce(&Metadata) -> bool + Send + 'static,
    ) -> Self {
        self.expected = Box::new(expected);
        self
    }

    /// Where the output starts: the source's first frame at or after `start_ms`.
    pub fn start_ms(mut self, start_ms: Option<u64>) -> Self {
        self.start_ms = start_ms;
        self
    }

    /// Where the output ends: before the source's first frame at or after `end_ms`. An HLS
    /// rendition is as long as from its start to `end_ms`, or to the end of the source's
    /// length without one, whatever the audio decodes to.
    pub fn end_ms(mut self, end_ms: Option<u64>) -> Self {
        self.end_ms = end_ms;
        self
    }

    /// Writes the segments of an HLS rendition from this one on, which join those before it of
    /// another encode of the rendition, without encoding much before it. Its init segment is
    /// the same as theirs. Only for an output that [`Output::starts_within`].
    pub fn first_segment(mut self, index: u64) -> Self {
        self.first_segment = index;
        self
    }

    /// Starts the transcode on a thread of its own, once its output is found valid.
    pub fn start(self) -> Result<TranscodeHandle> {
        self.output.validate()?;
        if self.first_segment > 0 && !self.output.starts_within() {
            return Err(Error::InvalidOutputSpec(
                "this output is encoded from its start".to_string(),
            ));
        }
        Ok(TranscodeHandle::start(self))
    }
}

/// Decodes `input` up to `end_ms`, mixed to `channels` and resampled to `sample_rate_hz` as a
/// fingerprint is computed from it, into signed 16-bit samples, interleaved. Decoding stops
/// with [`Error::Timeout`] once `deadline` passes.
pub fn decode_pcm_s16(
    input: &Path,
    end_ms: Option<u64>,
    sample_rate_hz: u32,
    channels: u32,
    deadline: Option<Instant>,
) -> Result<Vec<i16>> {
    let mut source = Source::open(input)?;
    let rate = source.sample_rate;
    let settings = Settings {
        codec: AudioCodec::PcmS16Le,
        sample_rate: sample_rate_hz,
        channels: channels.max(1) as usize,
        bits: 16,
        rate: None,
    };
    let mut samples = Vec::new();
    let writer = SamplesWriter(&mut samples);
    let range = Range {
        start: 0,
        end: end_ms.map(|ms| frame_at(ms, rate)),
        fill_to: None,
        within: false,
    };
    let stop = || match deadline {
        Some(deadline) if Instant::now() >= deadline => Err(Error::Timeout),
        _ => Ok(()),
    };
    decode(&mut source, range, &stop, &AtomicU64::new(0), |layout| {
        Pipeline::new(
            &settings,
            Quality::Fingerprint,
            Box::new(writer),
            layout,
            rate,
        )
    })?;
    Ok(samples)
}

/// Samples kept as signed 16-bit integers.
struct SamplesWriter<'a>(&'a mut Vec<i16>);

impl AudioWriter for SamplesWriter<'_> {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        self.0
            .extend(pcm.iter().map(|&sample| encode::to_int(sample, 16) as i16));
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

/// Where a transcode's thread is.
enum Outcome {
    /// Running, with the values it keeps until it exits.
    Running(Vec<Box<dyn Send>>),
    Ended(Result<()>),
    /// Ended, its outcome given out.
    Given,
}

/// What a transcode's thread shares with its handle.
struct Shared {
    outcome: Mutex<Outcome>,
    ended: Condvar,
    /// The task a [`Completion`] wakes once the thread has exited.
    waker: Mutex<Option<Waker>>,
    /// The source's frames decoded, or copied, so far.
    frames: AtomicU64,
}

#[must_use = "dropping a TranscodeHandle aborts the transcode and waits for its thread to exit"]
pub struct TranscodeHandle {
    thread: Option<JoinHandle<()>>,
    abort: Arc<AtomicBool>,
    shared: Arc<Shared>,
}

impl TranscodeHandle {
    fn start(transcode: Transcode) -> Self {
        let abort = Arc::new(AtomicBool::new(false));
        let shared = Arc::new(Shared {
            outcome: Mutex::new(Outcome::Running(Vec::new())),
            ended: Condvar::new(),
            waker: Mutex::new(None),
            frames: AtomicU64::new(0),
        });
        let thread = {
            let abort = abort.clone();
            let shared = shared.clone();
            std::thread::spawn(move || {
                let outcome =
                    catch_unwind(AssertUnwindSafe(|| run(transcode, &abort, &shared.frames)))
                        .unwrap_or(Err(Error::Panicked));
                // What it holds goes before it counts as ended, including what is handed to it
                // meanwhile.
                loop {
                    let mut state = shared.outcome.lock().unwrap_or_else(|e| e.into_inner());
                    let held = match &mut *state {
                        Outcome::Running(held) => std::mem::take(held),
                        Outcome::Ended(_) | Outcome::Given => Vec::new(),
                    };
                    if held.is_empty() {
                        *state = Outcome::Ended(outcome);
                        break;
                    }
                    drop(state);
                    drop(held);
                }
                shared.ended.notify_all();
                let waker = shared
                    .waker
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take();
                if let Some(waker) = waker {
                    waker.wake();
                }
            })
        };
        Self {
            thread: Some(thread),
            abort,
            shared,
        }
    }

    /// Keeps `value` until the transcode's thread exits, however long it outlives this handle
    /// and an abort, then drops it there, before the transcode counts as ended. A value given
    /// after the thread exited is dropped at once.
    pub fn hold_until_exit(&self, value: impl Send + 'static) {
        let mut outcome = self
            .shared
            .outcome
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match &mut *outcome {
            Outcome::Running(held) => held.push(Box::new(value)),
            Outcome::Ended(_) | Outcome::Given => {
                drop(outcome);
                drop(value);
            }
        }
    }

    pub fn wait(mut self) -> Result<()> {
        let shared = self.shared.clone();
        let outcome = shared.outcome.lock().unwrap_or_else(|e| e.into_inner());
        let outcome = shared
            .ended
            .wait_while(outcome, |outcome| matches!(outcome, Outcome::Running(_)))
            .unwrap_or_else(|e| e.into_inner());
        self.give(outcome).unwrap_or(Ok(()))
    }

    /// Whether the transcode has stopped, by finishing, failing or being aborted.
    pub fn is_finished(&self) -> bool {
        !matches!(
            *self
                .shared
                .outcome
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            Outcome::Running(_)
        )
    }

    /// The source's frames decoded, or copied, so far: the transcode's progress, which an
    /// output that holds what it encodes until the end doesn't show.
    pub fn frames_decoded(&self) -> u64 {
        self.shared.frames.load(Ordering::Relaxed)
    }

    /// The transcode's outcome, if it ends within `timeout`. It is given once; a later call
    /// gives `Ok`.
    pub fn wait_completion_timeout(&mut self, timeout: Duration) -> Option<Result<()>> {
        let shared = self.shared.clone();
        let outcome = shared.outcome.lock().unwrap_or_else(|e| e.into_inner());
        let (outcome, _) = shared
            .ended
            .wait_timeout_while(outcome, timeout, |outcome| {
                matches!(outcome, Outcome::Running(_))
            })
            .unwrap_or_else(|e| e.into_inner());
        self.give(outcome)
    }

    /// The outcome of a transcode that has ended, once its thread has exited.
    fn give(&mut self, mut outcome: MutexGuard<'_, Outcome>) -> Option<Result<()>> {
        let result = match std::mem::replace(&mut *outcome, Outcome::Given) {
            running @ Outcome::Running(_) => {
                *outcome = running;
                return None;
            }
            Outcome::Ended(result) => result,
            Outcome::Given => Ok(()),
        };
        drop(outcome);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        Some(result)
    }

    /// Stops the transcode, and gives its outcome if it stops within `timeout`.
    pub fn abort_with_timeout(mut self, timeout: Duration) -> Result<()> {
        self.abort.store(true, Ordering::SeqCst);
        let Some(result) = self.wait_completion_timeout(timeout) else {
            let _ = self.thread.take();
            return Err(Error::Timeout);
        };
        result
    }

    /// Lets the transcode's thread run on without this handle, for a caller that awaits its
    /// outcome with the returned [`Completion`] rather than blocking a thread on it, and stops it
    /// with the returned [`AbortHandle`]. Dropping either leaves the transcode running.
    pub fn detach(mut self) -> (Completion, AbortHandle) {
        // A dropped `JoinHandle` detaches its thread, and a handle without its thread doesn't
        // abort the transcode as it drops.
        drop(self.thread.take());
        (
            Completion {
                shared: Arc::clone(&self.shared),
            },
            AbortHandle(Arc::clone(&self.abort)),
        )
    }
}

/// Resolves with a detached transcode's outcome once its thread has exited.
pub struct Completion {
    shared: Arc<Shared>,
}

impl Future for Completion {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Registered before the outcome is looked at, as the thread sets its outcome before it
        // takes the waker, so an exit in between still wakes this task.
        *self.shared.waker.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.waker().clone());
        let mut outcome = self
            .shared
            .outcome
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match std::mem::replace(&mut *outcome, Outcome::Given) {
            running @ Outcome::Running(_) => {
                *outcome = running;
                Poll::Pending
            }
            Outcome::Ended(result) => Poll::Ready(result),
            Outcome::Given => Poll::Ready(Ok(())),
        }
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        self.shared
            .waker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
}

/// Stops a detached transcode, from anywhere.
#[derive(Clone)]
pub struct AbortHandle(Arc<AtomicBool>);

impl AbortHandle {
    /// Asks the transcode to stop, which it does at its next check.
    pub fn abort(&self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl Drop for TranscodeHandle {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            self.abort.store(true, Ordering::SeqCst);
            let _ = thread.join();
        }
    }
}

/// The source's first frame at or after `ms`.
fn frame_at(ms: u64, sample_rate: u32) -> u64 {
    (u128::from(ms) * u128::from(sample_rate)).div_ceil(1000) as u64
}

/// The source's frames a transcode takes: from `start` to before `end`, and silence after the
/// audio to `fill_to`. One of an encode that starts `within` its rendition may start past the
/// audio.
#[derive(Clone, Copy)]
struct Range {
    start: u64,
    end: Option<u64>,
    fill_to: Option<u64>,
    within: bool,
}

fn run(transcode: Transcode, abort: &AtomicBool, frames: &AtomicU64) -> Result<()> {
    let Transcode {
        input,
        start_ms,
        end_ms,
        expected,
        first_segment,
        output,
    } = transcode;
    let mut source = Source::open_expected(&input, expected)?;
    let rate = source.sample_rate;
    let start = start_ms.map_or(0, |ms| frame_at(ms, rate));
    let mut end = end_ms.map(|ms| frame_at(ms, rate));
    // An HLS rendition's playlist lists segments of its length, which its segments are to
    // have exactly: the source's frames are cut there, and silence fills them out where the
    // decoder ends short of it. Its length gives the most segments it may have.
    let (fill_to, segments) = match &output.target {
        Target::Hls(target) => {
            end = end.or(source.frames);
            let length_ms = end_ms
                .or_else(|| Some(source.frames? * 1000 / u64::from(rate)))
                .map(|end_ms| end_ms.saturating_sub(start_ms.unwrap_or(0)));
            let count = length_ms.map(|ms| hls_segment_count(ms, target.segment_seconds));
            (end, count)
        }
        Target::Bytes(_) => {
            // A file ends where its source does, whatever later end it is asked for.
            if let (Some(asked), Some(frames)) = (end, source.frames) {
                end = Some(asked.min(frames));
            }
            // A fragmented MP4 stream declares its length where it is known, so that it
            // presents no padding after it, and is cut and filled out to it as a rendition is.
            if fragmented_mp4_stream(&output) {
                end = end.or(source.frames);
                (end, None)
            } else {
                (None, None)
            }
        }
    };
    let stop = || {
        if abort.load(Ordering::Relaxed) {
            Err(Error::Aborted)
        } else {
            Ok(())
        }
    };
    if output.resolved_codec() == AudioCodec::Copy {
        return match output.target {
            Target::Hls(target) => {
                crate::copy::copy_hls(source, target, start, end, segments, &stop, frames)
            }
            Target::Bytes(_) if start > 0 || end_ms.is_some() => Err(Error::InvalidOutputSpec(
                "a file is copied from the whole source".to_string(),
            )),
            Target::Bytes(destination) => {
                let format = output.format.ok_or_else(|| {
                    Error::InvalidOutputSpec("a copied file names its format".to_string())
                })?;
                let sink = ByteSink::new(destination, output.streaming);
                crate::copy::copy_file(source, format, output.streaming, sink, &stop, frames)
            }
        };
    }
    // A FLAC seek table can use the declared length to reserve space, even
    // though it must index the frames actually written through the end of input.
    let expected = match output.resolved_codec() {
        AudioCodec::Flac => end.or(source.frames),
        _ => end,
    }
    .map(|end| end.saturating_sub(start));
    let source_bits = source.bits_per_sample;
    let entry = match &output.target {
        Target::Hls(target) if first_segment > 0 => {
            let settings = Settings::resolve(&output, rate, source.layout().count(), source_bits);
            let frames = expected.ok_or_else(|| {
                Error::InvalidOutputSpec("a source of unknown length starts at 0".to_string())
            })?;
            Entry::before(first_segment, target, &settings, rate, frames)?
        }
        _ => Entry::default(),
    };
    let range = Range {
        start: start + entry.source_frames,
        end,
        fill_to,
        within: first_segment > 0,
    };
    decode(&mut source, range, &stop, frames, |layout| {
        let settings = Settings::resolve(&output, rate, layout.count(), source_bits);
        let expected = expected.map(|frames| resampled_frames(frames, rate, settings.sample_rate));
        let writer = writer(output, &settings, rate, expected, segments, entry)?;
        let mut pipeline = Pipeline::new(&settings, Quality::Listening, writer, layout, rate)?;
        pipeline.unsettled = entry.unsettled as usize * settings.channels;
        Ok(pipeline)
    })
}

/// How much before its first segment an encode that starts within a rendition starts, in ms, for
/// the source's decoder and its own encoder, which code audio against what came before it, to
/// settle.
const SETTLE_MS: u64 = 2_000;

/// Where an encode of an HLS rendition starts, for its segments from one on to be cut, timed
/// and counted as those of the whole rendition's encode, and to join them.
#[derive(Debug, Clone, Copy, Default)]
struct Entry {
    segment: u64,
    /// The rendition's packets before the first encoded.
    packets: u64,
    /// The source's frames before the first decoded, counted from the rendition's start.
    source_frames: u64,
    /// The resampled frames before the first encoded, which the resampler settles in.
    unsettled: u64,
}

impl Entry {
    /// The entry before `segment` of a rendition of `frames` of a source at `source_rate`.
    fn before(
        segment: u64,
        target: &HlsTarget,
        settings: &Settings,
        source_rate: u32,
        frames: u64,
    ) -> Result<Self> {
        let rate = settings.sample_rate;
        let seconds = target.segment_seconds.max(1);
        let (timeline, timescale) =
            hls_timeline(target.segment_type, settings, source_rate, seconds * rate)?;
        let scale = u64::from(timescale / rate);
        let length = resampled_frames(frames, source_rate, rate) * scale;
        let period = u64::from(seconds) * u64::from(timescale);
        let cuts = timeline.cuts(period, length, segment);
        let cut = cuts
            .get(segment as usize - 1)
            .ok_or_else(|| Error::InvalidOutputSpec(format!("no segment {segment}")))?;
        let settle = (SETTLE_MS * u64::from(timescale) / 1_000).div_ceil(timeline.packet);
        let mut packets = cut.saturating_sub(settle);
        if settings.codec == AudioCodec::Mp3 {
            // The encoder starts a frame free of those before it at the packets nearest each
            // multiple of the period, counted from its first: whole periods after the
            // rendition's first, those are the packets segments are cut before.
            let shared = gcd(period as usize, timeline.packet as usize) as u64;
            packets -= packets % (period / shared);
        }
        let first = packets * timeline.packet / scale;
        let (source_frames, unsettled) = if rate == source_rate {
            (first, 0)
        } else {
            start_before(first, source_rate, rate)
        };
        Ok(Self {
            segment,
            packets,
            source_frames,
            unsettled,
        })
    }
}

/// Decodes `range` of `source` through the pipeline `pipeline` makes for the source's layout.
/// Where packets are missing or fail to decode, the gap they leave is filled with silence, so
/// that what follows keeps its time.
fn decode<'a>(
    source: &mut Source,
    range: Range,
    stop: &dyn Fn() -> Result<()>,
    decoded_frames: &AtomicU64,
    pipeline: impl FnOnce(&Layout) -> Result<Pipeline<'a>>,
) -> Result<()> {
    let Range {
        start,
        end,
        fill_to,
        within,
    } = range;
    if start > 0 {
        source.seek(start)?;
    }
    let rate = source.sample_rate;
    let mut make = Some(pipeline);
    let mut pipeline: Option<Pipeline> = None;
    // Whether the source gave any audio, before the range or in it, and where that ended.
    let mut audio = false;
    let mut audio_end = 0;
    // The source frame the output continues from.
    let mut next = start;
    let mut samples = Vec::new();
    while let Some(decoded) = source.next()? {
        stop()?;
        let channels = decoded.layout.count();
        if channels == 0 {
            continue;
        }
        let frames = decoded.samples.len() / channels;
        audio |= frames > 0;
        audio_end = decoded.position + frames as i64;
        decoded_frames.fetch_add(frames as u64, Ordering::Relaxed);
        let position = decoded.position;
        let past_end = end.filter(|&end| position >= end as i64);
        let from = (start as i64 - position).clamp(0, frames as i64) as usize;
        let to = end.map_or(frames, |end| {
            (end as i64 - position).clamp(0, frames as i64) as usize
        });
        if from >= to && past_end.is_none() {
            continue;
        }
        let pipeline = match &mut pipeline {
            Some(pipeline) => pipeline,
            None => pipeline.insert(make.take().expect("a pipeline")(decoded.layout)?),
        };
        // Where the audio resumes, or the output ends before it does.
        let first = past_end.unwrap_or((position + from as i64) as u64);
        let gap = first.saturating_sub(next);
        check_gap(gap, next, rate)?;
        if fills_gap(gap, rate) {
            pipeline.silence(gap, decoded.layout, stop)?;
            next = first;
        }
        if past_end.is_some() {
            break;
        }
        samples.clear();
        samples.extend(
            decoded.samples[from * channels..to * channels]
                .iter()
                .map(|&sample| if sample.is_finite() { sample } else { 0.0 }),
        );
        pipeline.push(&samples, decoded.layout)?;
        next = first.max(next) + (to - from) as u64;
    }
    if !audio && !within {
        return Err(no_audio());
    }
    // The frames missing before the range, whose encode doesn't fill them.
    let mut missing_before = 0;
    let mut pipeline = match pipeline {
        Some(pipeline) => pipeline,
        // The audio ends before the range starts.
        None => {
            if within && audio {
                missing_before = (start as i64 - audio_end).max(0) as u64;
            }
            make.take().expect("a pipeline")(source.layout())?
        }
    };
    let layout = pipeline.from.clone();
    // Packets at the end that failed to decode leave a gap no later audio closes.
    if let Some(lost_to) = source.lost_to() {
        let lost_to = end.map_or(lost_to, |end| lost_to.min(end));
        let gap = lost_to.saturating_sub(next);
        if let Err(error) = check_gap(gap, next, rate) {
            // What it wrote is kept; its own complaint of the length it ends short of isn't
            // the failure.
            let _ = pipeline.finish();
            return Err(error);
        }
        if fills_gap(gap, rate) {
            pipeline.silence(gap, &layout, stop)?;
            next = lost_to;
        }
    }
    if let Some(fill_to) = fill_to {
        let missing = fill_to.saturating_sub(next);
        if let Err(error) = check_tail(missing_before + missing, rate) {
            let _ = pipeline.finish();
            return Err(error);
        }
        pipeline.silence(missing, &layout, stop)?;
    }
    pipeline.finish()
}

/// Whether a gap of `frames` in audio at `rate` is filled with silence: one under a millisecond
/// is taken as rounding in the container's timestamps.
pub(crate) fn fills_gap(frames: u64, rate: u32) -> bool {
    frames * 1000 >= u64::from(rate)
}

/// Decoded audio's way to its writer: mixed to the encoder's channels, then resampled.
struct Pipeline<'a> {
    from: Layout,
    to: Layout,
    remix: Remix,
    resampler: Option<Resampler>,
    writer: Box<dyn AudioWriter + 'a>,
    mixed: Vec<f32>,
    resampled: Vec<f32>,
    /// The resampled samples still to leave out, before the resampler settled.
    unsettled: usize,
}

impl<'a> Pipeline<'a> {
    fn new(
        settings: &Settings,
        quality: Quality,
        writer: Box<dyn AudioWriter + 'a>,
        layout: &Layout,
        source_rate: u32,
    ) -> Result<Self> {
        let to = encode::layout(settings.codec, settings.channels);
        let resampler = if settings.sample_rate == source_rate {
            None
        } else {
            Some(Resampler::new(
                source_rate,
                settings.sample_rate,
                settings.channels,
                quality,
            )?)
        };
        Ok(Self {
            from: layout.clone(),
            remix: Remix::new(layout, &to),
            to,
            resampler,
            writer,
            mixed: Vec::new(),
            resampled: Vec::new(),
            unsettled: 0,
        })
    }

    fn push(&mut self, samples: &[f32], layout: &Layout) -> Result<()> {
        if *layout != self.from {
            self.remix = Remix::new(layout, &self.to);
            self.from = layout.clone();
        }
        self.mixed.clear();
        self.remix.apply(samples, &mut self.mixed);
        match &mut self.resampler {
            Some(resampler) => {
                self.resampled.clear();
                resampler.process(&self.mixed, &mut self.resampled)?;
                self.write_resampled()
            }
            None => self.writer.write(&self.mixed),
        }
    }

    /// Pushes `frames` frames of silence in `layout`.
    fn silence(
        &mut self,
        mut frames: u64,
        layout: &Layout,
        stop: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let mut samples = Vec::new();
        while frames > 0 {
            stop()?;
            let run = frames.min(SILENCE_FRAMES);
            samples.clear();
            samples.resize(run as usize * layout.count(), 0.0);
            self.push(&samples, layout)?;
            frames -= run;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        if let Some(resampler) = &mut self.resampler {
            self.resampled.clear();
            resampler.finish(&mut self.resampled)?;
            self.write_resampled()?;
        }
        self.writer.finish()
    }

    fn write_resampled(&mut self) -> Result<()> {
        let left_out = self.unsettled.min(self.resampled.len());
        self.unsettled -= left_out;
        match &self.resampled[left_out..] {
            [] => Ok(()),
            settled => self.writer.write(settled),
        }
    }
}

/// The writer of `output`, of audio as `settings` give it. `expected` is the frames it will
/// take, and `segments` the HLS segments they make, where known, of which it writes those from
/// `entry` on.
fn writer(
    output: Output,
    settings: &Settings,
    source_rate: u32,
    expected: Option<u64>,
    segments: Option<u64>,
    entry: Entry,
) -> Result<Box<dyn AudioWriter>> {
    let layout = encode::layout(settings.codec, settings.channels);
    let sink = match output.target {
        Target::Hls(target) => {
            return hls_writer(target, settings, source_rate, expected, segments, entry);
        }
        Target::Bytes(destination) => ByteSink::new(destination, output.streaming),
    };
    let codec = settings.codec;
    let format = output
        .format
        .or_else(|| codec.preferred_format())
        .ok_or_else(|| Error::InvalidOutputSpec(format!("no container for {}", codec.as_str())))?;
    let pcm = |sink, container| -> Result<Box<dyn AudioWriter>> {
        Ok(Box::new(PcmWriter::new(
            sink,
            container,
            settings.sample_rate,
            &layout,
            settings.bits,
        )?))
    };
    Ok(match (format, codec) {
        (AudioFormat::Mp3, AudioCodec::Mp3) => {
            let encoder = Mp3::new(settings, sink.rewritable(), None)?;
            Box::new(FramedWriter::new(encoder, FramedFile::new(sink)))
        }
        (AudioFormat::Aac, AudioCodec::Aac | AudioCodec::HeAac) if output.streaming => {
            Box::new(FramedWriter::new(
                Aac::new(settings, Framing::Adts, None)?,
                FramedFile::new(sink),
            ))
        }
        (AudioFormat::Flac, AudioCodec::Flac) => {
            let encoder = Flac::new(settings)?;
            let file = FramedFile::flac(
                &encoder.stream_info().to_bytes(),
                settings.sample_rate,
                expected,
                sink,
            )?;
            Box::new(FramedWriter::new(encoder, file))
        }
        (AudioFormat::Ogg, AudioCodec::Vorbis) => Box::new(ogg::VorbisWriter::new(settings, sink)?),
        (AudioFormat::Ogg | AudioFormat::Opus, AudioCodec::Opus) => Box::new(ogg::OpusWriter::new(
            Opus::new(settings, source_rate)?,
            sink,
        )?),
        (AudioFormat::Ogg, AudioCodec::Flac) => {
            Box::new(ogg::FlacWriter::new(Flac::new(settings)?, sink)?)
        }
        (
            AudioFormat::Aac | AudioFormat::M4a | AudioFormat::Alac,
            AudioCodec::Aac | AudioCodec::HeAac | AudioCodec::Alac,
        ) => {
            let encoder = match codec {
                AudioCodec::Alac => Mp4Encoder::Alac(Box::new(Alac::new(settings)?)),
                _ => Mp4Encoder::Aac(Box::new(Aac::new(settings, Framing::Raw, None)?)),
            };
            mp4_writer(encoder, expected, output.streaming, settings, sink)?
        }
        (AudioFormat::M4a, AudioCodec::Opus) => mp4_writer(
            Mp4Encoder::Opus(Box::new(Opus::new(settings, source_rate)?)),
            expected.map(|frames| frames * u64::from(opus::TIMESCALE / settings.sample_rate)),
            output.streaming,
            settings,
            sink,
        )?,
        (AudioFormat::Wav, AudioCodec::PcmS16Le | AudioCodec::PcmS24Le) => {
            pcm(sink, Container::Wave)?
        }
        (AudioFormat::Aiff, AudioCodec::PcmS16Be | AudioCodec::PcmS24Be) => {
            pcm(sink, Container::Aiff)?
        }
        (format, codec) => {
            return Err(Error::InvalidOutputSpec(format!(
                "{} does not hold {}",
                format.as_str(),
                codec.as_str()
            )));
        }
    })
}

/// Whether `output` is streamed as fragmented MP4, as [`writer`] streams an MP4 format.
fn fragmented_mp4_stream(output: &Output) -> bool {
    let codec = output.resolved_codec();
    matches!(output.target, Target::Bytes(_))
        && output.streaming
        && matches!(
            output.format.or_else(|| codec.preferred_format()),
            Some(AudioFormat::M4a | AudioFormat::Alac)
        )
        && matches!(
            codec,
            AudioCodec::Aac | AudioCodec::HeAac | AudioCodec::Alac | AudioCodec::Opus
        )
}

/// The writer of an MP4 file of `encoder`'s packets, as a stream of fragments where `streaming`,
/// which declares its length of `length` frames, in the track's timescale, where known.
fn mp4_writer(
    encoder: Mp4Encoder,
    length: Option<u64>,
    streaming: bool,
    settings: &Settings,
    sink: ByteSink,
) -> Result<Box<dyn AudioWriter>> {
    let track = encoder.track()?;
    let file = if streaming {
        Mp4File::fragmented(track, length, sink)?
    } else {
        Mp4File::whole(track, sink)
    };
    Ok(Box::new(Mp4Writer::new(encoder, file, settings.channels)))
}

/// The writer of an HLS rendition of audio as `settings` give it, from a source at
/// `source_rate`. `expected` is the frames it will take where known, and `segments` the most
/// segments its playlist lists, of which it writes as many as it has packets to cut them before,
/// from `entry` on.
fn hls_writer(
    target: HlsTarget,
    settings: &Settings,
    source_rate: u32,
    expected: Option<u64>,
    segments: Option<u64>,
    entry: Entry,
) -> Result<Box<dyn AudioWriter>> {
    let rate = settings.sample_rate;
    let period = target.segment_seconds.max(1) * rate;
    let segment_type = target.segment_type;
    let (timeline, timescale) = hls_timeline(segment_type, settings, source_rate, period)?;
    let length = expected.map(|frames| frames * u64::from(timescale / rate));
    let segments = segments.zip(length).map(|(limit, length)| {
        let period = u64::from(target.segment_seconds.max(1)) * u64::from(timescale);
        timeline.segments(period, length, limit)
    });
    let files = SegmentFiles::new(target, length, segments, timescale, entry.segment);
    let (encoder, mut segmenter) = match (segment_type, settings.codec) {
        (HlsSegmentType::MpegTs, AudioCodec::Mp3) => (
            Box::new(Mp3::new(settings, false, NonZeroU32::new(period))?) as Box<dyn PacketEncoder>,
            Segmenter::Ts(Box::new(TsSegmenter::new(
                mp3_stream_type(rate),
                rate,
                files,
            ))),
        ),
        (
            HlsSegmentType::FragmentedMp4,
            codec @ (AudioCodec::Flac | AudioCodec::Alac | AudioCodec::Opus),
        ) => {
            let encoder = match codec {
                AudioCodec::Flac => {
                    let mut encoder = Flac::new(settings)?;
                    encoder.skip(entry.packets)?;
                    Mp4Encoder::Flac(Box::new(encoder))
                }
                AudioCodec::Alac => Mp4Encoder::Alac(Box::new(Alac::new(settings)?)),
                _ => Mp4Encoder::Opus(Box::new(Opus::new(settings, source_rate)?)),
            };
            // Opus presents its input after the pre-skip, and its last segment leaves out the
            // padding after the input's length.
            let trim = codec == AudioCodec::Opus;
            let segmenter = Fmp4Segmenter::new(encoder.track()?, trim, files)?;
            (
                Box::new(encoder) as Box<dyn PacketEncoder>,
                Segmenter::Fmp4(Box::new(segmenter)),
            )
        }
        // The edit leaves out the encoder's delay. Under HE-AAC each segment starts with a frame
        // that sends the headers a decoder starts from.
        (HlsSegmentType::FragmentedMp4, AudioCodec::Aac | AudioCodec::HeAac) => {
            let encoder = Aac::new(settings, Framing::Raw, NonZeroU32::new(period))?;
            let segmenter = Fmp4Segmenter::aac(&encoder, files)?;
            (
                Box::new(encoder) as Box<dyn PacketEncoder>,
                Segmenter::Fmp4(Box::new(segmenter)),
            )
        }
        (segment_type, codec) => return Err(no_hls_segments(segment_type, codec)),
    };
    if entry.packets > 0 {
        segmenter.skip(entry.packets, &silent_packet(settings, source_rate)?)?;
    }
    Ok(Box::new(HlsWriter::new(encoder, segmenter)))
}

/// A packet of silence as an encoder of an HLS rendition of `settings` gives it.
fn silent_packet(settings: &Settings, source_rate: u32) -> Result<EncodedPacket> {
    let mut encoder: Box<dyn PacketEncoder> = match settings.codec {
        AudioCodec::Mp3 => Box::new(Mp3::new(settings, false, None)?),
        AudioCodec::Flac => Box::new(Flac::new(settings)?),
        AudioCodec::Alac => Box::new(Alac::new(settings)?),
        AudioCodec::Opus => Box::new(Opus::new(settings, source_rate)?),
        _ => Box::new(Aac::new(settings, Framing::Raw, None)?),
    };
    let silence = vec![0.0; settings.channels * SILENCE_FRAMES as usize];
    let mut packets = Vec::new();
    while packets.is_empty() {
        encoder.encode(&silence, &mut packets)?;
    }
    Ok(packets.swap_remove(0))
}

fn no_hls_segments(segment_type: HlsSegmentType, codec: AudioCodec) -> Error {
    Error::InvalidOutputSpec(format!(
        "no HLS {segment_type:?} segments of {}",
        codec.as_str()
    ))
}

/// How the packets of HLS segments of `segment_type` of `settings`, of `period` samples each,
/// fall, as [`hls_writer`] encodes and cuts them, and the segments' timescale.
fn hls_timeline(
    segment_type: HlsSegmentType,
    settings: &Settings,
    source_rate: u32,
    period: u32,
) -> Result<(Timeline, u32)> {
    let rate = settings.sample_rate;
    Ok(match (segment_type, settings.codec) {
        (HlsSegmentType::MpegTs, AudioCodec::Mp3) => {
            let encoder = Mp3::new(settings, false, NonZeroU32::new(period))?;
            (Timeline::of_ts(u64::from(encoder.frame_samples())), rate)
        }
        (HlsSegmentType::FragmentedMp4, AudioCodec::Flac) => {
            let track = Mp4Encoder::Flac(Box::new(Flac::new(settings)?)).track()?;
            (Timeline::of_track(&track, flac::BLOCK_SIZE as u64)?, rate)
        }
        (HlsSegmentType::FragmentedMp4, AudioCodec::Alac) => {
            let track = Mp4Encoder::Alac(Box::new(Alac::new(settings)?)).track()?;
            let packet = u64::from(alac::FRAMES_PER_PACKET);
            (Timeline::of_track(&track, packet)?, rate)
        }
        (HlsSegmentType::FragmentedMp4, AudioCodec::Opus) => {
            let encoder = Opus::new(settings, source_rate)?;
            let packet = encoder.packet_samples();
            let track = Mp4Encoder::Opus(Box::new(encoder)).track()?;
            (Timeline::of_track(&track, packet)?, opus::TIMESCALE)
        }
        (HlsSegmentType::FragmentedMp4, AudioCodec::Aac | AudioCodec::HeAac) => {
            let encoder = Aac::new(settings, Framing::Raw, NonZeroU32::new(period))?;
            (Timeline::of_aac(&encoder), rate)
        }
        (segment_type, codec) => return Err(no_hls_segments(segment_type, codec)),
    })
}

/// The segments of an HLS rendition, as its playlist lists them.
#[derive(Debug, Clone, PartialEq)]
pub struct HlsSegments {
    /// How long each lasts, in seconds.
    pub seconds: Vec<f64>,
    /// Whether each lasts exactly as long as listed, rather than nominally: within about a
    /// packet of it.
    pub exact: bool,
}

impl HlsSegments {
    /// The playlist's target duration, which the duration of no segment rounded to the
    /// nearest second exceeds: the longest listed rounded so where they are exact, and rounded
    /// up where they are nominal, so that a segment longer by less than half a second is not
    /// longer rounded.
    pub fn target_seconds(&self) -> u64 {
        let longest = self.seconds.iter().copied().fold(0.0, f64::max);
        let target = if self.exact {
            longest.round()
        } else {
            longest.ceil()
        };
        (target as u64).max(1)
    }
}

impl Output {
    /// The segments of this HLS rendition of the part of a source from `start_ms` to
    /// `end_ms` that a [`Transcode`] with those times encodes, the source's audio at the rate
    /// and with the channels `source` gives: those that its length, as
    /// [`hls_segment_count`] counts them, and its packets make, as many as there are packets to
    /// cut them before.
    ///
    /// Segments encoded in fragmented MP4 last exactly what they present: from the packet each
    /// starts with, as the track's edit presents it, to the next segment's, the first from the
    /// start and the last to the end of the part, which requires the source's rate and
    /// channels. Segments of MPEG-TS, which no edit trims, and those of a copy, cut where the
    /// source's packets fall, last nominally their share of the length: the segment duration
    /// each, the last what remains. A copy's are as many as its length makes, as are those of
    /// a source whose rate and channels are unknown.
    pub fn hls_segments(
        &self,
        source: Option<(u32, u32)>,
        start_ms: Option<u64>,
        end_ms: u64,
    ) -> Result<HlsSegments> {
        let Target::Hls(target) = &self.target else {
            return Err(Error::InvalidOutputSpec("not an HLS rendition".to_string()));
        };
        let start_ms = start_ms.unwrap_or(0);
        let length_ms = end_ms.saturating_sub(start_ms);
        let segment_seconds = target.segment_seconds.max(1);
        let limit = hls_segment_count(length_ms, segment_seconds);
        let nominal = |count: u64| {
            let segment_ms = u64::from(segment_seconds) * 1000;
            let seconds = (0..count)
                .map(|index| {
                    let ms = if index + 1 < count {
                        segment_ms
                    } else {
                        length_ms.saturating_sub(index * segment_ms)
                    };
                    ms as f64 / 1000.0
                })
                .collect();
            HlsSegments {
                seconds,
                exact: false,
            }
        };
        let fmp4 = target.segment_type == HlsSegmentType::FragmentedMp4;
        let source = match source {
            _ if self.resolved_codec() == AudioCodec::Copy => return Ok(nominal(limit)),
            Some(source) => source,
            None if fmp4 => {
                return Err(Error::InvalidOutputSpec(
                    "encoded fMP4 segments of a source of unknown rate and channels".to_string(),
                ));
            }
            None => return Ok(nominal(limit)),
        };
        let (rate, channels) = source;
        let settings = Settings::resolve(self, rate, channels as usize, None);
        let period = segment_seconds * settings.sample_rate;
        let (timeline, timescale) = hls_timeline(target.segment_type, &settings, rate, period)?;
        let frames = frame_at(end_ms, rate).saturating_sub(frame_at(start_ms, rate));
        let length = resampled_frames(frames, rate, settings.sample_rate)
            * u64::from(timescale / settings.sample_rate);
        let period = u64::from(segment_seconds) * u64::from(timescale);
        if !fmp4 {
            return Ok(nominal(timeline.segments(period, length, limit)));
        }
        let seconds = timeline
            .presented(period, length, limit)
            .into_iter()
            .map(|samples| samples as f64 / f64::from(timescale))
            .collect();
        Ok(HlsSegments {
            seconds,
            exact: true,
        })
    }
}

pub(crate) fn mp3_stream_type(sample_rate: u32) -> StreamType {
    if sample_rate >= 32_000 {
        StreamType::Mpeg1Audio
    } else {
        StreamType::Mpeg2Audio
    }
}

/// Fails where audio at `rate` skips `gap` frames from frame `at`, more than silence fills
/// within a source.
pub(crate) fn check_gap(gap: u64, at: u64, rate: u32) -> Result<()> {
    if gap <= MAX_GAP_SILENCE_SECONDS * u64::from(rate) {
        return Ok(());
    }
    Err(Error::Decode(format!(
        "the audio skips {:.1} s at {:.1} s",
        gap as f64 / f64::from(rate),
        at as f64 / f64::from(rate)
    )))
}

/// Fails where audio at `rate` ends `missing` frames short of its length, more than silence
/// fills after a source.
pub(crate) fn check_tail(missing: u64, rate: u32) -> Result<()> {
    if missing <= MAX_TAIL_SILENCE_SECONDS * u64::from(rate) {
        return Ok(());
    }
    Err(Error::Decode(format!(
        "the audio ends {:.1} s short of its length",
        missing as f64 / f64::from(rate)
    )))
}

/// The failure of a source that gives no audio at all, which no silence stands for.
pub(crate) fn no_audio() -> Error {
    Error::Decode("the source holds no audio".to_string())
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        fs::File,
        io::Write,
    };

    use symphonia::core::{
        codecs::{
            CodecParameters,
            audio::AudioCodecParameters,
        },
        formats::{
            FormatOptions,
            TrackType,
            probe::Hint,
        },
        io::MediaSourceStream,
        meta::MetadataOptions,
        packet::Packet,
    };

    use super::*;
    use crate::{
        output::HlsFile,
        sink::Destination,
    };

    /// The parameters of the first audio track Symphonia reads from `path`, and its packets: the
    /// file read back without the crate's own reading of its input.
    pub(crate) fn symphonia_packets(path: &Path) -> (AudioCodecParameters, Vec<Packet>) {
        let file = File::open(path).expect("the file");
        let stream = MediaSourceStream::new(Box::new(file), Default::default());
        let mut reader = symphonia::default::get_probe()
            .probe(
                &Hint::new(),
                stream,
                FormatOptions::default(),
                MetadataOptions::default(),
            )
            .unwrap_or_else(|error| panic!("Symphonia reads {}: {error}", path.display()));
        let track = reader
            .default_track(TrackType::Audio)
            .expect("an audio track");
        let Some(CodecParameters::Audio(params)) = track.codec_params.clone() else {
            panic!("{}: an audio track without its parameters", path.display());
        };
        let id = track.id;
        let mut packets = Vec::new();
        while let Some(packet) = reader
            .next_packet()
            .unwrap_or_else(|error| panic!("Symphonia reads {}: {error}", path.display()))
        {
            if packet.track_id == id {
                packets.push(packet);
            }
        }
        (params, packets)
    }

    #[test]
    fn ranges_start_at_the_first_frame_at_or_after_their_time() {
        assert_eq!(frame_at(0, 44_100), 0);
        assert_eq!(frame_at(1, 44_100), 45);
        assert_eq!(frame_at(1_000, 44_100), 44_100);
    }

    /// A directory of its own for `test`, emptied.
    pub(crate) fn scratch(test: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("lyra-transcode-{test}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch directory");
        dir
    }

    /// A mono 16-bit WAVE file of `samples` at `rate`.
    pub(crate) fn wav(path: &Path, rate: u32, samples: &[i16]) {
        let data_len = (samples.len() * 2) as u32;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"RIFF");
        bytes.extend_from_slice(&(36 + data_len).to_le_bytes());
        bytes.extend_from_slice(b"WAVEfmt ");
        bytes.extend_from_slice(&16u32.to_le_bytes());
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(&rate.to_le_bytes());
        bytes.extend_from_slice(&(rate * 2).to_le_bytes());
        bytes.extend_from_slice(&2u16.to_le_bytes());
        bytes.extend_from_slice(&16u16.to_le_bytes());
        bytes.extend_from_slice(b"data");
        bytes.extend_from_slice(&data_len.to_le_bytes());
        for sample in samples {
            bytes.extend_from_slice(&sample.to_le_bytes());
        }
        std::fs::write(path, bytes).expect("WAVE file");
    }

    pub(crate) fn tone(rate: u32, frames: usize) -> Vec<i16> {
        (0..frames)
            .map(|n| {
                let t = n as f64 / f64::from(rate);
                ((t * 440.0 * std::f64::consts::TAU).sin() * 12_000.0) as i16
            })
            .collect()
    }

    /// Mono Ogg Opus at `path` of packets of 20, 10 and 2.5 ms in turn.
    pub(crate) fn short_opus(path: &Path) {
        let mut encoder =
            ropus::OpusEncoder::new(48_000, 1, ropus::OPUS_APPLICATION_AUDIO).expect("an encoder");
        let pre_skip = encoder.get_lookahead() as u16;
        let mut head = b"OpusHead".to_vec();
        head.extend_from_slice(&[1, 1]);
        head.extend_from_slice(&pre_skip.to_le_bytes());
        head.extend_from_slice(&48_000u32.to_le_bytes());
        head.extend_from_slice(&[0, 0, 0]);
        let destination = Destination::Seekable(Box::new(File::create(path).expect("a file")));
        let mut file = crate::mux::ogg::OggOpusFile::new(&head, ByteSink::new(destination, false))
            .expect("Ogg");
        let pcm = tone(48_000, 960);
        let mut packet = vec![0; 1_275];
        let mut frames = 0;
        for samples in [960, 480, 120].repeat(20) {
            let len = encoder
                .encode(&pcm[..samples], samples as i32, &mut packet, 1_275)
                .expect("a packet");
            file.push(&packet[..len as usize]).expect("written");
            frames += samples as u64;
        }
        file.finish(Some(frames - u64::from(pre_skip)))
            .expect("finished");
    }

    /// `input` encoded as native FLAC at `path`.
    pub(crate) fn flac(input: &Path, path: &Path) {
        let output = Output::seekable(File::create(path).expect("FLAC file"))
            .audio_format(AudioFormat::Flac);
        Transcode::new(input, output)
            .start()
            .expect("valid output")
            .wait()
            .expect("FLAC encode");
    }

    #[test]
    fn audio_after_a_frame_that_fails_to_decode_keeps_its_time() {
        let dir = scratch("damaged-frame");
        let rate = 44_100;
        let original = tone(rate, 10 * rate as usize);
        wav(&dir.join("tone.wav"), rate, &original);
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let mut damaged = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        let middle = damaged.len() / 2;
        for byte in &mut damaged[middle..middle + 64] {
            *byte = !*byte;
        }
        std::fs::write(dir.join("damaged.flac"), &damaged).expect("damaged FLAC");

        let decoded =
            decode_pcm_s16(&dir.join("damaged.flac"), None, rate, 1, None).expect("decodes");
        assert_eq!(decoded.len(), original.len());
        let differs: Vec<usize> = (0..original.len())
            .filter(|&n| decoded[n] != original[n])
            .collect();
        let (first, last) = (differs[0], differs[differs.len() - 1]);
        assert!(
            last - first < rate as usize / 2,
            "only the damaged frames differ: {first}..={last}"
        );
        assert!(
            decoded[first..=last].iter().all(|&sample| sample == 0),
            "they are silent"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    fn hls_flac(input: &Path, dir: &Path) -> Result<()> {
        let output = Output::hls(dir, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Flac);
        Transcode::new(input, output).start()?.wait()
    }

    pub(crate) fn segments(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .expect("segments")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| name.starts_with("segment-"))
            .collect();
        names.sort();
        names
    }

    #[test]
    fn gaps_of_a_millisecond_or_more_are_filled() {
        assert!(!fills_gap(44, 44_100));
        assert!(fills_gap(45, 44_100));
        assert!(!fills_gap(47, 48_000));
        assert!(fills_gap(48, 48_000));
        assert!(fills_gap(1, 1_000));
    }

    /// Where each frame of native FLAC `flac` starts, by the frame numbers in its headers.
    pub(crate) fn flac_frames(flac: &[u8]) -> Vec<usize> {
        let first = (4..flac.len())
            .find(|&at| flac[at] == 0xff && flac[at + 1] == 0xf8)
            .expect("a first frame");
        // The channels and sample size, which the last frame shares with the first as it
        // doesn't the block size.
        let layout = flac[first + 3];
        let mut starts = vec![first];
        for number in 1u8..0x80 {
            let next = (starts[starts.len() - 1] + 1..flac.len().saturating_sub(4)).find(|&at| {
                flac[at..at + 2] == [0xff, 0xf8] && flac[at + 3..at + 5] == [layout, number]
            });
            match next {
                Some(at) => starts.push(at),
                None => break,
            }
        }
        starts
    }

    /// A FLAC of `frames` of a tone at `rate` whose frame `damaged` fails to decode, in `dir`.
    pub(crate) fn damaged_flac(
        dir: &Path,
        rate: u32,
        frames: usize,
        damaged: usize,
    ) -> (PathBuf, Vec<i16>) {
        let original = tone(rate, frames);
        wav(&dir.join("tone.wav"), rate, &original);
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let mut flac = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        let starts = flac_frames(&flac);
        let end = starts.get(damaged + 1).copied().unwrap_or(flac.len());
        for byte in &mut flac[starts[damaged] + 16..end - 2] {
            *byte = !*byte;
        }
        let path = dir.join("damaged.flac");
        std::fs::write(&path, &flac).expect("damaged FLAC");
        (path, original)
    }

    #[test]
    fn a_frame_that_fails_to_decode_just_before_the_end_is_filled() {
        let dir = scratch("damaged-before-end");
        let rate = 48_000;
        // The third block of 4,096 ends at 256 ms, where the fourth starts.
        let (damaged, _) = damaged_flac(&dir, rate, rate as usize, 2);
        let decoded = decode_pcm_s16(&damaged, Some(256), rate, 1, None).expect("decodes");
        assert_eq!(decoded.len(), 3 * 4_096);
        assert!(decoded[2 * 4_096..].iter().all(|&sample| sample == 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_last_packet_that_fails_to_decode_is_filled() {
        let dir = scratch("damaged-last");
        let rate = 44_100;
        let original = tone(rate, 10 * 4_096 + 1_000);
        wav(&dir.join("tone.wav"), rate, &original);
        let path = dir.join("tone.m4a");
        let output = Output::seekable(File::create(&path).expect("M4A file"))
            .audio_format(AudioFormat::M4a)
            .codec(AudioCodec::Alac);
        Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output")
            .wait()
            .expect("ALAC encode");
        // The last packet is the end of the media data, which the sample table delimits.
        let mut m4a = std::fs::read(&path).expect("M4A");
        let mut at = 0;
        let mdat_end = loop {
            let size = u32::from_be_bytes(m4a[at..at + 4].try_into().expect("a box size")) as usize;
            if &m4a[at + 4..at + 8] == b"mdat" {
                break at + size;
            }
            at += size;
        };
        for byte in &mut m4a[mdat_end - 200..mdat_end] {
            *byte = !*byte;
        }
        std::fs::write(&path, &m4a).expect("damaged M4A");

        let decoded = decode_pcm_s16(&path, None, rate, 1, None).expect("decodes");
        assert_eq!(decoded.len(), original.len());
        assert_eq!(decoded[..10 * 4_096], original[..10 * 4_096]);
        assert!(decoded[10 * 4_096..].iter().all(|&sample| sample == 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn an_m4a_opus_file_below_48_khz_presents_its_input_at_the_opus_timescale() {
        let dir = scratch("m4a-opus-24k");
        let rate = 24_000;
        let original = tone(rate, rate as usize + 137);
        wav(&dir.join("tone.wav"), rate, &original);
        let path = dir.join("tone.m4a");
        let output = Output::seekable(File::create(&path).expect("M4A file"))
            .audio_format(AudioFormat::M4a)
            .codec(AudioCodec::Opus)
            .sample_rate_hz(rate);
        Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output")
            .wait()
            .expect("Opus encode");

        let decoded = decode_pcm_s16(&path, None, rate, 1, None).expect("decodes");
        assert_eq!(decoded.len(), original.len());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_tail_of_half_a_second_or_less_joins_the_last_segment() {
        let dir = scratch("tail");
        let rate = 48_000;
        let out = dir.join("hls");
        for (ms, count) in [(6_001, 1), (6_500, 1), (6_501, 2)] {
            wav(&dir.join("tone.wav"), rate, &tone(rate, ms * 48));
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            hls_flac(&dir.join("tone.wav"), &out).expect("HLS encode");
            assert_eq!(segments(&out).len(), count, "{ms} ms");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Whether the first MP3 frame of MPEG-TS segment `ts` begins its main data in itself.
    fn begins_its_main_data(ts: &[u8]) -> bool {
        let payload = ts
            .chunks(188)
            .filter(|packet| packet[1] & 0x40 != 0)
            .map(|packet| match packet[3] & 0x30 {
                0x30 => &packet[5 + usize::from(packet[4])..],
                _ => &packet[4..],
            })
            .find(|payload| payload.starts_with(&[0, 0, 1]))
            .expect("a PES packet");
        let frame = &payload[9 + usize::from(payload[8])..];
        assert_eq!(frame[0], 0xff, "an MP3 frame");
        let side_info = if frame[1] & 0x01 == 0 { 6 } else { 4 };
        (u16::from(frame[side_info]) << 1 | u16::from(frame[side_info + 1] >> 7)) == 0
    }

    #[test]
    fn mp3_segments_begin_at_the_encoders_independent_frames() {
        let dir = scratch("mp3-independent");
        let rate = 44_100;
        let out = dir.join("hls");
        for (ms, count) in [(6_001, 1), (12_200, 2)] {
            wav(&dir.join("tone.wav"), rate, &tone(rate, ms * 441 / 10));
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output = Output::hls(&out, HlsSegmentType::MpegTs, 6).codec(AudioCodec::Mp3);
            Transcode::new(dir.join("tone.wav"), output)
                .start()
                .expect("valid output")
                .wait()
                .expect("HLS encode");
            let names = segments(&out);
            assert_eq!(names.len(), count, "{ms} ms");
            for name in &names[1..] {
                let ts = std::fs::read(out.join(name)).expect("segment");
                assert!(begins_its_main_data(&ts), "{name} of {ms} ms");
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The decode time of fMP4 segment `segment`'s fragment, its `tfdt`.
    fn decode_time(segment: &[u8]) -> u64 {
        let at = segment
            .windows(4)
            .position(|window| window == b"tfdt")
            .expect("a tfdt")
            + 4;
        match segment[at] {
            0 => u64::from(u32::from_be_bytes(
                segment[at + 4..at + 8].try_into().expect("4 bytes"),
            )),
            _ => u64::from_be_bytes(segment[at + 4..at + 12].try_into().expect("8 bytes")),
        }
    }

    /// HE-AAC's encoder sends its headers in the frame whose start, its delay included, lies
    /// nearest each multiple of the segment duration, and each segment starts there.
    #[test]
    fn he_aac_segments_begin_at_the_encoders_independent_frames() {
        let dir = scratch("he-aac-independent");
        let rate = 44_100;
        let out = dir.join("hls");
        wav(&dir.join("tone.wav"), rate, &tone(rate, 13 * rate as usize));
        std::fs::create_dir_all(&out).expect("HLS directory");
        let output = Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::HeAac);
        Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output")
            .wait()
            .expect("HLS encode");
        let names = segments(&out);
        assert_eq!(names.len(), 3);
        for (index, name) in names.iter().enumerate() {
            let start = decode_time(&std::fs::read(out.join(name)).expect("segment"));
            let boundary = index as u64 * 6 * u64::from(rate);
            assert_eq!(start % 2_048, 0, "{name} starts on a frame");
            assert!(
                start.abs_diff(boundary) <= 1_024,
                "{name} starts at {start}, not the frame nearest {boundary}"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A rendition resampled to another rate is declared as long as the resampler makes it: a
    /// length a sample short would refuse the packet that sample starts.
    #[test]
    fn a_resampled_rendition_is_declared_as_long_as_the_resampler_makes_it() {
        let dir = scratch("resampled-length");
        let rate = 48_000;
        wav(&dir.join("tone.wav"), rate, &tone(rate, 16_848));
        let out = dir.join("hls");
        std::fs::create_dir_all(&out).expect("HLS directory");
        // 16 848 frames make 7 739.55 at 22.05 kHz.
        let output = Output::hls(&out, HlsSegmentType::FragmentedMp4, 6)
            .codec(AudioCodec::HeAac)
            .sample_rate_hz(22_050);
        Transcode::new(dir.join("tone.wav"), output)
            .end_ms(Some(351))
            .start()
            .expect("valid output")
            .wait()
            .expect("HLS encode");
        assert_eq!(segments(&out).len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A streamed MP4 file declares the length the source or the range gives, so that a player
    /// that honours it presents the input and none of the padding after it; it is cut and filled
    /// out to that length.
    #[test]
    fn a_streamed_mp4_file_declares_its_length() {
        let dir = scratch("streamed-length");
        let rate = 44_100;
        let stream = |source: &str, output: AudioFormat, codec: AudioCodec, rate, end_ms| {
            let path = dir.join(format!("stream.{}", output.extension()));
            let file = std::fs::File::create(&path).expect("stream file");
            let output = Output::stream(file)
                .streaming()
                .audio_format(output)
                .codec(codec);
            let output = match rate {
                Some(rate) => output.sample_rate_hz(rate),
                None => output,
            };
            Transcode::new(dir.join(source), output)
                .end_ms(end_ms)
                .start()
                .expect("valid output")
                .wait()
                .unwrap_or_else(|error| panic!("{source} to {codec:?} to {end_ms:?}: {error}"));
            std::fs::read(&path).expect("stream")
        };
        // The MovieExtendsHeaderBox's fragment_duration, in samples.
        let declared = |bytes: &[u8]| {
            let mehd = bytes.windows(4).position(|window| window == b"mehd")?;
            Some(match bytes[mehd + 4] {
                0 => u64::from(u32::from_be_bytes(
                    bytes[mehd + 8..mehd + 12].try_into().expect("4 bytes"),
                )),
                _ => u64::from_be_bytes(bytes[mehd + 8..mehd + 16].try_into().expect("8 bytes")),
            })
        };
        wav(&dir.join("tone.wav"), rate, &tone(rate, rate as usize));
        let adts = stream("tone.wav", AudioFormat::Aac, AudioCodec::Aac, None, None);
        std::fs::write(dir.join("tone.aac"), adts).expect("ADTS file");
        let cases = [
            ("tone.wav", None, Some(44_100)),
            ("tone.wav", Some(1), Some(45)),
            // An end past the source's, which it counts, is the source's.
            ("tone.wav", Some(1_500), Some(44_100)),
            ("tone.wav", Some(10_000), Some(44_100)),
            // An ADTS stream's length is only estimated from its bitrate.
            ("tone.aac", None, None),
            ("tone.aac", Some(500), Some(22_050)),
        ];
        for codec in [AudioCodec::Aac, AudioCodec::HeAac, AudioCodec::Alac] {
            for (source, end_ms, length) in cases {
                let bytes = stream(source, AudioFormat::M4a, codec, None, end_ms);
                assert_eq!(
                    declared(&bytes),
                    length,
                    "{source} to {codec:?} to {end_ms:?}"
                );
            }
        }
        // Opus declares it at its 48 kHz timescale, whatever it encodes at.
        let opus_cases = [
            ("tone.wav", None, Some(48_000)),
            ("tone.wav", Some(1_500), Some(48_000)),
            ("tone.aac", None, None),
            ("tone.aac", Some(500), Some(24_000)),
        ];
        for rate in [48_000, 24_000] {
            for (source, end_ms, length) in opus_cases {
                let bytes = stream(
                    source,
                    AudioFormat::M4a,
                    AudioCodec::Opus,
                    Some(rate),
                    end_ms,
                );
                assert_eq!(
                    declared(&bytes),
                    length,
                    "{source} to Opus at {rate} Hz to {end_ms:?}"
                );
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The media time the edit of `init`'s track starts at, or 0 without an edit list.
    fn edit_start(init: &[u8]) -> u64 {
        let Some(at) = init.windows(4).position(|window| window == b"elst") else {
            return 0;
        };
        // The version, the flags, the entry count and the first entry's duration.
        match init[at + 4] {
            0 => u64::from(u32::from_be_bytes(
                init[at + 16..at + 20].try_into().expect("4 bytes"),
            )),
            _ => u64::from_be_bytes(init[at + 20..at + 28].try_into().expect("8 bytes")),
        }
    }

    /// The segments an encoded fMP4 rendition is listed with last what they present: from
    /// where the edit presents the decode time of each to where it presents the next's.
    #[test]
    fn fmp4_segments_are_listed_as_long_as_they_present() {
        let dir = scratch("listed-durations");
        let rate = 44_100;
        wav(&dir.join("tone.wav"), rate, &tone(rate, 14 * rate as usize));
        let out = dir.join("hls");
        let (start_ms, end_ms) = (300, 13_300);
        for codec in [
            AudioCodec::Flac,
            AudioCodec::Alac,
            AudioCodec::Opus,
            AudioCodec::Aac,
            AudioCodec::HeAac,
        ] {
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output = || Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(codec);
            let listed = output()
                .hls_segments(Some((rate, 1)), Some(start_ms), end_ms)
                .expect("listed segments")
                .seconds;
            Transcode::new(dir.join("tone.wav"), output())
                .start_ms(Some(start_ms))
                .end_ms(Some(end_ms))
                .start()
                .expect("valid output")
                .wait()
                .unwrap_or_else(|error| panic!("{codec:?}: {error}"));
            let names = segments(&out);
            assert_eq!(listed.len(), names.len(), "{codec:?}");
            let init = std::fs::read(out.join(crate::HLS_INIT_SEGMENT)).expect("init segment");
            let edit = edit_start(&init) as f64;
            let timescale = if codec == AudioCodec::Opus {
                48_000.0
            } else {
                44_100.0
            };
            let mut starts = vec![0.0];
            for seconds in &listed {
                starts.push(starts.last().expect("a start") + seconds);
            }
            for (index, name) in names.iter().enumerate().skip(1) {
                let segment = std::fs::read(out.join(name)).expect("segment");
                let presented = (decode_time(&segment) as f64 - edit) / timescale;
                assert!(
                    (starts[index] - presented).abs() < 1e-9,
                    "{codec:?}: {name} is listed from {}, presented from {presented}",
                    starts[index]
                );
            }
            let total = starts.last().expect("an end");
            assert!(
                (total - 13.0).abs() < 1e-9,
                "{codec:?}: listed as {total} s of 13 s"
            );
        }
        let he = Output::hls(&out, HlsSegmentType::FragmentedMp4, 6)
            .codec(AudioCodec::HeAac)
            .hls_segments(Some((rate, 2)), None, 13_000)
            .expect("listed segments")
            .seconds;
        let first = (264_192.0 - 3_587.0) / 44_100.0;
        assert_eq!(he.len(), 3);
        assert!((he[0] - first).abs() < 1e-9, "{he:?}");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Packets as long as a segment, at a low rate, may leave a boundary no packet starts
    /// near: the playlist lists only the segments the packets make, as many as are written.
    #[test]
    fn a_rendition_lists_the_segments_its_packets_make() {
        let dir = scratch("packet-segments");
        let rate = 44_100;
        wav(
            &dir.join("tone.wav"),
            rate,
            &tone(rate, 6_501 * rate as usize / 1000),
        );
        let out = dir.join("hls");
        for codec in [AudioCodec::Flac, AudioCodec::Alac] {
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output = || {
                Output::hls(&out, HlsSegmentType::FragmentedMp4, 6)
                    .codec(codec)
                    .sample_rate_hz(1_000)
            };
            let listed = output()
                .hls_segments(Some((rate, 1)), None, 6_501)
                .expect("listed segments");
            // Of 6 501 frames at 1 kHz, the last of the two packets starts 4 096 in and lasts
            // 2 405, ending before the 6 000 a cut there would reach past.
            assert_eq!(listed.seconds, [6.501], "{codec:?}");
            Transcode::new(dir.join("tone.wav"), output())
                .end_ms(Some(6_501))
                .start()
                .expect("valid output")
                .wait()
                .unwrap_or_else(|error| panic!("{codec:?}: {error}"));
            assert_eq!(segments(&out).len(), 1, "{codec:?}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Nominal durations bound the target duration rounded up, exact ones rounded.
    #[test]
    fn a_target_duration_bounds_the_segments_rounded() {
        let rate = 48_000;
        let target = |segment_type, codec| {
            Output::hls("", segment_type, 6)
                .codec(codec)
                .hls_segments(Some((rate, 2)), None, 6_490)
                .expect("listed segments")
        };
        let ts = target(HlsSegmentType::MpegTs, AudioCodec::Mp3);
        assert_eq!(
            (ts.seconds.as_slice(), ts.exact),
            ([6.49].as_slice(), false)
        );
        assert_eq!(ts.target_seconds(), 7);
        let fmp4 = target(HlsSegmentType::FragmentedMp4, AudioCodec::Flac);
        assert!(fmp4.exact);
        assert_eq!(fmp4.target_seconds(), 6);
        let copy = target(HlsSegmentType::FragmentedMp4, AudioCodec::Copy);
        assert_eq!((copy.exact, copy.target_seconds()), (false, 7));
        // Encoded fMP4's durations need the source's rate.
        assert!(
            Output::hls("", HlsSegmentType::FragmentedMp4, 6)
                .codec(AudioCodec::HeAac)
                .hls_segments(None, None, 6_490)
                .is_err()
        );
    }

    /// A copy of packets that last under a third of a second, cut as a segmenter cuts them,
    /// keeps every segment, the last included, within half a second of its nominal listing and
    /// rounded to no more than the target duration, of a file as long as its listing or longer,
    /// whose last packet starting before the end it takes whole. Packets of 0.4736 s, for one,
    /// don't, nor do those of 4.096 s.
    #[test]
    fn a_copy_of_packets_under_a_third_of_a_second_keeps_to_its_nominal_listing() {
        let rate = 8_000;
        // Whether a copy of packets of `packet` frames from a file of at least `end_ms`, listed
        // to `end_ms`, presents segments past their listing or the target duration rounded.
        let past = |packet: u32, end_ms: u64, longer: bool| {
            let listed = Output::hls("", HlsSegmentType::FragmentedMp4, 6)
                .codec(AudioCodec::Copy)
                .hls_segments(Some((rate, 1)), None, end_ms)
                .expect("listed segments");
            let (packet, end) = (u64::from(packet), frame_at(end_ms, rate));
            // The copy runs to the end of the packet that holds the last frame listed.
            let copied = if longer {
                end.div_ceil(packet) * packet
            } else {
                end
            };
            let presented = Timeline::of_ts(packet).presented(
                6 * u64::from(rate),
                copied,
                listed.seconds.len() as u64,
            );
            assert_eq!(presented.len(), listed.seconds.len());
            presented
                .iter()
                .map(|&frames| frames as f64 / f64::from(rate))
                .zip(&listed.seconds)
                .any(|(presented, &listed_seconds)| {
                    (presented - listed_seconds).abs() >= 0.5
                        || presented.round() as u64 > listed.target_seconds()
                })
        };
        for packet in (16..rate.div_ceil(3))
            .step_by(97)
            .chain([rate.div_ceil(3) - 1])
        {
            for end_ms in (1..=40_000).step_by(7) {
                for longer in [false, true] {
                    assert!(
                        !past(packet, end_ms, longer),
                        "{packet} frames, {end_ms} ms, longer: {longer}"
                    );
                }
            }
        }
        assert!(past(3_789, 18_000, true));
        assert!(past(32_768, 11_500, false));
    }

    /// A FLAC whose STREAMINFO declares `declared_seconds` of the `seconds` of tone it holds.
    pub(crate) fn declared_flac(
        dir: &Path,
        rate: u32,
        seconds: usize,
        declared_seconds: u64,
    ) -> PathBuf {
        wav(
            &dir.join("tone.wav"),
            rate,
            &tone(rate, seconds * rate as usize),
        );
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        // STREAMINFO's total samples, the low 36 bits of its bytes 13 to 17.
        let mut flac = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        let info = 8;
        let total = declared_seconds * u64::from(rate);
        flac[info + 13] = (flac[info + 13] & 0xf0) | ((total >> 32) as u8 & 0x0f);
        flac[info + 14..info + 18].copy_from_slice(&(total as u32).to_be_bytes());
        let path = dir.join("declared.flac");
        std::fs::write(&path, &flac).expect("FLAC");
        path
    }

    #[test]
    fn a_rendition_is_as_long_as_its_end_whatever_its_file_holds() {
        let dir = scratch("rendition-end");
        let rate = 44_100;
        wav(&dir.join("tone.wav"), rate, &tone(rate, 5 * rate as usize));
        let out = dir.join("hls");
        // 5 s of the 60 s of silence that fill a source short of its end, and 61.
        for (end_ms, fills) in [(10_000, true), (66_000, false)] {
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output =
                Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Flac);
            let result = Transcode::new(dir.join("tone.wav"), output)
                .end_ms(Some(end_ms))
                .start()
                .expect("valid output")
                .wait();
            if fills {
                result.expect("filled out");
                assert_eq!(segments(&out).len(), 2);
            } else {
                assert!(matches!(result, Err(Error::Decode(_))), "{result:?}");
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_source_far_shorter_than_its_declared_length_fails_rather_than_fill_it() {
        let dir = scratch("short-source");
        let declared = declared_flac(&dir, 44_100, 1, 3_600);
        let out = dir.join("hls");
        std::fs::create_dir_all(&out).expect("HLS directory");
        let result = hls_flac(&declared, &out);
        assert!(matches!(result, Err(Error::Decode(_))), "{result:?}");
        assert_eq!(segments(&out), ["segment-00000.m4s"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A gap within the source keeps the strict cap a shortfall at its end doesn't: seven
    /// seconds missing from its middle fail an encode.
    #[test]
    fn a_gap_longer_than_silence_fills_fails_an_encode() {
        let dir = scratch("encode-long-gap");
        let rate = 8_000;
        wav(&dir.join("tone.wav"), rate, &tone(rate, 20 * rate as usize));
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let whole = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        // 14 frames of 4,096 samples at 8 kHz, 7.2 s, go missing.
        let starts = flac_frames(&whole);
        let mut gapped = whole[..starts[5]].to_vec();
        gapped.extend_from_slice(&whole[starts[5 + 14]..]);
        std::fs::write(dir.join("gapped.flac"), &gapped).expect("gapped FLAC");

        let out = dir.join("hls");
        std::fs::create_dir_all(&out).expect("HLS directory");
        let result = hls_flac(&dir.join("gapped.flac"), &out);
        assert!(
            matches!(&result, Err(Error::Decode(message)) if message.contains("skips")),
            "{result:?}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A source that holds no audio fails, encoded or copied, rather than be taken as silence
    /// as long as it is asked to last.
    #[test]
    fn a_source_of_no_audio_fails_rather_than_become_silence() {
        let dir = scratch("no-audio");
        let out = dir.join("hls");
        let transcode = |input: &Path, codec: AudioCodec| {
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output = Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(codec);
            let result = Transcode::new(input, output)
                .end_ms(Some(10_000))
                .start()
                .expect("valid output")
                .wait();
            assert!(segments(&out).is_empty(), "{codec:?}");
            result
        };
        wav(&dir.join("empty.wav"), 44_100, &[]);
        let result = transcode(&dir.join("empty.wav"), AudioCodec::Flac);
        assert!(
            matches!(&result, Err(Error::Decode(message)) if message.contains("no audio")),
            "{result:?}"
        );
        // A FLAC of its metadata alone.
        let declared = declared_flac(&dir, 44_100, 1, 10);
        let flac = std::fs::read(&declared).expect("FLAC");
        let first = flac_frames(&flac)[0];
        std::fs::write(&declared, &flac[..first]).expect("FLAC of no frames");
        let result = transcode(&declared, AudioCodec::Copy);
        assert!(result.is_err(), "{result:?}");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_panic_in_the_transcode_ends_it_with_an_error() {
        struct Panics;

        impl Write for Panics {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                panic!("the output panics");
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let dir = scratch("panic");
        wav(&dir.join("tone.wav"), 8_000, &tone(8_000, 8_000));
        let output = Output::stream(Panics).audio_format(AudioFormat::Wav);
        let mut handle = Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output");
        let outcome = handle.wait_completion_timeout(Duration::from_secs(30));
        assert!(matches!(outcome, Some(Err(Error::Panicked))), "{outcome:?}");
        assert!(handle.is_finished());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// An output whose first write blocks until it is let go, so its transcode heeds no abort
    /// meanwhile, as one stuck on a hung disk would.
    struct Stuck {
        entered: Option<std::sync::mpsc::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
    }

    impl Write for Stuck {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if let Some(entered) = self.entered.take() {
                let _ = entered.send(());
                let _ = self.release.recv();
            }
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_held_value_lives_until_the_thread_exits_however_its_abort_ends() {
        let dir = scratch("held");
        wav(&dir.join("tone.wav"), 8_000, &tone(8_000, 8_000));
        let (entered, stuck) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let output = Output::stream(Stuck {
            entered: Some(entered),
            release: gate,
        })
        .audio_format(AudioFormat::Wav);
        let handle = Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output");
        let (held, watch) = std::sync::mpsc::channel::<()>();
        handle.hold_until_exit(held);
        stuck.recv().expect("the transcode writes");

        let aborted = handle.abort_with_timeout(Duration::ZERO);

        assert!(matches!(aborted, Err(Error::Timeout)), "{aborted:?}");
        assert_eq!(
            watch.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty),
            "held while the thread runs"
        );
        drop(release);
        assert_eq!(
            watch.recv(),
            Err(std::sync::mpsc::RecvError),
            "dropped once it exits"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_held_value_is_dropped_before_the_outcome_is_given() {
        let dir = scratch("held-outcome");
        wav(&dir.join("tone.wav"), 8_000, &tone(8_000, 8_000));
        let output = Output::stream(std::io::sink()).audio_format(AudioFormat::Wav);
        let handle = Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output");
        let (held, watch) = std::sync::mpsc::channel::<()>();
        handle.hold_until_exit(held);

        handle.wait().expect("the transcode succeeds");

        assert_eq!(
            watch.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Disconnected)
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_value_held_after_the_thread_exited_is_dropped_at_once() {
        let dir = scratch("held-late");
        wav(&dir.join("tone.wav"), 8_000, &tone(8_000, 8_000));
        let output = Output::stream(std::io::sink()).audio_format(AudioFormat::Wav);
        let mut handle = Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output");
        assert!(
            handle
                .wait_completion_timeout(Duration::from_secs(60))
                .is_some()
        );
        let (held, watch) = std::sync::mpsc::channel::<()>();

        handle.hold_until_exit(held);

        assert_eq!(
            watch.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Disconnected)
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// What a told file looked like as it was told of: whether it was there whole, as long as
    /// it ends up, with no temporary file beside it, and whether the file after it had begun.
    #[derive(Debug, PartialEq)]
    struct Told {
        file: HlsFile,
        whole: bool,
        next_begun: bool,
    }

    /// The files of `output`, writing into `dir`, its transcode of `input` tells of, as each
    /// looked when told of, and the transcode's outcome.
    fn told_files(
        input: &Path,
        dir: &Path,
        output: Output,
    ) -> (Vec<Told>, Vec<HlsFile>, Result<()>) {
        let Target::Hls(target) = &output.target else {
            unreachable!("an HLS output")
        };
        let segment_type = target.segment_type;
        let path = {
            let dir = dir.to_path_buf();
            move |file: HlsFile| match file {
                HlsFile::Init => dir.join(segment_type.init_segment().expect("an init segment")),
                HlsFile::Segment(index) => dir.join(segment_type.segment_name(index)),
            }
        };
        let begun = |path: &Path| {
            let mut temporary = path.as_os_str().to_os_string();
            temporary.push(".tmp");
            path.exists() || Path::new(&temporary).exists()
        };
        let seen = Arc::new(Mutex::new(Vec::new()));
        let output = output.on_hls_file({
            let seen = Arc::clone(&seen);
            let path = path.clone();
            move |file| {
                let next = match file {
                    HlsFile::Init => HlsFile::Segment(0),
                    HlsFile::Segment(index) => HlsFile::Segment(index + 1),
                };
                let mut temporary = path(file).into_os_string();
                temporary.push(".tmp");
                let size = std::fs::metadata(path(file)).ok().map(|meta| meta.len());
                let observed = (
                    file,
                    size,
                    Path::new(&temporary).exists(),
                    begun(&path(next)),
                );
                seen.lock().expect("seen").push(observed);
            }
        });
        let outcome = Transcode::new(input, output)
            .start()
            .and_then(TranscodeHandle::wait);
        let told = std::mem::take(&mut *seen.lock().expect("seen"))
            .into_iter()
            .map(|(file, size, temporary, next_begun)| Told {
                file,
                whole: !temporary
                    && size.is_some()
                    && size == std::fs::metadata(path(file)).ok().map(|meta| meta.len()),
                next_begun,
            })
            .collect();
        let mut on_disk: Vec<HlsFile> = segment_type
            .init_segment()
            .filter(|init| dir.join(init).exists())
            .map(|_| HlsFile::Init)
            .into_iter()
            .collect();
        on_disk.extend((0..segments(dir).len() as u64).map(HlsFile::Segment));
        (told, on_disk, outcome)
    }

    /// Each file of a rendition is told of once it is whole under its name, before the next is
    /// begun, in order, and every file written is told of.
    #[test]
    fn each_hls_file_is_told_of_once_whole() {
        let dir = scratch("told-files");
        let rate = 44_100;
        wav(&dir.join("tone.wav"), rate, &tone(rate, 20 * rate as usize));
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let renditions = [
            ("flac", HlsSegmentType::FragmentedMp4, AudioCodec::Flac),
            ("mp3", HlsSegmentType::MpegTs, AudioCodec::Mp3),
            ("copy", HlsSegmentType::FragmentedMp4, AudioCodec::Copy),
        ];
        for (name, segment_type, codec) in renditions {
            let out = dir.join(name);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output = Output::hls(&out, segment_type, 6).codec(codec);
            let (told, on_disk, outcome) = told_files(&dir.join("tone.flac"), &out, output);
            outcome.expect("the transcode succeeds");

            assert_eq!(
                on_disk.len(),
                4 + usize::from(segment_type.init_segment().is_some())
            );
            assert_eq!(
                told.iter().map(|told| told.file).collect::<Vec<_>>(),
                on_disk,
                "{name}"
            );
            for told in &told {
                assert!(told.whole, "{name}: {told:?}");
                assert!(!told.next_begun, "{name}: {told:?}");
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The segments an encode writes from each one on join those of the whole rendition's encode:
    /// the same files of a codec coded alike from any start, and of the others the same packets
    /// at the same times, decoding as close to the source. Little before them is encoded.
    #[test]
    fn segments_of_an_encode_started_within_join_the_whole_renditions() {
        const FMP4: HlsSegmentType = HlsSegmentType::FragmentedMp4;
        let dir = scratch("started-within");
        let rate = 44_100;
        let seconds = 26;
        let mut noise = 1u32;
        // Tones that beat, over noise.
        let samples: Vec<i16> = (0..rate * seconds)
            .map(|n| {
                noise = noise.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let t = f64::from(n) / f64::from(rate) * std::f64::consts::TAU;
                let tones = (t * 440.0).sin() + (t * 442.5).sin() + (t * 3_001.0).sin();
                (tones * 6_000.0) as i16 + ((noise >> 23) as i16 - 256)
            })
            .collect();
        let input = dir.join("source.wav");
        wav(&input, rate, &samples);

        let kbps = |output: Output| output.audio_bitrate_kbps(96);
        type Adjust = fn(Output) -> Output;
        type Rendition = (&'static str, HlsSegmentType, AudioCodec, bool, Adjust);
        let renditions: [Rendition; 8] = [
            ("flac", FMP4, AudioCodec::Flac, true, |output| output),
            ("flac-48", FMP4, AudioCodec::Flac, true, |output| {
                output.sample_rate_hz(48_000)
            }),
            ("alac", FMP4, AudioCodec::Alac, false, |output| output),
            ("aac", FMP4, AudioCodec::Aac, false, kbps),
            ("aac-32", FMP4, AudioCodec::Aac, false, |output| {
                output.audio_bitrate_kbps(96).sample_rate_hz(32_000)
            }),
            ("opus", FMP4, AudioCodec::Opus, false, kbps),
            (
                "mp3-48",
                HlsSegmentType::MpegTs,
                AudioCodec::Mp3,
                true,
                |output| output.audio_bitrate_kbps(96).sample_rate_hz(48_000),
            ),
            (
                "mp3-vbr",
                HlsSegmentType::MpegTs,
                AudioCodec::Mp3,
                false,
                |output| output.audio_quality(50),
            ),
        ];
        let run = |name: &str, segment_type, codec, adjust: Adjust, first: u64| {
            let out = dir.join(format!("{name}-{first}"));
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output = adjust(Output::hls(&out, segment_type, 6).codec(codec));
            let handle = Transcode::new(&input, output)
                .first_segment(first)
                .start()
                .expect("the transcode starts");
            let shared = Arc::clone(&handle.shared);
            handle.wait().expect("the transcode succeeds");
            (out, shared.frames.load(Ordering::Relaxed))
        };
        let check = &|(name, segment_type, codec, same_bytes, adjust): Rendition| {
            let read = |dir: &Path, index: usize| {
                std::fs::read(dir.join(segment_type.segment_name(index as u64))).expect("segment")
            };
            let (whole, _) = run(name, segment_type, codec, adjust, 0);
            let count = segments(&whole).len();
            assert_eq!(count, 5, "{name}");
            let init = |dir: &Path| {
                (segment_type.init_segment())
                    .map(|init| std::fs::read(dir.join(init)).expect("init segment"))
                    .unwrap_or_default()
            };
            let mut linear = init(&whole);
            let mut joined = linear.clone();
            linear.extend((0..count).flat_map(|index| read(&whole, index)));
            joined.extend(read(&whole, 0));
            for first in 1..count {
                let (within, decoded) = run(name, segment_type, codec, adjust, first as u64);
                let case = format!("{name} from segment {first}");
                assert_eq!(segments(&within), segments(&whole)[first..], "{case}");
                assert_eq!(init(&within), init(&whole), "{case}");
                if codec != AudioCodec::Mp3 {
                    let left = u64::from(rate) * (u64::from(seconds) - 6 * first as u64);
                    let most = left + u64::from(rate) * 3;
                    assert!(
                        decoded < most,
                        "{case}: {decoded} frames decoded for {left}"
                    );
                }
                for index in first..count {
                    if same_bytes {
                        assert!(
                            read(&within, index) == read(&whole, index),
                            "{case}: {index}"
                        );
                    } else if segment_type == FMP4 {
                        assert_eq!(
                            decode_time(&read(&within, index)),
                            decode_time(&read(&whole, index)),
                            "{case}: {index}"
                        );
                    }
                }
                joined.extend(read(&within, first));
            }

            let decode = |kind: &str, bytes: &[u8]| {
                let path = dir.join(format!("{name}-{kind}.mp4"));
                std::fs::write(&path, bytes).expect("joined segments");
                decode_pcm_s16(&path, None, rate, 1, None)
            };
            if segment_type != FMP4 {
                return;
            }
            let linear = decode("linear", &linear).expect("the whole rendition decodes");
            let joined = decode("joined", &joined).expect("the joined segments decode");
            assert_eq!(joined.len(), linear.len(), "{name}");
            if codec == AudioCodec::Alac {
                assert!(joined == linear, "{name}");
            }
            // The most the audio by each join is off the source, and off a neighbour of it.
            for join in 1..count {
                let at = join * 6 * rate as usize;
                let worst = |decoded: &[i16]| {
                    let off: Vec<i32> = (at - 4_410..at + 8_820)
                        .map(|n| i32::from(decoded[n]) - i32::from(samples[n]))
                        .collect();
                    let step = off.windows(2).map(|pair| (pair[1] - pair[0]).abs()).max();
                    (off.iter().map(|off| off.abs()).max(), step)
                };
                let ((off, step), (whole_off, whole_step)) = (worst(&joined), worst(&linear));
                let bound = |most: Option<i32>| most.map(|most| most * 3 / 2 + 8);
                assert!(
                    off <= bound(whole_off),
                    "{name} {join}: {off:?} {whole_off:?}"
                );
                assert!(
                    step <= bound(whole_step),
                    "{name} {join}: {step:?} {whole_step:?}"
                );
            }
        };
        std::thread::scope(|scope| {
            for rendition in renditions {
                scope.spawn(move || check(rendition));
            }
        });
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn outputs_that_do_not_start_within_are_refused_a_first_segment() {
        let hls = |codec| Output::hls("a", HlsSegmentType::FragmentedMp4, 6).codec(codec);
        for output in [
            hls(AudioCodec::HeAac),
            hls(AudioCodec::Copy),
            Output::stream(Vec::new()).codec(AudioCodec::Flac),
        ] {
            assert!(!output.starts_within());
            let refused = Transcode::new("a", output).first_segment(1).start();
            assert!(matches!(refused, Err(Error::InvalidOutputSpec(_))));
        }
    }

    /// An encode started past the audio's end fills its segments as the whole's encode does, and
    /// fails where that does, for more missing than silence fills.
    #[test]
    fn an_encode_started_past_the_audio_counts_what_is_missing_from_its_end() {
        let dir = scratch("started-past");
        let rate = 8_000;
        wav(&dir.join("tone.wav"), rate, &tone(rate, 7 * rate as usize));
        for (end_ms, filled) in [(60_000, true), (72_000, false)] {
            let out = dir.join(end_ms.to_string());
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output =
                Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Flac);
            let outcome = Transcode::new(dir.join("tone.wav"), output)
                .end_ms(Some(end_ms))
                .first_segment(9)
                .start()
                .expect("the transcode starts")
                .wait();
            assert_eq!(outcome.is_ok(), filled, "{end_ms}: {outcome:?}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A file of a transcode that then fails is told of all the same, and the file it failed on
    /// isn't.
    #[test]
    fn a_failing_rendition_tells_of_the_files_it_completed() {
        let dir = scratch("told-files-failing");
        let declared = declared_flac(&dir, 44_100, 1, 3_600);
        let out = dir.join("out");
        std::fs::create_dir_all(&out).expect("HLS directory");
        let output = Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Flac);

        let (told, on_disk, outcome) = told_files(&declared, &out, output);

        assert!(matches!(outcome, Err(Error::Decode(_))), "{outcome:?}");
        assert_eq!(on_disk, [HlsFile::Init, HlsFile::Segment(0)]);
        assert_eq!(
            told.iter().map(|told| told.file).collect::<Vec<_>>(),
            on_disk
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Polls `future` to its end on this thread.
    fn block_on<F: Future>(future: F) -> F::Output {
        struct Unpark(std::thread::Thread);
        impl std::task::Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return output;
            }
            std::thread::park();
        }
    }

    #[test]
    fn a_detached_transcode_completes_with_its_outcome() {
        let dir = scratch("detached");
        wav(&dir.join("tone.wav"), 8_000, &tone(8_000, 8_000));
        let output = Output::stream(std::io::sink()).audio_format(AudioFormat::Wav);
        let handle = Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output");
        let (held, watch) = std::sync::mpsc::channel::<()>();
        handle.hold_until_exit(held);
        let (completion, _) = handle.detach();

        block_on(completion).expect("the transcode succeeds");

        assert_eq!(
            watch.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Disconnected),
            "what it held went before it completed"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A detached transcode stops once aborted, and one stuck where it sees no abort runs on,
    /// holding what it holds, after its completion is dropped.
    #[test]
    fn a_detached_transcode_stops_once_aborted() {
        let dir = scratch("detached-abort");
        wav(&dir.join("tone.wav"), 8_000, &tone(8_000, 8_000));
        let (entered, stuck) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let output = Output::stream(Stuck {
            entered: Some(entered),
            release: gate,
        })
        .audio_format(AudioFormat::Wav);
        let handle = Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output");
        let (held, watch) = std::sync::mpsc::channel::<()>();
        handle.hold_until_exit(held);
        let (completion, abort) = handle.detach();
        stuck.recv().expect("the transcode writes");

        abort.abort();
        drop(completion);
        assert_eq!(
            watch.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty),
            "held while the thread runs"
        );

        drop(release);
        assert_eq!(
            watch.recv(),
            Err(std::sync::mpsc::RecvError),
            "dropped once it exits"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn an_aborted_detached_transcode_completes_as_aborted() {
        let dir = scratch("detached-aborted");
        wav(&dir.join("tone.wav"), 8_000, &tone(8_000, 8_000));
        let (entered, stuck) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let output = Output::stream(Stuck {
            entered: Some(entered),
            release: gate,
        })
        .audio_format(AudioFormat::Wav);
        let (completion, abort) = Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output")
            .detach();
        stuck.recv().expect("the transcode writes");

        abort.abort();
        drop(release);

        let outcome = block_on(completion);
        assert!(matches!(outcome, Err(Error::Aborted)), "{outcome:?}");
        let _ = std::fs::remove_dir_all(dir);
    }
}
