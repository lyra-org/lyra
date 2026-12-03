// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The transcode, run on a worker thread through FFmpeg's C API.
//!
//! # Safety
//!
//! The `SAFETY:` comments here take the following as given, and add to it only where a block
//! relies on more:
//!
//! - Each owning wrapper (`InputContext`, `OutputContext`, `CodecContext`, `Frame`, `AudioFifo`,
//!   `Resampler`, `Packet`) holds a non-null pointer to an object FFmpeg allocated for it, which
//!   only its `Drop` frees. Their raw pointers make them neither `Send` nor `Sync`, so a
//!   transcode's FFmpeg objects stay on the thread that made them, and the FFmpeg calls on them run
//!   one at a time. Their methods that change the object take `&mut self`.
//! - The code here sets an FFmpeg object's fields only as FFmpeg's API allows, so each stays valid:
//!   a frame's planes hold `nb_samples` samples in its format and layout, or it has none, and a
//!   packet's buffers are none or those FFmpeg gave it.
//! - Where a `# Safety` section names a pointer as some object, the pointer is live (allocated and
//!   not yet freed) for the call, or as long as the section says, and points to that object.
//! - Codecs and muxers are static data, so the pointers FFmpeg returns to them never dangle.
//! - A Rust reference into an FFmpeg object is short-lived: while it lives, FFmpeg reaches the
//!   object only through pointers taken from it.

use std::collections::HashMap;
use std::ffi::{
    CStr,
    CString,
    c_void,
};
use std::marker::PhantomData;
use std::ops::RangeInclusive;
use std::panic::{
    AssertUnwindSafe,
    catch_unwind,
};
use std::ptr::{
    NonNull,
    null,
    null_mut,
};
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool,
    Ordering,
};
use std::sync::{
    Condvar,
    Mutex,
    Once,
};
use std::thread::JoinHandle;
use std::time::Duration;

use ffmpeg_sys_next::*;

use crate::audio::AudioCodec;
use crate::error::{
    Error,
    Result,
    av_error_string,
    ffmpeg_operation_error,
};
use crate::output::{
    Output,
    SeekCallback,
    SeekRequest,
    SeekResult,
    WriteCallback,
    WriteResult,
};

static FFMPEG_INITIALIZED: Once = Once::new();

/// The sample rates audio is decoded and encoded at: from well below the lowest real format's,
/// 5512 Hz, to the highest in use, 768 kHz. Resampling cost and output size grow with the ratio
/// between rates, so a rate outside them lets a tiny input cost seconds of CPU or expand into
/// gigabytes.
pub const SUPPORTED_SAMPLE_RATES_HZ: RangeInclusive<u32> = 1_000..=768_000;
const AVERROR_INPUT_CHANGED: i32 = -0x636e6701;
const AVERROR_OUTPUT_CHANGED: i32 = -0x636e6702;

/// Sets FFmpeg up for this crate. Every entry point that calls into FFmpeg calls this first.
fn ensure_ffmpeg_initialized() {
    FFMPEG_INITIALIZED.call_once(|| {
        // SAFETY: stores the level FFmpeg's logging reads, unsynchronized. This crate's other
        // FFmpeg calls all follow a return from `call_once`, so none logs concurrently.
        unsafe { av_log_set_level(AV_LOG_WARNING) };
    });
}

fn to_cstring(value: &str, field: &'static str) -> Result<CString> {
    CString::new(value).map_err(|_| Error::InvalidCString { field })
}

pub struct FfmpegContext {
    input_path: String,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
    output: Output,
}

impl FfmpegContext {
    pub fn builder() -> FfmpegContextBuilder {
        FfmpegContextBuilder::new()
    }

    pub fn start(self) -> Result<FfmpegHandle> {
        ensure_ffmpeg_initialized();
        FfmpegHandle::start(self)
    }
}

pub struct FfmpegContextBuilder {
    input: Option<String>,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
    output: Option<Output>,
}

impl FfmpegContextBuilder {
    pub fn new() -> Self {
        Self {
            input: None,
            start_ms: None,
            end_ms: None,
            output: None,
        }
    }

    pub fn input(mut self, input: impl Into<String>) -> Self {
        self.input = Some(input.into());
        self
    }

    pub fn output(mut self, output: impl Into<Output>) -> Self {
        self.output = Some(output.into());
        self
    }

    pub fn start_ms(mut self, start_ms: Option<u64>) -> Self {
        self.start_ms = start_ms;
        self
    }

    pub fn end_ms(mut self, end_ms: Option<u64>) -> Self {
        self.end_ms = end_ms;
        self
    }

    pub fn build(self) -> Result<FfmpegContext> {
        let input_path = self
            .input
            .ok_or(Error::OpenInput("no input specified".into()))?;
        to_cstring(input_path.as_str(), "input path")?;
        let output = self
            .output
            .ok_or(Error::OpenOutput("no output specified".into()))?;
        output.validate()?;
        Ok(FfmpegContext {
            input_path,
            start_ms: self.start_ms,
            end_ms: self.end_ms,
            output,
        })
    }
}

impl Default for FfmpegContextBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[must_use = "dropping FfmpegHandle aborts the transcode and waits for the worker thread to exit"]
pub struct FfmpegHandle {
    thread: Option<JoinHandle<()>>,
    abort_flag: Arc<AtomicBool>,
    result: Arc<Mutex<Option<Result<()>>>>,
    done: Arc<(Mutex<bool>, Condvar)>,
}

impl FfmpegHandle {
    fn start(ctx: FfmpegContext) -> Result<Self> {
        let abort_flag = Arc::new(AtomicBool::new(false));
        let abort_clone = abort_flag.clone();
        let result: Arc<Mutex<Option<Result<()>>>> = Arc::new(Mutex::new(None));
        let result_clone = result.clone();
        let done = Arc::new((Mutex::new(false), Condvar::new()));
        let done_clone = done.clone();

        let thread = std::thread::spawn(move || {
            let r = run_transcode(ctx, abort_clone);
            *result_clone.lock().unwrap_or_else(|e| e.into_inner()) = Some(r);
            let (lock, cvar) = &*done_clone;
            *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
            cvar.notify_all();
        });

        Ok(Self {
            thread: Some(thread),
            abort_flag,
            result,
            done,
        })
    }

    pub fn wait(mut self) -> Result<()> {
        self.join_and_take_result()
    }

    /// Whether the transcode has stopped, by finishing, failing or being aborted.
    pub fn is_finished(&self) -> bool {
        *self.done.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wait_for_completion(&self, timeout: Duration) -> bool {
        {
            let (lock, cvar) = &*self.done;
            let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let (_guard, wait_result) = cvar
                .wait_timeout_while(guard, timeout, |done| !*done)
                .unwrap_or_else(|e| e.into_inner());
            !wait_result.timed_out()
        }
    }

    fn join_and_take_result(&mut self) -> Result<()> {
        if let Some(thread) = self.thread.take() {
            thread.join().map_err(|_| Error::ThreadJoin)?;
        }
        self.result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .unwrap_or(Ok(()))
    }

    pub fn wait_completion_timeout(&mut self, timeout: Duration) -> Option<Result<()>> {
        self.wait_for_completion(timeout)
            .then(|| self.join_and_take_result())
    }

    pub fn abort_with_timeout(mut self, timeout: Duration) -> Result<()> {
        self.abort_flag.store(true, Ordering::SeqCst);
        let Some(result) = self.wait_completion_timeout(timeout) else {
            let _ = self.thread.take();
            return Err(Error::Timeout);
        };
        result
    }

    pub fn wait_timeout(&mut self, timeout: Duration) -> Result<()> {
        if !self.wait_for_completion(timeout) {
            self.abort_flag.store(true, Ordering::SeqCst);
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
            return Err(Error::Timeout);
        }

        self.join_and_take_result()
    }
}

impl Drop for FfmpegHandle {
    fn drop(&mut self) {
        self.abort_flag.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unfinished_test_handle() -> (FfmpegHandle, Arc<AtomicBool>) {
        let abort_flag = Arc::new(AtomicBool::new(false));
        let result = Arc::new(Mutex::new(None));
        let done = Arc::new((Mutex::new(false), Condvar::new()));
        let thread = std::thread::spawn(|| std::thread::sleep(Duration::from_millis(50)));

        (
            FfmpegHandle {
                thread: Some(thread),
                abort_flag: abort_flag.clone(),
                result,
                done,
            },
            abort_flag,
        )
    }

    #[test]
    fn abort_with_timeout_marks_abort_on_timeout() {
        let (handle, abort_flag) = unfinished_test_handle();

        let error = handle
            .abort_with_timeout(Duration::from_millis(1))
            .expect_err("unfinished worker should time out");

        assert!(matches!(error, Error::Timeout));
        assert!(abort_flag.load(Ordering::SeqCst));
    }

    #[test]
    fn copy_codec_keeps_time_ranges_on_remux_path() {
        let output = Output::new("/tmp/lyra-ffmpeg-copy.caf").codec(AudioCodec::Copy);

        assert!(!should_transcode(&output, Some(1_000), Some(2_000)));
    }

    #[test]
    fn builder_rejects_missing_or_invalid_rust_owned_specs_before_ffmpeg() {
        assert!(matches!(
            FfmpegContext::builder().build(),
            Err(Error::OpenInput(message)) if message == "no input specified"
        ));

        assert!(matches!(
            FfmpegContext::builder()
                .input("input.flac")
                .build(),
            Err(Error::OpenOutput(message)) if message == "no output specified"
        ));

        assert!(matches!(
            FfmpegContext::builder()
                .input("bad\0input.flac")
                .output(Output::new("/tmp/out.mp3"))
                .build(),
            Err(Error::InvalidCString {
                field: "input path"
            })
        ));
    }

    #[test]
    fn io_write_callback_records_rust_callback_outcomes() {
        let mut ctx = IoCallbackContext {
            write_callback: Box::new(|buf| WriteResult::Wrote(buf.len())),
            seek_callback: None,
            status: None,
        };
        let buf = [1_u8, 2, 3];

        // SAFETY: a callback context nothing else borrows, and `buf` with its length.
        let wrote = unsafe {
            io_write_callback(
                (&mut ctx as *mut IoCallbackContext).cast(),
                buf.as_ptr(),
                buf.len() as i32,
            )
        };

        assert_eq!(wrote, 3);
        assert!(ctx.status.is_none());

        ctx.write_callback = Box::new(|_| WriteResult::Wrote(usize::MAX));
        // SAFETY: as above.
        let clamped = unsafe {
            io_write_callback(
                (&mut ctx as *mut IoCallbackContext).cast(),
                buf.as_ptr(),
                buf.len() as i32,
            )
        };
        assert_eq!(clamped, 3);

        ctx.write_callback = Box::new(|_| WriteResult::Wrote(0));
        // SAFETY: as above.
        let zero = unsafe {
            io_write_callback(
                (&mut ctx as *mut IoCallbackContext).cast(),
                buf.as_ptr(),
                buf.len() as i32,
            )
        };
        assert_eq!(zero, AVERROR(EIO));
        assert!(matches!(
            ctx.status,
            Some(CallbackStatus::OutputError(ref message))
                if message == "write callback wrote zero bytes"
        ));

        ctx.status = None;
        ctx.write_callback = Box::new(|_| WriteResult::Finished);
        // SAFETY: as above.
        let finished = unsafe {
            io_write_callback(
                (&mut ctx as *mut IoCallbackContext).cast(),
                buf.as_ptr(),
                buf.len() as i32,
            )
        };
        assert_eq!(finished, AVERROR_EOF);
        assert!(matches!(ctx.status, Some(CallbackStatus::OutputStopped)));

        ctx.status = None;
        ctx.write_callback = Box::new(|_| WriteResult::error("sink failed"));
        // SAFETY: as above.
        let failed = unsafe {
            io_write_callback(
                (&mut ctx as *mut IoCallbackContext).cast(),
                buf.as_ptr(),
                buf.len() as i32,
            )
        };
        assert_eq!(failed, AVERROR(EIO));
        assert!(matches!(
            ctx.status,
            Some(CallbackStatus::OutputError(ref message)) if message == "sink failed"
        ));
    }

    #[test]
    fn io_write_callback_rejects_invalid_raw_inputs() {
        let mut ctx = IoCallbackContext {
            write_callback: Box::new(|buf| WriteResult::Wrote(buf.len())),
            seek_callback: None,
            status: None,
        };
        let buf = [1_u8];

        assert_eq!(
            // SAFETY: a null context, and `buf` with its length.
            unsafe { io_write_callback(null_mut(), buf.as_ptr(), buf.len() as i32) },
            AVERROR(EIO)
        );
        assert_eq!(
            // SAFETY: a callback context nothing else borrows, and a null buffer.
            unsafe {
                io_write_callback(
                    (&mut ctx as *mut IoCallbackContext).cast(),
                    null(),
                    buf.len() as i32,
                )
            },
            AVERROR(EIO)
        );
        assert_eq!(
            // SAFETY: a callback context nothing else borrows, and `buf` with a length of zero.
            unsafe {
                io_write_callback((&mut ctx as *mut IoCallbackContext).cast(), buf.as_ptr(), 0)
            },
            AVERROR(EIO)
        );
        assert!(ctx.status.is_none());
    }

    #[test]
    fn io_write_callback_catches_panics() {
        let mut ctx = IoCallbackContext {
            write_callback: Box::new(|_| -> WriteResult {
                panic!("sink panic");
            }),
            seek_callback: None,
            status: None,
        };
        let buf = [1_u8];

        // SAFETY: a callback context nothing else borrows, and `buf` with its length.
        let result = unsafe {
            io_write_callback(
                (&mut ctx as *mut IoCallbackContext).cast(),
                buf.as_ptr(),
                buf.len() as i32,
            )
        };

        assert_eq!(result, AVERROR(EIO));
        assert!(matches!(ctx.status, Some(CallbackStatus::OutputPanic)));
    }

    #[test]
    fn io_seek_callback_maps_requests_and_status() {
        let mut seen = Vec::new();
        let mut ctx = IoCallbackContext {
            write_callback: Box::new(|buf| WriteResult::Wrote(buf.len())),
            seek_callback: Some(Box::new(move |request| {
                seen.push(request);
                match request {
                    SeekRequest::Start(offset) => SeekResult::Position(offset + 10),
                    SeekRequest::Current(_) => SeekResult::Unseekable,
                    SeekRequest::End(_) => SeekResult::Unsupported,
                    SeekRequest::Size => SeekResult::error("size failed"),
                }
            })),
            status: None,
        };
        let opaque = (&mut ctx as *mut IoCallbackContext).cast();

        // SAFETY: a callback context nothing else borrows until the last call.
        assert_eq!(unsafe { io_seek_callback(opaque, 5, 0) }, 15);
        assert_eq!(
            // SAFETY: as above.
            unsafe { io_seek_callback(opaque, 5, 1) },
            AVERROR(ESPIPE) as i64
        );
        assert_eq!(
            // SAFETY: as above.
            unsafe { io_seek_callback(opaque, 5, 2) },
            AVERROR(ENOSYS) as i64
        );
        assert_eq!(
            // SAFETY: as above.
            unsafe { io_seek_callback(opaque, 0, AVSEEK_SIZE) },
            AVERROR(EIO) as i64
        );
        assert!(matches!(
            ctx.status,
            Some(CallbackStatus::SeekError(ref message)) if message == "size failed"
        ));
    }

    #[test]
    fn io_seek_callback_rejects_missing_or_unsupported_seek() {
        let mut ctx = IoCallbackContext {
            write_callback: Box::new(|buf| WriteResult::Wrote(buf.len())),
            seek_callback: None,
            status: None,
        };

        assert_eq!(
            // SAFETY: a null context.
            unsafe { io_seek_callback(null_mut(), 0, 0) },
            AVERROR(EIO) as i64
        );
        assert_eq!(
            // SAFETY: a callback context nothing else borrows.
            unsafe { io_seek_callback((&mut ctx as *mut IoCallbackContext).cast(), 0, 0) },
            AVERROR(ESPIPE) as i64
        );

        ctx.seek_callback = Some(Box::new(|_| SeekResult::Position(0)));
        assert_eq!(
            // SAFETY: as above.
            unsafe { io_seek_callback((&mut ctx as *mut IoCallbackContext).cast(), 0, 9999) },
            AVERROR(ENOSYS) as i64
        );
        assert!(ctx.status.is_none());
    }

    #[test]
    fn io_seek_callback_catches_panics() {
        let mut ctx = IoCallbackContext {
            write_callback: Box::new(|buf| WriteResult::Wrote(buf.len())),
            seek_callback: Some(Box::new(|_| -> SeekResult {
                panic!("seek panic");
            })),
            status: None,
        };

        // SAFETY: a callback context nothing else borrows.
        let result = unsafe { io_seek_callback((&mut ctx as *mut IoCallbackContext).cast(), 0, 0) };

        assert_eq!(result, AVERROR(EIO) as i64);
        assert!(matches!(ctx.status, Some(CallbackStatus::SeekPanic)));
    }

    #[test]
    fn interrupt_callback_reads_abort_flag_without_ffmpeg() {
        let abort_flag = AtomicBool::new(false);

        // SAFETY: a null flag.
        assert_eq!(unsafe { interrupt_callback(null_mut()) }, 0);
        assert_eq!(
            // SAFETY: a live flag.
            unsafe { interrupt_callback((&abort_flag as *const AtomicBool).cast_mut().cast()) },
            0
        );

        abort_flag.store(true, Ordering::SeqCst);
        assert_eq!(
            // SAFETY: as above.
            unsafe { interrupt_callback((&abort_flag as *const AtomicBool).cast_mut().cast()) },
            1
        );
    }

    #[test]
    fn sample_rate_selection_never_exceeds_a_cap_nor_drops_below_the_input_uncapped() {
        let supported = [44_100, 48_000, 96_000];

        assert_eq!(select_sample_rate(48_000, None, Some(&supported)), 48_000);
        assert_eq!(select_sample_rate(47_000, None, Some(&supported)), 48_000);
        assert_eq!(select_sample_rate(45_000, None, Some(&supported)), 48_000);
        assert_eq!(select_sample_rate(192_000, None, Some(&supported)), 96_000);
        assert_eq!(
            select_sample_rate(96_000, Some(47_000), Some(&supported)),
            44_100
        );
        assert_eq!(
            select_sample_rate(96_000, Some(48_000), Some(&supported)),
            48_000
        );
        assert_eq!(
            select_sample_rate(96_000, Some(22_050), Some(&supported)),
            44_100
        );
        assert_eq!(select_sample_rate(50_000, None, None), 50_000);
        assert_eq!(select_sample_rate(50_000, Some(22_050), None), 22_050);
    }

    #[test]
    fn sample_limit_caps_a_frame_without_overflowing() {
        assert_eq!(samples_within_limit(1024, 0, None), 1024);
        assert_eq!(samples_within_limit(1024, 1_000, Some(1_500)), 500);
        assert_eq!(samples_within_limit(1024, 1_500, Some(1_500)), 0);
        assert_eq!(
            samples_within_limit(1024, 0, Some(i64::from(i32::MAX) + 1)),
            1024
        );
    }

    #[test]
    fn integer_sample_format_selection_matches_the_bit_depth() {
        let flac = [
            AVSampleFormat::AV_SAMPLE_FMT_S16,
            AVSampleFormat::AV_SAMPLE_FMT_S32,
        ];
        let alac = [
            AVSampleFormat::AV_SAMPLE_FMT_S32P,
            AVSampleFormat::AV_SAMPLE_FMT_S16P,
        ];

        assert_eq!(
            select_integer_sample_format(16, &flac),
            Some(AVSampleFormat::AV_SAMPLE_FMT_S16)
        );
        assert_eq!(
            select_integer_sample_format(24, &flac),
            Some(AVSampleFormat::AV_SAMPLE_FMT_S32)
        );
        assert_eq!(
            select_integer_sample_format(16, &alac),
            Some(AVSampleFormat::AV_SAMPLE_FMT_S16P)
        );
        assert_eq!(
            select_integer_sample_format(24, &alac),
            Some(AVSampleFormat::AV_SAMPLE_FMT_S32P)
        );
        assert_eq!(
            select_integer_sample_format(24, &[AVSampleFormat::AV_SAMPLE_FMT_FLTP]),
            None
        );
    }

    #[test]
    fn sample_format_selection_honors_supported_and_unrestricted_requests() {
        let supported = [
            AVSampleFormat::AV_SAMPLE_FMT_FLTP,
            AVSampleFormat::AV_SAMPLE_FMT_S16,
        ];

        assert_eq!(
            select_sample_format(Some(AVSampleFormat::AV_SAMPLE_FMT_S16), Some(&supported)),
            AVSampleFormat::AV_SAMPLE_FMT_S16
        );
        assert_eq!(
            select_sample_format(Some(AVSampleFormat::AV_SAMPLE_FMT_DBL), Some(&supported)),
            AVSampleFormat::AV_SAMPLE_FMT_FLTP
        );
        assert_eq!(
            select_sample_format(Some(AVSampleFormat::AV_SAMPLE_FMT_S16), None),
            AVSampleFormat::AV_SAMPLE_FMT_S16
        );
        assert_eq!(
            select_sample_format(None, Some(&[])),
            AVSampleFormat::AV_SAMPLE_FMT_FLTP
        );
    }
}

struct IoCallbackContext {
    write_callback: WriteCallback,
    seek_callback: Option<SeekCallback>,
    status: Option<CallbackStatus>,
}

#[derive(Debug, Clone)]
enum CallbackStatus {
    OutputStopped,
    OutputError(String),
    OutputPanic,
    SeekError(String),
    SeekPanic,
}

impl CallbackStatus {
    fn into_error(self) -> Error {
        match self {
            Self::OutputStopped => Error::OutputStopped,
            Self::OutputError(message) => Error::OutputCallback(message),
            Self::OutputPanic => Error::OutputCallbackPanic,
            Self::SeekError(message) => Error::SeekCallback(message),
            Self::SeekPanic => Error::SeekCallbackPanic,
        }
    }
}

/// # Safety
///
/// `opaque` is null or points to an `IoCallbackContext` that nothing else borrows during the call,
/// and `buf` is null or readable for `buf_size` bytes.
unsafe extern "C" fn io_write_callback(
    opaque: *mut std::ffi::c_void,
    buf: *const u8,
    buf_size: i32,
) -> i32 {
    if opaque.is_null() || buf.is_null() || buf_size <= 0 {
        return AVERROR(EIO);
    }
    // SAFETY: a non-null `opaque` is an unborrowed callback context, as the caller guarantees.
    let ctx = unsafe { &mut *(opaque as *mut IoCallbackContext) };
    // SAFETY: a non-null `buf` holds `buf_size` bytes, a positive count here.
    let slice = unsafe { std::slice::from_raw_parts(buf, buf_size as usize) };
    match catch_unwind(AssertUnwindSafe(|| (ctx.write_callback)(slice))) {
        Ok(WriteResult::Wrote(0)) => {
            ctx.status = Some(CallbackStatus::OutputError(
                "write callback wrote zero bytes".to_string(),
            ));
            AVERROR(EIO)
        }
        Ok(WriteResult::Wrote(bytes)) => bytes.min(buf_size as usize) as i32,
        Ok(WriteResult::Finished) => {
            ctx.status = Some(CallbackStatus::OutputStopped);
            AVERROR_EOF
        }
        Ok(WriteResult::Error(message)) => {
            ctx.status = Some(CallbackStatus::OutputError(message));
            AVERROR(EIO)
        }
        Err(payload) => {
            // Dropping the payload could panic again, which would abort here.
            std::mem::forget(payload);
            ctx.status = Some(CallbackStatus::OutputPanic);
            AVERROR(EIO)
        }
    }
}

/// # Safety
///
/// `opaque` is null or points to an `IoCallbackContext` that nothing else borrows during the call.
unsafe extern "C" fn io_seek_callback(
    opaque: *mut std::ffi::c_void,
    offset: i64,
    whence: i32,
) -> i64 {
    if opaque.is_null() {
        return AVERROR(EIO) as i64;
    }
    // SAFETY: a non-null `opaque` is an unborrowed callback context, as the caller guarantees.
    let ctx = unsafe { &mut *(opaque as *mut IoCallbackContext) };
    if let Some(ref mut seek_fn) = ctx.seek_callback {
        let Some(request) = seek_request_from_ffmpeg(offset, whence) else {
            return AVERROR(ENOSYS) as i64;
        };
        match catch_unwind(AssertUnwindSafe(|| seek_fn(request))) {
            Ok(SeekResult::Position(position)) => position,
            Ok(SeekResult::Unseekable) => AVERROR(ESPIPE) as i64,
            Ok(SeekResult::Unsupported) => AVERROR(ENOSYS) as i64,
            Ok(SeekResult::Error(message)) => {
                ctx.status = Some(CallbackStatus::SeekError(message));
                AVERROR(EIO) as i64
            }
            Err(payload) => {
                // Dropping the payload could panic again, which would abort here.
                std::mem::forget(payload);
                ctx.status = Some(CallbackStatus::SeekPanic);
                AVERROR(EIO) as i64
            }
        }
    } else {
        AVERROR(ESPIPE) as i64
    }
}

fn seek_request_from_ffmpeg(offset: i64, whence: i32) -> Option<SeekRequest> {
    match whence {
        AVSEEK_SIZE => Some(SeekRequest::Size),
        0 => Some(SeekRequest::Start(offset)),
        1 => Some(SeekRequest::Current(offset)),
        2 => Some(SeekRequest::End(offset)),
        _ => None,
    }
}

/// # Safety
///
/// `opaque` is null or points to a live `AtomicBool`.
unsafe extern "C" fn interrupt_callback(opaque: *mut std::ffi::c_void) -> i32 {
    if opaque.is_null() {
        return 0;
    }
    // SAFETY: a non-null `opaque` is a live flag, as the caller guarantees.
    let abort_flag = unsafe { &*(opaque as *const AtomicBool) };
    i32::from(abort_flag.load(Ordering::SeqCst))
}

/// An opened input, holding the abort flag its interrupt callback reads.
struct InputContext {
    ptr: NonNull<AVFormatContext>,
    _abort_flag: Arc<AtomicBool>,
}

impl InputContext {
    fn open(input_path: &CStr, abort_flag: &Arc<AtomicBool>) -> Result<Self> {
        // SAFETY: takes no arguments.
        let mut fmt_ctx = unsafe { avformat_alloc_context() };
        if fmt_ctx.is_null() {
            return Err(Error::OpenInput("failed to allocate input context".into()));
        }
        // SAFETY: the context just allocated, which nothing else reaches yet. The callback reads
        // the flag, which `abort_flag` keeps alive while opening and `Self` keeps alive after.
        unsafe {
            (*fmt_ctx).interrupt_callback = AVIOInterruptCB {
                callback: Some(interrupt_callback),
                opaque: Arc::as_ptr(abort_flag).cast_mut().cast(),
            };
        }

        // SAFETY: a context from `avformat_alloc_context` and a nul-terminated path. On failure
        // FFmpeg frees the context and nulls `fmt_ctx`.
        let ret =
            unsafe { avformat_open_input(&mut fmt_ctx, input_path.as_ptr(), null(), null_mut()) };
        if ret < 0 {
            return Err(Error::OpenInput(av_error_string(ret)));
        }

        Ok(Self {
            ptr: NonNull::new(fmt_ctx)
                .ok_or_else(|| Error::OpenInput("ffmpeg returned a null input context".into()))?,
            _abort_flag: Arc::clone(abort_flag),
        })
    }

    fn as_mut_ptr(&mut self) -> *mut AVFormatContext {
        self.ptr.as_ptr()
    }

    fn audio_stream(&self) -> Result<(usize, Stream<'_>)> {
        // SAFETY: the opened input, which no FFmpeg call reaches while this lives.
        let ctx = unsafe { self.ptr.as_ref() };
        if ctx.streams.is_null() {
            return Err(Error::NoAudioStream);
        }
        // SAFETY: an opened input lists its `nb_streams` streams in `streams`.
        let streams = unsafe { std::slice::from_raw_parts(ctx.streams, ctx.nb_streams as usize) };
        for (index, &stream) in streams.iter().enumerate() {
            let Some(ptr) = NonNull::new(stream) else {
                continue;
            };
            // SAFETY: a stream of the input, which owns it.
            let Some(codecpar) = NonNull::new(unsafe { ptr.as_ref() }.codecpar) else {
                continue;
            };
            // SAFETY: the stream's parameters.
            if unsafe { codecpar.as_ref() }.codec_type == AVMediaType::AVMEDIA_TYPE_AUDIO {
                return Ok((
                    index,
                    Stream {
                        ptr,
                        _ctx: PhantomData,
                    },
                ));
            }
        }
        Err(Error::NoAudioStream)
    }
}

impl Drop for InputContext {
    fn drop(&mut self) {
        let mut ptr = self.ptr.as_ptr();
        // SAFETY: an opened input, closed once here. The flag its callback reads drops after.
        unsafe { avformat_close_input(&mut ptr) };
    }
}

/// A stream of an [`InputContext`], which owns it and outlives the borrow.
struct Stream<'ctx> {
    ptr: NonNull<AVStream>,
    _ctx: PhantomData<&'ctx InputContext>,
}

impl Stream<'_> {
    fn as_mut_ptr(&self) -> *mut AVStream {
        self.ptr.as_ptr()
    }

    fn codec_params(&self) -> Result<CodecParams<'_>> {
        // SAFETY: a stream of the input, which outlives `self`.
        let codecpar = unsafe { self.ptr.as_ref() }.codecpar;
        Ok(CodecParams {
            ptr: NonNull::new(codecpar)
                .ok_or_else(|| Error::AllocCodecContext("stream codec parameters".into()))?,
            _stream: PhantomData,
        })
    }
}

/// A [`Stream`]'s codec parameters, which live as long as it does. Demuxing may change them.
struct CodecParams<'stream> {
    ptr: NonNull<AVCodecParameters>,
    _stream: PhantomData<&'stream AVStream>,
}

impl CodecParams<'_> {
    fn as_ptr(&self) -> *const AVCodecParameters {
        self.ptr.as_ptr()
    }
}

/// An output context with the one stream a transcode writes, holding the abort flag its interrupt
/// callback reads. Its I/O is either callback I/O, attached when it is made, whose AVIOContext
/// passes the callbacks `io_ctx`, or a file `open_file_output_if_needed` opens.
struct OutputContext {
    ptr: NonNull<AVFormatContext>,
    stream: NonNull<AVStream>,
    io_ctx: Option<NonNull<IoCallbackContext>>,
    file_io_open: bool,
    _abort_flag: Arc<AtomicBool>,
}

impl OutputContext {
    fn create(
        output: &mut Output,
        format_name: &str,
        abort_flag: &Arc<AtomicBool>,
    ) -> Result<Self> {
        let mut out_fmt_ctx: *mut AVFormatContext = null_mut();
        let format_c = to_cstring(format_name, "format name")?;
        let _filename_c = output
            .url
            .as_ref()
            .map(|url| to_cstring(url.as_str(), "output url"))
            .transpose()?;
        let filename_ptr = _filename_c.as_ref().map_or(null(), |c| c.as_ptr());

        // SAFETY: a nul-terminated format name and a nul-terminated or null file name.
        let ret = unsafe {
            avformat_alloc_output_context2(
                &mut out_fmt_ctx,
                null(),
                format_c.as_ptr(),
                filename_ptr,
            )
        };
        if ret < 0 {
            return Err(Error::OpenOutput(format!(
                "{} ({})",
                format_name,
                av_error_string(ret)
            )));
        }
        let ptr = NonNull::new(out_fmt_ctx).ok_or(Error::AllocOutputContext)?;
        // SAFETY: the context just allocated, whose header is not yet written.
        let stream = unsafe { avformat_new_stream(ptr.as_ptr(), null()) };
        let Some(stream) = NonNull::new(stream) else {
            // SAFETY: the context just allocated, which nothing else holds, freed once here.
            unsafe { avformat_free_context(ptr.as_ptr()) };
            return Err(Error::AllocStream);
        };
        let mut out = Self {
            ptr,
            stream,
            io_ctx: None,
            file_io_open: false,
            _abort_flag: Arc::clone(abort_flag),
        };
        // SAFETY: the context just allocated, which no FFmpeg call reaches while this lives. The
        // callback reads the flag, which `out` keeps alive until after it frees the context.
        let ctx = unsafe { out.ptr.as_mut() };
        ctx.interrupt_callback = AVIOInterruptCB {
            callback: Some(interrupt_callback),
            opaque: Arc::as_ptr(abort_flag).cast_mut().cast(),
        };

        let Some(write_callback) = output.write_callback.take() else {
            return Ok(out);
        };
        let seek_callback = output.seek_callback.take();
        let has_seek = seek_callback.is_some();
        let io_ctx = NonNull::from(Box::leak(Box::new(IoCallbackContext {
            write_callback,
            seek_callback,
            status: None,
        })));

        let buffer_size = 32768;
        // SAFETY: allocates `buffer_size` bytes.
        let buffer = unsafe { av_malloc(buffer_size) } as *mut u8;
        if buffer.is_null() {
            // SAFETY: the context leaked above, which nothing else holds.
            drop(unsafe { Box::from_raw(io_ctx.as_ptr()) });
            return Err(Error::AllocAvio);
        }

        // SAFETY: a writable `av_malloc` buffer of `buffer_size` bytes, which the AVIOContext takes
        // over. FFmpeg passes the callbacks `io_ctx`, which lives until `Drop` has freed the
        // AVIOContext and which only `callback_error` borrows otherwise, outside FFmpeg calls, and
        // passes the write callback data it holds with the data's length.
        let avio_ctx = unsafe {
            avio_alloc_context(
                buffer,
                buffer_size as i32,
                1,
                io_ctx.as_ptr().cast(),
                None,
                Some(io_write_callback),
                if has_seek {
                    Some(io_seek_callback)
                } else {
                    None
                },
            )
        };

        if avio_ctx.is_null() {
            // SAFETY: the buffer from `av_malloc` above, which nothing took.
            unsafe { av_free(buffer as *mut std::ffi::c_void) };
            // SAFETY: the context leaked above, which nothing else holds.
            drop(unsafe { Box::from_raw(io_ctx.as_ptr()) });
            return Err(Error::AllocAvio);
        }

        // SAFETY: the output context, which no FFmpeg call reaches while this lives.
        let ctx = unsafe { out.ptr.as_mut() };
        ctx.pb = avio_ctx;
        ctx.flags |= AVFMT_FLAG_CUSTOM_IO;
        out.io_ctx = Some(io_ctx);
        Ok(out)
    }

    fn as_mut_ptr(&mut self) -> *mut AVFormatContext {
        self.ptr.as_ptr()
    }

    /// The muxer `avformat_alloc_output_context2` chose.
    fn muxer(&self) -> &'static AVOutputFormat {
        // SAFETY: an allocated output context.
        let muxer = unsafe { self.ptr.as_ref() }.oformat;
        // SAFETY: the non-null muxer `avformat_alloc_output_context2` sets on success.
        unsafe { &*muxer }
    }

    fn stream_time_base(&self) -> AVRational {
        // SAFETY: the context's stream.
        unsafe { self.stream.as_ref() }.time_base
    }

    fn set_stream_time_base(&mut self, time_base: AVRational) {
        // SAFETY: the context's stream, which nothing else reaches while this lives.
        unsafe { self.stream.as_mut() }.time_base = time_base;
    }

    /// Copies `params` into the stream's codec parameters, returning FFmpeg's result.
    fn copy_stream_params(&mut self, params: &CodecParams<'_>) -> i32 {
        // SAFETY: the context's stream.
        let codecpar = unsafe { self.stream.as_ref() }.codecpar;
        // SAFETY: the stream's parameters, which libavformat allocates with it, and the input
        // stream's.
        unsafe { avcodec_parameters_copy(codecpar, params.as_ptr()) }
    }

    /// Fills the stream's codec parameters from `encoder`, returning FFmpeg's result.
    fn set_stream_params(&mut self, encoder: &CodecContext) -> i32 {
        // SAFETY: the context's stream.
        let codecpar = unsafe { self.stream.as_ref() }.codecpar;
        // SAFETY: the stream's parameters, which libavformat allocates with it, and a codec
        // context.
        unsafe { avcodec_parameters_from_context(codecpar, encoder.as_ptr()) }
    }

    fn open_file_output_if_needed(&mut self, output: &Output) -> Result<()> {
        let Some(url) = output.url.as_ref() else {
            return Ok(());
        };
        if (self.muxer().flags & AVFMT_NOFILE) != 0 || self.io_ctx.is_some() || self.file_io_open {
            return Ok(());
        }
        let url_c = to_cstring(url.as_str(), "output url")?;
        // SAFETY: the output context's I/O field.
        let pb = unsafe { &raw mut (*self.as_mut_ptr()).pb };
        // SAFETY: the I/O field, null as the context has no I/O yet, and a nul-terminated URL.
        // `Drop` closes what this opens.
        let ret = unsafe { avio_open(pb, url_c.as_ptr(), AVIO_FLAG_WRITE) };
        if ret < 0 {
            return Err(Error::OpenOutput(av_error_string(ret)));
        }
        self.file_io_open = true;
        Ok(())
    }

    /// Sets `opts` on the muxer's private options.
    fn apply_format_opts(&mut self, opts: &HashMap<String, String>) -> Result<()> {
        // SAFETY: an allocated output context.
        let priv_data = unsafe { self.ptr.as_ref() }.priv_data;
        if priv_data.is_null() {
            return Ok(());
        }
        let has_options = !self.muxer().priv_class.is_null();

        for (key, value) in opts {
            let key_c = to_cstring(key.as_str(), "format option key")?;
            let value_c = to_cstring(value.as_str(), "format option value")?;
            if !has_options {
                return Err(ffmpeg_operation_error(
                    "set format option",
                    AVERROR_OPTION_NOT_FOUND,
                ));
            }
            // SAFETY: the muxer's private data, which is AVOptions-enabled as its muxer has a
            // private class, and nul-terminated strings.
            let ret = unsafe { av_opt_set(priv_data, key_c.as_ptr(), value_c.as_ptr(), 0) };
            if ret < 0 {
                return Err(ffmpeg_operation_error("set format option", ret));
            }
        }
        Ok(())
    }

    fn callback_error(&self) -> Option<Error> {
        // SAFETY: the callback context lives until `Drop`. FFmpeg's callbacks, its only other
        // users, run inside FFmpeg calls on this thread, and none is running.
        let io_ctx = unsafe { self.io_ctx?.as_ref() };
        io_ctx.status.clone().map(CallbackStatus::into_error)
    }
}

impl Drop for OutputContext {
    fn drop(&mut self) {
        // SAFETY: the output context's I/O field, which only the calls below reach while this
        // lives.
        let pb = unsafe { &mut (*self.as_mut_ptr()).pb };
        if !pb.is_null() {
            if self.io_ctx.is_some() {
                // SAFETY: the AVIOContext `create` made.
                let buffer = unsafe { &raw mut (**pb).buffer };
                // SAFETY: the buffer the AVIOContext uses now, which avio.h leaves to the caller
                // to free. Freed once here.
                unsafe { av_freep(buffer.cast()) };
                // SAFETY: the AVIOContext from `avio_alloc_context`, freed once here.
                unsafe { avio_context_free(pb) };
            } else if self.file_io_open {
                // SAFETY: the AVIOContext `avio_open` opened, closed once here.
                unsafe { avio_closep(pb) };
            }
        }
        // SAFETY: the output context, freed once here with its stream. The flag its callback
        // reads drops after.
        unsafe { avformat_free_context(self.as_mut_ptr()) };
        if let Some(io_ctx) = self.io_ctx.take() {
            // SAFETY: the context `create` leaked, which no AVIOContext holds now.
            drop(unsafe { Box::from_raw(io_ctx.as_ptr()) });
        }
    }
}

mod codec {
    use std::ffi::CStr;

    use ffmpeg_sys_next::*;

    use super::{
        Result,
        supported_config,
    };

    /// A codec from FFmpeg's registry, which only its lookups make: FFmpeg reads private fields
    /// past the public `AVCodec` of the codecs it registers.
    #[derive(Clone, Copy)]
    pub(super) struct Codec(&'static AVCodec);

    impl Codec {
        /// The encoder registered under `name`.
        pub(super) fn find_encoder(name: &CStr) -> Option<Self> {
            // SAFETY: a nul-terminated name.
            let codec = unsafe { avcodec_find_encoder_by_name(name.as_ptr()) };
            // SAFETY: a registered codec, which is static, or null.
            unsafe { codec.as_ref() }.map(Self)
        }

        /// The decoder registered for `id`.
        pub(super) fn find_decoder(id: AVCodecID) -> Option<Self> {
            // SAFETY: takes any codec id.
            let codec = unsafe { avcodec_find_decoder(id) };
            // SAFETY: a registered codec, which is static, or null.
            unsafe { codec.as_ref() }.map(Self)
        }

        pub(super) fn as_ptr(self) -> *const AVCodec {
            self.0
        }

        /// The sample rates the codec takes; `None` when it takes any.
        pub(super) fn supported_sample_rates(self) -> Result<Option<Vec<i32>>> {
            // SAFETY: no context, a registered codec, and the `int` FFmpeg lists sample rates as.
            unsafe {
                supported_config(
                    std::ptr::null(),
                    self.as_ptr(),
                    AVCodecConfig::AV_CODEC_CONFIG_SAMPLE_RATE,
                    "query encoder sample rates",
                )
            }
        }
    }
}

use codec::Codec;

/// The values FFmpeg lists for `config`, copied out; `None` when it takes any value.
///
/// # Safety
///
/// `codec` is a registered codec, `avctx` is null or a codec context allocated for it, and `T` is
/// the type FFmpeg lists for `config`.
unsafe fn supported_config<T: Copy>(
    avctx: *const AVCodecContext,
    codec: *const AVCodec,
    config: AVCodecConfig,
    operation: &'static str,
) -> Result<Option<Vec<T>>> {
    let mut configs = null();
    let mut config_count = 0;
    // SAFETY: a context and a codec as the caller guarantees, and places for the list and its
    // length.
    let ret = unsafe {
        avcodec_get_supported_config(avctx, codec, config, 0, &mut configs, &mut config_count)
    };
    if ret < 0 {
        return Err(ffmpeg_operation_error(operation, ret));
    }
    if configs.is_null() {
        return Ok(None);
    }
    let config_count = usize::try_from(config_count)
        .map_err(|_| Error::OpenEncoder("invalid supported configuration count".into()))?;
    // SAFETY: the list of `config_count` values of `T` FFmpeg returned, copied before any other
    // FFmpeg call.
    let values = unsafe { std::slice::from_raw_parts(configs.cast::<T>(), config_count) };
    Ok(Some(values.to_vec()))
}

/// A codec context allocated for `codec`.
struct CodecContext {
    ptr: NonNull<AVCodecContext>,
    codec: Codec,
}

impl CodecContext {
    fn new(codec: Codec, description: impl Into<String>) -> Result<Self> {
        // SAFETY: a registered codec.
        let ptr = unsafe { avcodec_alloc_context3(codec.as_ptr()) };
        Ok(Self {
            ptr: NonNull::new(ptr).ok_or_else(|| Error::AllocCodecContext(description.into()))?,
            codec,
        })
    }

    fn as_ptr(&self) -> *const AVCodecContext {
        self.ptr.as_ptr()
    }

    fn as_mut_ptr(&mut self) -> *mut AVCodecContext {
        self.ptr.as_ptr()
    }

    fn codec(&self) -> Codec {
        self.codec
    }

    fn sample_rate(&self) -> i32 {
        // SAFETY: a codec context.
        unsafe { self.ptr.as_ref() }.sample_rate
    }

    fn time_base(&self) -> AVRational {
        // SAFETY: a codec context.
        unsafe { self.ptr.as_ref() }.time_base
    }

    /// The sample formats the codec takes with this context's settings; `None` when it takes any.
    fn supported_sample_formats(&self) -> Result<Option<Vec<AVSampleFormat>>> {
        // SAFETY: the context and the codec it was allocated for, and the `AVSampleFormat` FFmpeg
        // lists sample formats as.
        unsafe {
            supported_config(
                self.as_ptr(),
                self.codec.as_ptr(),
                AVCodecConfig::AV_CODEC_CONFIG_SAMPLE_FORMAT,
                "query encoder sample formats",
            )
        }
    }
}

impl Drop for CodecContext {
    fn drop(&mut self) {
        let mut ptr = self.ptr.as_ptr();
        // SAFETY: a context from `avcodec_alloc_context3`, freed once here.
        unsafe { avcodec_free_context(&mut ptr) };
    }
}

struct Frame {
    ptr: NonNull<AVFrame>,
}

impl Frame {
    fn new(description: impl Into<String>) -> Result<Self> {
        // SAFETY: takes no arguments.
        let ptr = unsafe { av_frame_alloc() };
        Ok(Self {
            ptr: NonNull::new(ptr).ok_or_else(|| Error::AllocCodecContext(description.into()))?,
        })
    }

    fn as_ptr(&self) -> *const AVFrame {
        self.ptr.as_ptr()
    }

    fn as_mut_ptr(&mut self) -> *mut AVFrame {
        self.ptr.as_ptr()
    }

    fn nb_samples(&self) -> i32 {
        // SAFETY: a valid frame.
        unsafe { self.ptr.as_ref() }.nb_samples
    }

    fn sample_rate(&self) -> i32 {
        // SAFETY: a valid frame.
        unsafe { self.ptr.as_ref() }.sample_rate
    }

    /// The frame's plane pointers, as FFmpeg's sample functions take them.
    fn data(&self) -> *const *mut c_void {
        // SAFETY: a valid frame.
        unsafe { self.ptr.as_ref() }.extended_data as *const *mut c_void
    }

    fn set_pts(&mut self, pts: i64) {
        // SAFETY: a valid frame, which nothing else reaches while this lives.
        unsafe { self.ptr.as_mut() }.pts = pts;
    }

    fn unref(&mut self) {
        // SAFETY: a valid frame, which this empties.
        unsafe { av_frame_unref(self.as_mut_ptr()) };
    }

    /// Replaces an unspecified layout with the default for its channel count.
    fn specify_channel_layout(&mut self) {
        // SAFETY: a valid frame, which nothing else reaches while this lives.
        specify_channel_layout(&mut unsafe { self.ptr.as_mut() }.ch_layout);
    }
}

impl Drop for Frame {
    fn drop(&mut self) {
        let mut ptr = self.ptr.as_ptr();
        // SAFETY: a frame from `av_frame_alloc`, freed once here.
        unsafe { av_frame_free(&mut ptr) };
    }
}

struct AudioFifo {
    ptr: NonNull<AVAudioFifo>,
}

impl AudioFifo {
    fn new(sample_fmt: AVSampleFormat, channels: i32, frame_size: i32) -> Result<Self> {
        // SAFETY: takes any values, returning null for ones it refuses.
        let ptr = unsafe { av_audio_fifo_alloc(sample_fmt, channels, frame_size) };
        Ok(Self {
            ptr: NonNull::new(ptr).ok_or_else(|| Error::AllocCodecContext("audio fifo".into()))?,
        })
    }

    fn as_mut_ptr(&mut self) -> *mut AVAudioFifo {
        self.ptr.as_ptr()
    }

    fn size(&self) -> i32 {
        // SAFETY: a FIFO, which this only reads.
        unsafe { av_audio_fifo_size(self.ptr.as_ptr()) }
    }

    /// Appends `frame`'s samples.
    ///
    /// # Safety
    ///
    /// `frame` holds samples in the FIFO's sample format and channel count.
    unsafe fn write(&mut self, frame: &Frame) -> Result<()> {
        // SAFETY: `frame`'s planes hold `nb_samples` samples in the FIFO's format, as the caller
        // guarantees.
        let ret =
            unsafe { av_audio_fifo_write(self.as_mut_ptr(), frame.data(), frame.nb_samples()) };
        if ret < 0 {
            return Err(ffmpeg_operation_error("write audio fifo", ret));
        }
        Ok(())
    }

    /// Moves up to `samples` samples into `frame`, returning how many it moved or FFmpeg's error.
    ///
    /// # Safety
    ///
    /// `frame`'s planes have room for `samples` samples in the FIFO's sample format and channel
    /// count.
    unsafe fn read(&mut self, frame: &mut Frame, samples: i32) -> i32 {
        // SAFETY: `frame`'s planes have room for `samples` samples in the FIFO's format, as the
        // caller guarantees.
        unsafe { av_audio_fifo_read(self.as_mut_ptr(), frame.data(), samples) }
    }
}

impl Drop for AudioFifo {
    fn drop(&mut self) {
        // SAFETY: a FIFO from `av_audio_fifo_alloc`, freed once here.
        unsafe { av_audio_fifo_free(self.ptr.as_ptr()) };
    }
}

struct Resampler {
    ptr: NonNull<SwrContext>,
}

impl Resampler {
    /// A resampler with `swr_opts` applied, configured from the first frame it converts. The options
    /// outlive each reconfiguration, which resets only the formats and buffered samples.
    fn new(swr_opts: &HashMap<String, String>) -> Result<Self> {
        // SAFETY: takes no arguments.
        let ptr = unsafe { swr_alloc() };
        let mut resampler = Self {
            ptr: NonNull::new(ptr).ok_or_else(|| Error::AllocCodecContext("swr context".into()))?,
        };
        for (key, value) in swr_opts {
            let key_c = to_cstring(key.as_str(), "swr option key")?;
            let value_c = to_cstring(value.as_str(), "swr option value")?;
            // SAFETY: a resampler, which is AVOptions-enabled, and nul-terminated strings.
            let ret = unsafe {
                av_opt_set(
                    resampler.as_mut_ptr() as *mut _,
                    key_c.as_ptr(),
                    value_c.as_ptr(),
                    0,
                )
            };
            if ret < 0 {
                return Err(Error::AllocCodecContext(format!(
                    "swr {}: {}",
                    key,
                    av_error_string(ret)
                )));
            }
        }
        Ok(resampler)
    }

    fn as_mut_ptr(&mut self) -> *mut SwrContext {
        self.ptr.as_ptr()
    }

    fn is_configured(&self) -> bool {
        // SAFETY: a resampler, which this only reads.
        unsafe { swr_is_initialized(self.ptr.as_ptr()) != 0 }
    }

    /// Maps `input`'s format onto `output`'s, discarding any samples still buffered.
    fn configure(&mut self, output: &Frame, input: &Frame) -> Result<()> {
        if !is_supported_sample_rate(input.sample_rate()) {
            return Err(Error::UnsupportedInputSampleRate(input.sample_rate()));
        }
        // SAFETY: a resampler and two valid frames, whose formats it reads.
        let ret = unsafe { swr_config_frame(self.as_mut_ptr(), output.as_ptr(), input.as_ptr()) };
        if ret < 0 {
            return Err(ffmpeg_operation_error("configure resampler", ret));
        }
        // SAFETY: a resampler.
        let ret = unsafe { swr_init(self.as_mut_ptr()) };
        if ret < 0 {
            return Err(ffmpeg_operation_error("initialize resampler", ret));
        }
        Ok(())
    }
}

impl Drop for Resampler {
    fn drop(&mut self) {
        let mut ptr = self.ptr.as_ptr();
        // SAFETY: a resampler from `swr_alloc`, freed once here.
        unsafe { swr_free(&mut ptr) };
    }
}

/// A packet, whose buffers are none or those FFmpeg gave it: the code here sets only its
/// timestamps, stream index and position.
struct Packet {
    ptr: NonNull<AVPacket>,
}

impl Packet {
    fn new() -> Result<Self> {
        // SAFETY: takes no arguments.
        let ptr = unsafe { av_packet_alloc() };
        Ok(Self {
            ptr: NonNull::new(ptr).ok_or_else(|| Error::AllocCodecContext("packet".into()))?,
        })
    }

    fn as_ptr(&self) -> *const AVPacket {
        self.ptr.as_ptr()
    }

    fn as_mut_ptr(&mut self) -> *mut AVPacket {
        self.ptr.as_ptr()
    }

    fn pts(&self) -> i64 {
        // SAFETY: a packet.
        unsafe { self.ptr.as_ref() }.pts
    }

    fn dts(&self) -> i64 {
        // SAFETY: a packet.
        unsafe { self.ptr.as_ref() }.dts
    }

    fn stream_index(&self) -> i32 {
        // SAFETY: a packet.
        unsafe { self.ptr.as_ref() }.stream_index
    }

    fn set_pts(&mut self, pts: i64) {
        // SAFETY: a packet, which nothing else reaches while this lives.
        unsafe { self.ptr.as_mut() }.pts = pts;
    }

    fn set_dts(&mut self, dts: i64) {
        // SAFETY: as above.
        unsafe { self.ptr.as_mut() }.dts = dts;
    }

    fn set_stream_index(&mut self, stream_index: i32) {
        // SAFETY: as above.
        unsafe { self.ptr.as_mut() }.stream_index = stream_index;
    }

    fn set_pos(&mut self, pos: i64) {
        // SAFETY: as above.
        unsafe { self.ptr.as_mut() }.pos = pos;
    }

    fn unref(&mut self) {
        // SAFETY: a packet whose buffers are none or FFmpeg's, which this releases.
        unsafe { av_packet_unref(self.as_mut_ptr()) };
    }

    fn rescale_ts(&mut self, from: AVRational, to: AVRational) {
        // SAFETY: a packet, whose timestamps this rescales.
        unsafe { av_packet_rescale_ts(self.as_mut_ptr(), from, to) };
    }
}

impl Drop for Packet {
    fn drop(&mut self) {
        let mut ptr = self.ptr.as_ptr();
        // SAFETY: a packet from `av_packet_alloc`, unreferenced and freed once here.
        unsafe { av_packet_free(&mut ptr) };
    }
}

fn run_transcode(mut ctx: FfmpegContext, abort_flag: Arc<AtomicBool>) -> Result<()> {
    let input_path_c = to_cstring(ctx.input_path.as_str(), "input path")?;

    let mut input = InputContext::open(&input_path_c, &abort_flag)?;
    let in_fmt_ctx = input.as_mut_ptr();

    // SAFETY: an opened input.
    let ret = unsafe { avformat_find_stream_info(in_fmt_ctx, null_mut()) };
    if ret < 0 {
        return Err(ffmpeg_operation_error("find stream info", ret));
    }

    let (audio_stream_idx, in_stream_ref) = input.audio_stream()?;
    let in_stream = in_stream_ref.as_mut_ptr();
    let in_codecpar = in_stream_ref.codec_params()?;

    let format_name = ctx
        .output
        .format
        .clone()
        .unwrap_or_else(|| "mp3".to_string());
    let mut output = OutputContext::create(&mut ctx.output, &format_name, &abort_flag)?;

    let needs_transcode = should_transcode(&ctx.output, ctx.start_ms, ctx.end_ms);

    let mut enc_ctx = if needs_transcode {
        Some(setup_encoder(&mut output, &in_codecpar, &ctx.output)?)
    } else {
        let ret = output.copy_stream_params(&in_codecpar);
        if ret < 0 {
            return Err(ffmpeg_operation_error("copy codec parameters", ret));
        }
        // SAFETY: a stream of the input.
        let time_base = unsafe { (*in_stream).time_base };
        output.set_stream_time_base(time_base);
        None
    };

    output.apply_format_opts(&ctx.output.format_opts)?;

    output.open_file_output_if_needed(&ctx.output)?;

    // SAFETY: an output context with its stream set up and, unless its muxer does its own I/O, an
    // AVIOContext: `Output::validate` requires a URL or a write callback, and `output` attached the
    // callback or opened the URL.
    let ret = unsafe { avformat_write_header(output.as_mut_ptr(), null_mut()) };
    if ret < 0 {
        return Err(output
            .callback_error()
            .unwrap_or_else(|| ffmpeg_operation_error("write header", ret)));
    }

    let result = if needs_transcode {
        let Some(enc_ctx) = enc_ctx.as_mut() else {
            return Err(Error::AllocCodecContext(
                "missing encoder context for transcode".into(),
            ));
        };
        // SAFETY: the opened input, its audio stream at `audio_stream_idx`, and the output, whose
        // header is written.
        unsafe {
            transcode_audio(
                in_fmt_ctx,
                in_stream,
                audio_stream_idx,
                &mut output,
                enc_ctx,
                &ctx.output.swr_opts,
                ctx.start_ms,
                ctx.end_ms,
                &abort_flag,
            )
        }
    } else {
        // SAFETY: as above.
        unsafe {
            remux_audio(
                in_fmt_ctx,
                in_stream,
                audio_stream_idx,
                &mut output,
                ctx.start_ms,
                ctx.end_ms,
                &abort_flag,
            )
        }
    };

    if result.is_ok() || !abort_flag.load(Ordering::SeqCst) {
        // SAFETY: an output context whose header is written.
        let ret = unsafe { av_write_trailer(output.as_mut_ptr()) };
        if ret < 0 && result.is_ok() {
            return Err(output
                .callback_error()
                .unwrap_or_else(|| ffmpeg_operation_error("write trailer", ret)));
        }
    }

    result.map_err(|err| output.callback_error().unwrap_or(err))
}

fn should_transcode(output: &Output, start_ms: Option<u64>, end_ms: Option<u64>) -> bool {
    if matches!(output.audio_codec_kind, Some(AudioCodec::Copy)) {
        return false;
    }
    if start_ms.is_some() || end_ms.is_some() {
        return true;
    }
    output.audio_codec.is_some()
}

fn timestamp_from_ms(ms: u64, time_base: AVRational) -> i64 {
    // SAFETY: computes on its arguments alone.
    unsafe { av_rescale_q(ms as i64, AVRational { num: 1, den: 1000 }, time_base) }
}

/// # Safety
///
/// `in_fmt_ctx` is an opened input and `in_stream` its stream at `audio_idx`.
unsafe fn seek_to_audio_start(
    in_fmt_ctx: *mut AVFormatContext,
    in_stream: *mut AVStream,
    audio_idx: usize,
    start_ms: Option<u64>,
) -> Result<Option<i64>> {
    let Some(start_ms) = start_ms else {
        return Ok(None);
    };
    if start_ms == 0 {
        return Ok(Some(0));
    }

    // SAFETY: the input's stream, as the caller guarantees.
    let start_ts = timestamp_from_ms(start_ms, unsafe { (*in_stream).time_base });
    // SAFETY: the opened input and the index of its stream, as the caller guarantees.
    let ret =
        unsafe { av_seek_frame(in_fmt_ctx, audio_idx as i32, start_ts, AVSEEK_FLAG_BACKWARD) };
    if ret < 0 {
        return Err(ffmpeg_operation_error("seek audio start", ret));
    }
    // SAFETY: the opened input.
    unsafe { avformat_flush(in_fmt_ctx) };
    Ok(Some(start_ts))
}

fn bounded_output_sample_limit(
    start_ms: Option<u64>,
    end_ms: Option<u64>,
    sample_rate: i32,
) -> Option<i64> {
    let end_ms = end_ms?;
    let start_ms = start_ms.unwrap_or(0);
    if end_ms <= start_ms {
        return Some(0);
    }

    let duration_ms = end_ms - start_ms;
    let scaled = (duration_ms as u128 * sample_rate as u128) / 1000;
    Some(scaled.min(i64::MAX as u128) as i64)
}

fn setup_encoder(
    output_ctx: &mut OutputContext,
    in_codecpar: &CodecParams<'_>,
    output: &Output,
) -> Result<CodecContext> {
    let codec_name = output.audio_codec.as_deref().unwrap_or("libmp3lame");
    let codec_name_c = to_cstring(codec_name, "codec name")?;

    let encoder = Codec::find_encoder(&codec_name_c)
        .ok_or_else(|| Error::FindEncoder(codec_name.to_string()))?;

    let mut enc_ctx = CodecContext::new(encoder, "encoder context")?;

    // SAFETY: the input stream's parameters, which only demuxing changes, and none runs while this
    // lives.
    let params = unsafe { &*in_codecpar.as_ptr() };
    let input_sample_rate = params.sample_rate;
    if !is_supported_sample_rate(input_sample_rate) {
        return Err(Error::UnsupportedInputSampleRate(input_sample_rate));
    }
    // SAFETY: a context not yet opened, and the input stream's layout, as FFmpeg made it.
    unsafe {
        configure_encoder(
            &mut enc_ctx,
            EncoderInput {
                sample_rate: input_sample_rate,
                ch_layout: &params.ch_layout,
                bit_depth: source_bit_depth(params),
            },
            output,
            (output_ctx.muxer().flags & AVFMT_GLOBALHEADER) != 0,
        )
    }?;

    // SAFETY: a context allocated for `encoder`, opened once here.
    let ret = unsafe { avcodec_open2(enc_ctx.as_mut_ptr(), encoder.as_ptr(), null_mut()) };
    if ret < 0 {
        return Err(Error::OpenEncoder(av_error_string(ret)));
    }

    let ret = output_ctx.set_stream_params(&enc_ctx);
    if ret < 0 {
        return Err(ffmpeg_operation_error("copy encoder parameters", ret));
    }

    output_ctx.set_stream_time_base(enc_ctx.time_base());

    Ok(enc_ctx)
}

/// The audio an encoder is set up for.
struct EncoderInput<'a> {
    sample_rate: i32,
    ch_layout: &'a AVChannelLayout,
    /// The source's bits per sample, for a lossless encoder without a depth of its own.
    bit_depth: u32,
}

/// Sets `enc_ctx` up to encode `input` as `output` asks, as an encode and a probe of one both do:
/// its sample rate, channel layout, sample format, codec options and rate control.
///
/// # Safety
///
/// `enc_ctx` is not yet opened: these are settings an encoder reads when it opens. `input.ch_layout`
/// is a layout as FFmpeg makes them: under a custom order, its map holds `nb_channels` entries.
unsafe fn configure_encoder(
    enc_ctx: &mut CodecContext,
    input: EncoderInput<'_>,
    output: &Output,
    global_header: bool,
) -> Result<()> {
    let output_sample_rate =
        select_encoder_sample_rate(enc_ctx.codec(), input.sample_rate, output.audio_sample_rate)?;
    let enc_ctx_ptr = enc_ctx.as_mut_ptr();

    // SAFETY: the unopened codec context, which no FFmpeg call reaches while this lives but
    // through it.
    let enc = unsafe { &mut *enc_ctx_ptr };
    enc.sample_rate = output_sample_rate;
    if let Some(channels) = output.audio_channels.filter(|&c| c > 0) {
        // SAFETY: writes a default layout over the context's.
        unsafe { av_channel_layout_default(&mut enc.ch_layout, channels) };
    } else {
        // SAFETY: the context's layout, as FFmpeg initialized it, and the input's, valid as the
        // caller guarantees.
        let ret = unsafe { av_channel_layout_copy(&mut enc.ch_layout, input.ch_layout) };
        if ret < 0 {
            return Err(ffmpeg_operation_error("copy source channel layout", ret));
        }
        if enc.ch_layout.nb_channels <= 0 {
            // SAFETY: writes a default layout over the context's.
            unsafe { av_channel_layout_default(&mut enc.ch_layout, 2) };
        }
        specify_channel_layout(&mut enc.ch_layout);
    }
    enc.time_base = AVRational {
        num: 1,
        den: output_sample_rate,
    };

    let bit_depth = match output.audio_codec_kind {
        Some(codec @ (AudioCodec::Flac | AudioCodec::Alac)) => {
            codec.encoded_bit_depth(output.audio_bit_depth.unwrap_or(input.bit_depth))
        }
        _ => None,
    };
    let sample_fmt = match bit_depth {
        Some(bits) => select_encoder_integer_sample_format(enc_ctx, bits)?,
        None => select_encoder_sample_format(
            enc_ctx,
            output.audio_sample_fmt.map(|format| format.as_ffmpeg()),
        )?,
    };
    // SAFETY: the unopened codec context, which no FFmpeg call reaches while this lives.
    let enc = unsafe { &mut *enc_ctx_ptr };
    enc.sample_fmt = sample_fmt;
    if let Some(bits) = bit_depth {
        enc.bits_per_raw_sample = bits as i32;
    }

    for (key, value) in &output.audio_codec_opts {
        let key_c = to_cstring(key.as_str(), "codec option key")?;
        let value_c = to_cstring(value.as_str(), "codec option value")?;
        // Encoders keep options of their own, such as LAME's `abr`, in their private data.
        // SAFETY: a codec context, which is AVOptions-enabled, not yet opened, and nul-terminated
        // strings.
        let ret = unsafe {
            av_opt_set(
                enc_ctx_ptr as *mut _,
                key_c.as_ptr(),
                value_c.as_ptr(),
                AV_OPT_SEARCH_CHILDREN,
            )
        };
        if ret < 0 {
            return Err(ffmpeg_operation_error("set codec option", ret));
        }
    }

    // SAFETY: the unopened codec context, which no FFmpeg call reaches while this lives.
    let enc = unsafe { &mut *enc_ctx_ptr };
    if let Some(quality) = output.audio_global_quality {
        enc.flags |= AV_CODEC_FLAG_QSCALE as i32;
        enc.global_quality = quality * FF_QP2LAMBDA;
    }

    if global_header {
        enc.flags |= AV_CODEC_FLAG_GLOBAL_HEADER as i32;
    }
    Ok(())
}

/// What an encoder set up for an output takes, once it opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EncoderProbe {
    /// The bitrate the encoder targets, which some, such as FFmpeg's AAC encoder, lower from the
    /// output's when its audio can't use it; `None` for an output without a target bitrate.
    pub bitrate_bps: Option<u32>,
}

/// Opens `output`'s encoder as an encode of audio at `sample_rate` Hz with `channels` channels in
/// their default layout would, without encoding anything. `None` when the encoder is missing or
/// refuses the settings.
pub(crate) fn probe_encoder(
    output: &Output,
    sample_rate: i32,
    channels: i32,
) -> Result<Option<EncoderProbe>> {
    ensure_ffmpeg_initialized();
    let codec_name = output.audio_codec.as_deref().unwrap_or("libmp3lame");
    let codec_name_c = to_cstring(codec_name, "codec name")?;
    let format_name = output.format.as_deref().unwrap_or("mp3");
    let format_name_c = to_cstring(format_name, "format name")?;
    let Some(encoder) = Codec::find_encoder(&codec_name_c) else {
        return Ok(None);
    };
    // SAFETY: a nul-terminated name; the other arguments may be null.
    let muxer = unsafe { av_guess_format(format_name_c.as_ptr(), null(), null()) };
    // SAFETY: a muxer, which is static, or null.
    let global_header =
        unsafe { muxer.as_ref() }.is_some_and(|muxer| (muxer.flags & AVFMT_GLOBALHEADER) != 0);
    let mut enc_ctx = CodecContext::new(encoder, "encoder context")?;
    // SAFETY: `AVChannelLayout` holds integers, raw pointers and an enum whose zero is
    // `AV_CHANNEL_ORDER_UNSPEC`, so all-zero is valid: no channels, owning no map.
    let mut ch_layout = unsafe { std::mem::zeroed::<AVChannelLayout>() };
    // SAFETY: writes a default layout over one owning no map.
    unsafe { av_channel_layout_default(&mut ch_layout, channels) };
    // SAFETY: a context not yet opened, and a layout `av_channel_layout_default` made.
    let configured = unsafe {
        configure_encoder(
            &mut enc_ctx,
            EncoderInput {
                sample_rate,
                ch_layout: &ch_layout,
                bit_depth: 16,
            },
            output,
            global_header,
        )
    };
    // SAFETY: a layout `av_channel_layout_default` made, freed once here.
    unsafe { av_channel_layout_uninit(&mut ch_layout) };
    configured?;

    // SAFETY: a context allocated for `encoder`, opened once here.
    if unsafe { avcodec_open2(enc_ctx.as_mut_ptr(), encoder.as_ptr(), null_mut()) } < 0 {
        return Ok(None);
    }
    // SAFETY: the opened encoder context.
    let bit_rate = unsafe { (*enc_ctx.as_ptr()).bit_rate };
    let targets_bitrate =
        output.audio_bitrate_kbps.is_some() && output.audio_global_quality.is_none();
    Ok(Some(EncoderProbe {
        bitrate_bps: targets_bitrate
            .then(|| u32::try_from(bit_rate).ok())
            .flatten()
            .filter(|bps| *bps > 0),
    }))
}

/// The sample rate `encoder` encodes audio at `input_rate`, capped at `cap`, with; see
/// [`select_sample_rate`]. The encoder's options don't change its rates, so they are queried
/// without a codec context.
fn select_encoder_sample_rate(encoder: Codec, input_rate: i32, cap: Option<i32>) -> Result<i32> {
    let supported = encoder.supported_sample_rates()?;
    Ok(select_sample_rate(input_rate, cap, supported.as_deref()))
}

/// The sample rate the encoder named `encoder_name` encodes audio at `input_rate`, capped at
/// `cap`, with.
pub(crate) fn encoder_sample_rate(
    encoder_name: &str,
    input_rate: i32,
    cap: Option<i32>,
) -> Result<i32> {
    ensure_ffmpeg_initialized();
    let name = to_cstring(encoder_name, "codec name")?;
    let encoder =
        Codec::find_encoder(&name).ok_or_else(|| Error::FindEncoder(encoder_name.to_string()))?;
    select_encoder_sample_rate(encoder, input_rate, cap)
}

/// Whether FFmpeg has an encoder registered under `encoder_name`.
pub(crate) fn has_encoder(encoder_name: &str) -> bool {
    ensure_ffmpeg_initialized();
    to_cstring(encoder_name, "codec name").is_ok_and(|name| Codec::find_encoder(&name).is_some())
}

pub(crate) fn is_supported_sample_rate(rate: i32) -> bool {
    u32::try_from(rate).is_ok_and(|rate| SUPPORTED_SAMPLE_RATES_HZ.contains(&rate))
}

/// The rate to encode audio at `input_rate` with, from the encoder's `supported` rates: under a
/// `cap`, the highest supported rate at or below it, so a cap is never exceeded; without one, the
/// lowest at or above the input, so the audio loses no bandwidth it needn't. When none qualifies,
/// the supported rate nearest that bound. An encoder without a list takes the cap or the input.
fn select_sample_rate(input_rate: i32, cap: Option<i32>, supported: Option<&[i32]>) -> i32 {
    let Some(rates) = supported.filter(|rates| !rates.is_empty()) else {
        return cap.unwrap_or(input_rate);
    };
    let rates = rates.iter().copied();
    match cap {
        Some(cap) => rates
            .clone()
            .filter(|&rate| rate <= cap)
            .max()
            .or_else(|| rates.min()),
        None => rates
            .clone()
            .filter(|&rate| rate >= input_rate)
            .min()
            .or_else(|| rates.max()),
    }
    .unwrap_or(input_rate)
}

fn select_encoder_sample_format(
    enc_ctx: &CodecContext,
    requested: Option<AVSampleFormat>,
) -> Result<AVSampleFormat> {
    let supported = enc_ctx.supported_sample_formats()?;
    Ok(select_sample_format(requested, supported.as_deref()))
}

/// The bit depth of the source's samples: as its stream records it, else as wide as the samples
/// it decodes to, with floating-point samples read as 16 bits.
fn source_bit_depth(in_codecpar: &AVCodecParameters) -> u32 {
    let recorded = [
        in_codecpar.bits_per_raw_sample,
        in_codecpar.bits_per_coded_sample,
    ];
    if let Some(bits) = recorded.into_iter().find(|bits| *bits > 0) {
        return bits as u32;
    }
    let decoded = in_codecpar.format;
    if decoded == AVSampleFormat::AV_SAMPLE_FMT_S32 as i32
        || decoded == AVSampleFormat::AV_SAMPLE_FMT_S32P as i32
    {
        24
    } else {
        16
    }
}

/// The encoder's integer sample format wide enough for `bits`: 16-bit samples up to 16 bits,
/// 32-bit ones above.
fn select_encoder_integer_sample_format(
    enc_ctx: &CodecContext,
    bits: u32,
) -> Result<AVSampleFormat> {
    let supported = enc_ctx.supported_sample_formats()?.unwrap_or_default();
    select_integer_sample_format(bits, &supported).ok_or_else(|| {
        Error::OpenEncoder(format!("the encoder stores no {bits}-bit integer samples"))
    })
}

fn select_integer_sample_format(bits: u32, supported: &[AVSampleFormat]) -> Option<AVSampleFormat> {
    let wanted: &[AVSampleFormat] = if bits <= 16 {
        &[
            AVSampleFormat::AV_SAMPLE_FMT_S16,
            AVSampleFormat::AV_SAMPLE_FMT_S16P,
        ]
    } else {
        &[
            AVSampleFormat::AV_SAMPLE_FMT_S32,
            AVSampleFormat::AV_SAMPLE_FMT_S32P,
        ]
    };
    supported
        .iter()
        .copied()
        .find(|format| wanted.contains(format))
}

fn select_sample_format(
    requested: Option<AVSampleFormat>,
    supported: Option<&[AVSampleFormat]>,
) -> AVSampleFormat {
    match supported {
        None => requested.unwrap_or(AVSampleFormat::AV_SAMPLE_FMT_FLTP),
        Some(formats) => requested
            .filter(|requested| formats.contains(requested))
            .or_else(|| formats.first().copied())
            .unwrap_or(AVSampleFormat::AV_SAMPLE_FMT_FLTP),
    }
}

/// The time stamp `pkt` carries: its presentation time, else its decoding time.
fn packet_timestamp(pkt: &Packet) -> i64 {
    if pkt.pts() != AV_NOPTS_VALUE {
        pkt.pts()
    } else if pkt.dts() != AV_NOPTS_VALUE {
        pkt.dts()
    } else {
        AV_NOPTS_VALUE
    }
}

/// # Safety
///
/// `in_fmt_ctx` is an opened input and `in_stream` its stream at `audio_idx`, and `output`'s header
/// is written.
unsafe fn remux_audio(
    in_fmt_ctx: *mut AVFormatContext,
    in_stream: *mut AVStream,
    audio_idx: usize,
    output: &mut OutputContext,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
    abort_flag: &AtomicBool,
) -> Result<()> {
    // SAFETY: the input and its stream at `audio_idx`, as the caller guarantees.
    let start_ts = unsafe { seek_to_audio_start(in_fmt_ctx, in_stream, audio_idx, start_ms) }?;
    // SAFETY: the input's stream, as the caller guarantees.
    let in_time_base = unsafe { (*in_stream).time_base };
    let end_ts = end_ms.map(|ms| timestamp_from_ms(ms, in_time_base));

    let mut pkt = Packet::new()?;
    let mut first_packet_ts: Option<i64> = None;

    loop {
        if abort_flag.load(Ordering::SeqCst) {
            break;
        }

        // SAFETY: the opened input, as the caller guarantees, and a packet without buffers, as
        // each pass leaves it.
        let ret = unsafe { av_read_frame(in_fmt_ctx, pkt.as_mut_ptr()) };
        if ret < 0 {
            if ret == AVERROR_EOF {
                break;
            }
            return Err(ffmpeg_operation_error("read frame", ret));
        }

        if pkt.stream_index() as usize != audio_idx {
            pkt.unref();
            continue;
        }

        let packet_ts = packet_timestamp(&pkt);

        if let Some(start_ts) = start_ts
            && packet_ts != AV_NOPTS_VALUE
            && packet_ts < start_ts
        {
            pkt.unref();
            continue;
        }
        if let Some(end_ts) = end_ts
            && packet_ts != AV_NOPTS_VALUE
            && packet_ts >= end_ts
        {
            pkt.unref();
            break;
        }

        if first_packet_ts.is_none() && packet_ts != AV_NOPTS_VALUE {
            first_packet_ts = Some(packet_ts);
        }
        if let Some(first_packet_ts) = first_packet_ts {
            if pkt.pts() != AV_NOPTS_VALUE {
                pkt.set_pts(pkt.pts().saturating_sub(first_packet_ts));
            }
            if pkt.dts() != AV_NOPTS_VALUE {
                pkt.set_dts(pkt.dts().saturating_sub(first_packet_ts));
            }
        }

        pkt.set_stream_index(0);
        // SAFETY: the input's stream, as the caller guarantees.
        let from = unsafe { (*in_stream).time_base };
        pkt.rescale_ts(from, output.stream_time_base());
        pkt.set_pos(-1);

        // SAFETY: the output context, whose header is written, as the caller guarantees, and a
        // packet for its stream, whose buffers the call takes.
        let ret = unsafe { av_interleaved_write_frame(output.as_mut_ptr(), pkt.as_mut_ptr()) };
        pkt.unref();

        if ret < 0 {
            return Err(ffmpeg_operation_error("write remuxed frame", ret));
        }
    }

    Ok(())
}

/// # Safety
///
/// `in_fmt_ctx` is an opened input and `in_stream` its stream at `audio_idx`, and `output`'s header
/// is written.
#[allow(clippy::too_many_arguments)]
unsafe fn transcode_audio(
    in_fmt_ctx: *mut AVFormatContext,
    in_stream: *mut AVStream,
    audio_idx: usize,
    output: &mut OutputContext,
    enc_ctx: &mut CodecContext,
    swr_opts: &HashMap<String, String>,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
    abort_flag: &AtomicBool,
) -> Result<()> {
    // SAFETY: the input's stream, as the caller guarantees.
    let in_codecpar = unsafe { (*in_stream).codecpar };
    // SAFETY: the stream's parameters, which libavformat allocates with it.
    let codec_id = unsafe { (*in_codecpar).codec_id };
    let decoder =
        Codec::find_decoder(codec_id).ok_or_else(|| Error::FindEncoder("decoder".to_string()))?;

    let mut dec_ctx = CodecContext::new(decoder, "decoder context")?;

    // SAFETY: a codec context and the input stream's parameters.
    let ret = unsafe { avcodec_parameters_to_context(dec_ctx.as_mut_ptr(), in_codecpar) };
    if ret < 0 {
        return Err(ffmpeg_operation_error("copy decoder parameters", ret));
    }
    // SAFETY: the input's stream, as the caller guarantees.
    let time_base = unsafe { (*in_stream).time_base };
    // SAFETY: the decoder context, not yet opened.
    unsafe { (*dec_ctx.as_mut_ptr()).pkt_timebase = time_base };

    // SAFETY: a context allocated for `decoder`, opened once here.
    let ret = unsafe { avcodec_open2(dec_ctx.as_mut_ptr(), decoder.as_ptr(), null_mut()) };
    if ret < 0 {
        return Err(Error::OpenEncoder(format!(
            "decoder: {}",
            av_error_string(ret)
        )));
    }

    let mut pkt = Packet::new()?;
    // SAFETY: the input and its stream at `audio_idx`, as the caller guarantees.
    let start_ts = unsafe { seek_to_audio_start(in_fmt_ctx, in_stream, audio_idx, start_ms) }?;
    let sample_limit = bounded_output_sample_limit(start_ms, end_ms, enc_ctx.sample_rate());
    // SAFETY: the output's header is written, as the caller guarantees.
    let mut encoder = unsafe { FrameEncoder::new(enc_ctx, output, swr_opts, sample_limit) }?;
    let mut frame = Frame::new("decode frame")?;

    loop {
        if abort_flag.load(Ordering::SeqCst) {
            break;
        }

        if encoder.limit_reached() {
            break;
        }

        // SAFETY: the opened input, as the caller guarantees, and a packet without buffers, as
        // each pass leaves it.
        let ret = unsafe { av_read_frame(in_fmt_ctx, pkt.as_mut_ptr()) };
        if ret == AVERROR_EOF {
            // SAFETY: the opened decoder, which a null packet drains.
            let ret = unsafe { avcodec_send_packet(dec_ctx.as_mut_ptr(), null()) };
            if ret < 0 {
                return Err(ffmpeg_operation_error("flush decoder", ret));
            }
            if !encoder.receive_frames(&mut dec_ctx, &mut frame)? {
                encoder.flush_resampler()?;
            }
            encoder.finish()?;
            break;
        }
        if ret < 0 {
            return Err(ffmpeg_operation_error("read frame", ret));
        }

        if pkt.stream_index() as usize != audio_idx {
            pkt.unref();
            continue;
        }

        let packet_ts = packet_timestamp(&pkt);
        if let Some(start_ts) = start_ts
            && packet_ts != AV_NOPTS_VALUE
            && packet_ts < start_ts
        {
            pkt.unref();
            continue;
        }

        // SAFETY: the opened decoder and the packet `av_read_frame` filled.
        let ret = unsafe { avcodec_send_packet(dec_ctx.as_mut_ptr(), pkt.as_ptr()) };
        pkt.unref();
        if ret < 0 {
            return Err(ffmpeg_operation_error("send packet to decoder", ret));
        }

        if encoder.receive_frames(&mut dec_ctx, &mut frame)? {
            encoder.finish()?;
            break;
        }
    }

    Ok(())
}

/// Resamples decoded frames onto the encoder's format, buffers them into encoder-sized frames, and
/// encodes those into the output, up to an optional number of output samples. Its FIFO holds
/// samples in the encoder's sample format and channel count, which it was made with and which
/// nothing changes while it borrows the encoder.
struct FrameEncoder<'a> {
    enc_ctx: &'a mut CodecContext,
    output: &'a mut OutputContext,
    resampler: Resampler,
    fifo: AudioFifo,
    resampled_frame: Frame,
    output_frame: Frame,
    frame_size: i32,
    pts: i64,
    produced_samples: i64,
    max_output_samples: Option<i64>,
}

impl<'a> FrameEncoder<'a> {
    /// # Safety
    ///
    /// `output`'s header is written.
    unsafe fn new(
        enc_ctx: &'a mut CodecContext,
        output: &'a mut OutputContext,
        swr_opts: &HashMap<String, String>,
        max_output_samples: Option<i64>,
    ) -> Result<Self> {
        // SAFETY: the encoder context, which no FFmpeg call reaches while this lives.
        let enc = unsafe { enc_ctx.ptr.as_ref() };
        let frame_size = if enc.frame_size > 0 {
            enc.frame_size
        } else {
            1024
        };
        let (sample_fmt, channels) = (enc.sample_fmt, enc.ch_layout.nb_channels);
        Ok(Self {
            enc_ctx,
            output,
            resampler: Resampler::new(swr_opts)?,
            fifo: AudioFifo::new(sample_fmt, channels, frame_size)?,
            resampled_frame: Frame::new("resampled frame")?,
            output_frame: Frame::new("output frame")?,
            frame_size,
            pts: 0,
            produced_samples: 0,
            max_output_samples,
        })
    }

    fn limit_reached(&self) -> bool {
        self.max_output_samples
            .is_some_and(|max| self.produced_samples >= max)
    }

    /// Encodes every frame `decoder` has ready, returning whether the output limit stopped it.
    fn receive_frames(&mut self, decoder: &mut CodecContext, frame: &mut Frame) -> Result<bool> {
        loop {
            // SAFETY: a codec context and a frame, which the call unreferences first.
            let ret = unsafe { avcodec_receive_frame(decoder.as_mut_ptr(), frame.as_mut_ptr()) };
            if ret == AVERROR(EAGAIN) || ret == AVERROR_EOF {
                return Ok(false);
            }
            if ret < 0 {
                return Err(ffmpeg_operation_error("receive decoded frame", ret));
            }

            let resampled = self.resample(frame);
            frame.unref();
            resampled?;
            if self.encode_fifo(self.frame_size)? {
                return Ok(true);
            }
        }
    }

    /// Resamples `frame` into the FIFO. A frame whose format differs from the previous one first
    /// flushes what the resampler holds, then reconfigures it.
    fn resample(&mut self, frame: &mut Frame) -> Result<()> {
        frame.specify_channel_layout();
        self.prepare_resampled_frame()?;
        if !self.resampler.is_configured() {
            self.resampler.configure(&self.resampled_frame, frame)?;
        }

        let mut ret = self.convert(Some(frame));
        if ret == AVERROR_INPUT_CHANGED || ret == AVERROR_OUTPUT_CHANGED {
            self.flush_resampler()?;
            self.prepare_resampled_frame()?;
            self.resampler.configure(&self.resampled_frame, frame)?;
            ret = self.convert(Some(frame));
        }
        if ret < 0 {
            return Err(ffmpeg_operation_error("resample audio", ret));
        }
        // SAFETY: the resampler converted into `resampled_frame` in the format
        // `prepare_resampled_frame` gave it, the encoder's, which is the FIFO's.
        unsafe { self.fifo.write(&self.resampled_frame) }
    }

    /// Moves the samples the resampler still holds into the FIFO.
    fn flush_resampler(&mut self) -> Result<()> {
        if !self.resampler.is_configured() {
            return Ok(());
        }
        loop {
            self.prepare_resampled_frame()?;
            let ret = self.convert(None);
            if ret < 0 {
                return Err(ffmpeg_operation_error("flush resampler", ret));
            }
            if self.resampled_frame.nb_samples() == 0 {
                return Ok(());
            }
            // SAFETY: as in `resample`, the resampler converted into `resampled_frame` in the
            // encoder's format, which is the FIFO's.
            unsafe { self.fifo.write(&self.resampled_frame) }?;
        }
    }

    /// Converts `input`'s samples, or with `None` those the resampler holds, into
    /// `resampled_frame`.
    fn convert(&mut self, input: Option<&Frame>) -> i32 {
        // SAFETY: a resampler, `resampled_frame`, and a valid frame other than it, as `&mut self`
        // ensures, or null. It refuses frames its configuration doesn't match, and allocates the
        // output's buffers when it has none.
        unsafe {
            swr_convert_frame(
                self.resampler.as_mut_ptr(),
                self.resampled_frame.as_mut_ptr(),
                input.map_or(null(), Frame::as_ptr),
            )
        }
    }

    /// Encodes frames from the FIFO while it holds at least `min_samples`, returning whether the
    /// output limit stopped it.
    fn encode_fifo(&mut self, min_samples: i32) -> Result<bool> {
        while self.fifo.size() >= min_samples {
            let samples_to_read = samples_within_limit(
                std::cmp::min(self.fifo.size(), self.frame_size),
                self.produced_samples,
                self.max_output_samples,
            );
            if samples_to_read == 0 {
                return Ok(true);
            }

            let read_samples = self.read_fifo_frame(samples_to_read)?;
            self.output_frame.set_pts(self.pts);
            self.pts += i64::from(read_samples);
            self.produced_samples += i64::from(read_samples);

            self.encode_frame()?;

            if self.limit_reached() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Encodes what the FIFO still holds, then flushes the encoder.
    fn finish(&mut self) -> Result<()> {
        self.encode_fifo(1)?;
        self.flush_encoder()
    }

    /// Empties `resampled_frame` and gives it the encoder's format, for the resampler to size and
    /// fill.
    fn prepare_resampled_frame(&mut self) -> Result<()> {
        set_encoder_format(&mut self.resampled_frame, self.enc_ctx)?;
        self.resampled_frame.specify_channel_layout();
        Ok(())
    }

    /// Reads up to `samples` from the FIFO into `output_frame` in the encoder's format, returning
    /// how many it read.
    fn read_fifo_frame(&mut self, samples: i32) -> Result<i32> {
        set_encoder_format(&mut self.output_frame, self.enc_ctx)?;
        let frame = self.output_frame.as_mut_ptr();
        // SAFETY: the emptied frame, whose sample count is plain data while it has no buffers.
        unsafe { (*frame).nb_samples = samples };
        // SAFETY: the emptied frame, as `av_frame_get_buffer` requires, with its format, layout and
        // sample count set.
        let ret = unsafe { av_frame_get_buffer(frame, 0) };
        if ret < 0 {
            return Err(ffmpeg_operation_error("allocate output frame", ret));
        }

        // SAFETY: planes just allocated for `samples` samples in the encoder's format, which is
        // the FIFO's.
        let read_samples = unsafe { self.fifo.read(&mut self.output_frame, samples) };
        if read_samples < 0 {
            return Err(ffmpeg_operation_error("read audio fifo", read_samples));
        }
        // SAFETY: lowers the frame's sample count to the samples its planes now hold.
        unsafe { (*frame).nb_samples = read_samples };
        Ok(read_samples)
    }

    fn encode_frame(&mut self) -> Result<()> {
        // SAFETY: the encoder and a valid frame.
        let ret =
            unsafe { avcodec_send_frame(self.enc_ctx.as_mut_ptr(), self.output_frame.as_ptr()) };
        if ret < 0 {
            return Err(ffmpeg_operation_error("send frame to encoder", ret));
        }
        self.write_packets("receive encoded packet", "write encoded packet")
    }

    fn flush_encoder(&mut self) -> Result<()> {
        // SAFETY: the encoder, which a null frame drains.
        let ret = unsafe { avcodec_send_frame(self.enc_ctx.as_mut_ptr(), null()) };
        if ret < 0 {
            return Err(ffmpeg_operation_error("flush encoder", ret));
        }
        self.write_packets("receive flushed packet", "write flushed packet")
    }

    /// Writes the packets the encoder has ready into the output.
    fn write_packets(&mut self, receive: &'static str, write: &'static str) -> Result<()> {
        let mut pkt = Packet::new()?;

        loop {
            // SAFETY: the encoder and a packet, which the call unreferences first.
            let ret =
                unsafe { avcodec_receive_packet(self.enc_ctx.as_mut_ptr(), pkt.as_mut_ptr()) };
            if ret == AVERROR(EAGAIN) || ret == AVERROR_EOF {
                break;
            }
            if ret < 0 {
                return Err(ffmpeg_operation_error(receive, ret));
            }

            pkt.set_stream_index(0);
            pkt.rescale_ts(self.enc_ctx.time_base(), self.output.stream_time_base());

            // SAFETY: the output context, whose header is written, as `new` requires, and a
            // packet for its stream, whose buffers the call takes.
            let ret =
                unsafe { av_interleaved_write_frame(self.output.as_mut_ptr(), pkt.as_mut_ptr()) };
            pkt.unref();

            if ret < 0 {
                return Err(ffmpeg_operation_error(write, ret));
            }
        }

        Ok(())
    }
}

/// Empties `frame` and gives it `enc_ctx`'s format, sample rate and layout.
fn set_encoder_format(frame: &mut Frame, enc_ctx: &CodecContext) -> Result<()> {
    frame.unref();
    // SAFETY: the encoder context, which no FFmpeg call reaches while this lives.
    let enc = unsafe { enc_ctx.ptr.as_ref() };
    // SAFETY: the emptied frame, which no FFmpeg call reaches while this lives but through it.
    let frame = unsafe { frame.ptr.as_mut() };
    frame.format = enc.sample_fmt as i32;
    frame.sample_rate = enc.sample_rate;
    // SAFETY: the emptied frame's layout, which owns no map, and the encoder's.
    let ret = unsafe { av_channel_layout_copy(&mut frame.ch_layout, &enc.ch_layout) };
    if ret < 0 {
        return Err(ffmpeg_operation_error("copy channel layout", ret));
    }
    Ok(())
}

/// Up to `available` samples, fewer when `limit` leaves less after the `produced` ones.
fn samples_within_limit(available: i32, produced: i64, limit: Option<i64>) -> i32 {
    match limit {
        Some(limit) => limit
            .saturating_sub(produced)
            .clamp(0, i64::from(available)) as i32,
        None => available,
    }
}

/// An unspecified layout replaced by the default for its channel count. Encoders that list their
/// layouts reject an unspecified one, and the resampler stores it as the default, so left unspecified
/// it would report every frame as a format change.
fn specify_channel_layout(layout: &mut AVChannelLayout) {
    if layout.order == AVChannelOrder::AV_CHANNEL_ORDER_UNSPEC {
        // SAFETY: writes a default layout over an unspecified one, which owns no map.
        unsafe { av_channel_layout_default(layout, layout.nb_channels) };
    }
}
