// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("failed to open input: {0}")]
    OpenInput(String),
    #[error("failed to find stream info")]
    FindStreamInfo,
    #[error("failed to allocate output context")]
    AllocOutputContext,
    #[error("failed to open output: {0}")]
    OpenOutput(String),
    #[error("failed to allocate codec context: {0}")]
    AllocCodecContext(String),
    #[error("failed to find encoder: {0}")]
    FindEncoder(String),
    #[error("failed to open encoder: {0}")]
    OpenEncoder(String),
    #[error("failed to allocate stream")]
    AllocStream,
    #[error("failed to copy codec parameters")]
    CopyCodecParams,
    #[error("failed to write header")]
    WriteHeader,
    #[error("failed to write trailer")]
    WriteTrailer,
    #[error("failed to write frame")]
    WriteFrame,
    #[error("failed to allocate avio context")]
    AllocAvio,
    #[error("invalid output spec: {0}")]
    InvalidOutputSpec(String),
    #[error("invalid {field}: contains NUL")]
    InvalidCString { field: &'static str },
    #[error("{operation} failed: {message} ({code})")]
    FfmpegOperation {
        operation: &'static str,
        code: i32,
        message: String,
    },
    #[error("ffmpeg error: {0}")]
    Ffmpeg(i32),
    #[error("output callback stopped writing")]
    OutputStopped,
    #[error("output callback failed: {0}")]
    OutputCallback(String),
    #[error("output callback panicked")]
    OutputCallbackPanic,
    #[error("seek callback failed: {0}")]
    SeekCallback(String),
    #[error("seek callback panicked")]
    SeekCallbackPanic,
    #[error("unsupported input sample rate: {0} Hz")]
    UnsupportedInputSampleRate(i32),
    #[error("no audio stream found")]
    NoAudioStream,
    #[error("no streams to process")]
    NoStreams,
    #[error("thread join error")]
    ThreadJoin,
    #[error("operation timed out")]
    Timeout,
}

pub type Result<T> = std::result::Result<T, Error>;

pub fn ffmpeg_operation_error(operation: &'static str, code: i32) -> Error {
    Error::FfmpegOperation {
        operation,
        code,
        message: av_error_string(code),
    }
}

pub fn av_error_string(err: i32) -> String {
    let mut buf = [0u8; 256];
    // SAFETY: a buffer writable for the length passed.
    unsafe { ffmpeg_sys_next::av_strerror(err, buf.as_mut_ptr().cast(), buf.len()) };
    let len = buf.iter().position(|&byte| byte == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..len]).into_owned()
}
