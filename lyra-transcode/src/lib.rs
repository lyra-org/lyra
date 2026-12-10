// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Lyra's audio transcoding in Rust: a file's audio decoded with Symphonia, mixed and
//! resampled, and encoded into the containers Lyra serves, HLS segments among them.

mod bits;
mod copy;
mod encode;
mod error;
mod format;
mod input;
mod job;
mod layout;
mod mux;
mod output;
mod resample;
mod sink;

pub use copy::{
    file_copy_fits,
    hls_copy_fits,
};
pub use error::{
    Error,
    Result,
};
pub use format::{
    AudioCodec,
    AudioFormat,
    AudioVbrMode,
    Container,
    SUPPORTED_CODECS,
    SUPPORTED_FORMATS,
    SUPPORTED_SAMPLE_RATES_HZ,
};
pub use input::{
    ProbedAudio,
    ProbedCodec,
    probe_audio,
};
pub use job::{
    AbortHandle,
    Completion,
    HlsSegments,
    Transcode,
    TranscodeHandle,
    decode_pcm_s16,
};
pub use output::{
    EncoderProbe,
    HLS_INIT_SEGMENT,
    HlsFile,
    HlsSegmentType,
    Output,
    hls_segment_count,
};
pub use sink::WriteSeek;
