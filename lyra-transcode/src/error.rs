// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The input could not be read, as `std::io` tells: its kind tells a passing failure from
    /// a damaged file.
    #[error("failed to read input: {0}")]
    ReadInput(#[source] std::io::Error),
    /// The file at the input's path isn't the one the caller expected there.
    #[error("the input file changed")]
    InputChanged,
    #[error("unsupported input: {0}")]
    UnsupportedInput(String),
    #[error("failed to decode input: {0}")]
    Decode(String),
    #[error("no audio stream found")]
    NoAudioStream,
    #[error("unsupported input sample rate {0}")]
    UnsupportedInputSampleRate(u32),
    #[error("invalid output spec: {0}")]
    InvalidOutputSpec(String),
    /// A copy is missing audio, and its stream is of a kind the encoders make no silence in.
    #[error("can't fill {0}")]
    NoSilence(String),
    #[error("failed to open encoder: {0}")]
    OpenEncoder(String),
    #[error("failed to encode: {0}")]
    Encode(String),
    #[error("failed to write output: {0}")]
    Write(String),
    #[error("transcode aborted")]
    Aborted,
    #[error("transcode panicked")]
    Panicked,
    #[error("timed out waiting for the transcode")]
    Timeout,
}

pub type Result<T> = std::result::Result<T, Error>;

impl From<symphonia::core::errors::Error> for Error {
    fn from(error: symphonia::core::errors::Error) -> Self {
        match error {
            symphonia::core::errors::Error::IoError(error) => Self::ReadInput(error),
            error => Self::Decode(error.to_string()),
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Write(error.to_string())
    }
}
