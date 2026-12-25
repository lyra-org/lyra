// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

pub(crate) mod cleanup;
pub(crate) mod codec;
pub(crate) mod driver;
pub(crate) mod init;
pub(crate) mod pace;
pub(crate) mod progress;
pub(crate) mod state;

#[derive(Debug, thiserror::Error)]
pub(crate) enum HlsError {
    #[error(
        "Unsupported HLS codec. Supported values: copy, {}.",
        codec::hls_codec_names()
    )]
    UnsupportedCodec,
    #[error("HLS transcode job not found")]
    JobNotFound,
    #[error("too many transcodes are running; retry shortly")]
    Saturated,
    #[error("server is shutting down")]
    ShuttingDown,
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}
