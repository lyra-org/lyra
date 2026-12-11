// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! How a track's audio is delivered: who may be served it, which source file it is read from,
//! and whether that file is served as it is or transcoded, and how.

mod access;
pub(crate) mod activity;
pub(crate) mod decision;
mod hls;
mod options;
mod source;
pub(crate) mod tags;

pub(crate) use access::{
    TrackAccess,
    authorize_track_purpose,
    require_plugin_track_access,
    require_session_access,
    stream_track_access,
};
pub(crate) use decision::{
    DeliveryDecision,
    DeliveryDescription,
    DeliveryTarget,
    TranscodeKnobs,
    apply_transcode_policy,
    resolve_delivery,
    validate_hls_codecs,
    validate_request,
};
pub(crate) use hls::{
    HlsDeliveryDescription,
    HlsPlaylistOptions,
    HlsRendition,
    describe_hls_output,
    resolve_hls,
    resolve_hls_output,
    segmentable,
};
pub(crate) use options::{
    DownloadMetadata,
    ServeTrackOptions,
    reject_unbound_options,
};
pub(crate) use source::{
    ValidatedTrackSource,
    apply_request_start_offset,
    validate_and_get_track_source,
};

use crate::services::auth::AuthError;

#[derive(Debug, thiserror::Error)]
pub(crate) enum DeliveryError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    Unauthorized(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Gone(String),
    #[error("{0}")]
    ServiceUnavailable(String),
    #[error(transparent)]
    Auth(#[from] AuthError),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl DeliveryError {
    pub(crate) fn bad_request(message: impl Into<String>) -> Self {
        Self::BadRequest(message.into())
    }

    pub(crate) fn unauthorized(message: impl Into<String>) -> Self {
        Self::Unauthorized(message.into())
    }

    pub(crate) fn not_found(message: impl Into<String>) -> Self {
        Self::NotFound(message.into())
    }

    pub(crate) fn gone(message: impl Into<String>) -> Self {
        Self::Gone(message.into())
    }

    pub(crate) fn service_unavailable(message: impl Into<String>) -> Self {
        Self::ServiceUnavailable(message.into())
    }
}

/// What a stream of `track_id` through `access` with `options` would deliver, without serving it.
pub(crate) async fn describe_stream(
    track_id: &str,
    access: &TrackAccess,
    options: ServeTrackOptions,
) -> Result<DeliveryDescription, DeliveryError> {
    let (source, delivery, _) =
        resolve_track_delivery(track_id, access, options, DeliveryTarget::Stream).await?;
    Ok(delivery.describe(&source))
}

/// The source a delivery of `track_id` to `target` through `access` reads, and how it is
/// delivered.
pub(crate) async fn resolve_track_delivery(
    track_id: &str,
    access: &TrackAccess,
    options: ServeTrackOptions,
    target: DeliveryTarget,
) -> Result<
    (
        ValidatedTrackSource,
        DeliveryDecision,
        Option<tags::DownloadTags>,
    ),
    DeliveryError,
> {
    let ServeTrackOptions {
        metadata,
        format,
        codec,
        copy_profiles,
        bitrate_bps,
        sample_rate_hz,
        channels,
        bit_depth,
        prefer_vbr,
        start_offset_ms,
    } = options;
    let validated = validate_request(format, codec, copy_profiles)?;
    let metadata = (!target.is_streaming()).then(|| metadata.unwrap_or_default());
    let (source, tags) = source::source_with_tags(track_id, access, metadata).await?;
    let source = apply_request_start_offset(source, start_offset_ms)?;

    let delivery = resolve_delivery(
        &validated,
        &source,
        TranscodeKnobs {
            bitrate_bps,
            sample_rate_hz,
            channels,
            bit_depth,
            prefer_vbr,
        },
        target,
    )
    .await?;
    Ok((source, delivery, tags))
}
