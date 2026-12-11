// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::services::auth::access::TrackPurpose;
#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::{
    Router,
    routing::get,
};
use axum::{
    body::Body,
    extract::{
        Path,
        Query,
    },
    http::{
        HeaderMap,
        Method,
        Response,
    },
};
use serde::Deserialize;

use crate::{
    routes::AppError,
    services::delivery::{
        DeliveryTarget,
        ServeTrackOptions,
    },
};

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct DownloadQuery {
    #[cfg_attr(feature = "docgen", schemars(description = super::query_docs::DOWNLOAD_METADATA))]
    metadata: Option<crate::services::delivery::DownloadMetadata>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Scoped download token returned by `POST /api/tracks/{id}/playback-url`. It fixes the format, codec, metadata and transcode settings, so a request with one passes none of them; only `start_offset_ms` may vary."
        )
    )]
    media_token: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            extend("enum" = lyra_transcode::SUPPORTED_FORMATS),
            description = format!(
                "Optional output format, each taking the codecs listed with it: {}. An unrecognised name fails with 400.",
                super::query_docs::format_codecs()
            )
        )
    )]
    format: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = format!(
            "Optional ordered audio codec preferences, comma-separated (e.g. opus,aac or pcm_s24be,pcm_s16be), {}",
            super::query_docs::codec_preferences()
        ))
    )]
    codec: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = super::query_docs::COPY_PROFILES)
    )]
    copy_profiles: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Target bitrate cap in bits per second. Applied for lossy outputs when below the source bitrate; ignored for lossless codecs or when above source."
        )
    )]
    bitrate_bps: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = super::query_docs::sample_rate_hz())
    )]
    sample_rate_hz: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Channel count cap; ignored when the source has no more channels.")
    )]
    channels: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Bit depth cap for lossless output: 16 or 24. A deeper source is re-encoded, in its own lossless codec where its audio would otherwise be kept, in its file or copied into another container; ignored for lossy output and when the source is no deeper."
        )
    )]
    bit_depth: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Prefer VBR for lossy transcodes when the selected encoder supports it."
        )
    )]
    prefer_vbr: Option<bool>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Per-request playback start offset in milliseconds.")
    )]
    start_offset_ms: Option<u64>,
}

async fn get_download(
    method: Method,
    Path(track_id): Path<String>,
    Query(query): Query<DownloadQuery>,
    headers: HeaderMap,
) -> Result<Response<Body>, AppError> {
    let access = super::require_track_access(
        &headers,
        query.media_token.as_deref(),
        TrackPurpose::Download,
        &track_id,
    )
    .await?;
    super::track_response(
        &method,
        &headers,
        &track_id,
        &access,
        ServeTrackOptions {
            metadata: query.metadata,
            format: query.format,
            codec: query.codec,
            copy_profiles: query.copy_profiles,
            bitrate_bps: query.bitrate_bps,
            sample_rate_hz: query.sample_rate_hz,
            channels: query.channels,
            bit_depth: query.bit_depth,
            prefer_vbr: query.prefer_vbr,
            start_offset_ms: query.start_offset_ms,
        }
        .bound_to(&access)?,
        DeliveryTarget::Download,
        false,
    )
    .await
}

#[cfg(feature = "docgen")]
fn download_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Download audio")
        .description(&format!(
            "Downloads audio for the track ID, including cue-derived virtual segments, optionally transcoded to the requested format or codec. A request that keeps the source's codec in another container has the source's packets copied into it, unchanged, where that container holds them as they are, and that remux is served as a transcode is; a source whose packets it doesn't hold, such as FLAC whose first packet starts before its track does, is re-encoded as a CUE segment is. A CUE segment or a `start_offset_ms` is never cut from the file or its packets, which wouldn't be sample-accurate: a source whose audio would otherwise be kept is re-encoded in its own codec, in the requested format where that holds the codec and else in its own, a lossy one at the source's bitrate, unless they can't be encoded, that encode would change the audio further, or its encoder can't take the source's audio at that bitrate; the request's next codec preference then applies, and `copy` alone fails with 400. Requires bearer authentication with download permission or a scoped download `media_token` from `POST /api/tracks/{{track_id}}/playback-url`. Returns a complete file with byte-range support. A transcode is sent once its encode is complete. {}",
            super::VALIDATION_DOCS
        ))
}

pub fn download_routes() -> Router {
    Router::new().route("/{track_id}", get(get_download))
}

#[cfg(feature = "docgen")]
pub(crate) fn download_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::get_with;

    aide::axum::ApiRouter::new().api_route("/{track_id}", get_with(get_download, download_docs))
}
