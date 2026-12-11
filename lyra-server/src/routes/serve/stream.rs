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
struct StreamQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Scoped media token returned by `POST /api/tracks/{id}/playback-url`. It fixes the format, codec and transcode settings, so a request with one passes none of them; only `start_offset_ms` and `wait_for_transcode` may vary."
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
            "Optional ordered audio codec preferences, comma-separated (e.g. opus,aac or pcm_s24le,pcm_s16le), {}",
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
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Sends a transcode still being encoded only once it is complete, with its length, even to a request with no `Range` or for `bytes=0-`, which otherwise streams it chunked as it is written; a request for any other range, or with an `If-Match` or an `If-None-Match` naming the transcode being encoded, waits regardless. Playback starts only after the whole encode, however long it takes. A `HEAD` request never waits, so it still answers without a length while the transcode is unfinished. Defaults to false."
        )
    )]
    #[serde(default)]
    wait_for_transcode: bool,
}

async fn get_stream(
    method: Method,
    headers: HeaderMap,
    Path(track_id): Path<String>,
    Query(query): Query<StreamQuery>,
) -> Result<Response<Body>, AppError> {
    let access = super::require_track_access(
        &headers,
        query.media_token.as_deref(),
        TrackPurpose::Stream,
        &track_id,
    )
    .await?;
    super::track_response(
        &method,
        &headers,
        &track_id,
        &access,
        ServeTrackOptions {
            metadata: None,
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
        DeliveryTarget::Stream,
        query.wait_for_transcode,
    )
    .await
}

#[cfg(feature = "docgen")]
fn stream_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Stream audio")
        .description(&format!(
            "Streams audio data for the track ID, including cue-derived virtual segments, optionally transcoded to the requested format or codec. A request that keeps the source's codec in another container has the source's packets copied into it, unchanged, where that container holds them as they are, and that remux is served as a transcode is; a source whose packets it doesn't hold, such as FLAC whose first packet starts before its track does, is re-encoded as a CUE segment is. A CUE segment or a `start_offset_ms` is never cut from the file or its packets, which wouldn't be sample-accurate: a source whose audio would otherwise be kept is re-encoded in its own codec, in the requested format where that holds the codec and else in its own, a lossy one at the source's bitrate, unless they can't be encoded, that encode would change the audio further, or its encoder can't take the source's audio at that bitrate; the request's next codec preference then applies, and `copy` alone fails with 400. Requires either bearer authentication with access to the track or a scoped `media_token` from `POST /api/tracks/{{track_id}}/playback-url`. Direct-copy stream responses and finished transcodes support byte ranges and report their length. A transcode still being encoded is streamed chunked as it is written, without a length, to a request with no `Range` or for `bytes=0-`; a request for any other range, with an `If-Match`, with an `If-None-Match` that is `*` or names the ETag the encode's finished file will carry, or with `wait_for_transcode`, waits for the encode to finish and is then served as a finished transcode is. A range under an `If-Range`, and an `If-None-Match`, naming only other versions stand for none, and an `If-Match` that isn't `*` and doesn't name that ETag, compared strongly, is answered 412 at once. A response following the encode carries no ETag, and may hold provisional values in the header fields the finished file has final ones in: a WAV or AIFF header's lengths, and FLAC's STREAMINFO, in Ogg with its first page; every other byte, and every offset, is the finished file's. A transcode's 200 and 206 responses advertise `Accept-Ranges: bytes`, and a `HEAD` never starts or waits for an encode: while one runs, it has no ETag, so it answers 412 to an `If-Match` other than `*` and disregards `If-None-Match`. Transcodes are cached briefly, so repeat and ranged requests for the same output are served from the finished file. {} HLS playback is available via `/api/stream/{{track_id}}/hls.m3u8`.",
            super::VALIDATION_DOCS
        ))
}

pub fn stream_routes() -> Router {
    Router::new().route("/{track_id}", get(get_stream))
}

#[cfg(feature = "docgen")]
pub(crate) fn stream_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::get_with;

    aide::axum::ApiRouter::new().api_route("/{track_id}", get_with(get_stream, stream_docs))
}
