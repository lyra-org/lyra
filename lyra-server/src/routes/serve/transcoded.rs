// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use axum::{
    body::Body,
    http::{
        HeaderMap,
        HeaderValue,
        Method,
        Response,
        header,
    },
};

use crate::{
    routes::AppError,
    routes::streamed_body::streamed_body,
    services::STATE,
    services::playback_sources::SourceVersion,
    services::{
        auth::caller::Caller,
        delivery::{
            DeliveryDecision,
            ValidatedTrackSource,
            tags::DownloadTags,
        },
        transcoding::{
            cache::{
                CacheKey,
                EncodeSpec,
                Lookup,
                ReadyTranscode,
                TranscodeFailed,
                TranscodeUnavailable,
                UNAVAILABLE_RETRY_AFTER,
            },
            capacity::{
                SATURATED_RETRY_AFTER,
                Saturated,
                try_acquire_for,
            },
        },
    },
};

use super::{
    NO_STORE,
    asks_for_whole_body,
    etag,
    head_body,
    match_fails,
    none_match_fails,
    precondition_failed,
    requested_range,
    track_file_response,
};

impl From<TranscodeFailed> for AppError {
    fn from(err: TranscodeFailed) -> Self {
        match err {
            TranscodeFailed::SourceChanged => AppError::conflict(err.to_string()),
            TranscodeFailed::Encode(_) => anyhow::Error::from(err).into(),
        }
    }
}

/// The cache key of `delivery` from `source`: the exact source file and range, and every setting
/// the encoder and muxer receive.
fn cache_key(
    source: &ValidatedTrackSource,
    delivery: &DeliveryDecision,
    tags: &Option<DownloadTags>,
) -> CacheKey {
    CacheKey::of(&(
        &source.version,
        &source.input_path,
        source.start_ms,
        source.end_ms,
        delivery.output_format,
        delivery.codec,
        delivery.encoder,
        delivery.direct_passthrough,
        tags,
    ))
}

/// Serves the transcode `delivery` describes. A finished transcode is served from the cache with
/// byte ranges and its length. Otherwise a stream follows the encode as it writes, unless it
/// waits for the transcode or asks for a range other than the whole body, and a download waits
/// for it to finish; a request that waits is then served as a finished transcode is. Requests
/// for the same transcode share one encode, and `HEAD` never starts one. Its bytes are the same
/// whichever way they are served, but for header fields the muxer rewrites in place once the
/// encode ends, such as a WAV header's lengths: a request following the encode may get their
/// provisional values, and gets no ETag, so a client can't combine it with a later range.
/// Starting an encode takes a transcoding permit for `caller`; when none is free the request is
/// refused with 429 rather than queued.
pub(super) async fn transcoded_response(
    method: &Method,
    headers: &HeaderMap,
    caller: Caller,
    source: ValidatedTrackSource,
    delivery: DeliveryDecision,
    tags: Option<DownloadTags>,
    wait_for_transcode: bool,
) -> Result<Response<Body>, AppError> {
    let streaming = tags.is_none();
    let may_follow = streaming && !wait_for_transcode;
    let key = cache_key(&source, &delivery, &tags);
    let cache = STATE.generation().transcode_cache.clone();

    if method == Method::HEAD {
        let found = {
            let key = key.clone();
            tokio::task::spawn_blocking(move || cache.find_ready(&key)).await??
        };
        return match found {
            Some(ready) => {
                ready_response(method, &key, ready, delivery.content_type, headers).await
            }
            // Its ETag isn't known until the encode ends.
            None if match_fails(headers, None) => precondition_failed(),
            None => unfinished_response(delivery.content_type, may_follow, head_body()),
        };
    }

    let version = source.version.clone();
    let full_path = source.full_path.clone();
    let spec = EncodeSpec {
        tags,
        copy_file: delivery.direct_passthrough,
        input_unchanged: Box::new(move || {
            SourceVersion::read(version.source_public_id.clone(), &full_path)
                .is_ok_and(|current| current == version)
        }),
        input_path: source.input_path,
        start_ms: source.start_ms,
        end_ms: source.end_ms,
        extension: delivery.output_format.extension(),
        configure: Box::new(move |output| {
            let output = if streaming {
                output.streaming()
            } else {
                output
            };
            delivery.configure_output(output)
        }),
    };
    let dir = STATE.boot.get().transcode_cache_dir.clone();
    let started_key = key.clone();
    let lookup = tokio::task::spawn_blocking(move || {
        cache.get_or_start(started_key, &dir, spec, || try_acquire_for(&caller))
    })
    .await?
    .map_err(refusal_to_app_error)?;
    match lookup {
        Lookup::Ready(ready) => {
            ready_response(method, &key, ready, delivery.content_type, headers).await
        }
        Lookup::Encoding(mut encoding) => {
            // The ETag its finished file will carry.
            let running = etag::transcode(&key, encoding.encode());
            if match_fails(headers, Some(&running)) {
                return precondition_failed();
            }
            if may_follow && follows_encode(method, headers, &running) {
                encoding.started().await?;
                return unfinished_response(
                    delivery.content_type,
                    true,
                    streamed_body(encoding.into_stream()),
                );
            }
            let ready = encoding.finished().await?;
            ready_response(method, &key, ready, delivery.content_type, headers).await
        }
    }
}

/// Whether a stream request may follow, as it writes, the running encode whose finished file's
/// ETag is `running`: it asks for no range, or for the whole body, and has no `If-Match` nor an
/// `If-None-Match` naming the encode, which are answered as the finished file answers them, as a
/// response following the encode carries no ETag. Any other request is served once the encode
/// finishes. A range under an `If-Range`, or an `If-None-Match`, that names only other encodes
/// stands for none, as it would on the finished file.
fn follows_encode(method: &Method, headers: &HeaderMap, running: &HeaderValue) -> bool {
    if headers.contains_key(header::IF_MATCH) || none_match_fails(headers, running) {
        return false;
    }
    method != Method::GET
        || requested_range(headers, Some(running), None).is_none_or(asks_for_whole_body)
}

/// Serves `ready`, the finished transcode of `key`, with the ETag of the encode that wrote it.
async fn ready_response(
    method: &Method,
    key: &CacheKey,
    ready: ReadyTranscode,
    content_type: &str,
    headers: &HeaderMap,
) -> Result<Response<Body>, AppError> {
    let etag = etag::transcode(key, ready.encode);
    track_file_response(
        method,
        ready.file,
        ready.size,
        content_type,
        headers,
        Some(etag),
        None,
    )
    .await
}

fn refusal_to_app_error(err: anyhow::Error) -> AppError {
    if err.is::<Saturated>() {
        return AppError::too_many_requests(SATURATED_RETRY_AFTER);
    }
    match err.downcast::<TranscodeUnavailable>() {
        Ok(unavailable) => {
            AppError::service_unavailable_for(unavailable.to_string(), UNAVAILABLE_RETRY_AFTER)
        }
        Err(err) => AppError::from(err),
    }
}

/// The headers of a transcode that is not finished, without its length, as a `GET` without a
/// range is answered: chunked when it follows the encode. Ranges are accepted, as a request for
/// one is served once the encode finishes.
fn unfinished_response(
    content_type: &str,
    following: bool,
    body: Body,
) -> Result<Response<Body>, AppError> {
    let mut response = Response::builder()
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, NO_STORE)
        .header(header::PRAGMA, "no-cache")
        .header(header::EXPIRES, "0");
    if following {
        response = response.header(header::TRANSFER_ENCODING, "chunked");
    }
    Ok(response.body(body)?)
}

#[cfg(test)]
mod tests {
    use axum::http::header::{
        IF_MATCH,
        IF_NONE_MATCH,
        IF_RANGE,
        RANGE,
    };

    use super::*;
    use crate::services::transcoding::cache::EncodeId;

    #[test]
    fn a_stream_follows_its_encode_unless_it_asks_for_part_of_it() {
        let key = CacheKey::of(&"key");
        let encode = EncodeId([7; 16]);
        let running = etag::transcode(&key, encode);
        let current = running.to_str().expect("an ASCII ETag");
        let follows = |method: Method, request: &[(header::HeaderName, &str)]| {
            let request = request
                .iter()
                .map(|(name, value)| (name.clone(), value.parse().expect("a header value")))
                .collect::<HeaderMap>();
            follows_encode(&method, &request, &running)
        };

        assert!(follows(Method::GET, &[]));
        assert!(follows(Method::GET, &[(RANGE, "bytes=0-")]));
        for range in [
            "bytes=0-1",
            "bytes=100-",
            "bytes=10-19",
            "bytes=-100",
            "bytes=0-1,5-9",
        ] {
            assert!(!follows(Method::GET, &[(RANGE, range)]), "{range}");
        }
        assert!(
            follows(
                Method::GET,
                &[(RANGE, "bytes=0-1"), (IF_RANGE, "\"another-encode\"")]
            ),
            "a range of another encode stands for none"
        );
        assert!(!follows(
            Method::GET,
            &[(RANGE, "bytes=0-1"), (IF_RANGE, current)]
        ));
        assert!(
            follows(Method::POST, &[(RANGE, "bytes=0-1")]),
            "only a GET is served a range"
        );
        let weak = format!("W/{current}");
        for value in ["*", current, &weak, "\"another-encode\""] {
            assert!(
                !follows(Method::GET, &[(IF_MATCH, value)]),
                "If-Match {value} is answered from the finished file"
            );
        }
        for value in ["*", current, &weak] {
            assert!(
                !follows(Method::GET, &[(IF_NONE_MATCH, value)]),
                "If-None-Match {value} names the encode, whose file answers it with 304"
            );
        }
        assert!(
            follows(Method::GET, &[(IF_NONE_MATCH, "\"another-encode\"")]),
            "an If-None-Match naming only other encodes stands for none"
        );
    }
}
