// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

mod download;
mod hls;
#[cfg(feature = "docgen")]
pub(crate) mod query_docs;
mod ranged_file;
mod stream;
#[cfg(test)]
mod transcode_tests;
mod transcoded;

pub use download::download_routes;
pub(crate) use hls::serve_hls_playlist_for_track;
use ranged_file::{
    FinalCheck,
    RangedFileBody,
    asks_for_whole_body,
    build_ranged_body,
    match_fails,
    none_match_fails,
    requested_range,
};
pub(crate) use ranged_file::{
    build_ranged_file_body,
    settle_if_range,
};

use axum::Router;

use axum::{
    body::{
        Body,
        HttpBody as _,
    },
    http::{
        HeaderMap,
        HeaderValue,
        Method,
        Response,
        StatusCode,
        header,
    },
};
use futures::StreamExt as _;
use std::path::Path as FsPath;

use crate::routes::request::bearer_credential;
use crate::{
    routes::AppError,
    services::{
        auth::{
            access::TrackPurpose,
            media_tokens::{
                MediaTokenAccess,
                MediaTokenError,
                validate_media_token,
            },
            require_auth,
        },
        delivery::{
            DeliveryTarget,
            ServeTrackOptions,
            TrackAccess,
            ValidatedTrackSource,
            activity,
            resolve_track_delivery,
            tags::DownloadTags,
        },
        playback_sources::SourceVersion,
    },
};

fn media_token_error_to_app_error(err: MediaTokenError) -> AppError {
    match err {
        MediaTokenError::Invalid => AppError::unauthorized("invalid media token"),
        MediaTokenError::Expired => AppError::unauthorized("media token expired"),
    }
}

fn validate_track_media_token(
    media_token: Option<&str>,
    purpose: TrackPurpose,
    track_id: &str,
) -> Result<MediaTokenAccess, MediaTokenError> {
    let Some(media_token) = media_token.map(str::trim).filter(|token| !token.is_empty()) else {
        return Err(MediaTokenError::Invalid);
    };
    validate_media_token(media_token, purpose, track_id)
}

/// Grants access to a track for `purpose` through a media token bound to it, or else the
/// request's credential. A failed media token reports its own error when the request has no
/// credential that authenticates. What the purpose requires is checked where the track's source
/// is resolved.
pub(crate) async fn require_track_access(
    headers: &HeaderMap,
    media_token: Option<&str>,
    purpose: TrackPurpose,
    track_id: &str,
) -> Result<TrackAccess, AppError> {
    let token_error = match validate_track_media_token(media_token, purpose, track_id) {
        Ok(access) => return Ok(TrackAccess::MediaToken(Box::new(access))),
        Err(error) => error,
    };
    let auth =
        require_auth(bearer_credential(headers))
            .await
            .map_err(|error| match media_token {
                Some(_) => media_token_error_to_app_error(token_error),
                None => error.into(),
            })?;
    Ok(TrackAccess::Credential {
        holder: auth.holder(),
        purpose,
    })
}

/// Serves a track to `target` as `GET` would. A `HEAD` request gets the same decision and
/// headers without starting an encode, with the length when the transcode is already cached. A stream
/// that waits for its transcode is sent only once the transcode is complete.
pub(crate) async fn track_response(
    method: &Method,
    headers: &HeaderMap,
    track_id: &str,
    access: &TrackAccess,
    options: ServeTrackOptions,
    target: DeliveryTarget,
    wait_for_transcode: bool,
) -> Result<Response<Body>, AppError> {
    let (source, delivery, tags) =
        resolve_track_delivery(track_id, access, options, target).await?;
    let response =
        if delivery.direct_passthrough && !matches!(tags, Some(DownloadTags::Track { .. })) {
            source_file_response(method, &source, delivery.content_type, headers).await?
        } else {
            transcoded::transcoded_response(
                method,
                headers,
                access.caller(),
                source,
                delivery,
                tags,
                wait_for_transcode,
            )
            .await?
        };
    Ok(response.map(counted_as_playing))
}

/// `body`, counted as playing while it is sent. An empty body is left as
/// it is, so its known length still reaches the response headers.
fn counted_as_playing(body: Body) -> Body {
    if body.is_end_stream() {
        return body;
    }
    let playing = activity::begin_stream();
    Body::from_stream(body.into_data_stream().map(move |frame| {
        let _playing = &playing;
        frame
    }))
}

/// The body of a `HEAD` response whose `GET` body has no known length. Its size is unknown
/// rather than zero, so no `Content-Length: 0` is derived from it.
fn head_body() -> Body {
    Body::from_stream(futures::stream::empty::<Result<bytes::Bytes, std::io::Error>>())
}

pub(super) const NO_STORE: &str = "no-cache, no-store, must-revalidate";
/// The caching of a whole track body named by its ETag: kept by the client alone, and revalidated
/// before each use, so a revoked credential or media token still stops it.
const REVALIDATE: &str = "private, no-cache";

/// How a whole track body is validated and cached, as the stream and download routes describe it.
#[cfg(feature = "docgen")]
const VALIDATION_DOCS: &str = "A source sent as it is and a finished transcode carry a strong `ETag` naming their exact bytes, with `Cache-Control: private, no-cache`, so a client may keep them but revalidates before each use. A request whose `If-Match` is neither `*` alone nor lists the ETag, compared strongly, is answered 412 with no body once it is authorized, before any other condition; a body without an ETag matches only `*`, and an `If-Match` that doesn't parse matches nothing. A `GET` or `HEAD` whose `If-None-Match` names the ETag, or is `*` alone, is answered 304 with the ETag, no body and no length once the request is authorized, before any `Range`; an `If-None-Match` that doesn't parse is ignored. Only a `GET` is served a `Range`, and under an `If-Range` only when it names the current ETag; the whole body is sent otherwise. A source keeps its ETag until its file changes, including a change of its owner or permissions, and one that changes while it is sent is cut short of its length; a finished transcode's ETag names the encode that wrote it, so the same transcode encoded again, as after the cache drops it, has another. A transcode still being encoded, and a source on a platform that can't tell one file from another put in its place, carry no ETag and must not be stored.";

/// A response carrying `ranged`, the body of a file served with byte ranges.
fn ranged_response(
    ranged: RangedFileBody,
    content_type: &str,
    cache_control: &str,
) -> Result<Response<Body>, AppError> {
    if ranged.status == StatusCode::RANGE_NOT_SATISFIABLE {
        let mut response = Response::builder()
            .status(ranged.status)
            .header(header::CACHE_CONTROL, "no-store");
        if let Some(content_range) = ranged.content_range {
            response = response.header(header::CONTENT_RANGE, content_range);
        }
        return Ok(response.body(Body::empty())?);
    }

    let mut response = Response::builder()
        .status(ranged.status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_LENGTH, ranged.content_length)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, cache_control);

    if cache_control == NO_STORE {
        response = response
            .header(header::PRAGMA, "no-cache")
            .header(header::EXPIRES, "0");
    }

    if let Some(content_range) = ranged.content_range {
        response = response.header(header::CONTENT_RANGE, content_range);
    }

    Ok(response.body(ranged.body)?)
}

/// The range `headers` ask for of a body Lyra serves without validators, so a range under an
/// `If-Range` is never served.
fn own_range(headers: &HeaderMap) -> Option<&HeaderValue> {
    requested_range(headers, None, None)
}

pub(crate) async fn file_response_with_cache_control(
    path: &FsPath,
    content_type: &str,
    headers: &HeaderMap,
    cache_control: &str,
) -> Result<Response<Body>, AppError> {
    let range = own_range(headers);
    let ranged = build_ranged_file_body(path, range, StatusCode::OK).await?;
    ranged_response(ranged, content_type, cache_control)
}

/// Serves the source file itself. It is served from the handle its version is read from, so what
/// is sent is the file the request was authorized for, never one that replaced it since, and the
/// body is cut short if that file is written to before its last bytes are sent.
async fn source_file_response(
    method: &Method,
    source: &ValidatedTrackSource,
    content_type: &str,
    headers: &HeaderMap,
) -> Result<Response<Body>, AppError> {
    let file = tokio::fs::File::open(&source.full_path).await?;
    let metadata = file.metadata().await?;
    let version = SourceVersion::of(source.version.source_public_id.clone(), &metadata)?;
    if version != source.version {
        return Err(AppError::conflict(
            "the track's source changed while it was being served; retry",
        ));
    }
    let watched = file.try_clone().await?;
    let unchanged: FinalCheck = Box::new(move || {
        Box::pin(async move {
            let metadata = watched.metadata().await?;
            if SourceVersion::of(version.source_public_id.clone(), &metadata)? == version {
                Ok(())
            } else {
                Err(std::io::Error::other(
                    "the track's source changed while it was being sent",
                ))
            }
        })
    });
    let etag = etag::source(&source.version);
    track_file_response(
        method,
        file,
        metadata.len(),
        content_type,
        headers,
        etag,
        Some(unchanged),
    )
    .await
}

/// Serves a whole track body, an open `file` of `size` bytes whose strong ETag is `etag`, with
/// `final_check` run before its last bytes are sent. A request whose `If-Match` doesn't name the
/// ETag is answered with 412, and a `GET` or `HEAD` whose `If-None-Match` names it with 304. Only a `GET` is served a range, and under an `If-Range`
/// only when it names the ETag. A body without an ETag is answered unconditionally and must not
/// be stored.
async fn track_file_response(
    method: &Method,
    file: tokio::fs::File,
    size: u64,
    content_type: &str,
    headers: &HeaderMap,
    etag: Option<HeaderValue>,
    final_check: Option<FinalCheck>,
) -> Result<Response<Body>, AppError> {
    if match_fails(headers, etag.as_ref()) {
        return precondition_failed();
    }
    if let Some(etag) = &etag
        && (method == Method::GET || method == Method::HEAD)
        && none_match_fails(headers, etag)
    {
        // A body of unknown size, so no length is derived for a 304, whose length would be the
        // 200's.
        return Ok(Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, etag)
            .header(header::CACHE_CONTROL, REVALIDATE)
            .body(head_body())?);
    }
    let range = if method == Method::GET {
        requested_range(headers, etag.as_ref(), None)
    } else {
        None
    };
    let ranged = build_ranged_body(file, size, range, StatusCode::OK, final_check).await?;
    let cache_control = if etag.is_some() { REVALIDATE } else { NO_STORE };
    let mut response = ranged_response(ranged, content_type, cache_control)?;
    if let Some(etag) = etag
        && response.status() != StatusCode::RANGE_NOT_SATISFIABLE
    {
        response.headers_mut().insert(header::ETAG, etag);
    }
    Ok(response)
}

/// The answer to a request whose `If-Match` names no current version of the body.
fn precondition_failed() -> Result<Response<Body>, AppError> {
    Ok(Response::builder()
        .status(StatusCode::PRECONDITION_FAILED)
        .header(header::CACHE_CONTROL, NO_STORE)
        .body(Body::empty())?)
}

pub(crate) async fn open_file_response_with_cache_control(
    file: tokio::fs::File,
    size: u64,
    content_type: &str,
    headers: &HeaderMap,
    cache_control: &str,
) -> Result<Response<Body>, AppError> {
    let range = own_range(headers);
    let ranged = build_ranged_body(file, size, range, StatusCode::OK, None).await?;
    ranged_response(ranged, content_type, cache_control)
}

/// The strong ETags of whole track bodies: digests that name the bytes, revealing nothing of the
/// source file or the encode, each kind derived under its own context.
mod etag {
    use axum::http::HeaderValue;

    use crate::services::{
        playback_sources::{
            FileIdentity,
            SourceVersion,
        },
        transcoding::cache::{
            CacheKey,
            EncodeId,
        },
    };

    fn of(context: &str, parts: &[&[u8]]) -> HeaderValue {
        let mut hasher = blake3::Hasher::new_derive_key(context);
        for part in parts {
            hasher.update(&(part.len() as u64).to_le_bytes());
            hasher.update(part);
        }
        let digest = hasher.finalize().to_hex();
        HeaderValue::from_str(&format!("\"{}\"", &digest[..32]))
            .expect("a quoted hex digest is a header value")
    }

    /// The source file `version` names, served as it is, when the platform tells the file apart
    /// from another put in its place.
    pub(super) fn source(version: &SourceVersion) -> Option<HeaderValue> {
        let SourceVersion {
            source_public_id,
            size,
            modified_ns,
            identity,
        } = version;
        let FileIdentity { inode, changed_ns } = (*identity)?;
        Some(of(
            "lyra 2026-12-03 track source ETag",
            &[
                source_public_id.as_bytes(),
                &size.to_le_bytes(),
                &modified_ns.to_le_bytes(),
                &inode.to_le_bytes(),
                &changed_ns.to_le_bytes(),
            ],
        ))
    }

    /// The transcode of `key` that `encode` wrote.
    pub(super) fn transcode(key: &CacheKey, encode: EncodeId) -> HeaderValue {
        of(
            "lyra 2026-12-03 track transcode ETag",
            &[key.as_str().as_bytes(), &encode.0],
        )
    }
}

pub fn stream_routes() -> Router {
    stream::stream_routes().merge(hls::hls_routes())
}

#[cfg(feature = "docgen")]
pub(crate) fn stream_openapi_routes() -> aide::axum::ApiRouter {
    stream::stream_openapi_routes().merge(hls::hls_openapi_routes())
}

#[cfg(feature = "docgen")]
pub(crate) fn download_openapi_routes() -> aide::axum::ApiRouter {
    download::download_openapi_routes()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{
        AppError,
        NO_STORE as NO_STORE_VALUE,
        require_track_access,
    };
    use crate::routes::request::bearer_credential;
    use crate::services::auth::caller::{
        Caller,
        ClientAddress,
    };
    use crate::services::delivery::{
        ServeTrackOptions,
        ValidatedTrackSource,
        apply_request_start_offset,
    };
    use std::{
        path::PathBuf,
        time::{
            SystemTime,
            UNIX_EPOCH,
        },
    };

    use axum::http::{
        HeaderMap,
        Method,
        StatusCode,
        header::AUTHORIZATION,
    };
    use lyra_db::nanoid;
    use lyra_transcode::{
        AudioCodec,
        AudioFormat,
    };

    use crate::{
        plugins::testing::init_library_test_state,
        services::STATE,
        services::auth::{
            access::TrackPurpose,
            media_tokens::issue_unbound_media_token,
        },
        services::testing::runtime_test_lock,
        testing::LibraryFixtureConfig,
    };
    use axum::response::IntoResponse;
    use lyra_db::{
        DbAccessMut,
        Library,
        Permission,
        User,
        roles::Role,
    };

    pub(crate) async fn initialize_test_runtime() -> anyhow::Result<PathBuf> {
        let test_dir = std::env::temp_dir().join(format!(
            "lyra-serve-auth-test-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
        std::fs::create_dir_all(&test_dir)?;
        init_library_test_state(test_dir.clone()).await?;
        Ok(test_dir)
    }

    pub(crate) async fn create_user_with_permissions(
        username: &str,
        permissions: Vec<Permission>,
    ) -> anyhow::Result<HeaderMap> {
        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user_db_id = lyra_db::users::create(
                    db,
                    &User {
                        db_id: None,
                        id: nanoid(),
                        username: username.to_string(),
                        password: "unused".to_string(),
                    },
                )?;
                let role_name = if permissions.is_empty() {
                    lyra_db::roles::BUILTIN_USER_ROLE.to_string()
                } else {
                    let role_name = format!("download-test-{}", nanoid());
                    lyra_db::roles::create(
                        db,
                        &Role {
                            db_id: None,
                            id: nanoid(),
                            name: role_name.clone(),
                            permissions,
                        },
                    )?;
                    role_name
                };
                lyra_db::roles::ensure_user_has_role(db, user_db_id, &role_name)?;
                let library_ids = lyra_db::libraries::get(db)?
                    .into_iter()
                    .filter_map(|library| library.db_id)
                    .collect::<Vec<_>>();
                for library_db_id in library_ids {
                    lyra_db::libraries::grant_access(
                        db,
                        user_db_id,
                        library_db_id,
                        lyra_db::libraries::AccessKind::ReadWrite,
                    )?;
                }
                Ok(user_db_id)
            })
            .await?;

        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {}", session.token)
                .parse()
                .expect("valid auth header"),
        );
        Ok(headers)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn download_access_rejects_user_without_download_permission() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("listener", vec![]).await?;

        let access = require_track_access(&headers, None, TrackPurpose::Download, &track_id)
            .await
            .map_err(|_| anyhow::anyhow!("a signed-in caller is granted access to check"))?;
        for (requested, case) in [
            (track_id.as_str(), "an existing track"),
            (
                "missing-track-id",
                "a missing track, so a refusal does not reveal which exist",
            ),
        ] {
            let status = AppError::from(
                crate::services::delivery::validate_and_get_track_source(requested, &access)
                    .await
                    .expect_err("user without permission should be rejected"),
            )
            .into_response()
            .status();
            assert_eq!(status, StatusCode::FORBIDDEN, "{case}");
        }

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    /// The body of `POST /api/tracks/{id}/playback-url?{options}`.
    async fn playback_urls(
        track_id: &str,
        headers: &HeaderMap,
        options: &str,
    ) -> anyhow::Result<serde_json::Value> {
        use axum::body::{
            Body,
            to_bytes,
        };
        use tower::ServiceExt;

        let response = crate::routes::tracks::track_routes()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(format!("/{track_id}/playback-url?{options}"))
                    .header(AUTHORIZATION, headers[AUTHORIZATION].clone())
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        Ok(serde_json::from_slice(
            &to_bytes(response.into_body(), usize::MAX).await?,
        )?)
    }

    /// The query of the URL `POST /api/tracks/{id}/playback-url?{options}` mints for `transport`.
    async fn playback_url_query(
        track_id: &str,
        headers: &HeaderMap,
        transport: &str,
        options: &str,
    ) -> anyhow::Result<String> {
        let body = playback_urls(track_id, headers, options).await?;
        let url = body[transport]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("{transport} missing"))?;
        url.split_once('?')
            .map(|(_, query)| query.to_string())
            .ok_or_else(|| anyhow::anyhow!("{transport} has no query"))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn media_token_does_not_follow_a_recycled_track_id() -> anyhow::Result<()> {
        use axum::body::Body;
        use tower::ServiceExt;

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("token-holder", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "hls_url", "").await?;

        let recycled_track_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let track_db_id = lyra_db::lookup::find_node_id_by_id(db, &track_id)?
                    .ok_or_else(|| anyhow::anyhow!("track missing"))?;
                db.exec_mut(agdb::QueryBuilder::remove().ids(track_db_id).query())?;
                let recycled = lyra_db::fixtures::insert_track(db, "Recycled")?;
                assert_eq!(recycled, track_db_id, "agdb must reuse the track DbId");
                lyra_db::lookup::find_id_by_db_id(db, recycled)?
                    .ok_or_else(|| anyhow::anyhow!("recycled track has no public id"))
            })
            .await?;

        let response = super::stream_routes()
            .oneshot(
                axum::http::Request::builder()
                    .uri(format!("/{recycled_track_id}/hls.m3u8?{query}"))
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn track_source_rejects_a_deleted_principal() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("departed", vec![]).await?;
        let auth = crate::services::auth::require_auth(bearer_credential(&headers)).await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let user_db_id = auth.principal.require(db)?;
                lyra_db::users::delete_user(db, user_db_id)?;
                Ok(())
            })
            .await?;

        let status = AppError::from(
            crate::services::delivery::validate_and_get_track_source(
                &track_id,
                &crate::services::delivery::TrackAccess::Credential {
                    holder: auth.holder(),
                    purpose: TrackPurpose::Stream,
                },
            )
            .await
            .expect_err("a deleted principal must not resolve a track source"),
        )
        .into_response()
        .status();
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test]
    async fn require_hls_playlist_access_rejects_wrong_media_token_purpose() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;

        let track_id = "track-123";
        let token = issue_unbound_media_token(track_id, TrackPurpose::Stream);
        let status = require_track_access(
            &HeaderMap::new(),
            Some(&token.token),
            TrackPurpose::HlsPlaylist,
            track_id,
        )
        .await
        .expect_err("stream token should not authorize HLS playlist creation")
        .into_response()
        .status();
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    /// The track's primary file is gone, so it plays from its other source, whose file is a minute
    /// shorter than the track's stored length.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_fallback_source_is_timed_by_its_own_file() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("fallback-listener", vec![]).await?;
        let auth = crate::services::auth::require_auth(bearer_credential(&headers)).await?;
        let (fallback, file_ms) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let track_db_id =
                    lyra_db::lookup::find_node_id_by_id(db, &track_id)?.expect("track");
                let [fallback]: [lyra_db::TrackSource; 1] =
                    lyra_db::track_sources::get_by_track(db, track_db_id)?
                        .try_into()
                        .map_err(|_| anyhow::anyhow!("the fixture has one source"))?;
                let file_ms = fallback
                    .file_duration_ms
                    .expect("the scan read the file's length");
                let mut track = lyra_db::tracks::get_by_id(db, track_db_id)?.expect("track");
                track.set_duration_ms(file_ms + 60_000);
                lyra_db::tracks::update(db, &track)?;

                let gone = lyra_db::Entry {
                    db_id: None,
                    id: nanoid(),
                    full_path: test_dir.join("gone.flac"),
                    kind: lyra_db::entries::EntryKind::File,
                    file_kind: Some("audio".to_string()),
                    name: "gone.flac".to_string(),
                    hash: None,
                    size: 1,
                    file_modified_at_ms: 1,
                    file_created_at_ms: 1,
                    synced_at_ms: None,
                    missing_at_ms: None,
                    rejected_at_ms: None,
                    lrc_size: None,
                    lrc_modified_at_ms: None,
                };
                let gone = db
                    .exec_mut(agdb::QueryBuilder::insert().element(&gone).query())?
                    .ids()[0];
                lyra_db::entries::set_missing(db, &[gone], 1)?;
                lyra_db::track_sources::upsert(
                    db,
                    track_db_id,
                    gone,
                    lyra_db::track_sources::TrackSourceUpsert {
                        source_kind: "embedded_tags".to_string(),
                        source_key: "gone-primary".to_string(),
                        is_primary: true,
                        start_ms: None,
                        end_ms: None,
                        format: Default::default(),
                        gain: Default::default(),
                    },
                    None,
                )?;
                Ok((fallback.id, file_ms))
            })
            .await?;
        let access = |purpose| crate::services::delivery::TrackAccess::Credential {
            holder: auth.holder(),
            purpose,
        };
        let delivery_error = |error| anyhow::anyhow!("{error:?}");

        let rendition = crate::services::delivery::resolve_hls(
            &track_id,
            &access(TrackPurpose::HlsPlaylist),
            Default::default(),
        )
        .await
        .map_err(delivery_error)?;
        assert_eq!(rendition.source.version.source_public_id, fallback);
        assert_eq!(rendition.duration_ms, file_ms);

        let source = crate::services::delivery::validate_and_get_track_source(
            &track_id,
            &access(TrackPurpose::Stream),
        )
        .await
        .map_err(delivery_error)?;
        let past_the_file = AppError::from(
            apply_request_start_offset(source.clone(), Some(file_ms + 1_000))
                .expect_err("the offset is past the file, though within the track"),
        );
        assert_eq!(
            past_the_file.into_response().status(),
            StatusCode::BAD_REQUEST
        );
        let near_the_end =
            apply_request_start_offset(source, Some(file_ms - 1_000)).map_err(delivery_error)?;
        assert_eq!(near_the_end.duration_ms(), Some(1_000));

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[test]
    fn apply_request_start_offset_rejects_offsets_past_available_duration() {
        let source = ValidatedTrackSource {
            source_id: agdb::DbId(2),
            version: crate::services::playback_sources::SourceVersion::fixed("source-pub-2"),
            track_public_id: "track-pub-test".to_string(),
            input_path: "track.flac".to_string(),
            entry_format: Some(AudioFormat::Flac),
            source_codec: Some(AudioCodec::Flac),
            full_path: PathBuf::from("track.flac"),
            start_ms: Some(10_000),
            end_ms: Some(30_000),
            format: lyra_db::track_sources::SourceFormat {
                sample_rate_hz: Some(96_000),
                channel_count: Some(2),
                bitrate_bps: Some(900_000),
                file_duration_ms: Some(60_000),
                ..Default::default()
            },
        };

        let err = AppError::from(
            apply_request_start_offset(source, Some(20_000))
                .expect_err("offset equal to the available range must be rejected"),
        );
        assert_eq!(err.into_response().status(), StatusCode::BAD_REQUEST);
    }

    pub(crate) async fn prepare_streamable_track(
        test_dir: &std::path::Path,
    ) -> anyhow::Result<String> {
        let fixture_src = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/assets/metadata/integration_track.flac");
        let fixture_dst = test_dir.join("integration_track.flac");
        tokio::fs::copy(&fixture_src, &fixture_dst).await?;
        prepare_track_from(test_dir, fixture_dst.clone(), fixture_dst).await
    }

    /// A track scanned from `fixture_dst`, a file in `test_dir`, with the tags of `tags_from`.
    async fn prepare_track_from(
        test_dir: &std::path::Path,
        fixture_dst: PathBuf,
        tags_from: PathBuf,
    ) -> anyhow::Result<String> {
        let (tag, properties, ..) = crate::services::metadata::read_audio_tags(tags_from)?;
        let fixture_str = fixture_dst.to_string_lossy().to_string();
        let mapping_config = crate::services::metadata::mapping::default_config();
        let raw_tags = crate::services::metadata::mapping::apply_mapping(
            &tag,
            &properties,
            &fixture_str,
            &mapping_config,
        );

        let fixture = crate::testing::prepare_fixture(
            &LibraryFixtureConfig {
                directory: test_dir.to_path_buf(),
                language: None,
                country: None,
            },
            vec![raw_tags],
        )
        .await?;
        let track_db_id = *fixture
            .track_ids
            .first()
            .ok_or_else(|| anyhow::anyhow!("prepare_fixture produced no track ids"))?;
        STATE
            .db
            .read(|db| lyra_db::lookup::find_id_by_db_id(db, agdb::DbId(track_db_id)))?
            .ok_or_else(|| anyhow::anyhow!("fixture track has no public id"))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn download_serves_resolved_access_without_request_credentials() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers =
            create_user_with_permissions("plugin-downloader", vec![Permission::Download]).await?;
        let auth = crate::services::auth::require_auth(bearer_credential(&headers)).await?;

        let response = super::track_response(
            &Method::GET,
            &HeaderMap::new(),
            &track_id,
            &crate::services::delivery::TrackAccess::Credential {
                holder: auth.holder(),
                purpose: TrackPurpose::Download,
            },
            ServeTrackOptions::default(),
            crate::services::delivery::DeliveryTarget::Download,
            false,
        )
        .await
        .map_err(|error| {
            anyhow::anyhow!("download failed: {:?}", error.into_response().status())
        })?;
        assert_eq!(response.status(), StatusCode::OK);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn download_copies_an_adts_file_as_aac() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let flac = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/assets/metadata/integration_track.flac");
        let adts = test_dir.join("track.aac");
        std::fs::copy(
            crate::services::transcoding::testing::find_input("aac.aac").path(),
            &adts,
        )?;
        let track_id = prepare_track_from(&test_dir, adts, flac).await?;
        let headers =
            create_user_with_permissions("adts-downloader", vec![Permission::Download]).await?;
        let auth = crate::services::auth::require_auth(bearer_credential(&headers)).await?;

        let response = super::track_response(
            &Method::GET,
            &HeaderMap::new(),
            &track_id,
            &crate::services::delivery::TrackAccess::Credential {
                holder: auth.holder(),
                purpose: TrackPurpose::Download,
            },
            ServeTrackOptions {
                metadata: Some(crate::services::delivery::DownloadMetadata::File),
                codec: Some("copy".to_string()),
                ..ServeTrackOptions::default()
            },
            crate::services::delivery::DeliveryTarget::Download,
            false,
        )
        .await
        .map_err(|error| {
            anyhow::anyhow!("download failed: {:?}", error.into_response().status())
        })?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("audio/aac")
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        assert!(
            body.len() > 2 && body[0] == 0xFF && body[1] & 0xF0 == 0xF0,
            "the body starts with an ADTS sync word"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stream_direct_copy_response_advertises_byte_range_support() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = HeaderMap::new();

        let response = super::track_response(
            &Method::GET,
            &headers,
            &track_id,
            &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                ClientAddress::default(),
            )),
            ServeTrackOptions::default(),
            crate::services::delivery::DeliveryTarget::Stream,
            false,
        )
        .await
        .map_err(|err| anyhow::anyhow!("stream failed: {err:?}"))?;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::ACCEPT_RANGES)
                .and_then(|v| v.to_str().ok()),
            Some("bytes"),
            "direct-copy responses must continue to advertise byte-range support"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stream_forced_transcode_follows_its_encode() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = HeaderMap::new();

        let response = super::track_response(
            &Method::GET,
            &headers,
            &track_id,
            &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                ClientAddress::default(),
            )),
            ServeTrackOptions {
                format: Some("mp3".to_string()),
                bitrate_bps: Some(96_000),
                ..ServeTrackOptions::default()
            },
            crate::services::delivery::DeliveryTarget::Stream,
            false,
        )
        .await
        .map_err(|err| anyhow::anyhow!("stream failed: {err:?}"))?;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::ACCEPT_RANGES)
                .and_then(|v| v.to_str().ok()),
            Some("bytes"),
            "a ranged request for a transcode is served once its encode finishes"
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::TRANSFER_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("chunked"),
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stream_waiting_for_transcode_sends_it_complete() -> anyhow::Result<()> {
        use axum::http::header::{
            ACCEPT_RANGES,
            CONTENT_LENGTH,
            CONTENT_RANGE,
            RANGE,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let serve = |method: Method, range: Option<&'static str>| {
            let track_id = track_id.clone();
            async move {
                let mut headers = HeaderMap::new();
                if let Some(range) = range {
                    headers.insert(RANGE, range.parse()?);
                }
                let response = super::track_response(
                    &method,
                    &headers,
                    &track_id,
                    &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                        ClientAddress::default(),
                    )),
                    ServeTrackOptions {
                        format: Some("mp3".to_string()),
                        bitrate_bps: Some(64_000),
                        ..ServeTrackOptions::default()
                    },
                    crate::services::delivery::DeliveryTarget::Stream,
                    true,
                )
                .await
                .map_err(|err| anyhow::anyhow!("stream failed: {err:?}"))?;
                let (parts, body) = response.into_parts();
                let body = axum::body::to_bytes(body, usize::MAX).await?;
                anyhow::Ok((parts.status, parts.headers, body))
            }
        };
        let cached_files = || {
            std::fs::read_dir(&STATE.boot.get().transcode_cache_dir)
                .map(|dir| dir.count())
                .unwrap_or(0)
        };

        let (status, head, _) = serve(Method::HEAD, None).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(head[ACCEPT_RANGES], "bytes");
        assert!(head.get(CONTENT_LENGTH).is_none());
        assert_eq!(cached_files(), 0, "HEAD must not start an encode");

        let (status, partial_headers, partial) = serve(Method::GET, Some("bytes=10-19")).await?;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(partial_headers[ACCEPT_RANGES], "bytes");
        assert_eq!(partial_headers[CONTENT_LENGTH], "10");

        let (status, full_headers, full) = serve(Method::GET, None).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(full_headers[ACCEPT_RANGES], "bytes");
        assert_eq!(full_headers[CONTENT_LENGTH], full.len().to_string());
        assert_eq!(
            partial_headers[CONTENT_RANGE],
            format!("bytes 10-19/{}", full.len())
        );
        assert_eq!(&partial[..], &full[10..20]);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_range_of_a_running_encode_waits_for_it_unless_it_names_another() -> anyhow::Result<()>
    {
        use axum::http::header::{
            CONTENT_RANGE,
            IF_RANGE,
            RANGE,
            TRANSFER_ENCODING,
        };

        use crate::services::transcoding::testing::{
            feed_next_encode,
            gated_input,
            held_from,
            sweep_wav,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        // Held with enough encoded for a follower to start, until it is released.
        let (_, wav) = sweep_wav(30);
        let mut input = gated_input(&test_dir.join("fed.wav"), wav, held_from(20));
        feed_next_encode(&test_dir.join("integration_track.flac"), &input);
        let serve = |request: &[(axum::http::HeaderName, &'static str)]| {
            let request = request
                .iter()
                .map(|(name, value)| (name.clone(), axum::http::HeaderValue::from_static(value)))
                .collect::<HeaderMap>();
            let track_id = track_id.clone();
            async move {
                super::track_response(
                    &Method::GET,
                    &request,
                    &track_id,
                    &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                        ClientAddress::default(),
                    )),
                    ServeTrackOptions {
                        format: Some("mp3".to_string()),
                        bitrate_bps: Some(64_000),
                        ..ServeTrackOptions::default()
                    },
                    crate::services::delivery::DeliveryTarget::Stream,
                    false,
                )
                .await
                .map_err(|err| anyhow::anyhow!("stream failed: {err:?}"))
            }
        };
        let body = |response: axum::http::Response<axum::body::Body>| {
            axum::body::to_bytes(response.into_body(), usize::MAX)
        };

        let ranged = tokio::spawn(serve(&[(RANGE, "bytes=1000-")]));
        input.opened().await;
        let followed = serve(&[]).await?;
        let resumed = serve(&[(RANGE, "bytes=1000-"), (IF_RANGE, "\"another-encode\"")]).await?;
        for response in [&followed, &resumed] {
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[TRANSFER_ENCODING], "chunked");
        }
        let unfinished = std::fs::read_dir(&STATE.boot.get().transcode_cache_dir)?
            .map(|entry| anyhow::Ok(entry?.path()))
            .collect::<anyhow::Result<Vec<_>>>()?;
        assert!(
            unfinished.len() == 1
                && unfinished[0]
                    .extension()
                    .is_some_and(|extension| extension == "part"),
            "one encode, held: {unfinished:?}"
        );
        assert!(!ranged.is_finished(), "a range waits for the encode");

        input.release();
        let ranged = ranged.await??;
        assert_eq!(ranged.status(), StatusCode::PARTIAL_CONTENT);
        let content_range = ranged.headers()[CONTENT_RANGE].to_str()?.to_string();
        let ranged = body(ranged).await?;
        let whole = body(followed).await?;
        assert_eq!(
            body(resumed).await?,
            whole,
            "another encode's range is ignored"
        );
        assert_eq!(
            content_range,
            format!("bytes 1000-{}/{}", whole.len() - 1, whole.len())
        );
        assert!(ranged == whole[1000..], "the range of the encode followed");

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    async fn send(
        method: Method,
        uri: String,
    ) -> anyhow::Result<(StatusCode, HeaderMap, axum::body::Bytes)> {
        send_with_range(method, uri, None).await
    }

    async fn send_with_range(
        method: Method,
        uri: String,
        range: Option<&str>,
    ) -> anyhow::Result<(StatusCode, HeaderMap, axum::body::Bytes)> {
        let range = range.map(|range| (axum::http::header::RANGE, range));
        send_with_headers(method, uri, range.as_slice()).await
    }

    async fn send_with_headers(
        method: Method,
        uri: String,
        headers: &[(axum::http::HeaderName, &str)],
    ) -> anyhow::Result<(StatusCode, HeaderMap, axum::body::Bytes)> {
        use tower::ServiceExt;

        let mut request = axum::http::Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            request = request.header(name, *value);
        }
        let response = super::stream_routes()
            .oneshot(request.body(axum::body::Body::empty())?)
            .await?;
        let status = response.status();
        let headers = response.headers().clone();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        Ok((status, headers, body))
    }

    fn bearer_token(headers: &HeaderMap) -> String {
        headers[AUTHORIZATION]
            .to_str()
            .expect("ascii header")
            .trim_start_matches("Bearer ")
            .to_string()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn media_token_stops_working_once_its_session_is_revoked() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("revoked-listener", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "stream_url", "").await?;

        let (status, _, _) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::OK);

        assert!(crate::services::auth::logout_with_token(Some(&bearer_token(&headers))).await?);
        let (status, _, _) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn media_token_delivers_a_codec_in_the_format_it_names() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("opus-in-mp4-listener", vec![]).await?;
        let options = "codec=copy,m4a/opus&copy_profiles=mp3/mp3";

        let urls = playback_urls(&track_id, &headers, options).await?;
        assert_eq!(urls["stream_delivery"]["container"], "m4a");
        assert_eq!(urls["stream_delivery"]["codec"], "opus");
        let query = playback_url_query(&track_id, &headers, "stream_url", options).await?;
        let (status, response_headers, body) =
            send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            response_headers[axum::http::header::CONTENT_TYPE],
            "audio/mp4"
        );
        assert_eq!(&body[4..8], b"ftyp");
        assert!(
            body.windows(4).any(|window| window == b"dOps"),
            "an Opus sample entry"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn media_token_stops_working_once_its_user_is_deleted() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("departing-listener", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "stream_url", "").await?;
        let principal =
            crate::services::auth::require_authenticated(bearer_credential(&headers)).await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let user_db_id = principal.require(db)?;
                lyra_db::users::delete_user(db, user_db_id)?;
                Ok(())
            })
            .await?;

        let (status, _, _) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    async fn user_db_id(headers: &HeaderMap) -> anyhow::Result<agdb::DbId> {
        let principal =
            crate::services::auth::require_authenticated(bearer_credential(headers)).await?;
        Ok(STATE.db.read(|db| principal.require(db))?)
    }

    fn bearer(secret: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {secret}")
                .parse()
                .expect("valid auth header"),
        );
        headers
    }

    async fn send_download(uri: String) -> anyhow::Result<StatusCode> {
        use tower::ServiceExt;

        let response = super::download_routes()
            .oneshot(
                axum::http::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())?,
            )
            .await?;
        Ok(response.status())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn downloads_bind_metadata_and_refresh_tags_without_changing_audio() -> anyhow::Result<()>
    {
        use crate::services::transcoding::testing::packets;
        use axum::body::{
            Body,
            to_bytes,
        };
        use axum::http::header::ETAG;
        use lofty::{
            file::TaggedFileExt,
            tag::Accessor,
        };
        use tower::ServiceExt;

        let _guard = runtime_test_lock().await;
        let dir = initialize_test_runtime().await?;
        let id = prepare_streamable_track(&dir).await?;
        let headers =
            create_user_with_permissions("downloader", vec![Permission::Download]).await?;
        let source = dir.join("integration_track.flac");
        let original = std::fs::read(&source)?;
        let file_title = lofty::read_from_path(&source)?
            .primary_tag()
            .unwrap()
            .title()
            .unwrap()
            .into_owned();
        let download = |query: String| {
            let uri = format!("/{id}?{query}");
            async move {
                let response = super::download_routes()
                    .oneshot(
                        axum::http::Request::builder()
                            .uri(uri)
                            .body(Body::empty())?,
                    )
                    .await?;
                assert_eq!(response.status(), StatusCode::OK);
                let etag = response.headers()[ETAG].clone();
                Ok::<_, anyhow::Error>((etag, to_bytes(response.into_body(), usize::MAX).await?))
            }
        };
        let default = playback_url_query(&id, &headers, "download_url", "").await?;
        let (old, _) = download(default.clone()).await?;
        let cover = dir.join("cover.png");
        image::RgbImage::new(8, 8).save(&cover)?;
        let bytes = std::fs::read(&cover)?;
        STATE
            .db
            .write(|db| -> anyhow::Result<()> {
                let track_id = lyra_db::lookup::find_node_id_by_id(db, &id)?.unwrap();
                let mut track = lyra_db::tracks::get_by_id(db, track_id)?.unwrap();
                track.track_title = "Catalog title".into();
                lyra_db::tracks::update(db, &track)?;
                lyra_db::covers::upsert(
                    db,
                    track_id,
                    lyra_db::covers::CoverSource::Manual,
                    lyra_db::Cover {
                        db_id: None,
                        id: nanoid(),
                        path: cover.to_string_lossy().into_owned(),
                        mime_type: "image/png".into(),
                        hash: format!("{:032x}", xxh3::hash128_with_seed(&bytes, 0)),
                        blurhash: None,
                        provider_id: None,
                    },
                )?;
                Ok(())
            })
            .await?;
        let (new, body) = download(default.clone()).await?;
        assert_ne!(old, new);
        assert_eq!(
            send_download(format!("/{id}?{default}&metadata=file")).await?,
            StatusCode::BAD_REQUEST
        );
        let tagged = dir.join("download.flac");
        std::fs::write(&tagged, body)?;
        assert_eq!(packets(&source), packets(&tagged));
        let read = lofty::read_from_path(&tagged)?;
        let tag = read.primary_tag().unwrap();
        assert_eq!(tag.title().as_deref(), Some("Catalog title"));
        assert_eq!(tag.pictures()[0].data(), bytes);
        let file = playback_url_query(&id, &headers, "download_url", "metadata=file").await?;
        assert_eq!(download(file).await?.1.as_ref(), original);
        for (mode, title) in [("track", "Catalog title"), ("file", file_title.as_str())] {
            let query = playback_url_query(
                &id,
                &headers,
                "download_url",
                &format!("metadata={mode}&format=mp3"),
            )
            .await?;
            let path = dir.join("download.mp3");
            std::fs::write(&path, download(query).await?.1)?;
            let read = lofty::read_from_path(&path)?;
            let tag = read.primary_tag().unwrap();
            assert_eq!(tag.title().as_deref(), Some(title));
            if mode == "track" {
                assert_eq!(tag.pictures()[0].data(), bytes);
            }
        }
        assert_eq!(std::fs::read(source)?, original);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn media_token_stops_working_once_its_api_key_is_revoked() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("key-listener", vec![]).await?;
        let principal =
            crate::services::auth::require_authenticated(bearer_credential(&headers)).await?;
        let key = crate::services::auth::api_keys::create_api_key(&principal, "phone")
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        let query = playback_url_query(&track_id, &bearer(&key.key), "stream_url", "").await?;

        let (status, _, _) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::OK);

        assert!(
            crate::services::auth::api_keys::revoke_api_key_for_user(&principal, &key.id).await?
        );
        let (status, _, _) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn download_token_stops_working_once_download_permission_is_removed() -> anyhow::Result<()>
    {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers =
            create_user_with_permissions("demoted-downloader", vec![Permission::Download]).await?;
        let query = playback_url_query(&track_id, &headers, "download_url", "").await?;
        assert_eq!(
            send_download(format!("/{track_id}?{query}")).await?,
            StatusCode::OK
        );

        let user = user_db_id(&headers).await?;
        STATE
            .db
            .write(|db| {
                lyra_db::roles::ensure_user_has_role(db, user, lyra_db::roles::BUILTIN_USER_ROLE)
            })
            .await?;
        assert_eq!(
            send_download(format!("/{track_id}?{query}")).await?,
            StatusCode::FORBIDDEN
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn media_token_stops_working_once_library_access_is_removed() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("excluded-listener", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "stream_url", "").await?;

        let user = user_db_id(&headers).await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let libraries = lyra_db::libraries::get(db)?
                    .into_iter()
                    .filter_map(|library| library.db_id)
                    .collect::<Vec<_>>();
                for library in libraries {
                    lyra_db::libraries::revoke_access(db, user, library)?;
                }
                Ok(())
            })
            .await?;

        let (status, _, _) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn hls_token_is_gone_once_its_source_file_changes() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("stale-hls-listener", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "hls_url", "").await?;
        append_to_source(&test_dir)?;

        let (status, _, _) = send(Method::GET, format!("/{track_id}/hls.m3u8?{query}")).await?;
        assert_eq!(status, StatusCode::GONE);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn hls_segments_stop_once_the_session_holder_signs_out() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("hls-leaver", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "hls_url", "").await?;

        let (status, _, playlist) =
            send(Method::GET, format!("/{track_id}/hls.m3u8?{query}")).await?;
        assert_eq!(status, StatusCode::OK);
        let segment = first_hls_segment(&playlist)?;
        let (status, _, _) = send(Method::GET, segment.clone()).await?;
        assert_eq!(status, StatusCode::OK);

        assert!(crate::services::auth::logout_with_token(Some(&bearer_token(&headers))).await?);
        let (status, _, _) = send(Method::GET, segment).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    /// The path, under the stream routes, of the first segment `playlist` lists.
    pub(crate) fn first_hls_segment(playlist: &[u8]) -> anyhow::Result<String> {
        Ok(std::str::from_utf8(playlist)?
            .lines()
            .find_map(|line| line.strip_prefix("/api/stream"))
            .ok_or_else(|| anyhow::anyhow!("playlist has no segment"))?
            .to_string())
    }

    pub(crate) async fn hls_segment_status(segment: &str) -> anyhow::Result<StatusCode> {
        Ok(send(Method::GET, segment.to_string()).await?.0)
    }

    /// Starts an HLS session with the request's own credential, and returns the path of its
    /// first segment once that has been served.
    async fn start_bearer_hls(track_id: &str, headers: &HeaderMap) -> anyhow::Result<String> {
        use tower::ServiceExt;

        let response = super::stream_routes()
            .oneshot(
                axum::http::Request::builder()
                    .uri(format!("/{track_id}/hls.m3u8"))
                    .header(AUTHORIZATION, headers[AUTHORIZATION].clone())
                    .body(axum::body::Body::empty())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        let playlist = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        let segment = first_hls_segment(&playlist)?;
        assert_eq!(hls_segment_status(&segment).await?, StatusCode::OK);
        Ok(segment)
    }

    fn bearer_headers(bearer: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {bearer}")
                .parse()
                .expect("valid auth header"),
        );
        headers
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn bearer_hls_segments_stop_once_the_session_holder_signs_out() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("bearer-hls-leaver", vec![]).await?;
        let segment = start_bearer_hls(&track_id, &headers).await?;

        assert!(crate::services::auth::logout_with_token(Some(&bearer_token(&headers))).await?);
        assert_eq!(
            hls_segment_status(&segment).await?,
            StatusCode::UNAUTHORIZED
        );

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    /// A credential revoked while its request waits for a segment gets the segment refused.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_segment_awaited_through_a_sign_out_is_refused() -> anyhow::Result<()> {
        use crate::services::hls::state::{
            HLS_JOBS,
            HLS_SESSIONS,
            teardown_hls_jobs,
            test_helpers::{
                build_test_job,
                reset_hls_state_for_test,
                unique_test_dir,
            },
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        reset_hls_state_for_test().await;
        let headers = create_user_with_permissions("hls-waiter", vec![]).await?;
        let segment = start_bearer_hls(&track_id, &headers).await?;
        let segment_name = segment
            .rsplit('/')
            .next()
            .expect("a segment name")
            .to_string();

        // The session's job is swapped for one that has completed nothing.
        let job_dir = unique_test_dir("lyra-hls-revoked-wait-test");
        tokio::fs::create_dir_all(&job_dir).await?;
        let job_key = HLS_SESSIONS
            .read()
            .await
            .values()
            .next()
            .expect("the session")
            .job_key
            .clone();
        let (encoded, progress) = {
            let mut jobs = HLS_JOBS.write().await;
            let encoded = jobs.remove(&job_key).expect("the session's job");
            let mut job = build_test_job(job_dir.clone());
            job.session_ids = encoded.session_ids.clone();
            let progress = job.progress.clone();
            jobs.insert(job_key, job);
            (encoded, progress)
        };
        teardown_hls_jobs([encoded]).await;

        let mut waits = super::hls::SEGMENT_WAITS.subscribe();
        let seen = *waits.borrow_and_update();
        let request = tokio::spawn({
            let segment = segment.clone();
            async move { hls_segment_status(&segment).await }
        });
        waits.wait_for(|waits| *waits > seen).await?;

        assert!(crate::services::auth::logout_with_token(Some(&bearer_token(&headers))).await?);
        tokio::fs::write(job_dir.join(&segment_name), b"segment").await?;
        progress.send_modify(|progress| {
            progress.ready.mark_ready(lyra_transcode::HlsFile::Init);
            progress
                .ready
                .mark_ready(lyra_transcode::HlsFile::Segment(0));
        });
        assert_eq!(request.await??, StatusCode::UNAUTHORIZED);

        reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_hls_segment_leaves_the_session_idle() -> anyhow::Result<()> {
        use crate::services::hls::state::HLS_SESSIONS;

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let headers = create_user_with_permissions("hls-poller", vec![]).await?;
        let segment = start_bearer_hls(&track_id, &headers).await?;
        let last_access = || async {
            let sessions = HLS_SESSIONS.read().await;
            let mut sessions = sessions.values();
            let session = sessions.next().expect("the session is still attached");
            assert!(sessions.next().is_none());
            session.activity.last_access()
        };

        assert!(crate::services::auth::logout_with_token(Some(&bearer_token(&headers))).await?);
        let served_at = last_access().await;
        assert_eq!(
            hls_segment_status(&segment).await?,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(last_access().await, served_at);

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn bearer_hls_segments_stop_once_the_api_key_is_revoked() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let session = create_user_with_permissions("hls-key-owner", vec![]).await?;
        let principal =
            crate::services::auth::require_authenticated(bearer_credential(&session)).await?;
        let key = crate::services::auth::api_keys::create_api_key(&principal, "player").await?;
        let segment = start_bearer_hls(&track_id, &bearer_headers(&key.key)).await?;

        assert!(
            crate::services::auth::api_keys::revoke_api_key_for_user(&principal, &key.id).await?
        );
        assert_eq!(
            hls_segment_status(&segment).await?,
            StatusCode::UNAUTHORIZED
        );

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn bearer_hls_segments_stop_once_library_access_is_removed() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("hls-shut-out", vec![]).await?;
        let principal =
            crate::services::auth::require_authenticated(bearer_credential(&headers)).await?;
        let segment = start_bearer_hls(&track_id, &headers).await?;

        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let user_db_id = principal.require(db)?;
                let library_ids = lyra_db::libraries::get(db)?
                    .into_iter()
                    .filter_map(|library| library.db_id)
                    .collect::<Vec<_>>();
                for library_db_id in library_ids {
                    lyra_db::libraries::revoke_access(db, user_db_id, library_db_id)?;
                }
                Ok(())
            })
            .await?;
        assert_eq!(hls_segment_status(&segment).await?, StatusCode::NOT_FOUND);

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn default_user_hls_segments_stop_once_auth_is_enabled() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = false;
        crate::services::testing::publish_config(config);
        crate::services::auth::ensure_default_user(&STATE.config()).await?;
        let default_principal = crate::services::auth::require_authenticated(None).await?;
        let default_db_id = STATE.db.read(|db| default_principal.require(db))?;
        let session =
            crate::services::testing::create_session(default_db_id, Default::default()).await?;
        let segment = start_bearer_hls(&track_id, &bearer_headers(&session.token)).await?;

        let mut config = STATE.config().as_ref().clone();
        config.auth.enabled = true;
        crate::services::testing::publish_config(config);
        assert_eq!(
            hls_segment_status(&segment).await?,
            StatusCode::UNAUTHORIZED
        );

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn track_source_rejects_a_signed_out_credential() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("signed-out", vec![]).await?;
        let auth = crate::services::auth::require_auth(bearer_credential(&headers)).await?;
        let access = crate::services::delivery::TrackAccess::Credential {
            holder: auth.holder(),
            purpose: TrackPurpose::Stream,
        };
        crate::services::delivery::validate_and_get_track_source(&track_id, &access)
            .await
            .map_err(|_| anyhow::anyhow!("a signed-in credential resolves the track's source"))?;

        assert!(crate::services::auth::logout_with_token(Some(&bearer_token(&headers))).await?);
        let status = AppError::from(
            crate::services::delivery::validate_and_get_track_source(&track_id, &access)
                .await
                .expect_err("a signed-out credential must not resolve a track source"),
        )
        .into_response()
        .status();
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn track_source_rejects_a_download_once_download_permission_is_removed()
    -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers =
            create_user_with_permissions("demoted-mid-request", vec![Permission::Download]).await?;
        let access = require_track_access(&headers, None, TrackPurpose::Download, &track_id)
            .await
            .map_err(|_| anyhow::anyhow!("a caller who may download is granted access"))?;

        let user = user_db_id(&headers).await?;
        STATE
            .db
            .write(|db| {
                lyra_db::roles::ensure_user_has_role(db, user, lyra_db::roles::BUILTIN_USER_ROLE)
            })
            .await?;
        let status = AppError::from(
            crate::services::delivery::validate_and_get_track_source(&track_id, &access)
                .await
                .expect_err("a demoted caller must not resolve a track source to download"),
        )
        .into_response()
        .status();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn hls_starts_a_new_job_once_the_source_file_changes() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let playlist = || async {
            super::serve_hls_playlist_for_track(
                &Method::GET,
                &track_id,
                &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                    ClientAddress::default(),
                )),
                crate::services::delivery::HlsPlaylistOptions {
                    codec: None,
                    bitrate_bps: None,
                    sample_rate_hz: None,
                    channels: None,
                    bit_depth: None,
                    prefer_vbr: None,
                    start_offset_ms: None,
                },
            )
            .await
            .map_err(|err| anyhow::anyhow!("playlist failed: {err:?}"))
        };

        playlist().await?;
        playlist().await?;
        assert_eq!(
            crate::services::hls::state::hls_registry_counts().await.0,
            1,
            "an unchanged source shares its job"
        );
        append_to_source(&test_dir)?;
        playlist().await?;
        assert_eq!(
            crate::services::hls::state::hls_registry_counts().await.0,
            2,
            "a changed source never reuses the old file's job"
        );

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    fn append_to_source(test_dir: &std::path::Path) -> anyhow::Result<()> {
        let path = test_dir.join("integration_track.flac");
        let mut bytes = std::fs::read(&path)?;
        bytes.extend_from_slice(&[0; 16]);
        std::fs::write(&path, bytes)?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn media_token_is_gone_once_its_source_file_changes() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("stale-listener", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "stream_url", "").await?;

        let path = test_dir.join("integration_track.flac");
        let mut bytes = std::fs::read(&path)?;
        bytes.extend_from_slice(&[0; 16]);
        std::fs::write(&path, bytes)?;

        let (status, _, _) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::GONE);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_track_file_replaced_by_a_link_out_of_the_library_is_not_served() -> anyhow::Result<()>
    {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("link-listener", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "stream_url", "").await?;

        let outside = tempfile::tempdir()?;
        let config = outside.path().join("config.json");
        std::fs::write(&config, "secret")?;
        let path = test_dir.join("integration_track.flac");
        std::fs::remove_file(&path)?;
        std::os::unix::fs::symlink(&config, &path)?;

        let (status, _, body) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::GONE);
        assert!(!body.windows(6).any(|window| window == b"secret"));

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_linked_folder_plays_once_its_library_follows_links() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        prepare_streamable_track(&test_dir).await?;
        let outside = tempfile::tempdir()?;
        let target = outside.path().join("elsewhere.flac");
        std::fs::copy(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/assets/metadata/integration_track.flac"),
            &target,
        )?;
        std::os::unix::fs::symlink(outside.path(), test_dir.join("linked"))?;
        let library = STATE
            .db
            .read(|db| lyra_db::libraries::get(db))?
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("library missing"))?;
        let library = STATE
            .db
            .write(|db| {
                lyra_db::libraries::update(
                    db,
                    &Library {
                        follow_links: Some(true),
                        ..library
                    },
                )
                .map_err(anyhow::Error::from)
            })
            .await?;
        crate::services::libraries::sync_library(&STATE.db.get(), &library).await?;
        let track_id = STATE.db.read(|db| -> anyhow::Result<_> {
            let entry = lyra_db::entries::load_existing(
                db,
                library.db_id.expect("stored library has an id"),
            )?
            .into_iter()
            .find(|entry| entry.full_path == test_dir.join("linked/elsewhere.flac"))
            .ok_or_else(|| anyhow::anyhow!("the linked file was not scanned"))?;
            Ok(
                lyra_db::tracks::get_by_entry(db, entry.db_id.expect("stored entry has an id"))?
                    .into_iter()
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("the linked file has no track"))?
                    .id,
            )
        })?;
        let headers = create_user_with_permissions("linked-listener", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "stream_url", "").await?;

        let (status, _, body) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, std::fs::read(&target)?);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_followed_link_serves_its_target_under_a_media_token() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let outside = tempfile::tempdir()?;
        let target = outside.path().join("elsewhere.flac");
        let path = test_dir.join("integration_track.flac");
        std::fs::copy(&path, &target)?;
        std::fs::remove_file(&path)?;
        std::os::unix::fs::symlink(&target, &path)?;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let library = lyra_db::libraries::get(db)?
                    .into_iter()
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("library missing"))?;
                lyra_db::libraries::update(
                    db,
                    &Library {
                        follow_links: Some(true),
                        ..library
                    },
                )
                .map_err(anyhow::Error::from)?;
                Ok(())
            })
            .await?;
        let headers = create_user_with_permissions("followed-listener", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "stream_url", "").await?;

        let (status, _, body) = send(Method::GET, format!("/{track_id}?{query}")).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, std::fs::read(&target)?);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stream_serves_a_finished_transcode_from_the_cache() -> anyhow::Result<()> {
        use axum::http::header::{
            ACCEPT_RANGES,
            CONTENT_LENGTH,
            CONTENT_RANGE,
            TRANSFER_ENCODING,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("cache-listener", vec![]).await?;
        let token_query = playback_url_query(
            &track_id,
            &headers,
            "stream_url",
            "format=mp3&bitrate_bps=96000",
        )
        .await?;
        let uri = format!("/{track_id}?{token_query}");

        let (status, first_headers, encoded) = send(Method::GET, uri.clone()).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(first_headers[ACCEPT_RANGES], "bytes");
        assert_eq!(first_headers[TRANSFER_ENCODING], "chunked");
        assert!(!encoded.is_empty());

        let (status, cached_headers, cached) = send(Method::GET, uri.clone()).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(cached_headers[ACCEPT_RANGES], "bytes");
        assert_eq!(cached_headers[CONTENT_LENGTH], encoded.len().to_string());
        assert_eq!(cached, encoded);

        let (status, head_headers, _) = send(Method::HEAD, uri.clone()).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(head_headers[CONTENT_LENGTH], encoded.len().to_string());

        let (status, range_headers, range) =
            send_with_range(Method::GET, uri, Some("bytes=10-19")).await?;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            range_headers[CONTENT_RANGE],
            format!("bytes 10-19/{}", encoded.len())
        );
        assert_eq!(&range[..], &encoded[10..20]);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_at_the_transcode_limit_is_refused_new_encodes() -> anyhow::Result<()> {
        use crate::services::transcoding::capacity::try_acquire_for;

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("busy-listener", vec![]).await?;
        let user = crate::services::auth::require_authenticated(bearer_credential(&headers))
            .await?
            .user_public_id;
        let cached = playback_url_query(
            &track_id,
            &headers,
            "stream_url",
            "format=mp3&bitrate_bps=96000",
        )
        .await?;
        let cached = format!("/{track_id}?{cached}");
        let uncached = playback_url_query(
            &track_id,
            &headers,
            "stream_url",
            "format=mp3&bitrate_bps=64000",
        )
        .await?;
        let uncached = format!("/{track_id}?{uncached}");
        let original = format!(
            "/{track_id}?{}",
            playback_url_query(&track_id, &headers, "stream_url", "").await?
        );
        let (status, _, _) = send(Method::GET, cached.clone()).await?;
        assert_eq!(status, StatusCode::OK);

        let limit = STATE.config().transcoding.max_concurrent_per_user;
        let held = (0..limit)
            .map(|_| try_acquire_for(&Caller::User(user.clone())))
            .collect::<Result<Vec<_>, _>>()?;

        let (status, headers, _) = send(Method::GET, uncached).await?;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert!(headers.contains_key(axum::http::header::RETRY_AFTER));

        let (status, _, _) = send(Method::GET, cached).await?;
        assert_eq!(status, StatusCode::OK, "a cached transcode needs no permit");
        let (status, _, _) = send(Method::GET, original).await?;
        assert_eq!(status, StatusCode::OK, "the original file needs no permit");

        drop(held);
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn public_route_transcodes_count_against_whoever_they_are_accounted_to()
    -> anyhow::Result<()> {
        use crate::services::transcoding::capacity::try_acquire_for;

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let limit = STATE.config().transcoding.max_concurrent_per_user;
        let held = (0..limit)
            .map(|_| try_acquire_for(&Caller::User("busy-user".to_string())))
            .collect::<Result<Vec<_>, _>>()?;
        let mp3 = || ServeTrackOptions {
            format: Some("mp3".to_string()),
            ..ServeTrackOptions::default()
        };

        let refused = super::track_response(
            &Method::GET,
            &HeaderMap::new(),
            &track_id,
            &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::User(
                "busy-user".to_string(),
            )),
            mp3(),
            crate::services::delivery::DeliveryTarget::Stream,
            false,
        )
        .await
        .expect_err("the caller's allowance is used up")
        .into_response();
        assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);

        let other_client = super::track_response(
            &Method::GET,
            &HeaderMap::new(),
            &track_id,
            &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                ClientAddress::new("10.0.0.9".parse().expect("valid ip")),
            )),
            mp3(),
            crate::services::delivery::DeliveryTarget::Stream,
            false,
        )
        .await
        .map_err(|err| anyhow::anyhow!("stream failed: {err:?}"))?;
        assert_eq!(other_client.status(), StatusCode::OK);
        let _ = axum::body::to_bytes(other_client.into_body(), usize::MAX).await?;

        drop(held);
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_cached_flac_transcode_has_a_complete_streaminfo() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("flac-listener", vec![]).await?;
        let token_query = playback_url_query(
            &track_id,
            &headers,
            "stream_url",
            "format=flac&sample_rate_hz=22050",
        )
        .await?;
        let uri = format!("/{track_id}?{token_query}");

        let (status, _, _) = send(Method::GET, uri.clone()).await?;
        assert_eq!(status, StatusCode::OK);
        let (status, _, flac) = send(Method::GET, uri).await?;
        assert_eq!(status, StatusCode::OK);

        assert_eq!(&flac[..4], b"fLaC");
        assert_eq!(flac[4] & 0x7f, 0, "the first metadata block is STREAMINFO");
        let streaminfo = &flac[8..42];
        let total_samples = (u64::from(streaminfo[13] & 0x0f) << 32)
            | u64::from(u32::from_be_bytes([
                streaminfo[14],
                streaminfo[15],
                streaminfo[16],
                streaminfo[17],
            ]));
        assert!(total_samples > 0, "STREAMINFO carries the sample count");
        assert!(
            streaminfo[18..34].iter().any(|byte| *byte != 0),
            "STREAMINFO carries the audio's MD5"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_source_served_as_it_is_is_validated_by_its_etag() -> anyhow::Result<()> {
        use axum::http::header::{
            CACHE_CONTROL,
            CONTENT_LENGTH,
            CONTENT_RANGE,
            ETAG,
            EXPIRES,
            IF_NONE_MATCH,
            IF_RANGE,
            PRAGMA,
            RANGE,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("etag-listener", vec![]).await?;
        let token_query = playback_url_query(&track_id, &headers, "stream_url", "").await?;
        let uri = format!("/{track_id}?{token_query}");

        let (status, served, body) = send(Method::GET, uri.clone()).await?;
        assert_eq!(status, StatusCode::OK);
        let etag = served[ETAG].to_str()?.to_string();
        assert!(
            etag.len() == 34 && etag.starts_with('"') && etag.ends_with('"'),
            "a strong, opaque tag: {etag}"
        );
        assert_eq!(served[CACHE_CONTROL], "private, no-cache");
        assert!(served.get(PRAGMA).is_none() && served.get(EXPIRES).is_none());
        let (_, again, _) = send(Method::GET, uri.clone()).await?;
        assert_eq!(again[ETAG], etag, "an unchanged source keeps its ETag");
        let (_, head, _) = send(Method::HEAD, uri.clone()).await?;
        assert_eq!(head[ETAG], etag);

        for method in [Method::GET, Method::HEAD] {
            let (status, unchanged, empty) =
                send_with_headers(method.clone(), uri.clone(), &[(IF_NONE_MATCH, &etag)]).await?;
            assert_eq!(status, StatusCode::NOT_MODIFIED, "{method}");
            assert_eq!(unchanged[ETAG], etag, "{method}");
            assert_eq!(unchanged[CACHE_CONTROL], "private, no-cache", "{method}");
            assert!(unchanged.get(CONTENT_LENGTH).is_none(), "{method}");
            assert!(empty.is_empty(), "{method}");
        }
        let (status, _, _) = send_with_headers(
            Method::GET,
            uri.clone(),
            &[(IF_NONE_MATCH, &format!("{etag}junk"))],
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::OK,
            "an If-None-Match that doesn't parse"
        );
        let (status, whole_head, _) =
            send_with_headers(Method::HEAD, uri.clone(), &[(RANGE, "bytes=10-19")]).await?;
        assert_eq!(status, StatusCode::OK, "a HEAD is served no range");
        assert_eq!(whole_head[CONTENT_LENGTH], body.len().to_string());
        let beyond = format!("bytes={}-", body.len() + 10);
        let (status, unsatisfiable, _) =
            send_with_headers(Method::GET, uri.clone(), &[(RANGE, &beyond)]).await?;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(unsatisfiable[CACHE_CONTROL], "no-store");
        assert_eq!(
            unsatisfiable[CONTENT_RANGE],
            format!("bytes */{}", body.len())
        );
        let (status, _, _) = send_with_headers(
            Method::GET,
            uri.clone(),
            &[(IF_NONE_MATCH, &etag), (RANGE, "bytes=10-19")],
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::NOT_MODIFIED,
            "If-None-Match is evaluated before the range"
        );
        let (status, _, partial) = send_with_headers(
            Method::GET,
            uri.clone(),
            &[(IF_NONE_MATCH, "\"other\""), (RANGE, "bytes=10-19")],
        )
        .await?;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(&partial[..], &body[10..20]);

        let (status, resumed, partial) = send_with_headers(
            Method::GET,
            uri.clone(),
            &[(RANGE, "bytes=10-19"), (IF_RANGE, &etag)],
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::PARTIAL_CONTENT,
            "the same version resumes"
        );
        assert_eq!(
            resumed[CONTENT_RANGE],
            format!("bytes 10-19/{}", body.len())
        );
        assert_eq!(resumed[ETAG], etag);
        assert_eq!(&partial[..], &body[10..20]);
        let (status, _, whole) = send_with_headers(
            Method::GET,
            uri.clone(),
            &[(RANGE, "bytes=10-19"), (IF_RANGE, "\"stale\"")],
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::OK,
            "another version sends the whole body"
        );
        assert_eq!(whole, body);

        let (status, _, _) = send_with_headers(
            Method::GET,
            format!("/{track_id}"),
            &[(IF_NONE_MATCH, &etag)],
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "no 304 without authorization"
        );

        append_to_source(&test_dir)?;
        let token_query = playback_url_query(&track_id, &headers, "stream_url", "").await?;
        let (status, changed, _) = send_with_headers(
            Method::GET,
            format!("/{track_id}?{token_query}"),
            &[(IF_NONE_MATCH, &etag)],
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "a changed source is sent again");
        assert_ne!(changed[ETAG], etag);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_source_written_to_while_it_is_sent_is_cut_short() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let path = test_dir.join("integration_track.flac");
        let no_headers = HeaderMap::new();
        let access = crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
            ClientAddress::default(),
        ));
        let serve = || {
            super::track_response(
                &Method::GET,
                &no_headers,
                &track_id,
                &access,
                ServeTrackOptions {
                    metadata: Some(crate::services::delivery::DownloadMetadata::File),
                    ..ServeTrackOptions::default()
                },
                crate::services::delivery::DeliveryTarget::Download,
                false,
            )
        };

        let response = serve()
            .await
            .map_err(|err| anyhow::anyhow!("download failed: {err:?}"))?;
        assert_eq!(response.status(), StatusCode::OK);
        let modified = std::fs::metadata(&path)?.modified()?;
        let served = crate::services::playback_sources::SourceVersion::read(String::new(), &path)?;
        crate::services::playback_sources::tests::past_change_time(
            &test_dir,
            crate::services::playback_sources::tests::changed_ns(&served),
        )?;
        let mut rewritten = std::fs::read(&path)?;
        let last = rewritten.len() - 1;
        rewritten[last] ^= 0xff;
        std::fs::write(&path, &rewritten)?;
        std::fs::File::options()
            .write(true)
            .open(&path)?
            .set_modified(modified)?;
        assert!(
            axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .is_err(),
            "the body ends in an error rather than whole"
        );

        let response = serve()
            .await
            .map_err(|err| anyhow::anyhow!("download failed: {err:?}"))?;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        assert_eq!(
            &body[..],
            &rewritten[..],
            "the file as it now is is sent whole"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_finished_transcode_is_validated_by_the_etag_of_its_encode() -> anyhow::Result<()> {
        use axum::http::header::{
            CACHE_CONTROL,
            ETAG,
            IF_NONE_MATCH,
            IF_RANGE,
            PRAGMA,
            RANGE,
            TRANSFER_ENCODING,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("encode-etag-listener", vec![]).await?;
        let token_query = playback_url_query(
            &track_id,
            &headers,
            "stream_url",
            "format=mp3&bitrate_bps=96000",
        )
        .await?;
        let uri = format!("/{track_id}?{token_query}");
        let unfinished = |served: &HeaderMap| {
            assert!(served.get(ETAG).is_none(), "no ETag while encoding");
            assert_eq!(served[CACHE_CONTROL], NO_STORE_VALUE);
            assert_eq!(served[PRAGMA], "no-cache");
        };

        let (status, head, _) = send(Method::HEAD, uri.clone()).await?;
        assert_eq!(status, StatusCode::OK);
        unfinished(&head);
        let (status, streamed, _) = send(Method::GET, uri.clone()).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(streamed[TRANSFER_ENCODING], "chunked");
        unfinished(&streamed);

        let (status, cached, first) = send(Method::GET, uri.clone()).await?;
        assert_eq!(status, StatusCode::OK);
        let etag = cached[ETAG].to_str()?.to_string();
        assert_eq!(cached[CACHE_CONTROL], "private, no-cache");
        let (_, head, _) = send(Method::HEAD, uri.clone()).await?;
        assert_eq!(head[ETAG], etag);
        let (status, _, _) =
            send_with_headers(Method::GET, uri.clone(), &[(IF_NONE_MATCH, &etag)]).await?;
        assert_eq!(status, StatusCode::NOT_MODIFIED);

        for entry in std::fs::read_dir(&STATE.boot.get().transcode_cache_dir)? {
            std::fs::remove_file(entry?.path())?;
        }
        let (_, streamed, _) = send(Method::GET, uri.clone()).await?;
        unfinished(&streamed);
        let (status, re_encoded, second) = send_with_headers(
            Method::GET,
            uri.clone(),
            &[(RANGE, "bytes=10-19"), (IF_RANGE, &etag)],
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::OK,
            "a resume of the evicted encode gets the whole re-encode"
        );
        assert_ne!(re_encoded[ETAG], etag, "a re-encode is another version");
        assert_eq!(second.len(), first.len());
        let (status, _, _) = send_with_headers(Method::GET, uri, &[(IF_NONE_MATCH, &etag)]).await?;
        assert_eq!(status, StatusCode::OK);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_if_match_naming_no_current_version_fails() -> anyhow::Result<()> {
        use axum::http::header::{
            ETAG,
            IF_MATCH,
            RANGE,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("if-match-listener", vec![]).await?;
        let source_query = playback_url_query(&track_id, &headers, "stream_url", "").await?;
        let source = format!("/{track_id}?{source_query}");
        let stale = "\"another-version\"";

        let (_, served, _) = send(Method::GET, source.clone()).await?;
        let current = served[ETAG].to_str()?.to_string();
        let weak = format!("W/{current}");
        for (method, if_match, answered) in [
            (Method::GET, current.as_str(), StatusCode::OK),
            (Method::GET, "*", StatusCode::OK),
            (Method::GET, stale, StatusCode::PRECONDITION_FAILED),
            (Method::GET, weak.as_str(), StatusCode::PRECONDITION_FAILED),
            (Method::HEAD, stale, StatusCode::PRECONDITION_FAILED),
        ] {
            let (status, _, _) =
                send_with_headers(method.clone(), source.clone(), &[(IF_MATCH, if_match)]).await?;
            assert_eq!(status, answered, "{method} {if_match}");
        }

        let mp3_query = playback_url_query(
            &track_id,
            &headers,
            "stream_url",
            "format=mp3&bitrate_bps=96000",
        )
        .await?;
        let transcode = format!("/{track_id}?{mp3_query}");
        for (if_match, answered) in [
            (stale, StatusCode::PRECONDITION_FAILED),
            ("*", StatusCode::OK),
        ] {
            let (status, _, _) =
                send_with_headers(Method::HEAD, transcode.clone(), &[(IF_MATCH, if_match)]).await?;
            assert_eq!(
                status, answered,
                "HEAD of an unfinished transcode: {if_match}"
            );
        }
        let (status, _, body) = send_with_headers(
            Method::GET,
            transcode.clone(),
            &[(IF_MATCH, stale), (RANGE, "bytes=1000-")],
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::PRECONDITION_FAILED,
            "a stale If-Match fails against the running encode"
        );
        assert!(body.is_empty());
        // Followed to its end, so it is finished.
        send(Method::GET, transcode.clone()).await?;
        let (_, finished, _) = send(Method::HEAD, transcode.clone()).await?;
        let encoded = finished[ETAG].to_str()?.to_string();
        let (status, _, _) = send_with_headers(
            Method::GET,
            transcode,
            &[(IF_MATCH, &encoded), (RANGE, "bytes=1000-")],
        )
        .await?;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn playback_url_describes_what_each_url_delivers() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers =
            create_user_with_permissions("describing-listener", vec![Permission::Download]).await?;

        let original = playback_urls(&track_id, &headers, "").await?;
        let delivery = &original["stream_delivery"];
        assert_eq!(delivery["transcode"], false);
        assert_eq!(delivery["reasons"], serde_json::json!([]));
        assert_eq!(delivery["container"], "flac");
        assert_eq!(delivery["codec"], "flac");
        assert_eq!(delivery["content_type"], "audio/flac");
        assert_eq!(delivery["sample_rate_hz"], 44_100);
        assert_eq!(delivery["bit_depth"], 16);
        assert_eq!(delivery["source"]["container"], "flac");
        assert_eq!(original["download_delivery"]["transcode"], false);

        let capped = playback_urls(&track_id, &headers, "bit_depth=16").await?;
        assert_eq!(
            capped["stream_delivery"]["transcode"], false,
            "a cap the 16-bit source already meets keeps it as it is"
        );

        let mp3 = playback_urls(&track_id, &headers, "format=mp3&bitrate_bps=64000").await?;
        let delivery = &mp3["stream_delivery"];
        assert_eq!(delivery["transcode"], true);
        assert_eq!(
            delivery["reasons"],
            serde_json::json!(["container", "bitrate"])
        );
        assert_eq!(delivery["container"], "mp3");
        assert_eq!(delivery["codec"], "mp3");
        assert_eq!(delivery["content_type"], "audio/mpeg");
        assert_eq!(delivery["bitrate_bps"], 64_000);
        assert_eq!(delivery["bit_depth"], serde_json::Value::Null);
        assert_eq!(delivery["source"]["codec"], "flac");

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    /// The rendition the playlist at the `hls_url` of `urls` resolves.
    async fn minted_hls_rendition(
        urls: &serde_json::Value,
        track_id: &str,
    ) -> anyhow::Result<crate::services::delivery::HlsRendition> {
        use crate::services::{
            auth::media_tokens::validate_media_token,
            delivery::{
                HlsPlaylistOptions,
                TrackAccess,
                resolve_hls,
            },
        };

        let token = urls["hls_url"]
            .as_str()
            .and_then(|url| url.split_once("?media_token="))
            .map(|(_, token)| token)
            .ok_or_else(|| anyhow::anyhow!("hls_url has no token"))?;
        let access = TrackAccess::MediaToken(Box::new(validate_media_token(
            token,
            TrackPurpose::HlsPlaylist,
            track_id,
        )?));
        let options = HlsPlaylistOptions::default().bound_to(&access)?;
        Ok(resolve_hls(track_id, &access, options).await?)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn playback_url_describes_what_its_hls_url_delivers() -> anyhow::Result<()> {
        use crate::services::delivery::describe_hls_output;

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("hls-describing-listener", vec![]).await?;

        for (options, expected) in [
            (
                "",
                serde_json::json!({
                    "transcode": true, "segment_container": "fmp4", "codec": "aac",
                    "bitrate_bps": 192_000, "sample_rate_hz": 44_100, "channels": 1,
                    "bit_depth": null,
                }),
            ),
            (
                "hls_codec=mp3",
                serde_json::json!({
                    "transcode": true, "segment_container": "mpegts", "codec": "mp3",
                    "sample_rate_hz": 44_100, "channels": 1, "bit_depth": null,
                }),
            ),
            (
                "hls_codec=copy",
                serde_json::json!({
                    "transcode": false, "segment_container": "fmp4", "codec": "flac",
                    "sample_rate_hz": 44_100, "channels": 1,
                    "bit_depth": 16,
                }),
            ),
            (
                "hls_codec=opus&bitrate_bps=64000",
                serde_json::json!({
                    "transcode": true, "segment_container": "fmp4", "codec": "opus",
                    "bitrate_bps": 64_000, "sample_rate_hz": 48_000, "channels": 1,
                    "bit_depth": null,
                }),
            ),
        ] {
            let urls = playback_urls(&track_id, &headers, options).await?;
            let described = &urls["hls_delivery"];
            for (field, value) in expected.as_object().expect("an object") {
                assert_eq!(&described[field], value, "{options}: {field}");
            }
            assert_eq!(described["source"]["codec"], "flac", "{options}");
            if described["transcode"] == false {
                assert_eq!(
                    described["bitrate_bps"], described["source"]["bitrate_bps"],
                    "{options}: the source's audio keeps its bitrate"
                );
            }

            let query = urls["hls_url"]
                .as_str()
                .and_then(|url| url.split_once('?'))
                .map(|(_, query)| query.to_string())
                .ok_or_else(|| anyhow::anyhow!("hls_url has no query"))?;
            let rendition = minted_hls_rendition(&urls, &track_id).await?;
            assert_eq!(
                described,
                &serde_json::to_value(describe_hls_output(&rendition.output, &rendition.source)?)?,
                "{options}: the playlist resolves what was described"
            );

            let (status, _, playlist) =
                send(Method::GET, format!("/{track_id}/hls.m3u8?{query}")).await?;
            assert_eq!(status, StatusCode::OK, "{options}");
            let segment = first_hls_segment(&playlist)?;
            let extension = if expected["segment_container"] == "mpegts" {
                ".ts"
            } else {
                ".m4s"
            };
            assert!(segment.ends_with(extension), "{options}: {segment}");
        }

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    /// FLAC and ALAC whose packets last a third of a second or longer, here FLAC of blocks of 32,768
    /// and ALAC of frames of 4,096 at 8 kHz, are encoded again in their own codec rather than
    /// copied, which the playback URL describes as the playlist it leads to resolves it.
    #[tokio::test(flavor = "multi_thread")]
    async fn playback_url_and_playlist_reencode_flac_and_alac_of_long_packets() -> anyhow::Result<()>
    {
        let _guard = runtime_test_lock().await;
        for (name, codec) in [("flac-long-blocks.flac", "flac"), ("alac-8k.m4a", "alac")] {
            let test_dir = initialize_test_runtime().await?;
            let path = test_dir.join(name);
            std::fs::copy(
                crate::services::transcoding::testing::assets().join(name),
                &path,
            )?;
            let track_id = prepare_track_from(&test_dir, path.clone(), path).await?;
            let headers = create_user_with_permissions("long-packet-listener", vec![]).await?;

            let urls = playback_urls(&track_id, &headers, "hls_codec=copy").await?;
            let described = &urls["hls_delivery"];
            assert_eq!(described["transcode"], true, "{name}");
            assert_eq!(described["codec"], codec, "{name}");

            let rendition = minted_hls_rendition(&urls, &track_id).await?;
            assert!(!rendition.output.profile.is_copy, "{name}");
            assert_eq!(rendition.output.profile.codec.as_str(), codec, "{name}");
            let _ = std::fs::remove_dir_all(test_dir);
        }
        Ok(())
    }

    /// A bit depth cap decides an `hls_url` as it decides the playlist it leads to, and the
    /// token fixes it.
    #[tokio::test(flavor = "multi_thread")]
    async fn playback_url_and_playlist_cap_the_bit_depth_alike() -> anyhow::Result<()> {
        use crate::services::delivery::describe_hls_output;
        use lofty::{
            config::WriteOptions,
            prelude::*,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let path = test_dir.join("flac-24-96k.flac");
        std::fs::copy(
            crate::services::transcoding::testing::assets().join("flac-24-96k.flac"),
            &path,
        )?;
        let mut comments = lofty::ogg::tag::VorbisComments::new();
        comments.set_title("Deep".to_string());
        comments.set_artist("Artist".to_string());
        comments.set_album("Album".to_string());
        comments.save_to_path(&path, WriteOptions::default())?;
        let track_id = prepare_track_from(&test_dir, path.clone(), path).await?;
        let headers = create_user_with_permissions("depth-capping-listener", vec![]).await?;

        for (options, transcode, bit_depth) in [
            ("hls_codec=copy", false, 24),
            ("hls_codec=copy&bit_depth=16", true, 16),
        ] {
            let urls = playback_urls(&track_id, &headers, options).await?;
            let described = &urls["hls_delivery"];
            assert_eq!(described["transcode"], transcode, "{options}");
            assert_eq!(described["codec"], "flac", "{options}");
            assert_eq!(described["bit_depth"], bit_depth, "{options}");

            let rendition = minted_hls_rendition(&urls, &track_id).await?;
            assert_eq!(
                described,
                &serde_json::to_value(describe_hls_output(&rendition.output, &rendition.source)?)?,
                "{options}: the playlist resolves what was described"
            );
            let url = urls["hls_url"].as_str().unwrap_or_default();
            let path = url.trim_start_matches("/api/stream");
            let (status, _, _) = send(Method::GET, format!("{path}&bit_depth=24")).await?;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{options}");
        }

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_media_token_serves_only_the_delivery_it_was_issued_for() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("bound-listener", vec![]).await?;
        let mp3_query = playback_url_query(
            &track_id,
            &headers,
            "stream_url",
            "format=mp3&bitrate_bps=96000",
        )
        .await?;

        let (status, headers_out, _) =
            send(Method::GET, format!("/{track_id}?{mp3_query}")).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers_out[axum::http::header::CONTENT_TYPE], "audio/mpeg");

        let (status, _, _) =
            send(Method::GET, format!("/{track_id}?{mp3_query}&format=flac")).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _, _) = send(
            Method::GET,
            format!("/{track_id}?{mp3_query}&start_offset_ms=100"),
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "the start offset stays per request");

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn track_responses_keep_their_length_headers_over_http() -> anyhow::Result<()> {
        use axum::http::header::{
            CONTENT_LENGTH,
            RANGE,
            TRANSFER_ENCODING,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("http-listener", vec![]).await?;
        let token_query = playback_url_query(&track_id, &headers, "stream_url", "").await?;
        let mp3_query = playback_url_query(
            &track_id,
            &headers,
            "stream_url",
            "format=mp3&bitrate_bps=96000",
        )
        .await?;
        let (_, _, file) = send(Method::GET, format!("/{track_id}?{token_query}")).await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}/{track_id}", listener.local_addr()?);
        tokio::spawn(async move { axum::serve(listener, super::stream_routes()).await });
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = reqwest::Client::new();
        let direct = format!("{base}?{token_query}");
        let length = |response: &reqwest::Response| {
            response
                .headers()
                .get(CONTENT_LENGTH)
                .map(|value| value.to_str().unwrap_or_default().to_string())
        };

        let full = client.get(&direct).send().await?;
        assert_eq!(length(&full), Some(file.len().to_string()));
        assert!(full.headers().get(TRANSFER_ENCODING).is_none());
        assert_eq!(full.bytes().await?, file);
        let ranged = client
            .get(&direct)
            .header(RANGE, "bytes=0-9")
            .send()
            .await?;
        assert_eq!(ranged.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(length(&ranged), Some("10".to_string()));
        let head = client.head(&direct).send().await?;
        assert_eq!(length(&head), Some(file.len().to_string()));
        let etag = head.headers()[axum::http::header::ETAG].clone();
        for unchanged in [
            client
                .get(&direct)
                .header(axum::http::header::IF_NONE_MATCH, &etag),
            client
                .head(&direct)
                .header(axum::http::header::IF_NONE_MATCH, &etag),
        ] {
            let unchanged = unchanged.send().await?;
            assert_eq!(unchanged.status(), StatusCode::NOT_MODIFIED);
            assert_eq!(length(&unchanged), None, "a 304 states no length");
            assert!(unchanged.headers().get(TRANSFER_ENCODING).is_none());
        }
        let beyond = format!("bytes={}-", file.len() + 10);
        let unsatisfiable = client.get(&direct).header(RANGE, beyond).send().await?;
        assert_eq!(unsatisfiable.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(length(&unsatisfiable), Some("0".to_string()));
        let transcode_head = client.head(format!("{base}?{mp3_query}")).send().await?;
        assert_eq!(transcode_head.status(), StatusCode::OK);
        assert_eq!(
            length(&transcode_head),
            None,
            "a transcode's length is unknown"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stream_head_answers_like_get_without_a_body() -> anyhow::Result<()> {
        use axum::http::header::{
            ACCEPT_RANGES,
            CONTENT_LENGTH,
            CONTENT_TYPE,
            TRANSFER_ENCODING,
        };

        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("head-listener", vec![]).await?;
        let token_query = playback_url_query(&track_id, &headers, "stream_url", "").await?;
        let uri = |query: &str| format!("/{track_id}?{token_query}{query}");

        let (get_status, get_headers, get_body) = send(Method::GET, uri("")).await?;
        let (head_status, head_headers, head_body) = send(Method::HEAD, uri("")).await?;
        assert_eq!(get_status, StatusCode::OK);
        assert_eq!(head_status, get_status);
        for name in [CONTENT_TYPE, CONTENT_LENGTH, ACCEPT_RANGES] {
            assert_eq!(head_headers.get(&name), get_headers.get(&name), "{name}");
        }
        assert_eq!(
            head_headers[CONTENT_LENGTH].to_str()?,
            get_body.len().to_string()
        );
        assert!(head_body.is_empty());

        let mp3_query = playback_url_query(
            &track_id,
            &headers,
            "stream_url",
            "format=mp3&bitrate_bps=96000",
        )
        .await?;
        let (status, headers, body) =
            send(Method::HEAD, format!("/{track_id}?{mp3_query}")).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[CONTENT_TYPE], "audio/mpeg");
        assert_eq!(headers[ACCEPT_RANGES], "bytes");
        assert_eq!(headers[TRANSFER_ENCODING], "chunked");
        assert!(
            headers.get(CONTENT_LENGTH).is_none(),
            "a transcode's length is unknown, not zero"
        );
        assert!(body.is_empty());

        let (get_status, _, _) = send(Method::GET, uri("&format=mp3&bitrate_bps=0")).await?;
        let (head_status, _, _) = send(Method::HEAD, uri("&format=mp3&bitrate_bps=0")).await?;
        assert_eq!(get_status, StatusCode::BAD_REQUEST);
        assert_eq!(head_status, get_status);

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    fn hls_options() -> crate::services::delivery::HlsPlaylistOptions {
        crate::services::delivery::HlsPlaylistOptions {
            codec: None,
            bitrate_bps: None,
            sample_rate_hz: None,
            channels: None,
            bit_depth: None,
            prefer_vbr: None,
            start_offset_ms: None,
        }
    }

    /// Takes every transcoding permit, one user at a time.
    fn take_all_permits() -> Vec<crate::services::transcoding::capacity::TranscodePermit> {
        let global = STATE.config().transcoding.max_concurrent;
        (0..global)
            .map(|user| {
                crate::services::transcoding::capacity::try_acquire_for(&Caller::User(format!(
                    "holder-{user}"
                )))
                .expect("a permit is free")
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_cancelled_hls_permit_wait_does_not_block_later_requests() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;

        let held = take_all_permits();
        let mut waits = crate::services::transcoding::capacity::PERMIT_WAITS.subscribe();
        let waited = *waits.borrow_and_update();
        let waiting = tokio::spawn({
            let track_id = track_id.clone();
            async move {
                super::serve_hls_playlist_for_track(
                    &Method::GET,
                    &track_id,
                    &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                        ClientAddress::default(),
                    )),
                    hls_options(),
                )
                .await
                .map(|_| ())
            }
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            waits.wait_for(|waits| *waits > waited),
        )
        .await??;
        assert!(!waiting.is_finished(), "the job waits for a permit");
        waiting.abort();
        let _ = waiting.await;
        drop(held);

        let response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::serve_hls_playlist_for_track(
                &Method::GET,
                &track_id,
                &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                    ClientAddress::default(),
                )),
                hls_options(),
            ),
        )
        .await
        .map_err(|_| anyhow::anyhow!("a later request must not wait on the cancelled one"))?
        .map_err(|err| anyhow::anyhow!("playlist failed: {err:?}"))?;
        assert_eq!(response.status(), StatusCode::OK);

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_hls_job_releases_its_permit_once_its_transcode_stops() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;

        super::serve_hls_playlist_for_track(
            &Method::GET,
            &track_id,
            &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                ClientAddress::default(),
            )),
            hls_options(),
        )
        .await
        .map_err(|err| anyhow::anyhow!("playlist failed: {err:?}"))?;
        assert_eq!(
            crate::services::hls::state::hls_registry_counts().await.0,
            1
        );

        let mut progress = {
            let jobs = crate::services::hls::state::HLS_JOBS.read().await;
            let job = jobs.values().next().expect("the job is registered");
            job.progress.subscribe()
        };
        let end = progress
            .wait_for(|progress| {
                progress.state != crate::services::hls::progress::EncodeState::Running
            })
            .await?
            .state;
        assert_eq!(end, crate::services::hls::progress::EncodeState::Finished);
        let global = STATE.config().transcoding.max_concurrent;
        let held = (0..global)
            .map_while(|user| {
                crate::services::transcoding::capacity::try_acquire_for(&Caller::User(format!(
                    "holder-{user}"
                )))
                .ok()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            held.len(),
            global as usize,
            "the finished HLS transcode still holds its permit"
        );
        assert_eq!(
            crate::services::hls::state::hls_registry_counts().await.0,
            1,
            "the job itself lives on to serve its segments"
        );
        drop(held);

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_hls_token_serves_only_the_delivery_it_was_issued_for() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = create_user_with_permissions("bound-hls-listener", vec![]).await?;
        let query = playback_url_query(&track_id, &headers, "hls_url", "").await?;

        let (status, _, _) = send(
            Method::GET,
            format!("/{track_id}/hls.m3u8?{query}&codec=flac"),
        )
        .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        crate::services::hls::state::test_helpers::reset_hls_state_for_test().await;
        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_source_file_is_reported_without_its_path() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        std::fs::remove_file(test_dir.join("integration_track.flac"))?;

        let err = crate::services::delivery::describe_stream(
            &track_id,
            &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                ClientAddress::default(),
            )),
            ServeTrackOptions::default(),
        )
        .await
        .map_err(AppError::from)
        .expect_err("the source file is gone");
        let message = err.to_string();
        assert!(message.starts_with("410"), "{message}");
        assert!(
            !message.contains(&*test_dir.to_string_lossy()),
            "the message must not reveal where the library lives: {message}"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn hls_playlist_head_starts_no_transcode() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let registry_before = crate::services::hls::state::hls_registry_counts().await;

        let response = super::serve_hls_playlist_for_track(
            &Method::HEAD,
            &track_id,
            &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                ClientAddress::default(),
            )),
            crate::services::delivery::HlsPlaylistOptions {
                codec: None,
                bitrate_bps: None,
                sample_rate_hz: None,
                channels: None,
                bit_depth: None,
                prefer_vbr: None,
                start_offset_ms: None,
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("playlist failed: {err:?}"))?;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[axum::http::header::CONTENT_TYPE],
            "application/x-mpegurl"
        );
        assert_eq!(
            crate::services::hls::state::hls_registry_counts().await,
            registry_before,
            "HEAD must not create an HLS job or session"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stream_transcodes_m4a_as_fragmented_mp4() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;

        let response = super::track_response(
            &Method::GET,
            &HeaderMap::new(),
            &track_id,
            &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                ClientAddress::default(),
            )),
            ServeTrackOptions {
                format: Some("m4a".to_string()),
                codec: Some("aac".to_string()),
                ..ServeTrackOptions::default()
            },
            crate::services::delivery::DeliveryTarget::Stream,
            false,
        )
        .await
        .map_err(|err| anyhow::anyhow!("stream failed: {err:?}"))?;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("audio/mp4"),
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        assert!(
            body.windows(4).any(|atom| atom == b"moof"),
            "a streamed m4a must be fragmented"
        );

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }

    /// Whether `response` sends the source file of the track `prepare_streamable_track` made in
    /// `test_dir` as it is, by its length.
    fn sends_the_source(
        response: &axum::http::Response<axum::body::Body>,
        test_dir: &std::path::Path,
    ) -> bool {
        let size = std::fs::metadata(test_dir.join("integration_track.flac"))
            .expect("the track's source")
            .len();
        response
            .headers()
            .get(axum::http::header::CONTENT_LENGTH)
            .is_some_and(|length| *length == size.to_string())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stream_keeps_direct_copy_when_knobs_ask_for_no_downward_change() -> anyhow::Result<()>
    {
        let _guard = runtime_test_lock().await;
        let test_dir = initialize_test_runtime().await?;
        let track_id = prepare_streamable_track(&test_dir).await?;
        let headers = HeaderMap::new();

        // The fixture is 44.1 kHz mono. Asking for exactly that, or for more, asks for no
        // change we are willing to make, so the knobs must not destroy the passthrough.
        for (sample_rate_hz, channels) in [(44_100, 1), (48_000, 2)] {
            let response = super::track_response(
                &Method::GET,
                &headers,
                &track_id,
                &crate::services::delivery::TrackAccess::PublicPluginRoute(Caller::Client(
                    ClientAddress::default(),
                )),
                ServeTrackOptions {
                    format: Some("flac".to_string()),
                    sample_rate_hz: Some(sample_rate_hz),
                    channels: Some(channels),
                    ..ServeTrackOptions::default()
                },
                crate::services::delivery::DeliveryTarget::Stream,
                false,
            )
            .await
            .map_err(|err| anyhow::anyhow!("stream failed: {err:?}"))?;

            assert_eq!(response.status(), StatusCode::OK);
            assert!(
                sends_the_source(&response, &test_dir),
                "sample_rate_hz={sample_rate_hz} channels={channels} asks for no downsample or downmix, so the source must still be served byte-exact"
            );
        }

        let _ = std::fs::remove_dir_all(test_dir);
        Ok(())
    }
}
