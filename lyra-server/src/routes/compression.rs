// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Compresses response bodies for clients that accept it.
//!
//! Compressing a secret along with text someone else chose lets whoever watches the wire guess
//! the secret from the body's size, so an answer that carries one goes out as it is. What HTTP
//! lets a client keep tells them apart, without a list of paths: an answer that makes a secret
//! answers a request other than `GET`, which nothing keeps unless its `Cache-Control` says how,
//! and a `GET` that repeats one says `no-store`. That holds for plugin routes alike.

use axum::{
    Router,
    body::Body,
    extract::Request,
    http::{
        Extensions,
        HeaderMap,
        HeaderValue,
        Method,
        StatusCode,
        Version,
        header::{
            CACHE_CONTROL,
            CONTENT_ENCODING,
            CONTENT_LENGTH,
            CONTENT_TYPE,
            ETAG,
            VARY,
        },
    },
    middleware::{
        from_fn,
        map_response,
    },
    response::Response,
};
use futures::TryStreamExt;
use tower_http::{
    CompressionLevel,
    compression::CompressionLayer,
};

use super::streamed_body::streamed_body;

/// The smallest body worth compressing, in bytes. A smaller one saves a packet at most, which on
/// a fast network takes less time than setting up the encoder.
const MIN_SIZE: u64 = 2048;

/// Marks a response to compress, if its client accepts an encoding.
#[derive(Clone)]
struct Compressible;

pub(crate) fn apply(router: Router) -> Router {
    let compression = CompressionLayer::new()
        .quality(CompressionLevel::Fastest)
        .compress_when(
            |_: StatusCode, _: Version, _: &HeaderMap, extensions: &Extensions| {
                extensions.get::<Compressible>().is_some()
            },
        );
    router
        .layer(from_fn(
            async |request: Request, next: axum::middleware::Next| {
                let method = request.method().clone();
                let mut response = next.run(request).await;
                if is_compressible(&method, &response) {
                    response.extensions_mut().insert(Compressible);
                }
                // What is kept takes the headers of this answer, which doesn't say what it is.
                if response.status() == StatusCode::NOT_MODIFIED
                    && !has_strong_etag(response.headers())
                {
                    response
                        .headers_mut()
                        .append(VARY, HeaderValue::from_static("accept-encoding"));
                }
                response
            },
        ))
        .layer(compression)
        .layer(map_response(async |response: Response| {
            flushed_before_failure(response)
        }))
}

/// A compressed `response` that still sends what it compressed before a failure of its body.
fn flushed_before_failure(response: Response) -> Response {
    let compressed = response.extensions().get::<Compressible>().is_some()
        && response.headers().contains_key(CONTENT_ENCODING);
    if !compressed {
        return response;
    }
    response.map(|body| streamed_body(body.into_data_stream().map_err(std::io::Error::other)))
}

/// Answers with `response` kept out of every cache, and so uncompressed, as it carries a secret.
pub(super) async fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn is_compressible(method: &Method, response: &Response<Body>) -> bool {
    let headers = response.headers();
    is_text(headers)
        && may_be_kept(method, headers)
        && !has_strong_etag(headers)
        && body_size(method, response).is_none_or(|size| size >= MIN_SIZE)
}

/// Whether a client may keep the answer to a `method` request, going by its headers.
fn may_be_kept(method: &Method, headers: &HeaderMap) -> bool {
    let mut directives = headers
        .get_all(CACHE_CONTROL)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','));
    let kept_by_default = method == Method::GET || method == Method::HEAD;
    (kept_by_default || headers.contains_key(CACHE_CONTROL))
        && !directives.any(|directive| directive.trim_ascii().eq_ignore_ascii_case(b"no-store"))
}

/// Whether the body is of a type that compresses well and doesn't wait on events.
fn is_text(headers: &HeaderMap) -> bool {
    let Some(content_type) = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let essence = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    match essence.split_once('/') {
        Some(("text", subtype)) => subtype != "event-stream",
        Some(("application", "json" | "javascript" | "xml")) => true,
        Some((_, subtype)) => subtype.ends_with("+json") || subtype.ends_with("+xml"),
        None => false,
    }
}

/// Whether the response names its exact bytes, which compressing would change.
fn has_strong_etag(headers: &HeaderMap) -> bool {
    headers
        .get(ETAG)
        .is_some_and(|etag| !etag.as_bytes().starts_with(b"W/"))
}

/// The size of the body a `GET` is sent, if known. The answer to a `HEAD` may have lost its body
/// already, so an empty one tells nothing.
fn body_size(method: &Method, response: &Response<Body>) -> Option<u64> {
    let declared = response
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok());
    declared.or_else(|| {
        axum::body::HttpBody::size_hint(response.body())
            .exact()
            .filter(|size| *size > 0 || method != Method::HEAD)
    })
}

#[cfg(test)]
mod tests {
    use std::io::{
        self,
        Read,
    };

    use anyhow::{
        Context,
        Result,
    };
    use axum::{
        body::to_bytes,
        http::header::{
            ACCEPT_ENCODING,
            ACCEPT_RANGES,
            CONTENT_RANGE,
            VARY,
        },
        response::IntoResponse,
        routing::get,
    };
    use bytes::Bytes;
    use tokio::{
        io::{
            AsyncReadExt,
            AsyncWriteExt,
        },
        net::TcpStream,
        sync::mpsc,
        time::timeout,
    };
    use tower::ServiceExt;

    use super::*;
    use crate::routes::listener::tests::{
        BOUND,
        limits,
        start,
    };

    fn text() -> String {
        "a track, an artist and a release; ".repeat(200)
    }

    async fn ask(router: &Router, method: Method, path: &str, accept: Option<&str>) -> Response {
        let mut request = Request::builder().method(method).uri(path);
        if let Some(accept) = accept {
            request = request.header(ACCEPT_ENCODING, accept);
        }
        router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    fn header<'a>(response: &'a Response, name: &str) -> Option<&'a str> {
        response.headers().get(name)?.to_str().ok()
    }

    fn gunzipped(raw: &[u8]) -> io::Result<String> {
        let mut decoded = String::new();
        flate2::read::GzDecoder::new(raw).read_to_string(&mut decoded)?;
        Ok(decoded)
    }

    /// A route answering `GET` and `POST` with `text()` under `headers`.
    fn answering(headers: &[(&'static str, &'static str)]) -> Router {
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            map.append(*name, HeaderValue::from_static(value));
        }
        let answer = move || {
            let headers = map.clone();
            async move { (headers, text().into_bytes()) }
        };
        apply(Router::new().route("/", get(answer.clone()).post(answer)))
    }

    #[tokio::test]
    async fn the_encoding_is_the_one_the_client_prefers() -> Result<()> {
        let router = answering(&[("content-type", "application/json; charset=utf-8")]);
        for (accept, encoding) in [
            (Some("gzip, deflate"), Some("gzip")),
            (Some("gzip, deflate, br, zstd"), Some("zstd")),
            (Some("GZIP"), Some("gzip")),
            (Some("zstd;q=0.5, gzip;q=0.8"), Some("gzip")),
            (Some("zstd;q=0, gzip"), Some("gzip")),
            (Some("gzip;q=0"), None),
            (Some("gzip;q=0.5, identity"), None),
            (Some("br, deflate"), None),
            (Some("identity"), None),
            (Some(""), None),
            (None, None),
        ] {
            let response = ask(&router, Method::GET, "/", accept).await;
            assert_eq!(
                header(&response, "content-encoding"),
                encoding,
                "{accept:?}"
            );
            assert_eq!(header(&response, "vary"), Some("accept-encoding"));
            let length = encoding.is_none().then(|| text().len().to_string());
            assert_eq!(header(&response, "content-length"), length.as_deref());

            let body = to_bytes(response.into_body(), usize::MAX).await?;
            let decoded = match encoding {
                Some("gzip") => gunzipped(&body)?,
                Some(_) => String::from_utf8(zstd::decode_all(&body[..])?)?,
                None => String::from_utf8(body.to_vec())?,
            };
            assert_eq!(decoded, text(), "{accept:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn an_unchanged_answer_still_varies_by_encoding() {
        for (vary, headers) in [
            (Some("accept-encoding"), &[][..]),
            (Some("accept-encoding"), &[("etag", "W/\"1\"")]),
            (None, &[("etag", "\"1\"")]),
        ] {
            let mut map = HeaderMap::new();
            for (name, value) in headers {
                map.append(*name, HeaderValue::from_static(value));
            }
            let answer = move || async move { (StatusCode::NOT_MODIFIED, map) };
            let router = apply(Router::new().route("/", get(answer)));
            let response = ask(&router, Method::GET, "/", Some("gzip")).await;
            assert_eq!(header(&response, "vary"), vary, "{headers:?}");
        }
    }

    #[tokio::test]
    async fn only_text_that_may_change_its_bytes_is_compressed() {
        for (compressed, headers) in [
            (true, &[("content-type", "application/json")][..]),
            (true, &[("content-type", "text/xml; charset=utf-8")]),
            (true, &[("content-type", "text/javascript")]),
            (true, &[("content-type", "image/svg+xml")]),
            (true, &[("content-type", "text/html"), ("etag", "W/\"1\"")]),
            (false, &[("content-type", "text/html"), ("etag", "\"1\"")]),
            (false, &[]),
            (false, &[("content-type", "audio/flac")]),
            (false, &[("content-type", "image/jpeg")]),
            (false, &[("content-type", "application/octet-stream")]),
            (false, &[("content-type", "text/event-stream")]),
            (false, &[("content-type", "application/vnd.apple.mpegurl")]),
            (
                false,
                &[("content-type", "text/css"), ("content-encoding", "br")],
            ),
            (
                false,
                &[
                    ("content-type", "text/plain"),
                    ("content-range", "bytes 0-6799/9000"),
                    ("accept-ranges", "bytes"),
                ],
            ),
        ] {
            let router = answering(headers);
            let response = ask(&router, Method::GET, "/", Some("gzip")).await;
            assert_eq!(
                header(&response, "content-encoding") == Some("gzip"),
                compressed,
                "{headers:?}"
            );
            if headers.iter().any(|(name, _)| *name == "content-range") {
                assert!(response.headers().contains_key(CONTENT_RANGE));
                assert!(response.headers().contains_key(ACCEPT_RANGES));
            }
        }
    }

    #[tokio::test]
    async fn an_answer_a_client_may_not_keep_is_not_compressed() {
        const JSON: (&str, &str) = ("content-type", "application/json");
        for (method, headers, compressed) in [
            (Method::GET, &[JSON][..], true),
            (Method::GET, &[JSON, ("cache-control", "no-cache")], true),
            (Method::GET, &[JSON, ("cache-control", "no-store")], false),
            (
                Method::GET,
                &[JSON, ("cache-control", "private, No-Store")],
                false,
            ),
            (
                Method::GET,
                &[
                    JSON,
                    ("cache-control", "private"),
                    ("cache-control", "no-store"),
                ],
                false,
            ),
            (Method::POST, &[JSON], false),
            (Method::POST, &[JSON, ("cache-control", "no-store")], false),
            (
                Method::POST,
                &[JSON, ("cache-control", "private, no-cache")],
                true,
            ),
        ] {
            let router = answering(headers);
            let response = ask(&router, method.clone(), "/", Some("gzip, zstd")).await;
            assert_eq!(
                header(&response, "content-encoding").is_some(),
                compressed,
                "{method} {headers:?}"
            );
        }
    }

    #[tokio::test]
    async fn plugin_settings_are_not_compressed_or_kept() -> Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        for router in [
            crate::routes::plugins::plugin_routes(),
            crate::routes::plugins::me_plugin_settings_routes(),
        ] {
            for path in ["/settings", "/demo/settings"] {
                let response = ask(&router, Method::GET, path, None).await;
                assert_eq!(header(&response, "cache-control"), Some("no-store"));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_body_under_the_minimum_is_sent_as_it_is() {
        for (size, compressed) in [(MIN_SIZE - 1, false), (MIN_SIZE, true)] {
            let router = apply(Router::new().route(
                "/",
                get(move || async move { "x".repeat(size as usize).into_response() }),
            ));
            let response = ask(&router, Method::GET, "/", Some("gzip")).await;
            assert_eq!(
                header(&response, "content-encoding").is_some(),
                compressed,
                "{size}"
            );
        }
    }

    #[tokio::test]
    async fn a_head_is_answered_with_the_headers_of_its_get() {
        let unread = || {
            Body::from_stream(futures::stream::poll_fn(
                |_| -> std::task::Poll<Option<io::Result<Bytes>>> {
                    panic!("a HEAD reads no body")
                },
            ))
        };
        let router = apply(
            Router::new()
                .route("/large", get(|| async { text() }))
                .route("/small", get(|| async { "small" }))
                .route(
                    "/stream",
                    get(move || async move { ([(CONTENT_TYPE, "text/plain")], unread()) }),
                )
                // As a plugin route answers, its body gone by the time it gets here.
                .route(
                    "/stripped",
                    axum::routing::head(|| async { ([(CONTENT_TYPE, "text/plain")], "") }),
                ),
        );
        for (path, encoding, length) in [
            ("/large", Some("gzip"), None),
            ("/small", None, Some("5")),
            ("/stream", Some("gzip"), None),
            ("/stripped", Some("gzip"), None),
        ] {
            let response = ask(&router, Method::HEAD, path, Some("gzip")).await;
            assert_eq!(header(&response, "content-encoding"), encoding, "{path}");
            assert_eq!(header(&response, "content-length"), length, "{path}");
        }
        let whole = ask(&router, Method::HEAD, "/large", None).await;
        assert_eq!(
            header(&whole, "content-length"),
            Some(text().len().to_string().as_str())
        );
        assert!(whole.headers().contains_key(VARY));
    }

    type Chunk = io::Result<Bytes>;

    /// Asks a server over a socket for a gzip body fed by the returned sender.
    async fn streamed_response() -> Result<(
        mpsc::Sender<Chunk>,
        TcpStream,
        crate::routes::listener::tests::Server,
    )> {
        let (tx, rx) = mpsc::channel::<Chunk>(4);
        let rx = std::sync::Arc::new(std::sync::Mutex::new(Some(rx)));
        let app = apply(Router::new().route(
            "/",
            get(move || async move {
                let mut rx = rx.lock().unwrap().take().expect("one request");
                let body = futures::stream::poll_fn(move |cx| rx.poll_recv(cx));
                ([(CONTENT_TYPE, "text/plain")], streamed_body(body))
            }),
        ));
        let server = start(app, limits()).await;
        let mut socket = TcpStream::connect(server.addr).await?;
        socket
            .write_all(b"GET / HTTP/1.1\r\nhost: test\r\naccept-encoding: gzip\r\nconnection: close\r\n\r\n")
            .await?;
        Ok((tx, socket, server))
    }

    /// What of a chunked gzip response can be read so far.
    fn readable(raw: &[u8]) -> Option<(String, bool)> {
        let head = raw.windows(4).position(|window| window == b"\r\n\r\n")? + 4;
        let mut rest = &raw[head..];
        let mut gzip = Vec::new();
        let mut whole = false;
        while let Some(end) = rest.windows(2).position(|window| window == b"\r\n") {
            let size = usize::from_str_radix(std::str::from_utf8(&rest[..end]).ok()?, 16).ok()?;
            if size == 0 {
                whole = true;
                break;
            }
            let Some(chunk) = rest.get(end + 2..end + 2 + size) else {
                break;
            };
            gzip.extend_from_slice(chunk);
            rest = rest.get(end + 4 + size..).unwrap_or_default();
        }
        let mut decoded = Vec::new();
        // Fails at the end of what has arrived, having decoded all of it.
        let _ = flate2::read::GzDecoder::new(&gzip[..]).read_to_end(&mut decoded);
        Some((String::from_utf8(decoded).ok()?, whole))
    }

    async fn read_until(socket: &mut TcpStream, raw: &mut Vec<u8>, text: &str) -> Result<()> {
        timeout(BOUND, async {
            while readable(raw).is_none_or(|(decoded, _)| decoded != text) {
                anyhow::ensure!(socket.read_buf(raw).await? > 0, "closed before {text:?}");
            }
            Ok(())
        })
        .await
        .with_context(|| format!("{text:?} never arrived"))?
    }

    #[tokio::test]
    async fn each_streamed_chunk_is_sent_without_waiting_for_the_next() -> Result<()> {
        let (tx, mut socket, server) = streamed_response().await?;
        let mut raw = Vec::new();
        tx.send(Ok(Bytes::from_static(b"first, "))).await?;
        read_until(&mut socket, &mut raw, "first, ").await?;
        tx.send(Ok(Bytes::from_static(b"second"))).await?;
        read_until(&mut socket, &mut raw, "first, second").await?;
        drop(tx);
        timeout(BOUND, socket.read_to_end(&mut raw)).await??;
        assert_eq!(readable(&raw), Some(("first, second".to_string(), true)));
        server.stop().await;
        Ok(())
    }

    #[tokio::test]
    async fn a_failing_body_sends_what_came_before_and_never_ends_whole() -> Result<()> {
        let (tx, mut socket, server) = streamed_response().await?;
        tx.send(Ok(Bytes::from_static(b"first"))).await?;
        tx.send(Err(io::Error::other("the body failed"))).await?;
        let mut raw = Vec::new();
        timeout(BOUND, socket.read_to_end(&mut raw)).await??;
        assert_eq!(readable(&raw), Some(("first".to_string(), false)));
        server.stop().await;
        Ok(())
    }

    #[tokio::test]
    async fn a_client_that_leaves_drops_the_body() -> Result<()> {
        let (tx, mut socket, server) = streamed_response().await?;
        let mut raw = Vec::new();
        tx.send(Ok(Bytes::from_static(b"first"))).await?;
        read_until(&mut socket, &mut raw, "first").await?;
        drop(socket);
        timeout(BOUND, tx.closed()).await?;
        server.stop().await;
        Ok(())
    }
}
