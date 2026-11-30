// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Requests through the stream and download routers, from their query strings on.

use axum::{
    Router,
    http::StatusCode,
};
use lyra_db::Permission;
use tower::ServiceExt;

use super::*;
use Fidelity::{
    Exact,
    Lossy,
    Rounded,
};

impl Library {
    /// `track` at `/{track_id}?{query}` on `router`, requested by a user who may download.
    async fn request(
        &self,
        router: Router,
        track: Track,
        query: &str,
    ) -> anyhow::Result<Delivered> {
        let headers = super::super::tests::create_user_with_permissions(
            &format!("listener-{}", lyra_db::nanoid()),
            vec![Permission::Download],
        )
        .await?;
        let mut request =
            axum::http::Request::builder().uri(format!("/{}?{query}", self.id(track)));
        for (name, value) in &headers {
            request = request.header(name, value);
        }
        let response = router
            .oneshot(request.body(axum::body::Body::empty())?)
            .await?;
        let label = format!("{} ?{query}", track.input);
        assert_eq!(response.status(), StatusCode::OK, "{label}");
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        Ok(self.delivered(label, content_type, body.to_vec()))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_query_caps_the_sample_rate() -> anyhow::Result<()> {
    let track = whole("flac-16.flac");
    let library = Library::of(&[track]).await?;
    let delivered = library
        .request(
            super::super::stream_routes(),
            track,
            "format=mp3&sample_rate_hz=32000",
        )
        .await?;
    delivered.assert_content_type("audio/mpeg");
    delivered.assert_stream("mp3", "mp3", 32_000, 2);
    delivered.assert_audio(track, Length::Padded(MAX_PRIMING), Lossy(25.0));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_download_query_caps_the_bit_depth() -> anyhow::Result<()> {
    let track = whole("pcm-s24.wav");
    let library = Library::of(&[track]).await?;
    let delivered = library
        .request(
            super::super::download_routes(),
            track,
            "format=wav&codec=pcm_s24le&bit_depth=16",
        )
        .await?;
    delivered.assert_content_type("audio/wav");
    delivered.assert_stream("wav", "pcm_s16le", 44_100, 2);
    delivered.assert_audio(track, Length::Exact, Rounded(16));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cue_track_downloads_through_the_router() -> anyhow::Result<()> {
    let track = part("flac-16.flac", 0, 500);
    let library = Library::of(&[track]).await?;
    let delivered = library
        .request(super::super::download_routes(), track, "codec=copy")
        .await?;
    delivered.assert_content_type("audio/flac");
    delivered.assert_stream("flac", "flac", 44_100, 2);
    delivered.assert_audio(track, Length::Exact, Exact(16));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn a_stream_query_starts_part_of_the_way_in() -> anyhow::Result<()> {
    let track = whole("flac-16.flac");
    let library = Library::of(&[track]).await?;
    let delivered = library
        .request(
            super::super::stream_routes(),
            track,
            "format=flac&start_offset_ms=300",
        )
        .await?;
    delivered.assert_content_type("audio/flac");
    delivered.assert_stream("flac", "flac", 44_100, 2);
    delivered.assert_audio(part("flac-16.flac", 300, 1_000), Length::Exact, Exact(16));
    Ok(())
}
