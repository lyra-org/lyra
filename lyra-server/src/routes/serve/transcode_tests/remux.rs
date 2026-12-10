// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A source's audio copied as it is into another container than its file's: its packets, each
//! as it is, presenting what the source presents where the container can tell it.

use axum::http::header::{
    CONTENT_LENGTH,
    CONTENT_RANGE,
    ETAG,
    RANGE,
};

use super::*;
use DeliveryTarget::{
    Download,
    Stream,
};

/// What a remux presents of its source's decode.
#[derive(Debug, Clone, Copy)]
enum Presents {
    /// Every frame the source presents, and nothing else.
    Same,
    /// Every frame the source presents, then up to [`MAX_PADDING`] of its last packet's padding,
    /// as a streamed fragmented MP4 file is read.
    Padded,
    /// Every frame its packets decode to: the encoder's delay of up to [`MAX_PRIMING`] frames,
    /// which the container can't leave out, then the source's frames and the padding after.
    Primed,
}

/// Checks that `name` served to `target` with `options` is its packets as they are, in
/// `container`, as `content_type`; and that the remux, once finished, is served again from the
/// cache under the same ETag and length, which differ from the source file's, and in ranges.
async fn check(
    name: &'static str,
    options: ServeTrackOptions,
    target: DeliveryTarget,
    content_type: &str,
    container: Container,
    codec: Codec,
    presents: Presents,
) -> anyhow::Result<()> {
    let track = whole(name);
    let library = Library::of(&[track]).await?;
    let label = format!("{name} {options:?} {target:?}");
    let (status, headers, body) = library
        .answer(
            Method::GET,
            track,
            options.clone(),
            target,
            &HeaderMap::new(),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{label}");
    let source_path = track.input().path();
    assert!(
        body != std::fs::read(&source_path)?,
        "{label}: not the file"
    );
    let delivered = library.delivered(label.clone(), content_type.to_string(), body.clone());
    let path = library.scratch(&format!("remux-{name}"));
    std::fs::write(&path, &body)?;
    assert_eq!(
        headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some(content_type),
        "{label}"
    );
    assert_eq!(
        (delivered.probed.container, delivered.probed.codec),
        (container, codec),
        "{label}"
    );
    assert!(
        packets(&path) == packets(&source_path),
        "{label}: the source's packets as they are"
    );
    let source = decode(&source_path, None);
    let decoded = &delivered.decoded;
    assert_eq!(
        (decoded.rate, decoded.channels),
        (source.rate, source.channels),
        "{label}"
    );
    let frames = source.frames();
    let presented = |lead: usize| {
        decoded.frames() >= lead + frames
            && decoded.samples[lead * decoded.channels..][..frames * decoded.channels]
                == source.samples[..]
    };
    let lead = match presents {
        Presents::Same | Presents::Padded => 0,
        Presents::Primed => (0..=MAX_PRIMING)
            .find(|&lead| presented(lead))
            .unwrap_or_else(|| panic!("{label}: the source's decode after its delay")),
    };
    assert!(presented(lead), "{label}: the source's decode");
    let tail = decoded.frames() - lead - frames;
    match presents {
        Presents::Same => assert_eq!(tail, 0, "{label}: frames past the source's"),
        Presents::Padded | Presents::Primed => {
            assert!(tail <= MAX_PADDING, "{label}: {tail} frames of padding");
        }
    }

    let (_, cached, again) = library
        .answer(
            Method::GET,
            track,
            options.clone(),
            target,
            &HeaderMap::new(),
        )
        .await?;
    assert!(again == body, "{label}: the same remux again");
    assert!(
        cached.contains_key(ETAG),
        "{label}: a finished remux's ETag"
    );
    assert_eq!(
        cached
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some(body.len().to_string().as_str()),
        "{label}"
    );
    let range = HeaderMap::from_iter([(RANGE, "bytes=100-299".parse()?)]);
    let (status, partial_headers, partial) = library
        .answer(Method::GET, track, options.clone(), target, &range)
        .await?;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT, "{label}");
    assert_eq!(
        partial_headers[CONTENT_RANGE],
        format!("bytes 100-299/{}", body.len()).as_str(),
        "{label}"
    );
    assert!(partial == body[100..300], "{label}: the range of the remux");
    assert_eq!(partial_headers.get(ETAG), cached.get(ETAG), "{label}");
    let (_, file_headers, _) = library
        .answer(
            Method::GET,
            track,
            ServeTrackOptions::default(),
            Stream,
            &HeaderMap::new(),
        )
        .await?;
    assert_ne!(file_headers.get(ETAG), cached.get(ETAG), "{label}");
    Ok(())
}

fn codec(codec: &str) -> ServeTrackOptions {
    ServeTrackOptions {
        codec: Some(codec.to_string()),
        ..ServeTrackOptions::default()
    }
}

fn format(format: &str) -> ServeTrackOptions {
    request(format, None)
}

#[tokio::test(flavor = "multi_thread")]
async fn ogg_opus_streams_as_mp4_opus() -> anyhow::Result<()> {
    check(
        "melody.opus",
        codec("m4a/opus"),
        Stream,
        "audio/mp4",
        Container::Mp4,
        Codec::Opus,
        Presents::Padded,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn ogg_opus_downloads_as_mp4_opus() -> anyhow::Result<()> {
    check(
        "melody.opus",
        codec("m4a/opus"),
        Download,
        "audio/mp4",
        Container::Mp4,
        Codec::Opus,
        Presents::Same,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn mp4_opus_streams_as_ogg_opus() -> anyhow::Result<()> {
    check(
        "opus.m4a",
        format("opus"),
        Stream,
        "audio/ogg",
        Container::Ogg,
        Codec::Opus,
        Presents::Same,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn adts_downloads_as_mp4_aac() -> anyhow::Result<()> {
    check(
        "aac.aac",
        codec("m4a/aac"),
        Download,
        "audio/mp4",
        Container::Mp4,
        Codec::Aac,
        Presents::Same,
    )
    .await
}

/// A download of `aac` is MP4, which ADTS is copied into, as an encode of it would be.
#[tokio::test(flavor = "multi_thread")]
async fn adts_downloads_as_aac_in_mp4() -> anyhow::Result<()> {
    check(
        "aac.aac",
        format("aac"),
        Download,
        "audio/mp4",
        Container::Mp4,
        Codec::Aac,
        Presents::Same,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn mp4_aac_streams_as_adts_with_its_delay() -> anyhow::Result<()> {
    check(
        "aac.m4a",
        format("aac"),
        Stream,
        "audio/aac",
        Container::Adts,
        Codec::Aac,
        Presents::Primed,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn flac_downloads_as_ogg_flac() -> anyhow::Result<()> {
    check(
        "flac-16.flac",
        format("ogg"),
        Download,
        "audio/ogg",
        Container::Ogg,
        Codec::Flac,
        Presents::Same,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn ogg_flac_downloads_as_flac() -> anyhow::Result<()> {
    check(
        "flac.ogg",
        format("flac"),
        Download,
        "audio/flac",
        Container::Flac,
        Codec::Flac,
        Presents::Same,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn ogg_flac_streams_as_it_is_in_ogg() -> anyhow::Result<()> {
    let track = whole("flac.ogg");
    let library = Library::of(&[track]).await?;
    let (status, headers, body) = library
        .answer(Method::GET, track, format("ogg"), Stream, &HeaderMap::new())
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[CONTENT_TYPE], "audio/ogg");
    assert!(body == std::fs::read(track.input().path())?, "the file");
    Ok(())
}

/// A remux and an encode of the same format and codec are different files, cached apart.
#[tokio::test(flavor = "multi_thread")]
async fn a_remux_is_cached_apart_from_an_encode_of_its_format() -> anyhow::Result<()> {
    let track = whole("melody.opus");
    let library = Library::of(&[track]).await?;
    let remux = codec("m4a/opus");
    let encode = ServeTrackOptions {
        bitrate_bps: Some(24_000),
        ..remux.clone()
    };
    let mut answers = Vec::new();
    for options in [remux, encode] {
        let (status, _, body) = library
            .answer(
                Method::GET,
                track,
                options.clone(),
                Download,
                &HeaderMap::new(),
            )
            .await?;
        assert_eq!(status, StatusCode::OK, "{options:?}");
        let (_, headers, again) = library
            .answer(Method::GET, track, options, Download, &HeaderMap::new())
            .await?;
        assert!(again == body);
        answers.push((headers.get(ETAG).cloned().expect("an ETag"), body));
    }
    let path = library.scratch("remux-melody-packets");
    std::fs::write(&path, &answers[1].1)?;
    assert!(
        packets(&path) != packets(&track.input().path()),
        "the capped request encodes"
    );
    assert_ne!(answers[0].0, answers[1].0);
    assert!(answers[0].1 != answers[1].1);
    Ok(())
}

/// A source whose packets the format can't hold as they are, here FLAC whose first packet starts
/// before its track does, is re-encoded in its own codec into the format rather than refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_whose_packets_do_not_fit_is_re_encoded_in_its_codec() -> anyhow::Result<()> {
    let name = "flac-edited.m4a";
    let track = whole(name);
    let source_path = assets().join(name);
    let source = decode(&source_path, None);
    let duration_ms = (source.frames() as u64 * 1000).div_ceil(u64::from(source.rate));
    let library = Library::of_file(&assets(), name, name, duration_ms).await?;
    for (options, container, content_type) in [
        (format("flac"), Container::Flac, "audio/flac"),
        (format("ogg"), Container::Ogg, "audio/ogg"),
    ] {
        let label = format!("{name} {options:?}");
        let (status, _, body) = library
            .answer(Method::GET, track, options, Download, &HeaderMap::new())
            .await?;
        assert_eq!(status, StatusCode::OK, "{label}");
        let delivered = library.delivered(label.clone(), content_type.to_string(), body.clone());
        assert_eq!(
            (delivered.probed.container, delivered.probed.codec),
            (container, Codec::Flac),
            "{label}"
        );
        let path = library.scratch(&format!("re-encoded-{}", content_type.replace('/', "-")));
        std::fs::write(&path, &body)?;
        assert!(
            packets(&path) != packets(&source_path),
            "{label}: re-encoded"
        );
        assert!(
            delivered.decoded.samples == source.samples,
            "{label}: the source's decode"
        );
    }
    Ok(())
}
