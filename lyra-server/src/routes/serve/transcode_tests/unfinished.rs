// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Stream requests for a transcode that isn't finished. One asking for a range other than the
//! whole body waits for the encode and is served from the finished file; the others follow the
//! encode as it writes. Either way they get the stream's bytes, but for header fields its muxer
//! rewrites once the encode ends, which a follower may get before.

use std::{
    ops::Range,
    time::Duration,
};

use axum::http::header::{
    ACCEPT_RANGES,
    CONTENT_LENGTH,
    CONTENT_RANGE,
    ETAG,
    IF_MATCH,
    IF_NONE_MATCH,
    RANGE,
    TRANSFER_ENCODING,
};
use futures::StreamExt;

use super::*;
use crate::services::transcoding::testing::{
    GatedInput,
    feed_next_encode,
    gated_input,
    held_from,
    sweep_wav,
};

const FLAC_SOURCE: Track = whole("flac-16.flac");
/// For FLAC output, which a FLAC source's own would be copied into.
const WAV_SOURCE: Track = whole("pcm-s16.wav");

fn ranged(range: &'static str) -> HeaderMap {
    HeaderMap::from_iter([(RANGE, range.parse().expect("a header value"))])
}

/// A field of a header the muxer writes before it knows the stream's length, and rewrites in
/// place once it does: its bytes, and what a reader of the stream as it is written may get there
/// before, when that is known.
struct Rewritten {
    bytes: Range<usize>,
    provisional: Option<&'static [u8]>,
}

/// A stream output: what is asked for, of which source, the container and codec it is probed as,
/// and the fields of a finished file of it that its muxer rewrites.
struct Output {
    format: &'static str,
    codec: Option<&'static str>,
    source: Track,
    container: Container,
    probed_codec: Codec,
    sample_rate: u32,
    rewritten: fn(&[u8]) -> Vec<Rewritten>,
}

const fn output(
    format: &'static str,
    codec: Option<&'static str>,
    container: Container,
    probed_codec: Codec,
) -> Output {
    Output {
        format,
        codec,
        source: FLAC_SOURCE,
        container,
        probed_codec,
        sample_rate: 44_100,
        rewritten: |_| Vec::new(),
    }
}

const OUTPUTS: &[Output] = &[
    output("m4a", None, Container::Mp4, Codec::Aac),
    output("aac", None, Container::Adts, Codec::Aac),
    output("m4a", Some("alac"), Container::Mp4, Codec::Alac),
    output("mp3", None, Container::Mp3, Codec::Mp3),
    Output {
        sample_rate: 48_000,
        ..output("opus", None, Container::Ogg, Codec::Opus)
    },
    output("ogg", Some("vorbis"), Container::Ogg, Codec::Vorbis),
    Output {
        source: WAV_SOURCE,
        rewritten: |_| vec![ogg_flac_first_page()],
        ..output("ogg", Some("flac"), Container::Ogg, Codec::Flac)
    },
    Output {
        rewritten: wav_lengths,
        ..output("wav", None, Container::Wav, Codec::PcmS16Le)
    },
    Output {
        rewritten: aiff_lengths,
        ..output("aiff", None, Container::Aiff, Codec::PcmS16Be)
    },
    Output {
        source: WAV_SOURCE,
        rewritten: |_| vec![streaminfo()],
        ..output("flac", None, Container::Flac, Codec::Flac)
    },
];

const UNKNOWN_LEN: Option<&[u8]> = Some(&[0xff; 4]);
const NO_FRAMES: Option<&[u8]> = Some(&[0; 4]);

/// Where the chunk `id` starts in `file`, a RIFF or IFF file whose chunk sizes are read by `size`.
fn chunk(file: &[u8], id: &[u8; 4], size: fn([u8; 4]) -> u32) -> usize {
    let mut at = 12;
    while &file[at..at + 4] != id {
        let len = size(file[at + 4..at + 8].try_into().expect("a chunk size"));
        at += 8 + len.next_multiple_of(2) as usize;
    }
    at
}

/// The RIFF chunk's length, and the `data` chunk's.
fn wav_lengths(file: &[u8]) -> Vec<Rewritten> {
    let data = chunk(file, b"data", u32::from_le_bytes);
    vec![
        Rewritten {
            bytes: 4..8,
            provisional: UNKNOWN_LEN,
        },
        Rewritten {
            bytes: data + 4..data + 8,
            provisional: UNKNOWN_LEN,
        },
    ]
}

/// The FORM chunk's length, the sample frames `COMM` counts, and the `SSND` chunk's length.
fn aiff_lengths(file: &[u8]) -> Vec<Rewritten> {
    let comm = chunk(file, b"COMM", u32::from_be_bytes);
    let ssnd = chunk(file, b"SSND", u32::from_be_bytes);
    vec![
        Rewritten {
            bytes: 4..8,
            provisional: UNKNOWN_LEN,
        },
        Rewritten {
            bytes: comm + 10..comm + 14,
            provisional: NO_FRAMES,
        },
        Rewritten {
            bytes: ssnd + 4..ssnd + 8,
            provisional: UNKNOWN_LEN,
        },
    ]
}

/// STREAMINFO, after the marker and its block header.
fn streaminfo() -> Rewritten {
    Rewritten {
        bytes: 8..42,
        provisional: None,
    }
}

/// The first page: its header, one lacing value, and the mapping's first packet, which holds
/// STREAMINFO.
fn ogg_flac_first_page() -> Rewritten {
    Rewritten {
        bytes: 0..79,
        provisional: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_bytes_of_a_cold_transcode_come_with_its_length() -> anyhow::Result<()> {
    let library = Library::of(&[FLAC_SOURCE, WAV_SOURCE]).await?;
    for output in OUTPUTS {
        let options = || request(output.format, output.codec);
        let label = format!("{} {:?}", output.format, output.codec);

        let (status, partial_headers, partial) = library
            .answer(
                Method::GET,
                output.source,
                options(),
                DeliveryTarget::Stream,
                &ranged("bytes=0-1"),
            )
            .await?;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT, "{label}");
        assert_eq!(partial_headers[ACCEPT_RANGES], "bytes", "{label}");
        assert_eq!(partial_headers[CONTENT_LENGTH], "2", "{label}");
        assert!(partial_headers.get(TRANSFER_ENCODING).is_none(), "{label}");

        let (status, whole_headers, body) = library
            .answer(
                Method::GET,
                output.source,
                options(),
                DeliveryTarget::Stream,
                &HeaderMap::new(),
            )
            .await?;
        assert_eq!(status, StatusCode::OK, "{label}: served from the cache");
        assert_eq!(
            partial_headers[CONTENT_RANGE],
            format!("bytes 0-1/{}", body.len()),
            "{label}"
        );
        assert_eq!(whole_headers[CONTENT_LENGTH], body.len().to_string());
        assert_eq!(
            whole_headers[ETAG], partial_headers[ETAG],
            "{label}: one encode"
        );
        assert_eq!(partial, body[..2], "{label}");

        if output.container == Container::Mp4 {
            assert!(
                body.windows(4).any(|window| window == b"moof"),
                "{label}: the stream's fragmented MP4, not a download's"
            );
        }
        let content_type = whole_headers[CONTENT_TYPE].to_str()?.to_string();
        let delivered = library.delivered(label.clone(), content_type, body);
        delivered.assert_stream(output.container, output.probed_codec, output.sample_rate, 2);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_for_the_whole_of_a_cold_transcode_follows_its_encode() -> anyhow::Result<()> {
    let library = Library::of(&[FLAC_SOURCE]).await?;
    for request_headers in [HeaderMap::new(), ranged("bytes=0-")] {
        let (status, headers, body) = library
            .answer(
                Method::GET,
                FLAC_SOURCE,
                request("mp3", None),
                DeliveryTarget::Stream,
                &request_headers,
            )
            .await?;
        let label = format!("{request_headers:?}");
        assert_eq!(status, StatusCode::OK, "{label}");
        assert_eq!(headers[TRANSFER_ENCODING], "chunked", "{label}");
        assert_eq!(headers[ACCEPT_RANGES], "bytes", "{label}");
        assert!(headers.get(CONTENT_LENGTH).is_none(), "{label}");
        assert!(headers.get(ETAG).is_none(), "{label}");
        library
            .delivered(label, "audio/mpeg".to_string(), body)
            .assert_stream(Container::Mp3, Codec::Mp3, 44_100, 2);
        library.evict_transcodes();
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_for_an_unfinished_transcode_neither_starts_nor_waits_for_it() -> anyhow::Result<()>
{
    let library = Library::of(&[FLAC_SOURCE]).await?;
    for request_headers in [HeaderMap::new(), ranged("bytes=0-1")] {
        let (status, headers, body) = library
            .answer(
                Method::HEAD,
                FLAC_SOURCE,
                request("mp3", None),
                DeliveryTarget::Stream,
                &request_headers,
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[TRANSFER_ENCODING], "chunked");
        assert_eq!(headers[ACCEPT_RANGES], "bytes");
        assert!(headers.get(CONTENT_LENGTH).is_none());
        assert!(body.is_empty());
    }
    assert!(
        std::fs::read_dir(&STATE.boot.get().transcode_cache_dir)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(true),
        "no encode started"
    );
    Ok(())
}

/// How much of a held encode a follower reads before it is let go, past every field rewritten.
const READ_WHILE_HELD: usize = 16 * 1024;

/// A sweep fed to an encode in place of `track`'s file, held after enough for an encode to
/// write past [`READ_WHILE_HELD`] of any output.
fn hold_next_encode(library: &Library, track: Track, name: &str) -> GatedInput {
    let (_, wav) = sweep_wav(20);
    let input = gated_input(&library.scratch(name), wav, held_from(10));
    feed_next_encode(&assets().join(track.input), &input);
    input
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_encode_differs_from_its_file_only_in_header_fields_it_rewrites()
-> anyhow::Result<()> {
    let library = Library::of(&[FLAC_SOURCE, WAV_SOURCE]).await?;
    let unranged = HeaderMap::new();
    for (at, output) in OUTPUTS.iter().enumerate() {
        let label = format!("{} {:?}", output.format, output.codec);
        let options = || request(output.format, output.codec);
        let mut input = hold_next_encode(&library, output.source, &format!("fed-{at}.wav"));
        let response = library
            .respond(
                Method::GET,
                output.source,
                options(),
                DeliveryTarget::Stream,
                &unranged,
            )
            .await?;
        assert_eq!(response.headers()[TRANSFER_ENCODING], "chunked", "{label}");
        let mut stream = response.into_body().into_data_stream();
        let mut followed = Vec::new();
        tokio::time::timeout(Duration::from_secs(60), async {
            while followed.len() < READ_WHILE_HELD {
                let chunk = stream.next().await.expect("more of the held encode");
                followed.extend_from_slice(&chunk?);
            }
            input.release();
            while let Some(chunk) = stream.next().await {
                followed.extend_from_slice(&chunk?);
            }
            anyhow::Ok(())
        })
        .await??;

        let (status, finished_headers, finished) = library
            .answer(
                Method::GET,
                output.source,
                options(),
                DeliveryTarget::Stream,
                &unranged,
            )
            .await?;
        assert_eq!(status, StatusCode::OK, "{label}");
        assert_eq!(
            finished_headers[CONTENT_LENGTH],
            finished.len().to_string(),
            "{label}: the followed encode's file"
        );

        let fields = (output.rewritten)(&finished);
        assert_eq!(followed.len(), finished.len(), "{label}");
        for (offset, (sent, kept)) in followed.iter().zip(&finished).enumerate() {
            if sent != kept {
                assert!(
                    fields.iter().any(|field| field.bytes.contains(&offset)),
                    "{label}: byte {offset} differs outside the rewritten fields"
                );
            }
        }
        for field in &fields {
            assert!(
                field.bytes.end <= READ_WHILE_HELD,
                "{label}: {:?}",
                field.bytes
            );
            let sent = &followed[field.bytes.clone()];
            assert_ne!(
                sent,
                &finished[field.bytes.clone()],
                "{label}: {:?} was read before it was rewritten",
                field.bytes
            );
            if let Some(provisional) = field.provisional {
                assert_eq!(sent, provisional, "{label}: {:?}", field.bytes);
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conditional_request_for_a_running_encode_is_answered_as_its_file_is()
-> anyhow::Result<()> {
    let library = Library::of(&[FLAC_SOURCE]).await?;
    for (at, (precondition, value, answered, follows)) in [
        (IF_NONE_MATCH, "\"another-encode\"", StatusCode::OK, true),
        (IF_NONE_MATCH, "*", StatusCode::NOT_MODIFIED, false),
        (IF_MATCH, "*", StatusCode::OK, false),
    ]
    .into_iter()
    .enumerate()
    {
        let label = format!("{precondition}: {value}");
        let mut input = hold_next_encode(&library, FLAC_SOURCE, &format!("fed-{at}.wav"));
        let conditional = HeaderMap::from_iter([(precondition, value.parse()?)]);
        let (response, ()) = tokio::join!(
            library.answer(
                Method::GET,
                FLAC_SOURCE,
                request("mp3", None),
                DeliveryTarget::Stream,
                &conditional,
            ),
            async {
                // The request started the encode, so it reads it once its FIFO is opened.
                input.opened().await;
                input.release();
            }
        );
        let (status, headers, _) = response?;
        assert_eq!(status, answered, "{label}");
        assert_eq!(headers.contains_key(TRANSFER_ENCODING), follows, "{label}");
        assert_eq!(headers.contains_key(ETAG), !follows, "{label}");
        library.evict_transcodes();
    }

    // Answered while the encode is held, so without waiting for it.
    let _input = hold_next_encode(&library, FLAC_SOURCE, "fed-stale.wav");
    let stale = HeaderMap::from_iter([(IF_MATCH, "\"another-encode\"".parse()?)]);
    let (status, _, body) = tokio::time::timeout(
        Duration::from_secs(60),
        library.answer(
            Method::GET,
            FLAC_SOURCE,
            request("mp3", None),
            DeliveryTarget::Stream,
            &stale,
        ),
    )
    .await??;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);
    assert!(body.is_empty());
    Ok(())
}
