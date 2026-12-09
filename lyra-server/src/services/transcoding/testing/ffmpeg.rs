// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Audio read back with FFmpeg's `ffprobe` and `ffmpeg` programs, which fail the test when they
//! are not on `PATH`.

use std::{
    ffi::OsStr,
    path::Path,
    process::Command,
};

use super::{
    Codec,
    Container,
    Decoded,
    Probed,
    Profile,
};

/// Runs one of FFmpeg's programs, failing the test when it is missing or fails.
fn run_tool(program: &str, args: &[&OsStr]) -> Vec<u8> {
    let output = match Command::new(program).args(args).output() {
        Ok(output) => output,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => panic!(
            "the `ffmpeg` feature reads audio back with FFmpeg's `{program}` program, which is \
             not on PATH"
        ),
        Err(error) => panic!("`{program}` could not run: {error}"),
    };
    assert!(
        output.status.success(),
        "`{program} {}` failed: {}",
        args.iter()
            .map(|arg| arg.to_string_lossy())
            .collect::<Vec<_>>()
            .join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

/// The demuxer FFmpeg reads `container` with.
fn demuxer(container: Container) -> &'static str {
    match container {
        Container::Adts => "aac",
        Container::Aiff => "aiff",
        Container::Flac => "flac",
        Container::Mp3 => "mp3",
        Container::Mp4 => "mov",
        Container::MpegTs => "mpegts",
        Container::Ogg => "ogg",
        Container::Wav => "wav",
    }
}

/// `path` as the input of one of FFmpeg's programs, read with the demuxer it detects or with
/// that of `hint`.
fn input_args(path: &Path, hint: Option<Container>) -> Vec<&OsStr> {
    let mut args: Vec<&OsStr> =
        hint.map_or_else(Vec::new, |hint| vec!["-f".as_ref(), demuxer(hint).as_ref()]);
    args.extend(["-i".as_ref(), path.as_os_str()]);
    args
}

fn probe(path: &Path, hint: Option<Container>) -> Probed {
    let stdout = run_tool(
        "ffprobe",
        &[
            &["-v".as_ref(), "error".as_ref()],
            input_args(path, hint).as_slice(),
            &[
                "-select_streams".as_ref(),
                "a:0".as_ref(),
                "-show_entries".as_ref(),
                "format=format_name:stream=codec_name,profile,sample_rate,channels,bits_per_raw_sample,bits_per_sample"
                    .as_ref(),
                "-of".as_ref(),
                "json".as_ref(),
            ],
        ]
        .concat(),
    );
    let json: serde_json::Value = serde_json::from_slice(&stdout).expect("ffprobe writes JSON");
    let stream = &json["streams"][0];
    let number = |value: &serde_json::Value| -> Option<u64> {
        value
            .as_u64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
            .filter(|number| *number > 0)
    };
    let format_name = json["format"]["format_name"]
        .as_str()
        .expect("a format name");
    let codec_name = stream["codec_name"]
        .as_str()
        .unwrap_or_else(|| panic!("{} has no audio stream", path.display()));
    Probed {
        container: match format_name {
            "aac" => Container::Adts,
            "aiff" => Container::Aiff,
            "flac" => Container::Flac,
            "mp3" => Container::Mp3,
            "mov,mp4,m4a,3gp,3g2,mj2" => Container::Mp4,
            "mpegts" => Container::MpegTs,
            "ogg" => Container::Ogg,
            "wav" => Container::Wav,
            other => panic!("{}: FFmpeg reads an unexpected {other}", path.display()),
        },
        codec: match codec_name {
            "aac" => Codec::Aac,
            "alac" => Codec::Alac,
            "flac" => Codec::Flac,
            "mp3" => Codec::Mp3,
            "opus" => Codec::Opus,
            "vorbis" => Codec::Vorbis,
            "pcm_s16be" => Codec::PcmS16Be,
            "pcm_s16le" => Codec::PcmS16Le,
            "pcm_s24le" => Codec::PcmS24Le,
            other => panic!("{}: FFmpeg reads an unexpected {other}", path.display()),
        },
        sample_rate: number(&stream["sample_rate"]).expect("a sample rate") as u32,
        channels: number(&stream["channels"]).expect("a channel count") as usize,
        bits: number(&stream["bits_per_raw_sample"])
            .or_else(|| number(&stream["bits_per_sample"]))
            .map(|bits| bits as u32),
        profile: match stream["profile"].as_str() {
            None => None,
            Some("LC") => Some(Profile::AacLc),
            Some("HE-AAC") => Some(Profile::HeAac),
            Some("HE-AACv2") => Some(Profile::HeAacV2),
            Some(other) => panic!("{}: FFmpeg reads an unexpected {other}", path.display()),
        },
    }
}

pub(super) fn read(path: &Path, hint: Option<Container>) -> (Probed, Decoded) {
    let probed = probe(path, hint);
    // Opus with its reference decoder, which FFmpeg's own strays from.
    let decoder: &[&OsStr] = match probed.codec {
        Codec::Opus => &["-c:a".as_ref(), "libopus".as_ref()],
        _ => &[],
    };
    let stdout = run_tool(
        "ffmpeg",
        &[
            &["-nostdin".as_ref(), "-v".as_ref(), "error".as_ref()],
            decoder,
            input_args(path, hint).as_slice(),
            &[
                "-map".as_ref(),
                "0:a:0".as_ref(),
                "-f".as_ref(),
                "s32le".as_ref(),
                "-c:a".as_ref(),
                "pcm_s32le".as_ref(),
                "-".as_ref(),
            ],
        ]
        .concat(),
    );
    let decoded = Decoded {
        rate: probed.sample_rate,
        channels: probed.channels,
        samples: stdout
            .as_chunks::<4>()
            .0
            .iter()
            .map(|bytes| i32::from_le_bytes(*bytes))
            .collect(),
    };
    (probed, decoded)
}
