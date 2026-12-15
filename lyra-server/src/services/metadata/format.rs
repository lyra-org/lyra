// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A source file's container, codec and audio properties, from what lofty read in its contents.

use std::path::Path;

use lofty::{
    ape::ApeProperties,
    file::FileType,
    iff::{
        aiff::{
            AiffCompressionType,
            AiffProperties,
        },
        wav::{
            WavFormat,
            WavProperties,
        },
    },
    mp4::{
        Mp4Codec,
        Mp4Properties,
    },
    mpeg::{
        Layer,
        MpegProperties,
    },
    musepack::MpcProperties,
    properties::FileProperties,
};

use lyra_db::track_sources::{
    SourceCodec,
    SourceContainer,
    SourceFormat,
};
use lyra_transcode::ProbedCodec;

fn format(container: SourceContainer, codec: Option<SourceCodec>) -> SourceFormat {
    SourceFormat {
        container: Some(container),
        codec,
        ..SourceFormat::default()
    }
}

/// Adds the audio properties and length every file type reports to a format read from its type.
/// The bitrate is the audio stream's, or the whole file's when the type leaves the stream's
/// unknown, as an Ogg Vorbis header without a nominal bitrate does.
pub(super) fn with_properties(format: SourceFormat, properties: &FileProperties) -> SourceFormat {
    SourceFormat {
        file_duration_ms: u64::try_from(properties.duration().as_millis())
            .ok()
            .filter(|&ms| ms > 0),
        sample_rate_hz: properties.sample_rate().filter(|&v| v > 0),
        channel_count: properties.channels().filter(|&v| v > 0).map(u32::from),
        bit_depth: properties.bit_depth().filter(|&v| v > 0).map(u32::from),
        bitrate_bps: properties
            .audio_bitrate()
            .filter(|&v| v > 0)
            .or_else(|| properties.overall_bitrate().filter(|&v| v > 0))
            .and_then(|kbps| kbps.checked_mul(1_000)),
        ..format
    }
}

/// The format of a file type whose codec the type alone settles. Types that carry several codecs
/// get only their container; read their properties with the functions below instead.
pub(super) fn of_file_type(file_type: FileType) -> SourceFormat {
    match file_type {
        FileType::Aac => format(SourceContainer::Aac, Some(SourceCodec::Aac)),
        FileType::Aiff => format(SourceContainer::Aiff, None),
        FileType::Ape => format(SourceContainer::Ape, Some(SourceCodec::Ape)),
        FileType::Flac => format(SourceContainer::Flac, Some(SourceCodec::Flac)),
        FileType::Mpeg => format(SourceContainer::Mp3, None),
        FileType::Mp4 => format(SourceContainer::M4a, None),
        FileType::Mpc => format(SourceContainer::Mpc, None),
        FileType::OggFlac => format(SourceContainer::Ogg, Some(SourceCodec::Flac)),
        FileType::Opus => format(SourceContainer::Ogg, Some(SourceCodec::Opus)),
        FileType::Vorbis => format(SourceContainer::Ogg, Some(SourceCodec::Vorbis)),
        FileType::Speex => format(SourceContainer::Ogg, Some(SourceCodec::Speex)),
        FileType::Wav => format(SourceContainer::Wav, None),
        FileType::WavPack => format(SourceContainer::WavPack, Some(SourceCodec::WavPack)),
        _ => SourceFormat::default(),
    }
}

pub(super) fn of_mp4(properties: &Mp4Properties) -> SourceFormat {
    let codec = properties.codec().and_then(|codec| match codec {
        Mp4Codec::AAC => Some(SourceCodec::Aac),
        Mp4Codec::ALAC => Some(SourceCodec::Alac),
        Mp4Codec::MP3 => Some(SourceCodec::Mp3),
        Mp4Codec::FLAC => Some(SourceCodec::Flac),
        _ => None,
    });
    format(SourceContainer::M4a, codec)
}

/// Reads by opening the audio what lofty can't tell of it: HE-AAC, whose SBR and parametric
/// stereo it doesn't read, giving its AAC LC's rate and channels instead of those it decodes to;
/// AAC whose channels a program config element in the stream gives, which it doesn't read either;
/// and Opus in MP4, whose sample entry it skips. Audio the transcoder can't read keeps what lofty
/// read, and a file it fails to read for a passing reason fails the read.
pub(super) fn with_decoded_codec(
    format: SourceFormat,
    path: &Path,
) -> anyhow::Result<SourceFormat> {
    let unknown_in_mp4 = format.container == Some(SourceContainer::M4a) && format.codec.is_none();
    if format.codec != Some(SourceCodec::Aac) && !unknown_in_mp4 {
        return Ok(format);
    }
    match lyra_transcode::probe_audio(path) {
        Ok(audio) => Ok(match audio.codec {
            ProbedCodec::HeAac => SourceFormat {
                codec: Some(SourceCodec::HeAac),
                sample_rate_hz: Some(audio.sample_rate_hz),
                channel_count: Some(audio.channels),
                ..format
            },
            ProbedCodec::Aac => SourceFormat {
                sample_rate_hz: format.sample_rate_hz.or(Some(audio.sample_rate_hz)),
                channel_count: format.channel_count.or(Some(audio.channels)),
                ..format
            },
            ProbedCodec::Opus if unknown_in_mp4 => SourceFormat {
                codec: Some(SourceCodec::Opus),
                ..format
            },
            _ => format,
        }),
        Err(lyra_transcode::Error::ReadInput(error)) if super::transient(&error) => {
            Err(anyhow::Error::new(error).context("failed to read the audio for its codec"))
        }
        Err(_) => Ok(format),
    }
}

pub(super) fn of_mpeg(properties: &MpegProperties) -> SourceFormat {
    let codec = match properties.layer() {
        Layer::Layer1 => SourceCodec::Mp1,
        Layer::Layer2 => SourceCodec::Mp2,
        Layer::Layer3 => SourceCodec::Mp3,
    };
    format(SourceContainer::Mp3, Some(codec))
}

pub(super) fn of_wav(properties: &WavProperties) -> SourceFormat {
    let codec = match (properties.format(), properties.bit_depth()) {
        (WavFormat::PCM, 8) => Some(SourceCodec::PcmU8),
        (WavFormat::PCM, 16) => Some(SourceCodec::PcmS16Le),
        (WavFormat::PCM, 24) => Some(SourceCodec::PcmS24Le),
        (WavFormat::PCM, 32) => Some(SourceCodec::PcmS32Le),
        (WavFormat::IEEE_FLOAT, 32) => Some(SourceCodec::PcmF32Le),
        (WavFormat::IEEE_FLOAT, 64) => Some(SourceCodec::PcmF64Le),
        _ => None,
    };
    format(SourceContainer::Wav, codec)
}

pub(super) fn of_aiff(properties: &AiffProperties) -> SourceFormat {
    let little_endian = match properties.compression_type() {
        None | Some(AiffCompressionType::None) => false,
        Some(AiffCompressionType::sowt) => true,
        Some(_) => return format(SourceContainer::Aiff, None),
    };
    let codec = match (properties.sample_size(), little_endian) {
        (8, _) => Some(SourceCodec::PcmS8),
        (16, false) => Some(SourceCodec::PcmS16Be),
        (16, true) => Some(SourceCodec::PcmS16Le),
        (24, false) => Some(SourceCodec::PcmS24Be),
        (24, true) => Some(SourceCodec::PcmS24Le),
        (32, false) => Some(SourceCodec::PcmS32Be),
        (32, true) => Some(SourceCodec::PcmS32Le),
        _ => None,
    };
    format(SourceContainer::Aiff, codec)
}

pub(super) fn of_ape(properties: &ApeProperties) -> SourceFormat {
    SourceFormat {
        codec_version: Some(properties.version().into()),
        ..format(SourceContainer::Ape, Some(SourceCodec::Ape))
    }
}

pub(super) fn of_mpc(properties: &MpcProperties) -> SourceFormat {
    let codec = match properties {
        MpcProperties::Sv8(_) => Some(SourceCodec::Musepack8),
        MpcProperties::Sv7(_) => Some(SourceCodec::Musepack7),
        MpcProperties::Sv4to6(_) => None,
    };
    format(SourceContainer::Mpc, codec)
}

#[cfg(test)]
mod tests {
    use std::path::{
        Path,
        PathBuf,
    };

    use crate::services::metadata::read_source_format;
    use lyra_db::track_sources::{
        SourceCodec,
        SourceContainer,
        SourceFormat,
    };

    fn asset(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/assets/metadata")
            .join(name)
    }

    fn wav(format_tag: u16, bits: u16) -> Vec<u8> {
        wav_of_frames(format_tag, bits, 64)
    }

    fn wav_of_frames(format_tag: u16, bits: u16, frames: usize) -> Vec<u8> {
        let channels = 2u16;
        let rate = 44_100u32;
        let block_align = channels * bits / 8;
        let data = vec![0u8; block_align as usize * frames];
        let mut fmt = Vec::new();
        fmt.extend(format_tag.to_le_bytes());
        fmt.extend(channels.to_le_bytes());
        fmt.extend(rate.to_le_bytes());
        fmt.extend((rate * u32::from(block_align)).to_le_bytes());
        fmt.extend(block_align.to_le_bytes());
        fmt.extend(bits.to_le_bytes());
        let mut body = b"WAVE".to_vec();
        body.extend(b"fmt ");
        body.extend((fmt.len() as u32).to_le_bytes());
        body.extend(fmt);
        body.extend(b"data");
        body.extend((data.len() as u32).to_le_bytes());
        body.extend(data);
        let mut file = b"RIFF".to_vec();
        file.extend((body.len() as u32).to_le_bytes());
        file.extend(body);
        file
    }

    fn aiff(bits: u16) -> Vec<u8> {
        let channels = 2u16;
        let frames = 64u32;
        let mut comm = Vec::new();
        comm.extend(channels.to_be_bytes());
        comm.extend(frames.to_be_bytes());
        comm.extend(bits.to_be_bytes());
        // 44100 as an 80-bit IEEE 754 extended float.
        comm.extend([0x40, 0x0E, 0xAC, 0x44, 0, 0, 0, 0, 0, 0]);
        let data = vec![0u8; (frames * u32::from(channels * bits / 8)) as usize];
        let mut body = b"AIFF".to_vec();
        body.extend(b"COMM");
        body.extend((comm.len() as u32).to_be_bytes());
        body.extend(comm);
        body.extend(b"SSND");
        body.extend((data.len() as u32 + 8).to_be_bytes());
        body.extend([0u8; 8]);
        body.extend(data);
        let mut file = b"FORM".to_vec();
        file.extend((body.len() as u32).to_be_bytes());
        file.extend(body);
        file
    }

    fn read_written(name: &str, bytes: &[u8]) -> anyhow::Result<SourceFormat> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(name);
        std::fs::write(&path, bytes)?;
        read_source_format(&path)
    }

    fn container_and_codec(format: SourceFormat) -> (Option<SourceContainer>, Option<SourceCodec>) {
        (format.container, format.codec)
    }

    fn expect(
        container: SourceContainer,
        codec: SourceCodec,
    ) -> (Option<SourceContainer>, Option<SourceCodec>) {
        (Some(container), Some(codec))
    }

    #[test]
    fn reads_format_from_contents() -> anyhow::Result<()> {
        assert_eq!(
            container_and_codec(read_source_format(&asset("integration_track.flac"))?),
            expect(SourceContainer::Flac, SourceCodec::Flac)
        );
        assert_eq!(
            container_and_codec(read_source_format(&asset("integration_track.opus"))?),
            expect(SourceContainer::Ogg, SourceCodec::Opus)
        );
        Ok(())
    }

    #[test]
    fn ignores_the_extension() -> anyhow::Result<()> {
        let bytes = std::fs::read(asset("integration_track.opus"))?;
        assert_eq!(
            container_and_codec(read_written("mislabeled.mp3", &bytes)?),
            expect(SourceContainer::Ogg, SourceCodec::Opus)
        );
        Ok(())
    }

    #[test]
    fn reads_aac_as_it_decodes() -> anyhow::Result<()> {
        let transcoding = crate::services::transcoding::testing::assets();
        for (name, container, codec) in [
            ("aac.aac", SourceContainer::Aac, SourceCodec::Aac),
            ("aac.m4a", SourceContainer::M4a, SourceCodec::Aac),
            ("he-aac.aac", SourceContainer::Aac, SourceCodec::HeAac),
            ("he-aac.m4a", SourceContainer::M4a, SourceCodec::HeAac),
            ("he-aac-v2.aac", SourceContainer::Aac, SourceCodec::HeAac),
            ("he-aac-v2.m4a", SourceContainer::M4a, SourceCodec::HeAac),
        ] {
            let format = read_source_format(&transcoding.join(name))?;
            assert_eq!(
                container_and_codec(format),
                expect(container, codec),
                "{name}"
            );
            // As it decodes, SBR doubling its rate and parametric stereo making stereo of mono.
            assert_eq!(
                (format.sample_rate_hz, format.channel_count),
                (Some(44_100), Some(2)),
                "{name}"
            );
        }
        // Channels a program config element gives, which only the decoder reads.
        for (name, rate, channels) in [("aac-pce.aac", 44_100, 2), ("aac-51-pce.aac", 48_000, 6)] {
            let format = read_source_format(&transcoding.join(name))?;
            assert_eq!(
                container_and_codec(format),
                expect(SourceContainer::Aac, SourceCodec::Aac),
                "{name}"
            );
            assert_eq!(
                (format.sample_rate_hz, format.channel_count),
                (Some(rate), Some(channels)),
                "{name}"
            );
        }
        Ok(())
    }

    #[test]
    fn reads_opus_in_mp4_by_the_audio() -> anyhow::Result<()> {
        let transcoding = crate::services::transcoding::testing::assets();
        for (name, channels) in [("opus.m4a", 2), ("opus-51.m4a", 6)] {
            let format = read_source_format(&transcoding.join(name))?;
            assert_eq!(
                container_and_codec(format),
                expect(SourceContainer::M4a, SourceCodec::Opus),
                "{name}"
            );
            assert_eq!(
                (format.sample_rate_hz, format.channel_count),
                (Some(48_000), Some(channels)),
                "{name}"
            );
            assert!(format.bitrate_bps.is_some(), "{name}: {format:?}");
        }
        Ok(())
    }

    #[test]
    fn a_file_that_fails_to_read_for_now_keeps_its_codec_unread() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let aac = SourceFormat {
            codec: Some(SourceCodec::Aac),
            ..Default::default()
        };

        let error = super::with_decoded_codec(aac, &dir.path().join("gone.m4a"))
            .expect_err("a file gone before it is decoded fails the read");
        assert!(super::super::ReadError::from(&error).transient);

        let damaged = dir.path().join("damaged.aac");
        std::fs::write(&damaged, b"not audio")?;
        assert_eq!(super::with_decoded_codec(aac, &damaged)?, aac);
        Ok(())
    }

    #[test]
    fn reads_audio_properties() -> anyhow::Result<()> {
        let flac = read_source_format(&asset("integration_track.flac"))?;
        assert_eq!(flac.sample_rate_hz, Some(44_100));
        assert_eq!(flac.channel_count, Some(1));
        assert_eq!(flac.bit_depth, Some(16));
        assert!(flac.bitrate_bps.is_some_and(|bps| bps > 0));

        let wav = read_written("a.wav", &wav(1, 24))?;
        assert_eq!(wav.sample_rate_hz, Some(44_100));
        assert_eq!(wav.channel_count, Some(2));
        assert_eq!(wav.bit_depth, Some(24));
        assert!(wav.bitrate_bps.is_some_and(|bps| bps > 0));
        Ok(())
    }

    #[test]
    fn reads_the_file_length() -> anyhow::Result<()> {
        use lofty::prelude::*;

        let flac = asset("integration_track.flac");
        let length = lofty::read_from_path(&flac)?.properties().duration();
        assert!(length.as_millis() > 0);
        assert_eq!(
            read_source_format(&flac)?.file_duration_ms,
            Some(length.as_millis() as u64)
        );

        let two_seconds = read_written("a.wav", &wav_of_frames(1, 16, 88_200))?;
        assert_eq!(two_seconds.file_duration_ms, Some(2_000));
        Ok(())
    }

    #[test]
    fn the_bitrate_leaves_out_embedded_artwork() -> anyhow::Result<()> {
        use lofty::{
            config::WriteOptions,
            picture::{
                MimeType,
                Picture,
                PictureType,
            },
            prelude::*,
        };

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("covered.flac");
        std::fs::copy(asset("integration_track.flac"), &path)?;
        let bare = read_source_format(&path)?.bitrate_bps;
        assert!(bare.is_some_and(|bps| bps > 0));

        let mut file = lofty::read_from_path(&path)?;
        let tag = file
            .primary_tag_mut()
            .ok_or_else(|| anyhow::anyhow!("fixture has no primary tag"))?;
        tag.push_picture(
            Picture::unchecked(vec![0; 1 << 20])
                .pic_type(PictureType::CoverFront)
                .mime_type(MimeType::Png)
                .build(),
        );
        tag.save_to_path(&path, WriteOptions::default())?;
        assert!(std::fs::metadata(&path)?.len() > 1 << 20);

        assert_eq!(read_source_format(&path)?.bitrate_bps, bare);
        Ok(())
    }

    #[test]
    fn reads_pcm_layout_from_wav_and_aiff() -> anyhow::Result<()> {
        assert_eq!(
            container_and_codec(read_written("a.wav", &wav(1, 16))?),
            expect(SourceContainer::Wav, SourceCodec::PcmS16Le)
        );
        assert_eq!(
            container_and_codec(read_written("b.wav", &wav(1, 24))?),
            expect(SourceContainer::Wav, SourceCodec::PcmS24Le)
        );
        assert_eq!(
            container_and_codec(read_written("c.wav", &wav(3, 32))?),
            expect(SourceContainer::Wav, SourceCodec::PcmF32Le)
        );
        assert_eq!(
            container_and_codec(read_written("d.aiff", &aiff(16))?),
            expect(SourceContainer::Aiff, SourceCodec::PcmS16Be)
        );
        assert_eq!(
            container_and_codec(read_written("e.aiff", &aiff(24))?),
            expect(SourceContainer::Aiff, SourceCodec::PcmS24Be)
        );
        Ok(())
    }

    #[test]
    fn tells_ape_lyra_decodes_from_other_versions() -> anyhow::Result<()> {
        let path = crate::services::transcoding::testing::assets().join("ape-16.ape");
        let format = read_source_format(&path)?;
        assert_eq!(
            container_and_codec(format),
            expect(SourceContainer::Ape, SourceCodec::Ape)
        );
        assert_eq!(format.codec_version, Some(3_990));
        assert_eq!(format.file_duration_ms, Some(500));
        assert!(format.decodable());
        for version in [3_980, 4_110] {
            let other = SourceFormat {
                codec_version: Some(version),
                ..format
            };
            assert!(!other.decodable(), "{version}");
        }

        // Version 3.97's header: the level, no flags, stereo at 44.1 kHz, no WAVE header or
        // tail kept, and one frame of 44,100 blocks.
        let mut old = b"MAC ".to_vec();
        for value in [3_970_u16, 2_000, 0, 2] {
            old.extend(value.to_le_bytes());
        }
        for value in [44_100_u32, 0, 0, 1, 44_100] {
            old.extend(value.to_le_bytes());
        }
        old.resize(256, 0);
        let format = read_written("old.ape", &old)?;
        assert_eq!(
            container_and_codec(format),
            expect(SourceContainer::Ape, SourceCodec::Ape)
        );
        assert_eq!(format.codec_version, Some(3_970));
        assert!(!format.decodable());
        assert!(format.is_lossless());
        Ok(())
    }

    /// An MP4 file is as long as the media its edit list presents, without the encoder delay and
    /// padding it leaves out, to the nearest millisecond.
    #[test]
    fn an_mp4_file_is_as_long_as_its_edit_list_presents() -> anyhow::Result<()> {
        let transcoding = crate::services::transcoding::testing::assets();
        // The length `ffprobe` gives each.
        for (name, length_ms) in [
            ("aac.m4a", 1_000),
            ("he-aac-v2.m4a", 7_000),
            // Timed in 88.2 kHz ticks in a 22.05 kHz movie.
            ("he-aac-88k.m4a", 1_000),
            ("flac-edited.m4a", 1_671),
        ] {
            let path = transcoding.join(name);
            assert_eq!(
                read_source_format(&path)?.file_duration_ms,
                Some(length_ms),
                "{name}"
            );
        }
        Ok(())
    }

    /// A file whose container doesn't count its frames is as long as its packets, to the nearest
    /// millisecond, not as long as its first frames' bitrate makes it.
    #[test]
    fn a_file_that_counts_no_frames_is_as_long_as_its_packets() -> anyhow::Result<()> {
        let transcoding = crate::services::transcoding::testing::assets();
        // The packets `ffprobe -count_packets` counts in each, and the samples of each.
        for (name, packets, frame, rate) in [
            ("mp3-vbr-unindexed.mp3", 78, 1_152, 44_100),
            ("aac.aac", 45, 1_024, 44_100),
            ("aac-51.aac", 25, 1_024, 48_000),
        ] {
            let path = transcoding.join(name);
            assert_eq!(
                read_source_format(&path)?.file_duration_ms,
                Some((packets * frame * 1000 + rate / 2) / rate),
                "{name}"
            );
        }
        Ok(())
    }
}
