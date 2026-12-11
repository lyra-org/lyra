// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Whole files of a source's packets as they are, written in the container of the output's
//! format: a remux. The file presents what the source does where its container can tell it:
//! MP4 leaves out AAC's encoder delay and Opus's pre-skip by its edit list and ends at the
//! source's length, as Ogg Opus does by its header and its last granule position. ADTS and MP3
//! frames have no way to leave out a delay, which a copy into them presents.

use std::{
    path::Path,
    sync::atomic::{
        AtomicU64,
        Ordering,
    },
};

use chelys::mp4::Track;

use super::{
    alac_cookie,
    flac_streaminfo,
    header_samples,
    silence::audio_object_type,
};
use crate::{
    Error,
    Result,
    bits::{
        BitReader,
        BitWriter,
    },
    format::{
        AudioFormat,
        Container,
    },
    input::{
        Source,
        SourceCodec,
    },
    job::no_audio,
    mux::{
        mp4::Mp4File,
        ogg::{
            OggFlacFile,
            OggOpusFile,
        },
        raw::{
            AdtsFraming,
            FramedFile,
        },
    },
    sink::ByteSink,
};

/// The rates of `samplingFrequencyIndex` 0 to 12 (ISO/IEC 14496-3, Table 1.22).
const AAC_RATES: [u32; 13] = [
    96_000, 88_200, 64_000, 48_000, 44_100, 32_000, 24_000, 22_050, 16_000, 12_000, 11_025, 8_000,
    7_350,
];

/// The file a copy writes its packets to.
enum Remux {
    Mp4 {
        file: Mp4File,
        /// The source's length in the track's timescale, where known.
        length: Option<u64>,
        /// The longest packet ALAC declares, which a packet's header counts its samples from.
        alac_frames: Option<u32>,
    },
    Adts {
        framing: AdtsFraming,
        file: FramedFile,
        frame: Vec<u8>,
    },
    Framed(FramedFile),
    OggOpus {
        file: OggOpusFile,
        length: Option<u64>,
    },
    OggFlac(OggFlacFile),
}

impl Remux {
    fn push(&mut self, codec: SourceCodec, packet: &[u8]) -> Result<()> {
        match self {
            Self::Mp4 {
                file, alac_frames, ..
            } => {
                let samples = header_samples(codec, packet, *alac_frames)?;
                file.push(packet, samples)
            }
            Self::Adts {
                framing,
                file,
                frame,
            } => {
                frame.clear();
                framing.frame(packet, frame)?;
                file.push(frame)
            }
            Self::Framed(file) => file.push(packet),
            Self::OggOpus { file, .. } => file.push(packet),
            Self::OggFlac(file) => {
                let samples = crate::input::flac::block_size(packet).ok_or_else(|| {
                    Error::Decode("a FLAC frame whose header gives no block size".to_string())
                })?;
                file.push(packet, samples)
            }
        }
    }

    fn finish(self) -> Result<()> {
        match self {
            Self::Mp4 { file, length, .. } => file.finish(length),
            Self::Adts { file, .. } | Self::Framed(file) => file.finish(),
            Self::OggOpus { file, length } => file.finish(length),
            Self::OggFlac(file) => file.finish(None),
        }
    }
}

/// How a copy writes a source's packets into a file, as it is set up from the source's codec
/// configuration before a packet is read.
enum Setup {
    Mp4 {
        track: Track,
        length: Option<u64>,
        alac_frames: Option<u32>,
    },
    Adts(AdtsFraming),
    /// A FLAC file of this STREAMINFO.
    Flac {
        info: Vec<u8>,
        rate: u32,
        frames: Option<u64>,
    },
    Mp3,
    OggOpus {
        config: chelys::ogg::opus::Config,
        length: Option<u64>,
    },
    /// Ogg FLAC of this STREAMINFO.
    OggFlac(Vec<u8>),
}

/// The setup of a copy of `source`'s packets into a file of `format`, read as it is written where
/// `streaming`, or why the file can't hold them.
fn setup(
    source: &Source,
    format: AudioFormat,
    streaming: bool,
) -> std::result::Result<Setup, String> {
    let codec = source.codec;
    let container = format.container(streaming);
    let refused = |what: &str| {
        format!(
            "can't copy {what} into {}",
            match (format, container) {
                (AudioFormat::Aac, Container::Adts) => "ADTS",
                _ => format.as_str(),
            }
        )
    };
    let config = || {
        source
            .extra_data()
            .ok_or_else(|| refused(&format!("{codec:?} without its codec configuration")))
    };
    // A FLAC file and Ogg have no edit to leave out packets before the track's start.
    let whole = || {
        if source.priming() > 0 {
            return Err(refused(&format!(
                "{codec:?} whose packets start before its track does"
            )));
        }
        Ok(())
    };
    Ok(match (container, codec) {
        (Container::Mp4, SourceCodec::Aac | SourceCodec::Opus | SourceCodec::Alac) => {
            let (track, timescale) = mp4_track(source, codec, config()?).map_err(|error| {
                refused(&format!(
                    "{codec:?} of a configuration MP4 refuses ({error})"
                ))
            })?;
            let rate = u128::from(source.sample_rate);
            Setup::Mp4 {
                track,
                length: source
                    .frames
                    .map(|frames| (u128::from(frames) * u128::from(timescale) / rate) as u64),
                alac_frames: super::declared_packet_frames(codec, config()?),
            }
        }
        (Container::Adts, SourceCodec::Aac) => {
            Setup::Adts(adts_framing(config()?).map_err(|error| refused(&error))?)
        }
        (Container::Flac, SourceCodec::Flac) => {
            whole()?;
            Setup::Flac {
                info: stream_info(config()?)
                    .map_err(|error| refused(&error))?
                    .to_vec(),
                rate: source.sample_rate,
                frames: source.frames,
            }
        }
        (Container::Mp3, SourceCodec::Mp3) => Setup::Mp3,
        (Container::Ogg, SourceCodec::Opus) => Setup::OggOpus {
            config: chelys::ogg::opus::Config::from_id_header(config()?).map_err(|error| {
                refused(&format!(
                    "Opus of an identification header Ogg refuses ({error})"
                ))
            })?,
            length: source.frames,
        },
        (Container::Ogg, SourceCodec::Flac) => {
            whole()?;
            Setup::OggFlac(
                stream_info(config()?)
                    .map_err(|error| refused(&error))?
                    .to_vec(),
            )
        }
        (_, codec) => return Err(refused(&format!("{codec:?}"))),
    })
}

impl Setup {
    /// The file this copy writes to `sink`, read as it is written where `streaming`.
    fn remux(self, streaming: bool, sink: ByteSink) -> Result<Remux> {
        Ok(match self {
            Self::Mp4 {
                track,
                length,
                alac_frames,
            } => Remux::Mp4 {
                file: if streaming {
                    Mp4File::fragmented(track, length, sink)?
                } else {
                    Mp4File::whole(track, sink)
                },
                length,
                alac_frames,
            },
            Self::Adts(framing) => Remux::Adts {
                framing,
                file: FramedFile::new(sink),
                frame: Vec::new(),
            },
            Self::Flac { info, rate, frames } => {
                Remux::Framed(FramedFile::flac(&info, rate, frames, sink)?)
            }
            Self::Mp3 => Remux::Framed(FramedFile::new(sink)),
            Self::OggOpus { config, length } => Remux::OggOpus {
                file: OggOpusFile::of_config(config, sink)?,
                length,
            },
            Self::OggFlac(info) => Remux::OggFlac(OggFlacFile::new(&info, sink)?),
        })
    }
}

/// Whether the packets of the audio at `input` copy into a file of `format`, read as it is
/// written where `streaming`: whether a copy is set up, from the source's codec configuration,
/// as it is before a packet is read.
pub fn file_copy_fits(input: &Path, format: AudioFormat, streaming: bool) -> Result<bool> {
    Ok(setup(&Source::open(input)?, format, streaming).is_ok())
}

/// Copies the whole of `source`'s packets into a file of `format`, read as it is written where
/// `streaming`, as [`AudioFormat::copies`] tells which it takes.
pub(crate) fn copy_file(
    mut source: Source,
    format: AudioFormat,
    streaming: bool,
    sink: ByteSink,
    stop: &dyn Fn() -> Result<()>,
    copied: &AtomicU64,
) -> Result<()> {
    let codec = source.codec;
    let mut remux = setup(&source, format, streaming)
        .map_err(Error::InvalidOutputSpec)?
        .remux(streaming, sink)?;
    let mut any = false;
    while let Some(packet) = source.next_packet()? {
        stop()?;
        copied.fetch_add(source.packet_frames(&packet), Ordering::Relaxed);
        remux.push(codec, &packet.data)?;
        any = true;
    }
    if !any {
        return Err(no_audio());
    }
    remux.finish()
}

/// The MP4 track of `source`'s packets of `codec`, whose configuration is `extra`, and its
/// timescale. AAC's encoder delay, as an edit list leaves it out of the source, is left out
/// alike, and its padding where the source tells its length; HE-AAC that ADTS signals only in
/// its packets is signalled in the track's configuration, so that a player decodes its SBR from
/// the start.
fn mp4_track(
    source: &Source,
    codec: SourceCodec,
    extra: &[u8],
) -> std::result::Result<(Track, u32), String> {
    Ok(match codec {
        SourceCodec::Aac => {
            let explicit = source
                .high_efficiency
                .then(|| explicit_sbr(extra, source.sample_rate, source.layout().count()))
                .flatten();
            let asc = explicit.as_deref().unwrap_or(extra);
            let timescale = chelys::mp4::aac::Config::from_audio_specific_config(asc, None)
                .map_err(|error| error.to_string())?
                .sample_rate();
            let priming = source.priming();
            let delay = (priming > 0 || source.frames.is_some()).then(|| {
                (u128::from(priming) * u128::from(timescale) / u128::from(source.sample_rate))
                    as u32
            });
            let config = chelys::mp4::aac::Config::from_audio_specific_config(asc, delay)
                .map_err(|error| error.to_string())?;
            (config.into(), timescale)
        }
        SourceCodec::Opus => {
            let config = super::opus_config(extra).map_err(|error| error.to_string())?;
            (config.into(), crate::encode::opus::TIMESCALE)
        }
        _ => {
            let config = chelys::mp4::alac::Config::from_magic_cookie(alac_cookie(extra))
                .map_err(|error| error.to_string())?;
            (config.into(), source.sample_rate)
        }
    })
}

/// The AudioSpecificConfig() of HE-AAC whose configuration `asc` gives AAC LC alone, at the
/// core's rate, signalling SBR at `output_rate`, and parametric stereo where the core is mono
/// and its output of `channels` stereo (ISO/IEC 14496-3, Table 1.15): `None` for any other
/// configuration, or a rate of no `samplingFrequencyIndex`.
fn explicit_sbr(asc: &[u8], output_rate: u32, channels: usize) -> Option<Vec<u8>> {
    if asc.len() != 2 {
        return None;
    }
    let mut r = BitReader::new(asc);
    let (object_type, index, configuration, rest) =
        (r.read(5)?, r.read(4)?, r.read(4)?, r.read(3)?);
    let extension = AAC_RATES.iter().position(|&rate| rate == output_rate)?;
    if object_type != 2 || index > 12 || !(1..=7).contains(&configuration) {
        return None;
    }
    let parametric = configuration == 1 && channels == 2;
    let mut explicit = BitWriter::new();
    explicit.put(if parametric { 29 } else { 5 }, 5);
    explicit.put(u64::from(index), 4);
    explicit.put(u64::from(configuration), 4);
    explicit.put(extension as u64, 4);
    explicit.put(2, 5);
    explicit.put(u64::from(rest), 3);
    explicit.align();
    Some(explicit.into_bytes())
}

/// The ADTS headers of AAC whose AudioSpecificConfig() is `asc`: those of its core, AAC of an
/// object type ADTS has a profile for, where SBR or parametric stereo are signalled over it,
/// which a decoder then finds in the packets. A configuration of a program_config_element(),
/// which ADTS carries in its frames, of an explicit rate, or of frames of 960 samples is
/// refused.
fn adts_framing(asc: &[u8]) -> std::result::Result<AdtsFraming, String> {
    let short = || "an AudioSpecificConfig() cut short".to_string();
    let mut r = BitReader::new(asc);
    let mut object_type = audio_object_type(&mut r).ok_or_else(short)?;
    let index = r.read(4).ok_or_else(short)?;
    // An explicit rate follows an index of 15, which ADTS has no field for.
    if index > 12 {
        return Err("AAC of an explicit sampling frequency".to_string());
    }
    let configuration = r.read(4).ok_or_else(short)?;
    if object_type == 5 || object_type == 29 {
        if r.read(4).ok_or_else(short)? == 15 {
            r.read(24).ok_or_else(short)?;
        }
        object_type = audio_object_type(&mut r).ok_or_else(short)?;
    }
    if !(1..=4).contains(&object_type) {
        return Err(format!("AAC of audio object type {object_type}"));
    }
    if !(1..=7).contains(&configuration) {
        return Err(format!("AAC of channel configuration {configuration}"));
    }
    if r.read(1).ok_or_else(short)? == 1 {
        return Err("AAC of frames of 960 samples".to_string());
    }
    Ok(AdtsFraming {
        profile: (object_type - 1) as u8,
        rate_index: index as u8,
        channel_configuration: configuration as u8,
    })
}

/// STREAMINFO's data in a FLAC codec configuration, which is to hold it whole.
fn stream_info(extra: &[u8]) -> std::result::Result<&[u8], String> {
    let info = flac_streaminfo(extra);
    if info.len() != crate::encode::flac::StreamInfoBlock::LEN {
        return Err(format!("FLAC of a STREAMINFO of {} bytes", info.len()));
    }
    Ok(info)
}

#[cfg(test)]
mod tests {
    use std::{
        fs::File,
        path::{
            Path,
            PathBuf,
        },
    };

    use crate::{
        AudioCodec,
        AudioFormat,
        Error,
        Output,
        Transcode,
        input::{
            Source,
            SourceCodec,
        },
        job::tests::{
            flac,
            scratch,
            short_opus,
            tone,
            wav,
        },
    };

    fn asset(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../lyra-server/tests/assets/transcoding")
            .join(name)
    }

    /// A file's packets as the transcoder reads them, and what it presents of them: the frames
    /// before its track's start, and its length where its container counts it.
    #[derive(Debug, PartialEq)]
    struct Read {
        codec: SourceCodec,
        packets: Vec<Vec<u8>>,
        priming: u64,
        frames: Option<u64>,
        rate: u32,
        channels: usize,
    }

    fn read(path: &Path) -> Read {
        let mut source =
            Source::open(path).unwrap_or_else(|error| panic!("{} opens: {error}", path.display()));
        let (codec, priming, frames, rate) = (
            source.codec,
            source.priming(),
            source.frames,
            source.sample_rate,
        );
        let channels = source.layout().count();
        let mut packets = Vec::new();
        while let Some(packet) = source.next_packet().expect("a packet") {
            packets.push(packet.data.to_vec());
        }
        Read {
            codec,
            packets,
            priming,
            frames,
            rate,
            channels,
        }
    }

    /// `input` copied into a file of `format` at `out`, read as it is written where
    /// `streaming`.
    fn remux(input: &Path, format: AudioFormat, streaming: bool, out: &Path) -> crate::Result<()> {
        let file = File::create(out).expect("the copy's file");
        let output = if streaming {
            Output::stream(file).streaming()
        } else {
            Output::seekable(file)
        };
        let output = output.audio_format(format).codec(AudioCodec::Copy);
        Transcode::new(input, output).start()?.wait()
    }

    /// Checks that `input` copied into `format` holds its packets as they are, and presents
    /// what it does, as a file and as a stream.
    fn assert_remuxed(input: &Path, format: AudioFormat, extension: &str) -> Read {
        let name = input.file_name().expect("a file").to_string_lossy();
        let dir = scratch(&format!("remux-{name}-{}-{extension}", format.as_str()));
        let source = read(input);
        let mut copied = None;
        for streaming in [false, true] {
            assert!(
                super::file_copy_fits(input, format, streaming).expect("reads"),
                "{} fits {extension}, streaming {streaming}",
                input.display()
            );
            let out = dir.join(format!("copy-{streaming}.{extension}"));
            remux(input, format, streaming, &out)
                .unwrap_or_else(|error| panic!("{} copies: {error}", input.display()));
            let read = read(&out);
            assert_eq!(
                read,
                source,
                "{} as {extension}, streaming {streaming}",
                input.display()
            );
            copied = Some(read);
        }
        copied.expect("a copy")
    }

    #[test]
    fn ogg_opus_is_copied_into_mp4_as_it_is() {
        let copied = assert_remuxed(&asset("melody.opus"), AudioFormat::M4a, "m4a");
        assert!(copied.priming > 0, "the pre-skip stays left out");
        assert!(copied.frames.is_some());
    }

    /// Opus of packets shorter than 20 ms, which an MP4 track takes as it does any.
    #[test]
    fn opus_of_packets_shorter_than_20_ms_is_copied_into_mp4() {
        let dir = scratch("remux-short-opus");
        let input = dir.join("short.opus");
        short_opus(&input);
        assert_remuxed(&input, AudioFormat::M4a, "m4a");
    }

    #[test]
    fn mp4_opus_is_copied_into_ogg_as_it_is() {
        for format in [AudioFormat::Opus, AudioFormat::Ogg] {
            assert_remuxed(&asset("opus.m4a"), format, "opus");
        }
    }

    #[test]
    fn mp4_aac_is_copied_into_mp4_keeping_its_delay_and_length() {
        let copied = assert_remuxed(&asset("aac.m4a"), AudioFormat::M4a, "m4a");
        assert!(copied.priming > 0, "the encoder's delay stays left out");
    }

    #[test]
    fn adts_is_copied_into_mp4_as_it_is() {
        for name in ["aac.aac", "aac-51.aac"] {
            let dir = scratch(&format!("remux-adts-{name}"));
            let source = read(&asset(name));
            for streaming in [false, true] {
                let out = dir.join(format!("copy-{streaming}.m4a"));
                remux(&asset(name), AudioFormat::M4a, streaming, &out).expect("ADTS copies");
                let copied = read(&out);
                assert_eq!(copied.packets, source.packets, "{name}");
                assert_eq!(
                    (copied.rate, copied.channels),
                    (source.rate, source.channels)
                );
                assert_eq!(copied.priming, 0, "ADTS tells no delay to leave out");
            }
        }
    }

    #[test]
    fn mp4_aac_is_copied_into_adts_as_it_is() {
        let dir = scratch("remux-aac-adts");
        for name in ["aac.m4a", "aac-51.m4a"] {
            let source = read(&asset(name));
            let out = dir.join(format!("{name}.aac"));
            remux(&asset(name), AudioFormat::Aac, true, &out).expect("MP4 AAC copies");
            let copied = read(&out);
            assert_eq!(copied.packets, source.packets, "{name}");
            assert_eq!(
                (copied.rate, copied.channels),
                (source.rate, source.channels)
            );
            // ADTS has no way to leave out the encoder's delay, which the copy presents.
            assert_eq!(copied.priming, 0);
            let frames = 1_024 * source.packets.len() as u64;
            assert!(source.frames.is_some_and(|presented| presented < frames));
        }
    }

    /// The packets' SBR, which ADTS signals in its packets alone, is signalled in the MP4
    /// track's configuration, and HE-AAC from MP4 in ADTS frames is framed as its AAC LC core.
    #[test]
    fn he_aac_is_copied_between_adts_and_mp4() {
        let dir = scratch("remux-he-aac");
        for (name, format, extension) in [
            ("he-aac.aac", AudioFormat::M4a, "m4a"),
            ("he-aac-v2.aac", AudioFormat::M4a, "m4a"),
            ("he-aac.m4a", AudioFormat::Aac, "aac"),
            ("he-aac-v2.m4a", AudioFormat::Aac, "aac"),
        ] {
            let source = read(&asset(name));
            let out = dir.join(format!("{name}.{extension}"));
            remux(&asset(name), format, true, &out).expect("HE-AAC copies");
            let copied = read(&out);
            assert_eq!(copied.packets, source.packets, "{name}");
            assert_eq!(
                (copied.rate, copied.channels),
                (source.rate, source.channels),
                "{name} decodes as HE-AAC"
            );
        }
    }

    /// Grow the metadata as a download does, then check each point against
    /// the original packets, starting the offsets after the last metadata block.
    fn check_tagged_seek_table(path: &Path, source: &Read) {
        use lofty::tag::{
            Accessor,
            Tag,
            TagExt,
            TagType,
        };

        let mut tag = Tag::new(TagType::VorbisComments);
        tag.set_title("Tagged download".into());
        tag.save_to_path(path, Default::default())
            .expect("tags written");
        let bytes = std::fs::read(path).expect("tagged FLAC");
        let mut rest = &bytes[4..];
        let mut table = None;
        loop {
            let kind = rest[0];
            let size = u32::from_be_bytes([0, rest[1], rest[2], rest[3]]) as usize;
            let (block, next) = rest[4..].split_at(size);
            if kind & 0x7f == 3 {
                assert!(table.replace(block).is_none());
            }
            rest = next;
            if kind & 0x80 != 0 {
                break;
            }
        }
        let table = table.expect("seek table");
        assert_eq!(table.len(), 3 * 18);
        assert_eq!(rest, source.packets.concat());
        for (i, point) in table.as_chunks::<18>().0.iter().enumerate() {
            let sample = u64::from_be_bytes(point[..8].try_into().unwrap());
            let offset = u64::from_be_bytes(point[8..16].try_into().unwrap()) as usize;
            let samples = u16::from_be_bytes(point[16..].try_into().unwrap());
            let frame = (i * 10 * source.rate as usize).div_ceil(4096);
            assert_eq!(sample, (frame * 4096) as u64);
            assert_eq!(
                offset,
                source.packets[..frame].iter().map(Vec::len).sum::<usize>()
            );
            assert_eq!(samples, 4096);
        }
    }

    #[test]
    fn flac_is_copied_into_ogg_and_back_as_it_is() {
        let dir = scratch("remux-flac");
        let native = dir.join("tone.flac");
        wav(&dir.join("tone.wav"), 8_000, &tone(8_000, 21 * 8_000));
        flac(&dir.join("tone.wav"), &native);
        let source = read(&native);
        for streaming in [false, true] {
            let ogg = dir.join(format!("copy-{streaming}.oga"));
            remux(&native, AudioFormat::Ogg, streaming, &ogg).expect("FLAC copies into Ogg");
            assert_eq!(read(&ogg), source, "Ogg FLAC, streaming {streaming}");
            let back = dir.join(format!("back-{streaming}.flac"));
            remux(&ogg, AudioFormat::Flac, streaming, &back).expect("Ogg FLAC copies");
            let bytes = std::fs::read(&back).expect("the copy");
            if streaming {
                assert_eq!(&bytes[..8], b"fLaC\x80\x00\x00\x22", "STREAMINFO alone");
                assert_eq!(&bytes[42..], source.packets.concat());
            } else {
                assert_eq!(
                    bytes,
                    std::fs::read(&native).expect("the source"),
                    "the encoded and copied files have identical seek tables and frames"
                );
                check_tagged_seek_table(&back, &source);
            }
        }
        assert_remuxed(&asset("flac-16.flac"), AudioFormat::Ogg, "oga");
    }

    /// A copy the format can't hold is refused before a packet is read, as its fit tells.
    #[test]
    fn a_copy_of_what_the_format_cannot_hold_is_refused() {
        let dir = scratch("remux-refused");
        for (name, format) in [
            ("vorbis-stereo.ogg", AudioFormat::M4a),
            ("flac-16.flac", AudioFormat::M4a),
            ("mp3-cbr.mp3", AudioFormat::Ogg),
            ("aac.m4a", AudioFormat::Ogg),
            ("pcm-s16.wav", AudioFormat::Wav),
            // Its edit list starts the track after its first packets.
            ("flac-edited.m4a", AudioFormat::Flac),
            ("flac-edited.m4a", AudioFormat::Ogg),
        ] {
            assert!(
                !super::file_copy_fits(&asset(name), format, false).expect("reads"),
                "{name} into {format:?}"
            );
            let out = dir.join("copy");
            let error = remux(&asset(name), format, false, &out).expect_err(name);
            assert!(
                matches!(error, Error::InvalidOutputSpec(_)),
                "{name}: {error}"
            );
        }
        // ADTS frames have no field for a program_config_element()'s channels, which MP4 takes.
        let pce = asset("aac-51-pce.aac");
        assert!(!super::file_copy_fits(&pce, AudioFormat::Aac, true).expect("reads"));
        assert!(super::file_copy_fits(&pce, AudioFormat::M4a, false).expect("reads"));
        let error = remux(&pce, AudioFormat::Aac, true, &dir.join("pce.aac")).expect_err("PCE");
        assert!(matches!(error, Error::InvalidOutputSpec(_)), "{error}");
        let trimmed = Output::seekable(File::create(dir.join("trimmed")).expect("a file"))
            .audio_format(AudioFormat::M4a)
            .codec(AudioCodec::Copy);
        let error = Transcode::new(asset("melody.opus"), trimmed)
            .start_ms(Some(1_000))
            .start()
            .expect("valid output")
            .wait()
            .expect_err("a trimmed copy");
        assert!(matches!(error, Error::InvalidOutputSpec(_)), "{error}");
    }

    #[test]
    fn formats_copy_the_codecs_their_containers_hold() {
        use AudioCodec as C;
        use AudioFormat as F;
        for (format, codec, streaming, copies) in [
            (F::M4a, C::Opus, false, true),
            (F::M4a, C::HeAac, true, true),
            (F::Aac, C::Aac, true, true),
            (F::Aac, C::Aac, false, true),
            (F::Ogg, C::Opus, false, true),
            (F::Ogg, C::Flac, false, true),
            (F::Ogg, C::Vorbis, false, false),
            (F::Opus, C::Opus, true, true),
            (F::Flac, C::Flac, false, true),
            (F::Mp3, C::Mp3, false, true),
            (F::Alac, C::Alac, false, true),
            (F::M4a, C::Flac, false, false),
            (F::Wav, C::PcmS16Le, false, false),
        ] {
            assert_eq!(
                format.copies(codec, streaming),
                copies,
                "{format:?} {codec:?} {streaming}"
            );
        }
    }
}
