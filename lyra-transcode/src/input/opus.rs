// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Opus decoded with ropus, configured by the identification header the container gives.

use ropus::{
    OpusMSDecoder,
    opus::multistream::OpusProjectionDecoder,
};
use symphonia::core::{
    codecs::audio::AudioCodecParameters,
    io::BufReader,
};
use symphonia_common::xiph::audio::opus::OpusHead;

use crate::{
    Error,
    Result,
    layout::{
        Layout,
        vorbis_layout,
    },
};

/// The rate an Opus decoder outputs at, at which its timestamps count.
pub(crate) const SAMPLE_RATE: u32 = 48_000;

/// The frames before a seek's target that a decoder needs to converge: 80 ms, as RFC 7845,
/// clause 4.6, recommends.
pub(crate) const SEEK_PRE_ROLL: u32 = 3_840;

/// The most frames a packet decodes to: 120 ms.
const MAX_PACKET_FRAMES: usize = 5_760;

enum Inner {
    Multistream(OpusMSDecoder),
    Projection(OpusProjectionDecoder),
}

pub(crate) struct Decoder {
    inner: Inner,
    layout: Layout,
    channels: usize,
    gain: f32,
    pcm: Vec<i16>,
    /// How to rebuild the decoder, which ropus can't reset.
    head: OpusHead,
}

impl Decoder {
    pub(crate) fn new(params: &AudioCodecParameters) -> Result<Self> {
        let extra = params
            .extra_data
            .as_deref()
            .ok_or_else(|| Error::UnsupportedInput("Opus without its header".to_string()))?;
        let head = OpusHead::read(&mut BufReader::new(extra), 15)
            .map_err(|error| Error::UnsupportedInput(format!("Opus header: {error}")))?;
        let channels = head.channels.count();
        let layout = match head.mapping_family {
            0 | 1 => vorbis_layout(channels),
            2 | 3 => Layout::Ambisonic(channels),
            _ => Layout::Discrete(channels),
        };
        Ok(Self {
            inner: inner(&head)?,
            layout,
            channels,
            gain: 10f32.powf(f32::from(head.gain) / (20.0 * 256.0)),
            pcm: vec![0; MAX_PACKET_FRAMES * channels],
            head,
        })
    }

    pub(crate) fn layout(&self) -> &Layout {
        &self.layout
    }

    pub(crate) fn reset(&mut self) {
        if let Ok(inner) = inner(&self.head) {
            self.inner = inner;
        }
    }

    /// Appends `packet` decoded, interleaved in the order of [`Self::layout`], to `out`.
    pub(crate) fn decode(&mut self, packet: &[u8], out: &mut Vec<f32>) -> Result<()> {
        let len = i32::try_from(packet.len())
            .map_err(|_| Error::Decode("Opus packet too large".to_string()))?;
        let frame_size = MAX_PACKET_FRAMES as i32;
        let frames = match &mut self.inner {
            Inner::Multistream(decoder) => {
                decoder.decode(Some(packet), len, &mut self.pcm, frame_size, false)
            }
            Inner::Projection(decoder) => {
                decoder.decode(Some(packet), len, &mut self.pcm, frame_size, false)
            }
        }
        .map_err(|code| Error::Decode(format!("Opus decoder error {code}")))?;
        let samples = frames.max(0) as usize * self.channels;
        let gain = self.gain / 32_768.0;
        out.extend(self.pcm[..samples].iter().map(|&s| f32::from(s) * gain));
        Ok(())
    }
}

fn inner(head: &OpusHead) -> Result<Inner> {
    let channels = i32::try_from(head.channels.count())
        .map_err(|_| Error::UnsupportedInput("too many Opus channels".to_string()))?;
    let streams = i32::from(head.stream_count);
    let coupled = i32::from(head.coupled_stream_count);
    let refused =
        |code| Error::UnsupportedInput(format!("Opus decoder refused the header ({code})"));
    if head.mapping_family == 3 {
        let size = i32::try_from(head.demixing_matrix.len())
            .map_err(|_| Error::UnsupportedInput("Opus demixing matrix too large".to_string()))?;
        let decoder = OpusProjectionDecoder::new(
            SAMPLE_RATE as i32,
            channels,
            streams,
            coupled,
            &head.demixing_matrix,
            size,
        )
        .map_err(refused)?;
        return Ok(Inner::Projection(decoder));
    }
    let decoder = OpusMSDecoder::new(
        SAMPLE_RATE as i32,
        channels,
        streams,
        coupled,
        &head.channel_mapping,
    )
    .map_err(refused)?;
    Ok(Inner::Multistream(decoder))
}
