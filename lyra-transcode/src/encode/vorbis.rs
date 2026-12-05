// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use chelys::vorbis::{
    Config,
    Rate,
};

use super::{
    Settings,
    refused,
};
use crate::{
    Result,
    output::RateSetting,
};

const DEFAULT_QUALITY: u8 = 50;

/// The encoder's configuration for `settings`, and the bitrate it targets where it targets
/// one. A bitrate outside Vorbis's range at the sample rate and channels is refused.
pub(crate) fn vorbis_config(settings: &Settings) -> Result<(Config, Option<u32>)> {
    let (rate, bitrate_bps) = match settings.rate {
        Some(RateSetting::Quality(level)) => (Rate::Quality { level }, None),
        Some(RateSetting::Bitrate { kbps } | RateSetting::Abr { kbps }) => {
            let bits_per_second = kbps * 1000;
            (Rate::Mean { bits_per_second }, Some(bits_per_second))
        }
        None => (
            Rate::Quality {
                level: DEFAULT_QUALITY,
            },
            None,
        ),
    };
    let config = Config::new(settings.sample_rate, settings.channels, rate);
    config.check().map_err(|error| refused("Vorbis", error))?;
    Ok((config, bitrate_bps))
}
