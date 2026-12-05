// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Channel layouts, and the matrix that mixes one into another.

use symphonia::core::audio::{
    Channels,
    Position,
};

const MINUS_3_DB: f32 = std::f32::consts::FRAC_1_SQRT_2;

/// The channels of interleaved audio, in their order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Layout {
    /// Each channel at a speaker position.
    Positioned(Vec<Position>),
    /// Channels without positions, as of Opus channel mapping family 255.
    Discrete(usize),
    /// An Ambisonic channel set in ACN order, SN3D normalized, possibly with a non-diegetic
    /// stereo pair after it.
    Ambisonic(usize),
}

impl Layout {
    /// The layout of a decoder's output, whose planes Symphonia orders by position.
    pub(crate) fn of(channels: &Channels) -> Self {
        match channels {
            Channels::Positioned(mask) if mask.bits().count_ones() == 1 => {
                Self::Positioned(vec![Position::FRONT_CENTER])
            }
            Channels::Positioned(mask) => Self::Positioned(mask.iter().collect()),
            Channels::Ambisonic(order) => {
                let order = usize::from(*order);
                Self::Ambisonic((order + 1) * (order + 1))
            }
            channels => Self::Discrete(channels.count()),
        }
    }

    pub(crate) fn count(&self) -> usize {
        match self {
            Self::Positioned(positions) => positions.len(),
            Self::Discrete(count) | Self::Ambisonic(count) => *count,
        }
    }

    /// The layout a `count`-channel file has without a mask: those of WAVE's default masks up
    /// to 7.1, and none above.
    pub(crate) fn default_for(count: usize) -> Self {
        use Position as P;
        let positions: &[Position] = match count {
            1 => &[P::FRONT_CENTER],
            2 => &[P::FRONT_LEFT, P::FRONT_RIGHT],
            3 => &[P::FRONT_LEFT, P::FRONT_RIGHT, P::FRONT_CENTER],
            4 => &[P::FRONT_LEFT, P::FRONT_RIGHT, P::REAR_LEFT, P::REAR_RIGHT],
            5 => &[
                P::FRONT_LEFT,
                P::FRONT_RIGHT,
                P::FRONT_CENTER,
                P::REAR_LEFT,
                P::REAR_RIGHT,
            ],
            6 => &[
                P::FRONT_LEFT,
                P::FRONT_RIGHT,
                P::FRONT_CENTER,
                P::LFE1,
                P::REAR_LEFT,
                P::REAR_RIGHT,
            ],
            7 => &[
                P::FRONT_LEFT,
                P::FRONT_RIGHT,
                P::FRONT_CENTER,
                P::LFE1,
                P::REAR_CENTER,
                P::SIDE_LEFT,
                P::SIDE_RIGHT,
            ],
            8 => &[
                P::FRONT_LEFT,
                P::FRONT_RIGHT,
                P::FRONT_CENTER,
                P::LFE1,
                P::REAR_LEFT,
                P::REAR_RIGHT,
                P::SIDE_LEFT,
                P::SIDE_RIGHT,
            ],
            _ => return Self::Discrete(count),
        };
        Self::Positioned(positions.to_vec())
    }

    /// The positions of a positioned layout, as a mask.
    pub(crate) fn mask(&self) -> Option<Position> {
        match self {
            Self::Positioned(positions) => Some(
                positions
                    .iter()
                    .fold(Position::empty(), |mask, &p| mask | p),
            ),
            _ => None,
        }
    }
}

/// Mixes interleaved audio of one layout into another.
pub(crate) struct Remix {
    inputs: usize,
    /// The output's rows of `inputs` gains; `None` where the layouts are the same.
    matrix: Option<Vec<f32>>,
}

impl Remix {
    pub(crate) fn new(from: &Layout, to: &Layout) -> Self {
        let inputs = from.count();
        let outputs = to.count();
        if from == to || (inputs == outputs && !matches!(to, Layout::Positioned(_))) {
            return Self {
                inputs,
                matrix: None,
            };
        }
        let mut matrix = vec![0.0f32; inputs * outputs];
        match (from, to) {
            (Layout::Positioned(from), Layout::Positioned(to)) => positioned(from, to, &mut matrix),
            (Layout::Ambisonic(count), Layout::Positioned(to)) => {
                ambisonic(*count, to, &mut matrix);
            }
            (Layout::Discrete(count), Layout::Positioned(to)) if *count <= 8 => {
                let Layout::Positioned(from) = Layout::default_for(*count) else {
                    unreachable!("up to eight channels have positions")
                };
                positioned(&from, to, &mut matrix);
            }
            _ => {
                for input in 0..inputs {
                    matrix[(input % outputs) * inputs + input] = 1.0;
                }
            }
        }
        normalize(&mut matrix, inputs);
        Self {
            inputs,
            matrix: Some(matrix),
        }
    }

    /// Appends `input` mixed to `out`.
    pub(crate) fn apply(&self, input: &[f32], out: &mut Vec<f32>) {
        let Some(matrix) = &self.matrix else {
            out.extend_from_slice(input);
            return;
        };
        for frame in input.chunks_exact(self.inputs) {
            for row in matrix.chunks_exact(self.inputs) {
                out.push(
                    row.iter()
                        .zip(frame)
                        .map(|(gain, sample)| gain * sample)
                        .sum(),
                );
            }
        }
    }
}

/// Scales the matrix so that no output sums its inputs past full scale.
fn normalize(matrix: &mut [f32], inputs: usize) {
    let loudest = matrix
        .chunks_exact(inputs)
        .map(|row| row.iter().map(|gain| gain.abs()).sum::<f32>())
        .fold(0.0f32, f32::max);
    if loudest > 1.0 {
        for gain in matrix {
            *gain /= loudest;
        }
    }
}

/// Where a channel goes in a layout without its position: the first of these whose positions
/// the layout has all of.
fn fallbacks(position: Position) -> &'static [&'static [(Position, f32)]] {
    use Position as P;
    const LEFT: &[&[(Position, f32)]] =
        &[&[(P::FRONT_LEFT, MINUS_3_DB)], &[(P::FRONT_CENTER, 0.5)]];
    const RIGHT: &[&[(Position, f32)]] =
        &[&[(P::FRONT_RIGHT, MINUS_3_DB)], &[(P::FRONT_CENTER, 0.5)]];
    const CENTER: &[&[(Position, f32)]] = &[
        &[(P::FRONT_LEFT, 0.5), (P::FRONT_RIGHT, 0.5)],
        &[(P::FRONT_CENTER, MINUS_3_DB)],
    ];
    match position {
        P::FRONT_CENTER => &[&[(P::FRONT_LEFT, MINUS_3_DB), (P::FRONT_RIGHT, MINUS_3_DB)]],
        P::FRONT_LEFT => &[&[(P::FRONT_CENTER, MINUS_3_DB)]],
        P::FRONT_RIGHT => &[&[(P::FRONT_CENTER, MINUS_3_DB)]],
        P::LFE1 | P::LFE2 => &[],
        P::FRONT_LEFT_CENTER => &[&[(P::FRONT_LEFT, 1.0)], &[(P::FRONT_CENTER, MINUS_3_DB)]],
        P::FRONT_RIGHT_CENTER => &[&[(P::FRONT_RIGHT, 1.0)], &[(P::FRONT_CENTER, MINUS_3_DB)]],
        P::REAR_LEFT => &[
            &[(P::SIDE_LEFT, 1.0)],
            &[(P::FRONT_LEFT, MINUS_3_DB)],
            &[(P::FRONT_CENTER, 0.5)],
        ],
        P::REAR_RIGHT => &[
            &[(P::SIDE_RIGHT, 1.0)],
            &[(P::FRONT_RIGHT, MINUS_3_DB)],
            &[(P::FRONT_CENTER, 0.5)],
        ],
        P::SIDE_LEFT => &[
            &[(P::REAR_LEFT, 1.0)],
            &[(P::FRONT_LEFT, MINUS_3_DB)],
            &[(P::FRONT_CENTER, 0.5)],
        ],
        P::SIDE_RIGHT => &[
            &[(P::REAR_RIGHT, 1.0)],
            &[(P::FRONT_RIGHT, MINUS_3_DB)],
            &[(P::FRONT_CENTER, 0.5)],
        ],
        P::REAR_CENTER => &[
            &[(P::REAR_LEFT, MINUS_3_DB), (P::REAR_RIGHT, MINUS_3_DB)],
            &[(P::SIDE_LEFT, MINUS_3_DB), (P::SIDE_RIGHT, MINUS_3_DB)],
            &[(P::FRONT_LEFT, 0.5), (P::FRONT_RIGHT, 0.5)],
            &[(P::FRONT_CENTER, 0.5)],
        ],
        P::TOP_FRONT_LEFT
        | P::TOP_REAR_LEFT
        | P::TOP_SIDE_LEFT
        | P::BOTTOM_FRONT_LEFT
        | P::FRONT_LEFT_WIDE => LEFT,
        P::TOP_FRONT_RIGHT
        | P::TOP_REAR_RIGHT
        | P::TOP_SIDE_RIGHT
        | P::BOTTOM_FRONT_RIGHT
        | P::FRONT_RIGHT_WIDE => RIGHT,
        _ => CENTER,
    }
}

fn positioned(from: &[Position], to: &[Position], matrix: &mut [f32]) {
    let inputs = from.len();
    let index = |position: Position| to.iter().position(|&p| p == position);
    for (input, &position) in from.iter().enumerate() {
        if let Some(output) = index(position) {
            matrix[output * inputs + input] += 1.0;
            continue;
        }
        let route = fallbacks(position)
            .iter()
            .find(|route| route.iter().all(|(p, _)| index(*p).is_some()));
        for &(p, gain) in route.into_iter().flat_map(|route| route.iter()) {
            if let Some(output) = index(p) {
                matrix[output * inputs + input] += gain;
            }
        }
    }
}

/// A first-order decode of the omnidirectional W (ACN 0) and the left-right Y (ACN 1)
/// components to the front, where the layout has them.
fn ambisonic(count: usize, to: &[Position], matrix: &mut [f32]) {
    let inputs = count;
    for (output, &position) in to.iter().enumerate() {
        let side = match position {
            Position::FRONT_LEFT => 1.0,
            Position::FRONT_RIGHT => -1.0,
            Position::FRONT_CENTER => 0.0,
            _ => continue,
        };
        matrix[output * inputs] = if side == 0.0 { 1.0 } else { 0.5 };
        if count > 1 && side != 0.0 {
            matrix[output * inputs + 1] = 0.5 * side;
        }
    }
}

/// The positions of Vorbis's channel order, which Opus's families 0 and 1 share (RFC 7845,
/// clause 5.1.1.2).
pub(crate) fn vorbis_layout(channels: usize) -> Layout {
    use Position as P;
    let positions: &[Position] = match channels {
        1 => &[P::FRONT_CENTER],
        2 => &[P::FRONT_LEFT, P::FRONT_RIGHT],
        3 => &[P::FRONT_LEFT, P::FRONT_CENTER, P::FRONT_RIGHT],
        4 => &[P::FRONT_LEFT, P::FRONT_RIGHT, P::REAR_LEFT, P::REAR_RIGHT],
        5 => &[
            P::FRONT_LEFT,
            P::FRONT_CENTER,
            P::FRONT_RIGHT,
            P::REAR_LEFT,
            P::REAR_RIGHT,
        ],
        6 => &[
            P::FRONT_LEFT,
            P::FRONT_CENTER,
            P::FRONT_RIGHT,
            P::REAR_LEFT,
            P::REAR_RIGHT,
            P::LFE1,
        ],
        7 => &[
            P::FRONT_LEFT,
            P::FRONT_CENTER,
            P::FRONT_RIGHT,
            P::SIDE_LEFT,
            P::SIDE_RIGHT,
            P::REAR_CENTER,
            P::LFE1,
        ],
        8 => &[
            P::FRONT_LEFT,
            P::FRONT_CENTER,
            P::FRONT_RIGHT,
            P::SIDE_LEFT,
            P::SIDE_RIGHT,
            P::REAR_LEFT,
            P::REAR_RIGHT,
            P::LFE1,
        ],
        _ => return Layout::Discrete(channels),
    };
    Layout::Positioned(positions.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mix(from: &Layout, to: &Layout, frame: &[f32]) -> Vec<f32> {
        let mut out = Vec::new();
        Remix::new(from, to).apply(frame, &mut out);
        out
    }

    #[test]
    fn same_layouts_pass_through() {
        let stereo = Layout::default_for(2);
        assert_eq!(mix(&stereo, &stereo, &[0.25, -0.5]), [0.25, -0.5]);
    }

    #[test]
    fn mono_spreads_to_both_sides_of_stereo() {
        let out = mix(&Layout::default_for(1), &Layout::default_for(2), &[1.0]);
        assert!((out[0] - MINUS_3_DB).abs() < 1e-6 && out[0] == out[1]);
    }

    #[test]
    fn stereo_downmixes_to_mono_without_clipping() {
        let out = mix(
            &Layout::default_for(2),
            &Layout::default_for(1),
            &[1.0, 1.0],
        );
        assert!((out[0] - 1.0).abs() < 1e-6, "{out:?}");
    }

    #[test]
    fn surround_folds_into_stereo_without_the_lfe() {
        let surround = Layout::default_for(6);
        let lfe_only = mix(
            &surround,
            &Layout::default_for(2),
            &[0.0, 0.0, 0.0, 1.0, 0.0, 0.0],
        );
        assert_eq!(lfe_only, [0.0, 0.0]);
        let left = mix(
            &surround,
            &Layout::default_for(2),
            &[1.0, 0.0, 0.0, 0.0, 0.0, 0.0],
        );
        assert!(left[0] > 0.0 && left[1] == 0.0);
    }

    #[test]
    fn side_and_rear_surrounds_stand_in_for_each_other() {
        use Position as P;
        let side = Layout::Positioned(vec![
            P::FRONT_LEFT,
            P::FRONT_RIGHT,
            P::FRONT_CENTER,
            P::LFE1,
            P::SIDE_LEFT,
            P::SIDE_RIGHT,
        ]);
        let frame = [0.1, 0.2, 0.3, 0.4, 0.5, 0.6];
        assert_eq!(mix(&side, &Layout::default_for(6), &frame), frame);
    }

    #[test]
    fn a_single_positioned_channel_is_mono() {
        let left = Layout::of(&Channels::Positioned(Position::FRONT_LEFT));
        assert_eq!(left, Layout::default_for(1));
    }
}
