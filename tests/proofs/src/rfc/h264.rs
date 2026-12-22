//! RFC 6184 H.264 `profile-level-id` parsing specification.
//!
//! [`ProfileLevelId::parse_ascii_bytes`] parses six ASCII hexadecimal bytes
//! into a normalized [`Profile`] and [`LevelIdc`] pair before router
//! negotiation compares H.264 capabilities across peers. RFC 6184 maps
//! multiple `(profile_idc, profile-iop)` combinations with wildcard constraint
//! bits onto normalized sub-profiles, and uses distinct Level 1b encodings for
//! Baseline, Main and Extended versus High-family profiles.
//!
//! ```text
//! 6 lowercase ASCII hex bytes:  P1 P0  I1 I0  L1 L0
//!                                 |      |      |
//!                                 v      v      v
//!                          profile_idc  iop  level_idc
//!                                 \      |      /
//!                                  v     v     v
//!             +---------------------------+-----------------------------+
//!             | Model::profile_from_bytes | Model::normalized_level_idc |
//!             | 15 masked/exact rows      | 0x42/0x4D/0x58:             |
//!             | low 4 iop bits == 0       |   9 -> None                 |
//!             |                           |  11 & cs3 -> Level1B        |
//!             |                           |  11 & !cs3 -> Level1_1      |
//!             |                           | other families:             |
//!             |                           |   9 -> Level1B              |
//!             +-------------+-------------+--------------+--------------+
//!                           |                            |
//!                           +----------> Model <---------+
//!                                  (profile, level)
//! ```
//!
//! # Assumptions and exclusions
//!
//! - Input uses six lowercase ASCII hexadecimal bytes (`0-9`, `a-f`) covering
//!   all `2^24` raw byte triples.
//! - Excludes wrong-length slices and non-hex bytes (covered by
//!   `tests/miri/rtp_negotiation.rs`).
//! - Excludes uppercase and mixed-case hexadecimal tokens.
//! - Excludes [`ProfileLevelId::packed_value`], [`ProfileLevelId::fmtp_value`],
//!   `h264_critical_settings_match` in `o-sfu-router` and raw token checks in
//!   `o-sfu-transport` (`is_promoted_format`).

use o_sfu_rfc::rtp::h264::{LevelIdc, Profile, ProfileLevelId};

#[cfg(not(kani))]
use crate::kani_stub as kani;

/// Independent RFC 6184 reference value for a parsed `profile-level-id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Model {
    /// Normalized H.264 sub-profile from `profile_idc` and `profile-iop`.
    pub profile: Profile,
    /// Normalized H.264 decoder capability level after Level 1b rules.
    pub level: LevelIdc,
}

impl Model {
    /// Parses `(profile_idc, profile_iop, level_idc)` using the independent
    /// RFC 6184 profile table and Level 1b rules.
    #[must_use]
    pub fn parse(profile_idc: u8, profile_iop: u8, level_idc: u8) -> Option<Self> {
        let profile = Self::profile_from_bytes(profile_idc, profile_iop)?;
        let level = Self::normalized_level_idc(profile_idc, profile_iop, level_idc)?;
        Some(Self { profile, level })
    }

    /// Maps a parsed production [`ProfileLevelId`] into the reference [`Model`].
    #[must_use]
    pub const fn snapshot(parsed: ProfileLevelId) -> Self {
        Self {
            profile: parsed.profile(),
            level: parsed.level(),
        }
    }

    /// Independent RFC 6184 section 8.1 level normalization table.
    ///
    /// Baseline (`0x42`), Main (`0x4D`) and Extended (`0x58`) reject
    /// `level_idc=9` and encode Level 1b as `level_idc=11` with
    /// `constraint_set3_flag` set.
    fn normalized_level_idc(profile_idc: u8, profile_iop: u8, level_idc: u8) -> Option<LevelIdc> {
        if matches!(profile_idc, 0x42 | 0x4D | 0x58) {
            if level_idc == 9 {
                return None;
            }
            if level_idc == 11 {
                return if (profile_iop & support::CONSTRAINT_SET3_FLAG) != 0 {
                    Some(LevelIdc::Level1B)
                } else {
                    Some(LevelIdc::Level1_1)
                };
            }
        }
        match level_idc {
            9 => Some(LevelIdc::Level1B),
            10 => Some(LevelIdc::Level1),
            11 => Some(LevelIdc::Level1_1),
            12 => Some(LevelIdc::Level1_2),
            13 => Some(LevelIdc::Level1_3),
            20 => Some(LevelIdc::Level2),
            21 => Some(LevelIdc::Level2_1),
            22 => Some(LevelIdc::Level2_2),
            30 => Some(LevelIdc::Level3),
            31 => Some(LevelIdc::Level3_1),
            32 => Some(LevelIdc::Level3_2),
            40 => Some(LevelIdc::Level4),
            41 => Some(LevelIdc::Level4_1),
            42 => Some(LevelIdc::Level4_2),
            50 => Some(LevelIdc::Level5),
            51 => Some(LevelIdc::Level5_1),
            52 => Some(LevelIdc::Level5_2),
            _ => None,
        }
    }

    /// Independent RFC 6184 Table 5 profile-equivalence matcher.
    ///
    /// Each tuple gives `(normalized profile, profile_idc, iop_mask, expected_bits)`.
    fn profile_from_bytes(profile_idc: u8, profile_iop: u8) -> Option<Profile> {
        const PATTERNS: &[(Profile, u8, u8, u8)] = &[
            (Profile::ConstrainedBaseline, 0x42, 0b0100_1111, 0b0100_0000),
            (Profile::ConstrainedBaseline, 0x4D, 0b1000_1111, 0b1000_0000),
            (Profile::ConstrainedBaseline, 0x58, 0b1100_1111, 0b1100_0000),
            (Profile::Baseline, 0x42, 0b0100_1111, 0b0000_0000),
            (Profile::Baseline, 0x58, 0b1100_1111, 0b1000_0000),
            (Profile::Main, 0x4D, 0b1010_1111, 0b0000_0000),
            (Profile::Extended, 0x58, 0b1100_1111, 0b0000_0000),
            (Profile::High, 0x64, 0b1111_1111, 0b0000_0000),
            (Profile::High10, 0x6E, 0b1111_1111, 0b0000_0000),
            (Profile::High422, 0x7A, 0b1111_1111, 0b0000_0000),
            (Profile::High444Predictive, 0xF4, 0b1111_1111, 0b0000_0000),
            (Profile::High10Intra, 0x6E, 0b1111_1111, 0b0001_0000),
            (Profile::High422Intra, 0x7A, 0b1111_1111, 0b0001_0000),
            (Profile::High444Intra, 0xF4, 0b1111_1111, 0b0001_0000),
            (Profile::Cavlc444Intra, 0x2C, 0b1111_1111, 0b0001_0000),
        ];

        PATTERNS
            .iter()
            .find_map(|(profile, expected_profile_idc, mask, expected_bits)| {
                (*expected_profile_idc == profile_idc && (profile_iop & *mask) == *expected_bits)
                    .then_some(*profile)
            })
    }
}

/// Kani symbolic exhaustive-input proof for [`ProfileLevelId::parse_ascii_bytes`].
///
/// Verifies every 24-bit byte triple encoded as six lowercase ASCII hex bytes
/// against [`Model::parse`] through [`Model::snapshot`].
#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), expect(dead_code, reason = "only Kani calls this harness"))]
fn proves_h264_profile_level_id_parse_matches_rfc_patterns() {
    let [profile_idc, profile_iop, level_idc] = kani::any::<[u8; 3]>();
    let token = support::hex_profile_level_id(profile_idc, profile_iop, level_idc);
    let parsed = ProfileLevelId::parse_ascii_bytes(&token);
    let expected = Model::parse(profile_idc, profile_iop, level_idc);

    assert_eq!(parsed.map(Model::snapshot), expected);
}

#[doc(hidden)]
mod support {
    pub(super) const CONSTRAINT_SET3_FLAG: u8 = 0x10;

    pub(super) fn hex_profile_level_id(profile_idc: u8, profile_iop: u8, level_idc: u8) -> [u8; 6] {
        [
            lower_hex_digit(profile_idc >> 4),
            lower_hex_digit(profile_idc & 0x0F),
            lower_hex_digit(profile_iop >> 4),
            lower_hex_digit(profile_iop & 0x0F),
            lower_hex_digit(level_idc >> 4),
            lower_hex_digit(level_idc & 0x0F),
        ]
    }

    fn lower_hex_digit(nibble: u8) -> u8 {
        match nibble {
            0..=9 => b'0' + nibble,
            10..=15 => b'a' + (nibble - 10),
            _ => b'0',
        }
    }
}
