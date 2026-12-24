//! Binary wire protocol shared by the host page, the server, and viewer pages.
//!
//! All message types are big-endian and carry the exact same layout from host
//! to server and from server to viewers, so the server can relay host messages
//! without re-encoding them:
//!
//! Config (type 1):
//!   [u8 type = 1][u32 width][u32 height][u32 fps][u32 avcc_len][avcC bytes]
//!
//! Frame (type 2):
//!   [u8 type = 2][u8 flags (bit 0 = keyframe)][u64 timestamp_us][u32 data_len][AVCC bytes]
//!
//! Audio config (type 3):
//!   [u8 type = 3][u32 sample_rate][u32 channels][u32 description_len][description bytes]
//!
//! Audio frame (type 4):
//!   [u8 type = 4][u64 timestamp_us][u32 data_len][Opus bytes]
//!
//! Keep these layouts in sync with `web/index.html`.

pub const MSG_CONFIG: u8 = 1;
pub const MSG_FRAME: u8 = 2;
pub const MSG_AUDIO_CONFIG: u8 = 3;
pub const MSG_AUDIO: u8 = 4;

/// type(1) + width(4) + height(4) + fps(4) + avcc_len(4)
pub const CONFIG_HEADER_LEN: usize = 17;
/// type(1) + flags(1) + timestamp(8) + data_len(4)
pub const FRAME_HEADER_LEN: usize = 14;
/// type(1) + sample_rate(4) + channels(4) + description_len(4)
pub const AUDIO_CONFIG_HEADER_LEN: usize = 13;
/// type(1) + timestamp(8) + data_len(4)
pub const AUDIO_HEADER_LEN: usize = 13;

pub const FLAG_KEYFRAME: u8 = 1;

pub const MAX_WIDTH: u32 = 16_384;
pub const MAX_HEIGHT: u32 = 16_384;
pub const MAX_FPS: u32 = 240;
pub const MAX_AVCC_LEN: usize = 16 * 1024;
pub const MAX_FRAME_DATA_LEN: usize = 16 * 1024 * 1024;
pub const MAX_AUDIO_SAMPLE_RATE: u32 = 192_000;
pub const MAX_AUDIO_CHANNELS: u32 = 8;
pub const MAX_AUDIO_CONFIG_LEN: usize = 4096;
pub const MAX_AUDIO_DATA_LEN: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfigHeader {
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub avcc_len: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub keyframe: bool,
    pub timestamp_us: u64,
    pub data_len: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AudioConfigHeader {
    pub sample_rate: u32,
    pub channels: u32,
    pub description_len: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AudioHeader {
    pub timestamp_us: u64,
    pub data_len: usize,
}

fn read_u32(data: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]])
}

fn read_u64(data: &[u8], at: usize) -> u64 {
    u64::from_be_bytes([
        data[at],
        data[at + 1],
        data[at + 2],
        data[at + 3],
        data[at + 4],
        data[at + 5],
        data[at + 6],
        data[at + 7],
    ])
}

/// Parse and validate a config message produced by the host encoder.
pub fn parse_config_message(data: &[u8]) -> Result<ConfigHeader, &'static str> {
    if data.len() < CONFIG_HEADER_LEN {
        return Err("config message too short");
    }
    if data[0] != MSG_CONFIG {
        return Err("not a config message");
    }
    let width = read_u32(data, 1);
    let height = read_u32(data, 5);
    let fps = read_u32(data, 9);
    let avcc_len = read_u32(data, 13) as usize;

    if width == 0 || height == 0 || width > MAX_WIDTH || height > MAX_HEIGHT {
        return Err("invalid video dimensions in config");
    }
    if fps == 0 || fps > MAX_FPS {
        return Err("invalid fps in config");
    }
    if !(7..=MAX_AVCC_LEN).contains(&avcc_len) {
        return Err("invalid avcC length in config");
    }
    if data.len() != CONFIG_HEADER_LEN + avcc_len {
        return Err("config length mismatch");
    }

    let avcc = &data[CONFIG_HEADER_LEN..];
    // AVCDecoderConfigurationRecord: configurationVersion must be 1, and the
    // record must carry at least one SPS and one PPS.
    if avcc[0] != 1 || (avcc[5] & 0x1f) == 0 {
        return Err("invalid avcC record in config");
    }

    Ok(ConfigHeader {
        width,
        height,
        fps,
        avcc_len,
    })
}

/// Parse and validate a frame message produced by the host encoder.
pub fn parse_frame_message(data: &[u8]) -> Result<FrameHeader, &'static str> {
    if data.len() < FRAME_HEADER_LEN {
        return Err("frame message too short");
    }
    if data[0] != MSG_FRAME {
        return Err("not a frame message");
    }
    let flags = data[1];
    if flags & !FLAG_KEYFRAME != 0 {
        return Err("unknown frame flags");
    }
    let timestamp_us = read_u64(data, 2);
    let data_len = read_u32(data, 10) as usize;
    if data_len == 0 || data_len > MAX_FRAME_DATA_LEN {
        return Err("invalid frame payload length");
    }
    if data.len() != FRAME_HEADER_LEN + data_len {
        return Err("frame length mismatch");
    }
    Ok(FrameHeader {
        keyframe: flags & FLAG_KEYFRAME != 0,
        timestamp_us,
        data_len,
    })
}

/// Parse and validate an audio config message produced by the host encoder.
pub fn parse_audio_config_message(data: &[u8]) -> Result<AudioConfigHeader, &'static str> {
    if data.len() < AUDIO_CONFIG_HEADER_LEN {
        return Err("audio config message too short");
    }
    if data[0] != MSG_AUDIO_CONFIG {
        return Err("not an audio config message");
    }
    let sample_rate = read_u32(data, 1);
    let channels = read_u32(data, 5);
    let description_len = read_u32(data, 9) as usize;
    if sample_rate == 0 || sample_rate > MAX_AUDIO_SAMPLE_RATE {
        return Err("invalid audio sample rate in config");
    }
    if !(1..=MAX_AUDIO_CHANNELS).contains(&channels) {
        return Err("invalid audio channel count in config");
    }
    if description_len > MAX_AUDIO_CONFIG_LEN
        || data.len() != AUDIO_CONFIG_HEADER_LEN + description_len
    {
        return Err("audio config length mismatch");
    }
    Ok(AudioConfigHeader {
        sample_rate,
        channels,
        description_len,
    })
}

/// Parse and validate an encoded audio message produced by the host encoder.
pub fn parse_audio_message(data: &[u8]) -> Result<AudioHeader, &'static str> {
    if data.len() < AUDIO_HEADER_LEN {
        return Err("audio message too short");
    }
    if data[0] != MSG_AUDIO {
        return Err("not an audio message");
    }
    let timestamp_us = read_u64(data, 1);
    let data_len = read_u32(data, 9) as usize;
    if data_len == 0 || data_len > MAX_AUDIO_DATA_LEN {
        return Err("invalid audio payload length");
    }
    if data.len() != AUDIO_HEADER_LEN + data_len {
        return Err("audio message length mismatch");
    }
    Ok(AudioHeader {
        timestamp_us,
        data_len,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};

    fn config(width: u32, height: u32, fps: u32, avcc: &[u8]) -> BytesMut {
        let mut b = BytesMut::new();
        b.put_u8(MSG_CONFIG);
        b.put_u32(width);
        b.put_u32(height);
        b.put_u32(fps);
        b.put_u32(avcc.len() as u32);
        b.put_slice(avcc);
        b
    }

    fn frame(flags: u8, ts: u64, payload: &[u8]) -> BytesMut {
        let mut b = BytesMut::new();
        b.put_u8(MSG_FRAME);
        b.put_u8(flags);
        b.put_u64(ts);
        b.put_u32(payload.len() as u32);
        b.put_slice(payload);
        b
    }

    // Minimal structurally valid avcC: version 1, 1 SPS, 1 PPS.
    fn avcc() -> Vec<u8> {
        vec![
            1, 0x42, 0xe0, 0x2a, 0xff, 0xe1, 0x00, 0x04, 0x67, 0x42, 0xe0, 0x2a, 0x01, 0x00, 0x02,
            0x68, 0xce,
        ]
    }

    #[test]
    fn parses_valid_config_and_frame() {
        let cfg = config(1920, 1080, 60, &avcc());
        let hdr = parse_config_message(&cfg).unwrap();
        assert_eq!((hdr.width, hdr.height, hdr.fps), (1920, 1080, 60));
        assert_eq!(hdr.avcc_len, avcc().len());

        let frm = frame(FLAG_KEYFRAME, 123_456, &[1, 2, 3, 4]);
        let hdr = parse_frame_message(&frm).unwrap();
        assert!(hdr.keyframe);
        assert_eq!(hdr.timestamp_us, 123_456);
        assert_eq!(hdr.data_len, 4);
    }

    fn audio_config(sample_rate: u32, channels: u32, description: &[u8]) -> BytesMut {
        let mut b = BytesMut::new();
        b.put_u8(MSG_AUDIO_CONFIG);
        b.put_u32(sample_rate);
        b.put_u32(channels);
        b.put_u32(description.len() as u32);
        b.put_slice(description);
        b
    }

    fn audio_frame(ts: u64, payload: &[u8]) -> BytesMut {
        let mut b = BytesMut::new();
        b.put_u8(MSG_AUDIO);
        b.put_u64(ts);
        b.put_u32(payload.len() as u32);
        b.put_slice(payload);
        b
    }

    #[test]
    fn parses_valid_audio_messages() {
        let cfg = audio_config(48_000, 2, b"OpusHead");
        let hdr = parse_audio_config_message(&cfg).unwrap();
        assert_eq!(
            (hdr.sample_rate, hdr.channels, hdr.description_len),
            (48_000, 2, 8)
        );

        let packet = audio_frame(42, &[1, 2, 3, 4]);
        let hdr = parse_audio_message(&packet).unwrap();
        assert_eq!(hdr.timestamp_us, 42);
        assert_eq!(hdr.data_len, 4);
    }

    #[test]
    fn rejects_malformed_audio_messages() {
        assert!(parse_audio_config_message(&[]).is_err());
        assert!(parse_audio_config_message(&audio_config(0, 2, &[])).is_err());
        assert!(parse_audio_config_message(&audio_config(48_000, 0, &[])).is_err());
        assert!(parse_audio_config_message(&audio_config(48_000, 9, &[])).is_err());
        let mut bad = audio_config(48_000, 2, b"OpusHead");
        bad.put_u8(0);
        assert!(parse_audio_config_message(&bad).is_err());

        assert!(parse_audio_message(&[]).is_err());
        assert!(parse_audio_message(&audio_frame(0, &[])).is_err());
        let mut bad = audio_frame(0, &[1, 2]);
        bad.put_u8(9);
        assert!(parse_audio_message(&bad).is_err());
    }

    #[test]
    fn rejects_malformed_messages() {
        assert!(parse_config_message(&[]).is_err());
        assert!(parse_config_message(&config(0, 1080, 60, &avcc())).is_err());
        assert!(parse_config_message(&config(1920, 1080, 0, &avcc())).is_err());
        assert!(parse_config_message(&config(1920, 1080, 60, &avcc()[..6])).is_err());
        let mut bad = config(1920, 1080, 60, &avcc());
        bad.put_u8(0);
        assert!(parse_config_message(&bad).is_err());
        let mut bad_avcc = avcc();
        bad_avcc[0] = 2;
        assert!(parse_config_message(&config(1920, 1080, 60, &bad_avcc)).is_err());

        assert!(parse_frame_message(&[]).is_err());
        assert!(parse_frame_message(&frame(0, 0, &[])).is_err());
        assert!(parse_frame_message(&frame(0b10, 0, &[1])).is_err());
        let mut bad = frame(0, 0, &[1, 2]);
        bad.put_u8(3);
        assert!(parse_frame_message(&bad).is_err());
    }
}
