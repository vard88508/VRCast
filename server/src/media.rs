use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use std::{sync::Arc, time::Instant};

use super::{AAC_MAX_ACCESS_UNIT_BYTES, Config, H264_MAX_NAL_UNITS, MEDIA_FRAME_HEADER_BYTES};

const H264_MAX_PARAMETER_SET_BYTES: usize = 1024;

pub(crate) enum StreamerMediaFrame {
    Audio {
        access_unit: Bytes,
        source_timestamp: u32,
    },
    Video {
        access_unit: H264AccessUnit,
        keyframe: bool,
        source_timestamp: u32,
    },
}

#[derive(Clone)]
pub(crate) enum AudioMessage {
    Wake,
    Frame {
        access_unit: Bytes,
        media_timestamp: u64,
        published_at: Instant,
    },
}

#[derive(Clone)]
pub(crate) enum VideoMessage {
    Wake,
    Frame(VideoFrame),
}

#[derive(Clone)]
pub(crate) struct VideoFrame {
    pub(crate) access_unit: H264AccessUnit,
    pub(crate) keyframe: bool,
    pub(crate) media_timestamp: u64,
    pub(crate) published_at: Instant,
}

pub(crate) fn validate_aac_access_unit(access_unit: &[u8]) -> Result<(), &'static str> {
    if access_unit.len() < 4 {
        return Err("aac frame is too small");
    }
    if access_unit.len() > AAC_MAX_ACCESS_UNIT_BYTES {
        return Err("aac frame is too large");
    }
    if looks_like_adts_frame(access_unit) {
        return Err("expected raw AAC access units, got ADTS");
    }
    if let Some(reason) = rejected_media_signature(access_unit) {
        return Err(reason);
    }
    Ok(())
}

pub(crate) fn parse_streamer_media_frame(
    frame: Bytes,
    config: &Config,
) -> Result<StreamerMediaFrame, &'static str> {
    let Some((&kind, _)) = frame.split_first() else {
        return Err("media frame is empty");
    };

    match kind {
        0x00 => {
            if frame.len() < MEDIA_FRAME_HEADER_BYTES {
                return Err("audio frame header is too small");
            }
            let source_timestamp = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]);
            let access_unit = frame.slice(MEDIA_FRAME_HEADER_BYTES..);
            validate_aac_access_unit(&access_unit)?;
            Ok(StreamerMediaFrame::Audio {
                access_unit,
                source_timestamp,
            })
        }
        0x01 | 0x02 => {
            if !config.video_enabled() {
                return Err("video is disabled on this server");
            }
            if frame.len() < MEDIA_FRAME_HEADER_BYTES {
                return Err("video frame header is too small");
            }
            let keyframe = kind == 0x01;
            let source_timestamp = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]);
            let access_unit = H264AccessUnit::parse(
                frame.slice(MEDIA_FRAME_HEADER_BYTES..),
                keyframe,
                config.max_h264_frame_bytes,
            )?;
            Ok(StreamerMediaFrame::Video {
                access_unit,
                keyframe,
                source_timestamp,
            })
        }
        _ => Err("unknown media frame type"),
    }
}

// Store checked offsets once, alongside the immutable Annex B bytes shared by all viewers.
#[derive(Clone, Debug)]
pub(crate) struct H264AccessUnit {
    bytes: Bytes,
    index: NalIndex,
}

#[derive(Clone, Debug)]
enum NalIndex {
    One((u32, u32)),
    Many(Arc<[(u32, u32)]>),
}

impl H264AccessUnit {
    pub(crate) fn parse(
        bytes: Bytes,
        keyframe: bool,
        max_bytes: usize,
    ) -> Result<Self, &'static str> {
        if bytes.len() < 5 {
            return Err("h264 access unit is too small");
        }
        if bytes.len() > max_bytes || bytes.len() > u32::MAX as usize {
            return Err("h264 access unit is too large");
        }
        if let Some(reason) = rejected_container_signature(&bytes) {
            return Err(reason);
        }

        let mut saw_slice = false;
        let mut saw_idr = false;
        let mut offsets = [(0, 0); H264_MAX_NAL_UNITS];
        let mut count = 0;
        let mut next = find_h264_start_code(&bytes, 0);
        if next.is_none() {
            return Err("expected annex-b h264 start code");
        }
        while let Some((prefix, len)) = next {
            let start = prefix + len;
            next = find_h264_start_code(&bytes, start);
            let end = next.map_or(bytes.len(), |(i, _)| i);
            if start == end {
                continue;
            }
            let slot = offsets.get_mut(count).ok_or("too many h264 nal units")?;
            *slot = (start as u32, end as u32);
            count += 1;
            let header = bytes[start];
            if header & 0x80 != 0 {
                return Err("h264 forbidden zero bit is set");
            }
            match header & 0x1f {
                1 => saw_slice = true,
                5 => {
                    saw_slice = true;
                    saw_idr = true;
                }
                6..=12 | 14 => {}
                _ => return Err("unsupported h264 nal unit"),
            }
        }

        if !saw_slice {
            return Err("h264 access unit has no video slice");
        }
        if keyframe && !saw_idr {
            return Err("h264 keyframe has no idr slice");
        }
        let index = if count == 1 {
            NalIndex::One(offsets[0])
        } else {
            NalIndex::Many(Arc::from(&offsets[..count]))
        };
        Ok(Self { bytes, index })
    }

    pub(crate) fn len(&self) -> usize {
        self.bytes.len()
    }
    pub(crate) fn into_bytes(self) -> Bytes {
        self.bytes
    }

    pub(crate) fn nals(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        let offsets = match &self.index {
            NalIndex::One(pair) => std::slice::from_ref(pair),
            NalIndex::Many(pairs) => pairs.as_ref(),
        };
        offsets
            .iter()
            .map(|&(s, e)| &self.bytes[s as usize..e as usize])
    }

    pub(crate) fn sdp_fmtp(&self) -> Result<String, &'static str> {
        let find = |kind| self.nals().find(|nal| nal[0] & 0x1f == kind);
        let sps = find(7).ok_or("h264 access unit has no sps")?;
        let pps = find(8).ok_or("h264 access unit has no pps")?;
        if sps.len() < 4 {
            return Err("h264 sps is too small");
        }
        if sps.len() > H264_MAX_PARAMETER_SET_BYTES || pps.len() > H264_MAX_PARAMETER_SET_BYTES {
            return Err("h264 parameter set is too large");
        }
        let mut fmtp = format!(
            "packetization-mode=1; profile-level-id={:02x}{:02x}{:02x}; sprop-parameter-sets=",
            sps[1], sps[2], sps[3]
        );
        STANDARD.encode_string(sps, &mut fmtp);
        fmtp.push(',');
        STANDARD.encode_string(pps, &mut fmtp);
        Ok(fmtp)
    }
}

fn find_h264_start_code(data: &[u8], from: usize) -> Option<(usize, usize)> {
    let mut i = from;
    while i + 3 <= data.len() {
        if data[i] == 0 && data[i + 1] == 0 {
            if data[i + 2] == 1 {
                return Some((i, 3));
            }
            if i + 4 <= data.len() && data[i + 2] == 0 && data[i + 3] == 1 {
                return Some((i, 4));
            }
        }
        i += 1;
    }
    None
}

fn rejected_media_signature(frame: &[u8]) -> Option<&'static str> {
    if let Some(reason) = rejected_container_signature(frame) {
        return Some(reason);
    }
    if frame.starts_with(&[0x00, 0x00, 0x01]) || frame.starts_with(&[0x00, 0x00, 0x00, 0x01]) {
        return Some("video codecs are not accepted");
    }
    None
}

fn rejected_container_signature(frame: &[u8]) -> Option<&'static str> {
    if frame.starts_with(b"ftyp") || frame.get(4..8) == Some(b"ftyp") {
        return Some("container formats are not accepted");
    }
    if frame.starts_with(b"OggS")
        || frame.starts_with(b"RIFF")
        || frame.starts_with(b"fLaC")
        || frame.starts_with(b"ID3")
        || frame.starts_with(&[0x1a, 0x45, 0xdf, 0xa3])
    {
        return Some("container formats are not accepted");
    }
    if frame[0] == 0x47 && frame.len() >= 188 && frame.get(188) == Some(&0x47) {
        return Some("mpeg-ts is not accepted");
    }
    if frame[0] == 0xff && (frame[1] & 0xe0) == 0xe0 {
        return Some("mpeg audio is not accepted");
    }
    None
}

fn looks_like_adts_frame(frame: &[u8]) -> bool {
    if frame.len() < 7 || frame[0] != 0xff || (frame[1] & 0xf0) != 0xf0 {
        return false;
    }

    let protection_absent = (frame[1] & 0x01) != 0;
    let header_len = if protection_absent { 7 } else { 9 };
    let frame_len = (((frame[3] & 0x03) as usize) << 11)
        | ((frame[4] as usize) << 3)
        | (((frame[5] & 0xe0) as usize) >> 5);

    frame_len == frame.len() && frame_len >= header_len
}
