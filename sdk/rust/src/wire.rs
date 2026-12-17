use std::borrow::Cow;
use std::error::Error as StdError;
use std::ops::Range;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};
use zstd::bulk::{Compressor, Decompressor};
use zstd::zstd_safe::{DParameter, find_frame_compressed_size, get_frame_content_size};

use crate::{Error, Event, Result, Uuid};

const MAGIC: &[u8; 8] = b"\x89TPG\r\n\x1a\n";
const ARRAY_PREFIX: &[u8; 12] = &[0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 17];
const HEADER: usize = 14;
const OVERHEAD: usize = HEADER + 4;
const MIN_SAVINGS: usize = 32;
const THRESHOLD: usize = 512;
pub(crate) const MAX_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const FRAME_COUNT: usize = 64;

#[derive(Debug)]
pub(crate) struct Interval(i64);

impl Interval {
    pub(crate) fn new(duration: Duration) -> Result<Self> {
        if !duration.subsec_nanos().is_multiple_of(1_000) {
            return Err(Error::InvalidInput(
                "duration must be a whole number of microseconds",
            ));
        }
        let micros = i64::try_from(duration.as_micros())
            .map_err(|_| Error::InvalidInput("duration exceeds PostgreSQL's interval range"))?;
        Ok(Self(micros))
    }

    pub(crate) fn positive(duration: Duration) -> Result<Self> {
        if duration.is_zero() {
            return Err(Error::InvalidInput("duration must be positive"));
        }
        Self::new(duration)
    }

    pub(crate) fn seconds(seconds: i32) -> Result<Self> {
        if seconds <= 0 {
            return Err(Error::InvalidInput(
                "rate window must be at least one second",
            ));
        }
        Ok(Self(i64::from(seconds) * 1_000_000))
    }
}

impl ToSql for Interval {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn StdError + Send + Sync>> {
        out.put_i64(self.0);
        out.put_i32(0); // days
        out.put_i32(0); // months
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::INTERVAL
    }

    to_sql_checked!();
}

// The 14-byte envelope header is magic, version, kind and a big-endian length.
fn envelope(kind: u8, raw_size: usize, body: &[u8]) -> Vec<u8> {
    let mut framed = Vec::with_capacity(body.len() + OVERHEAD);
    framed.extend_from_slice(MAGIC);
    framed.extend_from_slice(&[1, kind]);
    framed.put_u32(raw_size as u32);
    framed.extend_from_slice(body);
    framed.put_u32(crc32fast::hash(&framed));
    framed
}

pub(crate) struct Encoder {
    enabled: bool,
    zstd: Option<Compressor<'static>>,
}

impl Encoder {
    pub(crate) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            zstd: None,
        }
    }

    fn compress(&mut self, input: &[u8], min_savings: usize) -> Result<Option<Vec<u8>>> {
        if !self.enabled || input.len() < THRESHOLD || input.len() <= OVERHEAD + min_savings {
            return Ok(None);
        }
        if self.zstd.is_none() {
            let mut zstd = Compressor::new(1)?;
            zstd.include_checksum(true)?;
            self.zstd = Some(zstd);
        }
        let compressed = self
            .zstd
            .as_mut()
            .expect("compressor initialized")
            .compress(input)?;
        Ok((compressed.len() + OVERHEAD + min_savings <= input.len()).then_some(compressed))
    }

    pub(crate) fn encode<'a>(&mut self, payload: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        if let Some(compressed) = self.compress(payload, MIN_SAVINGS)? {
            return Ok(Cow::Owned(envelope(1, payload.len(), &compressed)));
        }
        if payload.starts_with(MAGIC) {
            return Ok(Cow::Owned(envelope(0, payload.len(), payload)));
        }
        Ok(Cow::Borrowed(payload))
    }
}

pub(crate) fn pack(events: &[Event<'_>]) -> Result<Option<Vec<Vec<u8>>>> {
    let mut raw = Vec::new();
    let mut frames = Vec::with_capacity(events.len().div_ceil(FRAME_COUNT));
    let mut encoder = Encoder::new(true);
    let mut rest = events;
    while !rest.is_empty() {
        // A tail of 65 needs 63 + 2 because a shared frame has at least two members.
        let n = if rest.len() == FRAME_COUNT + 1 {
            FRAME_COUNT - 1
        } else {
            rest.len().min(FRAME_COUNT)
        };
        let (chunk, tail) = rest.split_at(n);
        rest = tail;
        let size = 20 + 4 * n + chunk.iter().map(|e| e.payload.len()).sum::<usize>();
        if size > MAX_BYTES {
            return Ok(None);
        }
        raw.clear();
        raw.reserve_exact(size);
        raw.extend_from_slice(ARRAY_PREFIX);
        raw.put_i32(n as i32);
        raw.put_i32(1);
        for event in chunk {
            raw.put_i32(event.payload.len() as i32);
            raw.extend_from_slice(event.payload);
        }
        let Some(compressed) = encoder.compress(&raw, (36 * n + 1).max(MIN_SAVINGS))? else {
            return Ok(None);
        };
        frames.push(envelope(1, size, &compressed));
    }
    Ok(Some(frames))
}

#[derive(Default)]
pub(crate) struct Decoder {
    zstd: Option<Decompressor<'static>>,
}

impl Decoder {
    pub(crate) fn payload(&mut self, wire: &[u8]) -> Result<Bytes> {
        if !wire.starts_with(MAGIC) {
            if wire.len() > MAX_BYTES {
                return Err(Error::Wire("payload exceeds 16 MiB"));
            }
            return Ok(Bytes::copy_from_slice(wire));
        }
        self.decode(wire, false)
    }

    fn decode(&mut self, wire: &[u8], shared: bool) -> Result<Bytes> {
        if wire.len() < OVERHEAD
            || wire.len() > MAX_BYTES + OVERHEAD
            || !wire.starts_with(MAGIC)
            || wire[8] != 1
        {
            return Err(Error::Wire("invalid payload envelope"));
        }
        let size = u32::from_be_bytes(wire[10..HEADER].try_into().unwrap()) as usize;
        let end = wire.len() - 4;
        if size > MAX_BYTES
            || u32::from_be_bytes(wire[end..].try_into().unwrap()) != crc32fast::hash(&wire[..end])
        {
            return Err(Error::Wire("payload size or checksum mismatch"));
        }
        let body = &wire[HEADER..end];
        match wire[9] {
            0 if !shared && body.len() == size && body.starts_with(MAGIC) => {
                Ok(Bytes::copy_from_slice(body))
            }
            1 if size >= wire.len() => {
                // Accept exactly one complete Zstd frame, with checksum and no dictionary.
                if body.len() < 13
                    || !body.starts_with(b"\x28\xb5\x2f\xfd")
                    || body[4] & 31 != 4
                    || find_frame_compressed_size(body) != Ok(body.len())
                    || get_frame_content_size(body).ok().flatten() != Some(size as u64)
                {
                    return Err(Error::Wire("invalid Zstandard frame"));
                }
                if self.zstd.is_none() {
                    let mut zstd = Decompressor::new()?;
                    zstd.set_parameter(DParameter::WindowLogMax(24))?;
                    self.zstd = Some(zstd);
                }
                let decoded = self
                    .zstd
                    .as_mut()
                    .expect("decompressor initialized")
                    .decompress(body, size)?;
                if decoded.len() != size {
                    return Err(Error::Wire("decompressed length mismatch"));
                }
                Ok(Bytes::from(decoded))
            }
            _ => Err(Error::Wire("invalid payload envelope kind")),
        }
    }

    pub(crate) fn frame(&mut self, wire: &[u8]) -> Result<Frame> {
        let data = self.decode(wire, true)?;
        if data.len() < 20 || !data.starts_with(ARRAY_PREFIX) || data[16..20] != [0, 0, 0, 1] {
            return Err(Error::Wire("invalid frame array bounds"));
        }
        let count = u32::from_be_bytes(data[12..16].try_into().unwrap()) as usize;
        if !(2..=FRAME_COUNT).contains(&count) {
            return Err(Error::Wire("invalid frame member count"));
        }
        let mut ranges = Vec::with_capacity(count);
        let mut offset = 20;
        for _ in 0..count {
            let len = data
                .get(offset..offset + 4)
                .ok_or(Error::Wire("missing frame member"))?;
            let len = i32::from_be_bytes(len.try_into().unwrap());
            offset += 4;
            let end =
                offset + usize::try_from(len).map_err(|_| Error::Wire("negative member length"))?;
            if end > data.len() {
                return Err(Error::Wire("truncated frame member"));
            }
            ranges.push(offset..end);
            offset = end;
        }
        if offset != data.len() {
            return Err(Error::Wire("trailing bytes in frame"));
        }
        Ok(Frame { data, ranges })
    }
}

pub(crate) struct Frame {
    data: Bytes,
    ranges: Vec<Range<usize>>,
}

impl Frame {
    pub(crate) fn len(&self) -> usize {
        self.ranges.len()
    }

    pub(crate) fn member(&self, index: usize, shared: bool) -> Bytes {
        let range = self.ranges[index].clone();
        if shared {
            return self.data.slice(range);
        }
        Bytes::copy_from_slice(&self.data[range])
    }
}

pub(crate) fn ticket(first: Uuid, index: usize) -> Uuid {
    Uuid::from_u128((first.as_u128() & !0xfff) | (index as u128 + 1))
}
