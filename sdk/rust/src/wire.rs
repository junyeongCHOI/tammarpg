use std::borrow::Cow;
use std::error::Error as StdError;
use std::ops::Range;
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{BufMut, Bytes, BytesMut};
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};
use zstd::bulk::{Compressor, Decompressor};
use zstd::zstd_safe::{DParameter, find_frame_compressed_size, get_frame_content_size};

use crate::{Compression, Error, Event, Result, Uuid};

const MAGIC: &[u8; 8] = b"\x89TPG\r\n\x1a\n";
const ARRAY_PREFIX: &[u8; 12] = &[0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 17];
const HEADER: usize = 14;
const OVERHEAD: usize = HEADER + 4;
const TEXT_MAGIC: &str = "~pqz1:";
pub(crate) const MAX_BATCH_PAYLOAD: usize = (1 << 30) - (1 << 20);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CompressionOptions {
    pub level: i32,
    pub threshold_bytes: usize,
    pub min_savings_bytes: usize,
    pub max_bytes: usize,
}

impl Default for CompressionOptions {
    fn default() -> Self {
        Self {
            level: 1,
            threshold_bytes: 512,
            min_savings_bytes: 32,
            max_bytes: MAX_BYTES,
        }
    }
}

impl CompressionOptions {
    pub(crate) fn check(self) -> Result<()> {
        if !(1..=9).contains(&self.level)
            || !(1..=MAX_BATCH_PAYLOAD).contains(&self.max_bytes)
            || self.threshold_bytes > MAX_BATCH_PAYLOAD
            || self.min_savings_bytes > MAX_BATCH_PAYLOAD
        {
            return Err(Error::InvalidInput(
                "invalid Zstandard level or payload bounds",
            ));
        }
        Ok(())
    }

    pub(crate) fn payload(self, size: usize) -> Result<()> {
        if size > self.max_bytes {
            return Err(Error::InvalidInput("payload exceeds max_bytes"));
        }
        Ok(())
    }
}

/// Standalone codec for the binary and text formats used by the SDKs.
pub struct PayloadCodec {
    encoder: Encoder,
    decoder: Decoder,
}

impl PayloadCodec {
    pub fn new(options: CompressionOptions) -> Result<Self> {
        options.check()?;
        Ok(Self {
            encoder: Encoder::new(Compression::Individual, options),
            decoder: Decoder::new(Compression::Individual, options),
        })
    }

    pub fn check_size(&self, payload: &[u8]) -> Result<()> {
        self.encoder.options.payload(payload.len())
    }

    /// Whether a size-checked body can bypass compression and escaping.
    pub fn can_store_raw(&self, payload: &[u8]) -> bool {
        payload.len() < self.encoder.options.threshold_bytes && !payload.starts_with(MAGIC)
    }

    pub fn encode<'a>(&mut self, payload: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        self.encoder.encode(payload)
    }

    pub fn decode(&mut self, wire: &[u8]) -> Result<Bytes> {
        self.decoder.payload(wire)
    }

    /// Only accept a compressed envelope, with the configured payload limit.
    pub fn decode_frame(&mut self, wire: &[u8]) -> Result<Bytes> {
        self.decoder.compressed(wire)
    }

    pub fn encode_text<'a>(&mut self, payload: &'a str) -> Result<Cow<'a, str>> {
        self.encoder.text(payload)
    }

    pub fn decode_text(&mut self, wire: &str) -> Result<String> {
        self.decoder.text(wire)
    }
}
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
    mode: Compression,
    options: CompressionOptions,
    zstd: Option<Compressor<'static>>,
}

impl Encoder {
    pub(crate) fn new(mode: Compression, options: CompressionOptions) -> Self {
        Self {
            mode,
            options,
            zstd: None,
        }
    }

    fn compress(&mut self, input: &[u8], min_savings: usize) -> Result<Option<Vec<u8>>> {
        if matches!(self.mode, Compression::Disabled | Compression::Off)
            || input.len() < self.options.threshold_bytes
            || input.len() <= OVERHEAD + min_savings
        {
            return Ok(None);
        }
        if self.zstd.is_none() {
            let mut zstd = Compressor::new(self.options.level)?;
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
        self.options.payload(payload.len())?;
        if let Some(compressed) = self.compress(payload, self.options.min_savings_bytes)? {
            return Ok(Cow::Owned(envelope(1, payload.len(), &compressed)));
        }
        if self.mode != Compression::Off && payload.starts_with(MAGIC) {
            return Ok(Cow::Owned(envelope(0, payload.len(), payload)));
        }
        Ok(Cow::Borrowed(payload))
    }

    pub(crate) fn text<'a>(&mut self, payload: &'a str) -> Result<Cow<'a, str>> {
        self.options.payload(payload.len())?;
        if payload.contains('\0') {
            return Err(Error::InvalidInput("expected text without NUL"));
        }
        if let Some(body) = self.compress(payload.as_bytes(), self.options.min_savings_bytes)?
            && 7 + 4 * (body.len() + OVERHEAD).div_ceil(3) + self.options.min_savings_bytes
                <= payload.len()
        {
            let mut encoded = String::from("~pqz1:z");
            STANDARD.encode_string(envelope(1, payload.len(), &body), &mut encoded);
            return Ok(Cow::Owned(encoded));
        }
        if self.mode != Compression::Off && payload.starts_with(TEXT_MAGIC) {
            return Ok(Cow::Owned(format!("~pqz1:r{payload}")));
        }
        Ok(Cow::Borrowed(payload))
    }
}

pub(crate) fn pack(
    events: &[Event<'_>],
    options: CompressionOptions,
) -> Result<Option<Vec<Vec<u8>>>> {
    let mut raw = Vec::new();
    let mut frames = Vec::with_capacity(events.len().div_ceil(FRAME_COUNT));
    let mut encoder = Encoder::new(Compression::Shared, options);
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
        let Some(compressed) =
            encoder.compress(&raw, (36 * n + 1).max(options.min_savings_bytes))?
        else {
            return Ok(None);
        };
        frames.push(envelope(1, size, &compressed));
    }
    Ok(Some(frames))
}

pub(crate) fn compact_frame(wire: &[u8], removed: i64) -> Result<Option<Vec<u8>>> {
    let options = CompressionOptions {
        threshold_bytes: 0,
        min_savings_bytes: 0,
        ..Default::default()
    };
    let frame = Decoder::new(Compression::Shared, options).frame(wire)?;
    let mut raw = Vec::with_capacity(frame.data.len());
    raw.extend_from_slice(&frame.data[..20]);
    for (i, range) in frame.ranges.into_iter().enumerate() {
        if removed & (1 << i) != 0 {
            raw.put_i32(0);
        } else {
            raw.extend_from_slice(&frame.data[range.start - 4..range.end]);
        }
    }
    let mut encoder = Encoder::new(Compression::Shared, options);
    Ok(encoder
        .compress(&raw, 0)?
        .map(|body| envelope(1, raw.len(), &body))
        .filter(|body| body.len() < wire.len()))
}

pub(crate) struct Decoder {
    mode: Compression,
    options: CompressionOptions,
    zstd: Option<Decompressor<'static>>,
}

impl Decoder {
    pub(crate) fn new(mode: Compression, options: CompressionOptions) -> Self {
        Self {
            mode,
            options,
            zstd: None,
        }
    }

    fn raw(&self, wire: &[u8]) -> Result<bool> {
        if self.mode == Compression::Off || !wire.starts_with(MAGIC) {
            if wire.len() > self.options.max_bytes {
                return Err(Error::Wire("payload exceeds max_bytes"));
            }
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn owned(&mut self, wire: Bytes) -> Result<Bytes> {
        if self.raw(&wire)? {
            return Ok(wire);
        }
        self.decode(&wire, false)
    }

    pub(crate) fn payload(&mut self, wire: &[u8]) -> Result<Bytes> {
        if self.raw(wire)? {
            return Ok(Bytes::copy_from_slice(wire));
        }
        self.decode(wire, false)
    }

    fn compressed(&mut self, wire: &[u8]) -> Result<Bytes> {
        if wire.get(9) != Some(&1) {
            return Err(Error::Wire("expected a compressed payload"));
        }
        self.decode(wire, false)
    }

    pub(crate) fn text(&mut self, wire: &str) -> Result<String> {
        if self.mode != Compression::Off && wire.starts_with(TEXT_MAGIC) {
            if let Some(body) = wire.strip_prefix("~pqz1:z") {
                if body.len() > 4 * (self.options.max_bytes + OVERHEAD).div_ceil(3) {
                    return Err(Error::Wire("encoded text exceeds max_bytes"));
                }
                let frame = STANDARD
                    .decode(body)
                    .map_err(|_| Error::Wire("invalid Base64 payload"))?;
                let plain = self.compressed(&frame)?;
                if plain.contains(&0) {
                    return Err(Error::Wire("invalid NUL in text payload"));
                }
                return String::from_utf8(plain.into())
                    .map_err(|_| Error::Wire("invalid UTF-8 text payload"));
            }
            if let Some(raw) = wire
                .strip_prefix("~pqz1:r")
                .filter(|text| text.starts_with(TEXT_MAGIC))
            {
                self.options.payload(raw.len())?;
                return Ok(raw.to_owned());
            }
            return Err(Error::Wire("invalid escaped text"));
        }
        self.options.payload(wire.len())?;
        Ok(wire.to_owned())
    }

    fn decode(&mut self, wire: &[u8], shared: bool) -> Result<Bytes> {
        let limit = if shared {
            MAX_BYTES
        } else {
            self.options.max_bytes
        };
        if self.mode == Compression::Off
            || wire.len() < OVERHEAD
            || wire.len() > limit + OVERHEAD
            || !wire.starts_with(MAGIC)
            || wire[8] != 1
        {
            return Err(Error::Wire("invalid payload envelope"));
        }
        let size = u32::from_be_bytes(wire[10..HEADER].try_into().unwrap()) as usize;
        let end = wire.len() - 4;
        if size > limit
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
                    self.zstd = Some(Decompressor::new()?);
                }
                let zstd = self.zstd.as_mut().expect("decompressor initialized");
                let window = (usize::BITS - (limit - 1).leading_zeros()).max(10);
                zstd.set_parameter(DParameter::WindowLogMax(window))?;
                let decoded = zstd.decompress(body, size)?;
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
        let ranges = array_ranges(&data, FRAME_COUNT, 0)?;
        if ranges.len() < 2
            || ranges
                .iter()
                .any(|range| range.len() > self.options.max_bytes)
        {
            return Err(Error::Wire("invalid frame membership"));
        }
        Ok(Frame { data, ranges })
    }
}

pub(crate) fn array_ranges(data: &[u8], cap: usize, prefix: usize) -> Result<Vec<Range<usize>>> {
    if data.len() < 20 || !data.starts_with(ARRAY_PREFIX) || data[16..20] != [0, 0, 0, 1] {
        return Err(Error::Wire("invalid byte array bounds"));
    }
    let count = u32::from_be_bytes(data[12..16].try_into().unwrap()) as usize;
    if !(1..=cap).contains(&count) {
        return Err(Error::Wire("invalid byte array item count"));
    }
    let mut ranges = Vec::with_capacity(count);
    let mut offset = 20;
    for _ in 0..count {
        let len = data
            .get(offset..offset + 4)
            .ok_or(Error::Wire("missing array member"))?;
        let len = i32::from_be_bytes(len.try_into().unwrap());
        offset += 4;
        let len = usize::try_from(len).map_err(|_| Error::Wire("negative member length"))?;
        let end = offset + len;
        if len < prefix || end > data.len() {
            return Err(Error::Wire("invalid array member length"));
        }
        ranges.push(offset..end);
        offset = end;
    }
    if offset != data.len() {
        return Err(Error::Wire("trailing bytes in array"));
    }
    Ok(ranges)
}

pub(crate) fn check_batch_size(size: usize) -> Result<()> {
    if size > MAX_BATCH_PAYLOAD {
        return Err(Error::InvalidInput(
            "publication exceeds the PostgreSQL message size",
        ));
    }
    Ok(())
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
