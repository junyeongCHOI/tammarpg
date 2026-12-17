package tammarpg

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
)

const (
	wireMagic       = "\x89TPG\r\n\x1a\n"
	wireHeader      = 14
	wireOverhead    = wireHeader + 4
	wireEscaped     = 0
	wireCompressed  = 1
	maxPayloadBytes = 16 << 20
	frameMembers    = 64
	arrayHeader     = 20
)

var (
	errPayloadSize = errors.New("payload exceeds configured maximum")
	errEnvelope    = errors.New("invalid tammarpg payload envelope")
	errFrame       = errors.New("invalid tammarpg shared frame")
)

// CompressionOptions uses nil for the default 512-byte threshold and 32-byte saving.
type CompressionOptions struct {
	Mode                            CompressionMode
	Level                           int
	ThresholdBytes, MinSavingsBytes *int
	MaxBytes                        int
}

type CompressionMode uint8

const (
	Pack CompressionMode = iota
	Individual
	DecodeOnly
	Raw
)

type PayloadCodec struct {
	mode                    CompressionMode
	threshold, savings, max int
	encoder, frameEncoder   func() *zstd.Encoder
}

const maxBody = (1 << 30) - 1 - wireOverhead

func NewPayloadCodec(opts CompressionOptions) (*PayloadCodec, error) {
	c := &PayloadCodec{mode: opts.Mode, threshold: 512, savings: 32, max: opts.MaxBytes}
	if c.max == 0 {
		c.max = maxPayloadBytes
	}
	if opts.Level == 0 {
		opts.Level = 1
	}
	if opts.ThresholdBytes != nil {
		c.threshold = *opts.ThresholdBytes
	}
	if opts.MinSavingsBytes != nil {
		c.savings = *opts.MinSavingsBytes
	}
	if c.mode > Raw || opts.Level < 1 || opts.Level > 9 || c.max < 1 || c.max > maxBody || c.threshold < 0 || c.threshold > maxBody || c.savings < 0 || c.savings > maxBody {
		return nil, errors.New("invalid compression mode, level or byte limit")
	}
	level := zstd.EncoderLevelFromZstd(opts.Level)
	c.encoder = encoders[level]
	c.frameEncoder = c.encoder
	if frameEncoder := frameEncoders[level]; frameEncoder != nil {
		c.frameEncoder = frameEncoder
	}
	return c, nil
}

// Codec instances share lazy, concurrency-safe Zstandard workspaces by level.
var encoders = map[zstd.EncoderLevel]func() *zstd.Encoder{
	zstd.SpeedFastest:           newEncoder(zstd.SpeedFastest, false),
	zstd.SpeedDefault:           newEncoder(zstd.SpeedDefault, false),
	zstd.SpeedBetterCompression: newEncoder(zstd.SpeedBetterCompression, true),
	zstd.SpeedBestCompression:   newEncoder(zstd.SpeedBestCompression, true),
}

// Shared frames can save space even when payload bytes have few repeated
// sequences. Retain the existing encoding for individually compressed values.
var frameEncoders = map[zstd.EncoderLevel]func() *zstd.Encoder{
	zstd.SpeedFastest: newEncoder(zstd.SpeedFastest, true),
	zstd.SpeedDefault: newEncoder(zstd.SpeedDefault, true),
}

func newEncoder(level zstd.EncoderLevel, literals bool) func() *zstd.Encoder {
	return sync.OnceValue(func() *zstd.Encoder {
		z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(level),
			zstd.WithEncoderCRC(true), zstd.WithSingleSegment(true), zstd.WithLowerEncoderMem(true),
			zstd.WithWindowSize(128<<10), zstd.WithAllLitEntropyCompression(literals))
		if err != nil {
			panic(err)
		}
		return z
	})
}

var decoder = sync.OnceValue(func() *zstd.Decoder {
	c, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxWindow(1<<30), zstd.WithDecoderMaxMemory(1<<30), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		panic(err)
	}
	return c
})

func (c *PayloadCodec) CheckSize(body []byte) error {
	if len(body) > c.max {
		return errPayloadSize
	}
	return nil
}

func (c *PayloadCodec) CanStoreRaw(body []byte) bool {
	return c.mode == Raw || (!marked(body) && (len(body) < c.threshold || c.mode == DecodeOnly))
}

func (c *PayloadCodec) Encode(body []byte) ([]byte, error) {
	if err := c.CheckSize(body); err != nil {
		return nil, err
	}
	wire, _ := c.encode(body)
	return wire, nil
}

const textMarker = "~pqz1:"

func (c *PayloadCodec) EncodeText(value string) (string, error) {
	if len(value) > c.max {
		return "", errPayloadSize
	}
	if !utf8.ValidString(value) || strings.IndexByte(value, 0) >= 0 {
		return "", errors.New("expected UTF-8 text without NUL")
	}
	if c.mode == Raw {
		return value, nil
	}
	if c.mode != DecodeOnly && len(value) >= c.threshold {
		wire := c.compress([]byte(value), c.savings)
		if wire != nil && 7+base64.StdEncoding.EncodedLen(len(wire))+c.savings <= len(value) {
			return textMarker + "z" + base64.StdEncoding.EncodeToString(wire), nil
		}
	}
	if strings.HasPrefix(value, textMarker) {
		return textMarker + "r" + value, nil
	}
	return value, nil
}

func (c *PayloadCodec) DecodeText(value string) (string, error) {
	if c.mode != Raw && strings.HasPrefix(value, textMarker) {
		switch {
		case strings.HasPrefix(value, textMarker+"z"):
			encoded := value[7:]
			if len(encoded) > base64.StdEncoding.EncodedLen(c.max+wireOverhead) || strings.ContainsAny(encoded, "\r\n") {
				return "", errEnvelope
			}
			wire, err := base64.StdEncoding.Strict().DecodeString(encoded)
			if err != nil {
				return "", err
			}
			plain, err := c.DecodeFrame(wire)
			if err != nil {
				return "", err
			}
			text := string(plain)
			if !utf8.ValidString(text) || strings.IndexByte(text, 0) >= 0 {
				return "", errEnvelope
			}
			return text, nil
		case strings.HasPrefix(value, textMarker+"r"+textMarker):
			value = value[7:]
		default:
			return "", errEnvelope
		}
	}
	if len(value) > c.max {
		return "", errPayloadSize
	}
	return value, nil
}

func (c *PayloadCodec) DecodeFrame(wire []byte) ([]byte, error) {
	if len(wire) < wireOverhead || !marked(wire) || wire[9] != wireCompressed {
		return nil, errFrame
	}
	return decodePayload(wire, c.max)
}

func (c *PayloadCodec) Decode(wire []byte) ([]byte, error) {
	if c.mode == Raw {
		return wire, c.CheckSize(wire)
	}
	return decodePayload(wire, c.max)
}

func marked(body []byte) bool {
	return len(body) >= len(wireMagic) && string(body[:len(wireMagic)]) == wireMagic
}

// The envelope is magic, version, kind, original length, data and CRC32.
func seal(wire []byte, kind byte, originalSize int) []byte {
	copy(wire, wireMagic)
	wire[8], wire[9] = 1, kind
	binary.BigEndian.PutUint32(wire[10:wireHeader], uint32(originalSize))
	return binary.BigEndian.AppendUint32(wire, crc32.ChecksumIEEE(wire))
}

func (c *PayloadCodec) compress(body []byte, savings int) []byte {
	return c.compressWith(body, savings, c.encoder)
}

func (c *PayloadCodec) compressWith(body []byte, savings int, encoder func() *zstd.Encoder) []byte {
	if len(body) < c.threshold || len(body) <= wireOverhead+savings {
		return nil
	}
	wire := encoder().EncodeAll(body, make([]byte, wireHeader, 128))
	if len(wire)+4+savings > len(body) {
		return nil
	}
	return seal(wire, wireCompressed, len(body))
}

func (c *PayloadCodec) encode(body []byte) ([]byte, bool) {
	if c.mode < DecodeOnly {
		if wire := c.compress(body, c.savings); wire != nil {
			return wire, true
		}
	}
	if c.mode != Raw && marked(body) {
		wire := make([]byte, wireHeader, len(body)+wireOverhead)
		return seal(append(wire, body...), wireEscaped, len(body)), true
	}
	if body == nil {
		body = []byte{}
	}
	return body, false
}

func decodePayload(wire []byte, maxBytes int) ([]byte, error) {
	if !marked(wire) {
		if len(wire) > maxBytes {
			return nil, errPayloadSize
		}
		return wire, nil
	}
	if len(wire) < wireOverhead || wire[8] != 1 {
		return nil, errEnvelope
	}
	size := int(binary.BigEndian.Uint32(wire[10:wireHeader]))
	if size < 0 || size > maxBytes || len(wire) > maxBytes+wireOverhead {
		return nil, errPayloadSize
	}
	end := len(wire) - 4
	if crc32.ChecksumIEEE(wire[:end]) != binary.BigEndian.Uint32(wire[end:]) {
		return nil, errEnvelope
	}
	body := wire[wireHeader:end:end]
	switch wire[9] {
	case wireEscaped:
		if len(body) != size || !marked(body) {
			return nil, errEnvelope
		}
		return body, nil
	case wireCompressed:
		if len(wire) > size || !validZstdFrame(body, size, maxBytes) {
			return nil, errEnvelope
		}
		data, err := decoder().DecodeAll(body, make([]byte, 0, size))
		if err != nil {
			return nil, err
		}
		if len(data) != size {
			return nil, errEnvelope
		}
		return data, nil
	default:
		return nil, errEnvelope
	}
}

// A payload envelope contains exactly one Zstandard frame with a checksum,
// known content size and no dictionary.
func validZstdFrame(body []byte, size, maxBytes int) bool {
	var header zstd.Header
	if len(body) < 13 || body[4]&31 != 4 || body[4]>>6 == 3 ||
		header.Decode(body) != nil || header.Skippable || !header.HasFCS || header.FrameContentSize != uint64(size) || header.WindowSize > (uint64(1)<<max(10, bits.Len(uint(maxBytes-1)))) {
		return false
	}
	end := len(body) - 4
	for pos := header.HeaderSize; pos+3 <= end; {
		block := int(body[pos]) | int(body[pos+1])<<8 | int(body[pos+2])<<16
		pos += 3
		switch (block >> 1) & 3 {
		case 1:
			pos++
		case 3:
			return false
		default:
			pos += block >> 3
		}
		if block&1 != 0 {
			return pos == end
		}
	}
	return false
}

type frameBodies struct {
	bodies [frameMembers][]byte
	count  int
}

func (c *PayloadCodec) decodeFrame(wire []byte, frame *frameBodies) error {
	if len(wire) < wireOverhead || !marked(wire) || wire[9] != wireCompressed {
		return errFrame
	}
	data, err := decodePayload(wire, maxPayloadBytes)
	if err != nil {
		return err
	}
	if len(data) < arrayHeader ||
		binary.BigEndian.Uint64(data) != 1<<32 || binary.BigEndian.Uint32(data[8:]) != 17 ||
		binary.BigEndian.Uint32(data[16:]) != 1 {
		return errFrame
	}
	n := int(binary.BigEndian.Uint32(data[12:]))
	if n < 2 || n > frameMembers {
		return errFrame
	}
	data = data[arrayHeader:]
	for i := 0; i < n; i++ {
		if len(data) < 4 {
			return errFrame
		}
		size := int(binary.BigEndian.Uint32(data))
		data = data[4:]
		if size < 0 || size > len(data) {
			return errFrame
		}
		if size > c.max {
			return errPayloadSize
		}
		frame.bodies[i] = data[:size:size]
		data = data[size:]
	}
	if len(data) != 0 {
		return errFrame
	}
	frame.count = n
	return nil
}

func compactFrame(wire []byte, removed int64) ([]byte, error) {
	var f frameBodies
	codec := PayloadCodec{max: maxPayloadBytes, frameEncoder: encoders[zstd.SpeedFastest]}
	if err := codec.decodeFrame(wire, &f); err != nil {
		return nil, err
	}
	var events [frameMembers]Event
	for i, body := range f.bodies[:f.count] {
		if removed&(1<<i) == 0 {
			events[i].Payload = body
		}
	}
	next, _ := codec.encodeArray(events[:f.count], nil, 0)
	if len(next) >= len(wire) {
		return nil, nil
	}
	return next, nil
}

func (c *PayloadCodec) encodeFrame(events []Event, scratch []byte) (wire, spare []byte) {
	return c.encodeArray(events, scratch, max(c.savings, 36*len(events)+1))
}

func (c *PayloadCodec) encodeArray(events []Event, scratch []byte, savings int) (wire, spare []byte) {
	size := arrayHeader + 4*len(events)
	for _, event := range events {
		if len(event.Payload) > maxPayloadBytes-size {
			return nil, scratch
		}
		size += len(event.Payload)
	}
	if cap(scratch) < size {
		scratch = make([]byte, arrayHeader, size)
	}
	raw := scratch[:arrayHeader]
	binary.BigEndian.PutUint64(raw, 1<<32)
	binary.BigEndian.PutUint32(raw[8:], 17) // PostgreSQL bytea OID
	binary.BigEndian.PutUint32(raw[12:], uint32(len(events)))
	binary.BigEndian.PutUint32(raw[16:], 1)
	for _, event := range events {
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(event.Payload)))
		raw = append(raw, event.Payload...)
	}
	return c.compressWith(raw, savings, c.frameEncoder), scratch
}
