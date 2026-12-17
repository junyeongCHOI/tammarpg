package tammarpg

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"sync"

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
	errPayloadSize = errors.New("payload exceeds 16 MiB")
	errEnvelope    = errors.New("invalid tammarpg payload envelope")
	errFrame       = errors.New("invalid tammarpg shared frame")
)

var encoder = sync.OnceValue(func() *zstd.Encoder {
	c, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderCRC(true), zstd.WithSingleSegment(true), zstd.WithLowerEncoderMem(true), zstd.WithWindowSize(128<<10))
	if err != nil {
		panic(err)
	}
	return c
})

var decoder = sync.OnceValue(func() *zstd.Decoder {
	c, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxWindow(maxPayloadBytes), zstd.WithDecoderMaxMemory(maxPayloadBytes), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		panic(err)
	}
	return c
})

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

func compress(body []byte, savings int) []byte {
	if len(body) < 512 || len(body) <= wireOverhead+savings {
		return nil
	}
	wire := encoder().EncodeAll(body, make([]byte, wireHeader, 128))
	if len(wire)+4+savings > len(body) {
		return nil
	}
	return seal(wire, wireCompressed, len(body))
}

func encodePayload(body []byte, compression bool) ([]byte, bool) {
	if compression {
		if wire := compress(body, 32); wire != nil {
			return wire, true
		}
	}
	if marked(body) {
		wire := make([]byte, wireHeader, len(body)+wireOverhead)
		return seal(append(wire, body...), wireEscaped, len(body)), true
	}
	if body == nil {
		body = []byte{}
	}
	return body, false
}

func decodePayload(wire []byte) ([]byte, error) {
	if !marked(wire) {
		if len(wire) > maxPayloadBytes {
			return nil, errPayloadSize
		}
		return wire, nil
	}
	if len(wire) < wireOverhead || wire[8] != 1 {
		return nil, errEnvelope
	}
	size := int(binary.BigEndian.Uint32(wire[10:wireHeader]))
	if size < 0 || size > maxPayloadBytes || len(wire) > maxPayloadBytes+wireOverhead {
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
		if len(wire) > size || !validZstdFrame(body, size) {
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
func validZstdFrame(body []byte, size int) bool {
	var header zstd.Header
	if len(body) < 13 || body[4]&31 != 4 || body[4]>>6 == 3 ||
		header.Decode(body) != nil || header.Skippable || !header.HasFCS || header.FrameContentSize != uint64(size) {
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

func decodeFrame(wire []byte, frame *frameBodies) error {
	if len(wire) < wireOverhead || !marked(wire) || wire[9] != wireCompressed {
		return errFrame
	}
	data, err := decodePayload(wire)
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
		frame.bodies[i] = data[:size:size]
		data = data[size:]
	}
	if len(data) != 0 {
		return errFrame
	}
	frame.count = n
	return nil
}

func encodeFrame(events []Event, scratch []byte) (wire, spare []byte) {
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
	return compress(raw, 36*len(events)+1), scratch
}
