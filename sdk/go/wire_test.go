package tammarpg

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"math/rand/v2"
	"testing"
	"time"
)

func TestSharedFramesCompressLimitedAlphabet(t *testing.T) {
	codec, err := NewPayloadCodec(CompressionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	events := randomFrameEvents(2*frameMembers, 192)
	for i := range events {
		events[i].Payload = base64.StdEncoding.AppendEncode(nil, events[i].Payload)
	}

	frames := codec.packFrames(events)
	if len(frames) != 2 {
		t.Fatalf("got %d compact frames, want 2", len(frames))
	}
	for i, wire := range frames {
		var frame frameBodies
		if err := codec.decodeFrame(wire, &frame); err != nil {
			t.Fatalf("decode frame %d: %v", i, err)
		}
		if frame.count != frameMembers {
			t.Fatalf("got %d members in frame %d, want %d", frame.count, i, frameMembers)
		}
		for j, want := range events[i*frameMembers : (i+1)*frameMembers] {
			if !bytes.Equal(frame.bodies[j], want.Payload) {
				t.Fatalf("frame %d member %d changed during compression", i, j)
			}
		}
	}
}

func TestSharedFramesDeclineIncompressiblePayloads(t *testing.T) {
	codec, err := NewPayloadCodec(CompressionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if frames := codec.packFrames(randomFrameEvents(frameMembers, 256)); frames != nil {
		t.Fatalf("got %d compact frames for incompressible payloads, want fallback", len(frames))
	}
}

func randomFrameEvents(count, size int) []Event {
	random := rand.New(rand.NewPCG(1, 2))
	events := make([]Event, count)
	for i := range events {
		body := make([]byte, size)
		for j := 0; j < len(body); j += 8 {
			binary.LittleEndian.PutUint64(body[j:], random.Uint64())
		}
		events[i].Payload = body
	}
	return events
}

func TestPayloadEscapeAndChecksum(t *testing.T) {
	codec, err := NewPayloadCodec(CompressionOptions{Mode: DecodeOnly})
	if err != nil {
		t.Fatal(err)
	}
	payload := append([]byte(wireMagic), []byte("payload")...)
	wire, err := codec.Encode(payload)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(wire, payload) {
		t.Fatal("encoder left reserved prefix unescaped")
	}
	got, err := codec.Decode(wire)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("round trip got %q, %v", got, err)
	}
	wire[len(wire)-1] ^= 1
	if _, err := codec.Decode(wire); err != errEnvelope {
		t.Fatalf("got %v for invalid checksum, want %v", err, errEnvelope)
	}
}

func TestRangeBodyDoesNotShareSiblingStorage(t *testing.T) {
	codec, err := NewPayloadCodec(CompressionOptions{Mode: DecodeOnly})
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range [][]byte{[]byte("plain"), []byte(wireMagic + "escaped")} {
		wire, err := codec.Encode(expected)
		if err != nil {
			t.Fatal(err)
		}
		data := append(bytes.Clone(wire), []byte{0, 0, 0, 1, 'x'}...)
		block := Block{Count: 2, codec: codec, data: data, offsets: []uint32{0, uint32(len(wire) + 4), uint32(len(data) + 4)}}
		body, err := block.Body(0)
		if err != nil {
			t.Fatal(err)
		}
		clear(data)
		if !bytes.Equal(body, expected) {
			t.Fatalf("body shared range storage: %q", body)
		}
	}
}

func TestNewUUIDv7IsTimeOrdered(t *testing.T) {
	a := NewUUIDv7()
	time.Sleep(2 * time.Millisecond)
	b := NewUUIDv7()
	if a[6]>>4 != 7 || a[8]>>6 != 2 || bytes.Compare(a[:6], b[:6]) >= 0 || a == b {
		t.Fatalf("not time-ordered v7: %x %x", a, b)
	}
}
