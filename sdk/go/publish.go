package tammarpg

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

func checkEventType(name string) error {
	if len(name) == 0 || len(name) > 128 || name[0] == '.' || name[len(name)-1] == '.' {
		return errEventType
	}
	for i := range len(name) {
		switch c := name[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
		case c == '.' && name[i-1] != '.':
		default:
			return errEventType
		}
	}
	return nil
}

var errEventType = errors.New("expected a dotted event type of 1..128 ASCII characters")

// PublishEvent returns false when the matching event ID was already published.
// A zero TTL has no expiry. For scheduled events, TTL starts at ScheduledAt.
func (q *Queue) PublishEvent(ctx context.Context, lane int64, event Event, ttl time.Duration) (bool, error) {
	if err := checkEventType(event.Type); err != nil {
		return false, err
	}
	if len(event.Payload) > q.codec.max {
		return false, errPayloadSize
	}
	if err := checkTTL(ttl); err != nil {
		return false, err
	}
	if q.auto != nil {
		return q.auto.push(ctx, eventSend, lane, ttl, event, "")
	}
	return q.publishOne(ctx, lane, event, ttl)
}

func (q *Queue) publishOne(ctx context.Context, lane int64, event Event, ttl time.Duration) (bool, error) {
	if q.pipeline == nil {
		gate, err := q.singles.acquire(ctx, lane, "")
		if err != nil {
			return false, err
		}
		defer q.singles.release(gate)
	}
	body, changed := q.codec.encode(event.Payload)
	// Without required consumers the statement and its arguments are unchanged.
	required := event.Required.set
	var added bool
	if !changed {
		var err error
		if required == nil {
			err = q.send(ctx, &added, "SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6)",
				lane, event.ID, event.Type, body, event.ScheduledAt, ttlInterval(ttl))
		} else {
			err = q.send(ctx, &added, "SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6,$7::text[])",
				lane, event.ID, event.Type, body, event.ScheduledAt, ttlInterval(ttl), required.param)
		}
		return added, err
	}
	hash := sha256.Sum256(event.Payload)
	var dates []*time.Time
	if event.ScheduledAt != nil {
		dates = []*time.Time{event.ScheduledAt}
	}
	var err error
	if required == nil {
		err = q.send(ctx, &added, `SELECT (tammarpg.publish_encoded_events($1,
		ARRAY[$2::uuid],ARRAY[$3::text],ARRAY[$4::bytea],$5,$6,ARRAY[$7::bytea]))[1]`,
			lane, event.ID, event.Type, body, dates, ttlInterval(ttl), hash[:])
	} else {
		err = q.send(ctx, &added, `SELECT (tammarpg.publish_encoded_events($1,
		ARRAY[$2::uuid],ARRAY[$3::text],ARRAY[$4::bytea],$5,$6,ARRAY[$7::bytea],$8::text[]))[1]`,
			lane, event.ID, event.Type, body, dates, ttlInterval(ttl), hash[:], required.param)
	}
	return added, err
}

// PublishEvents writes 1..1000 events atomically and returns the number inserted.
func (q *Queue) PublishEvents(ctx context.Context, lane int64, events []Event, ttl time.Duration) (int, error) {
	// A mixed replay may need a second statement before the pool can close.
	if q.codec.mode == Pack && len(events) > 1 {
		if err := q.beginProcess(); err != nil {
			return 0, err
		}
		defer q.processing.Done()
	}
	return q.publish(ctx, lane, events, ttl, nil)
}

func (q *Queue) publish(ctx context.Context, lane int64, events []Event, ttl time.Duration, mask *[]bool) (int, error) {
	if err := limit(len(events)); err != nil {
		return 0, err
	}
	if err := checkTTL(ttl); err != nil {
		return 0, err
	}
	if len(events) == 1 && mask == nil {
		if err := checkEventType(events[0].Type); err != nil {
			return 0, err
		}
		if err := q.codec.CheckSize(events[0].Payload); err != nil {
			return 0, err
		}
		added, err := q.publishOne(ctx, lane, events[0], ttl)
		if added {
			return 1, err
		}
		return 0, err
	}
	ids := make([]UUID, len(events))
	homogeneous := q.codec.mode == Pack && len(events) > 1
	// One statement routes one set of required consumers.
	required := events[0].Required.set
	for i, event := range events {
		if len(event.Payload) > q.codec.max {
			return 0, errPayloadSize
		}
		if i == 0 || event.Type != events[0].Type {
			if err := checkEventType(event.Type); err != nil {
				return 0, err
			}
		}
		if event.Required.set != required && !event.Required.Equal(events[0].Required) {
			return 0, errMixedRequired
		}
		ids[i] = event.ID
		if homogeneous && (event.Type != events[0].Type || !sameSchedule(event.ScheduledAt, events[0].ScheduledAt)) {
			homogeneous = false
		}
	}
	var hashes [][]byte
	keep := ttlInterval(ttl)
	if homogeneous {
		if frames := q.codec.packFrames(events); frames != nil {
			hashes = eventDigests(events)
			n, err := q.publishFrames(ctx, lane, events[0], ids, hashes, frames, keep, required)
			if sqlState(err) != "TP001" {
				if err == nil && mask != nil {
					*mask = make([]bool, len(events))
					for i := range *mask {
						(*mask)[i] = n != 0
					}
				}
				return n, err
			}
			// A mixed replay falls back to per-event conflict checks.
		}
	}
	types := make([]string, len(events))
	bodies := make([][]byte, len(events))
	var dates []*time.Time
	var encoded bool
	var size int64
	for i, event := range events {
		types[i] = event.Type
		body, changed := q.codec.encode(event.Payload)
		size += int64(len(body))
		// Leave room for the array headers and remaining query arguments.
		if size > maxBind {
			return 0, errBind
		}
		bodies[i] = body
		encoded = encoded || changed
		if event.ScheduledAt != nil {
			if dates == nil {
				dates = make([]*time.Time, len(events))
			}
			dates[i] = event.ScheduledAt
		}
	}
	if !encoded {
		if mask != nil {
			if required != nil {
				return 0, q.send(ctx, mask, "SELECT tammarpg.publish_events_mask($1,$2,$3,$4,$5,$6,$7::text[])",
					lane, ids, types, bodies, dates, keep, required.param)
			}
			return 0, q.send(ctx, mask, "SELECT tammarpg.publish_events_mask($1,$2,$3,$4,$5,$6)", lane, ids, types, bodies, dates, keep)
		}
		var count int
		var err error
		if required != nil {
			err = q.send(ctx, &count, "SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6,$7::text[])",
				lane, ids, types, bodies, dates, keep, required.param)
		} else {
			err = q.send(ctx, &count, "SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6)", lane, ids, types, bodies, dates, keep)
		}
		return count, err
	}
	if hashes == nil {
		hashes = eventDigests(events)
	}
	var result []bool
	var err error
	if required != nil {
		err = q.send(ctx, &result, "SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7,$8::text[])",
			lane, ids, types, bodies, dates, keep, hashes, required.param)
	} else {
		err = q.send(ctx, &result, "SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7)", lane, ids, types, bodies, dates, keep, hashes)
	}
	if mask != nil {
		*mask = result
		return 0, err
	}
	count := 0
	for _, added := range result {
		if added {
			count++
		}
	}
	return count, err
}

func checkTTL(ttl time.Duration) error {
	if ttl < 0 || ttl > 0 && ttl < time.Microsecond {
		return errors.New("TTL must be zero or at least one microsecond")
	}
	return nil
}

func ttlInterval(ttl time.Duration) pgtype.Interval {
	return pgtype.Interval{Microseconds: ttl.Microseconds(), Valid: ttl > 0}
}

func sameSchedule(a, b *time.Time) bool {
	return a == b || a != nil && b != nil && a.Equal(*b)
}

func eventDigests(events []Event) [][]byte {
	data := make([][sha256.Size]byte, len(events))
	digests := make([][]byte, len(events))
	for i, event := range events {
		data[i] = sha256.Sum256(event.Payload)
		digests[i] = data[i][:]
	}
	return digests
}

var frameScratch = sync.Pool{New: func() any { return new([32 << 10]byte) }}

func (c *PayloadCodec) packFrames(events []Event) [][]byte {
	buf := frameScratch.Get().(*[32 << 10]byte)
	defer frameScratch.Put(buf)
	frames := make([][]byte, 0, (len(events)+frameMembers-1)/frameMembers)
	scratch := buf[:0]
	for start := 0; start < len(events); {
		end := min(start+frameMembers, len(events))
		if len(events)-end == 1 {
			end-- // The final two frames contain 63 and 2 members.
		}
		frame, spare := c.encodeFrame(events[start:end], scratch)
		if frame == nil {
			return nil
		}
		frames = append(frames, frame)
		scratch = spare
		start = end
	}
	return frames
}

func (q *Queue) publishFrames(ctx context.Context, lane int64, first Event, ids []UUID, hashes, frames [][]byte, ttl pgtype.Interval, required *requiredSet) (int, error) {
	var added bool
	var err error
	switch {
	case len(frames) == 1 && required == nil:
		err = q.send(ctx, &added, "SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7))[1]",
			lane, ids, first.Type, hashes, frames[0], first.ScheduledAt, ttl)
	case required == nil:
		err = q.send(ctx, &added, "SELECT (tammarpg.publish_frames($1,$2,$3,$4,$5,$6,$7))[1]",
			lane, ids, first.Type, hashes, frames, first.ScheduledAt, ttl)
	case len(frames) == 1:
		err = q.send(ctx, &added, "SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7,$8::text[]))[1]",
			lane, ids, first.Type, hashes, frames[0], first.ScheduledAt, ttl, required.param)
	default:
		err = q.send(ctx, &added, "SELECT (tammarpg.publish_frames($1,$2,$3,$4,$5,$6,$7,$8::text[]))[1]",
			lane, ids, first.Type, hashes, frames, first.ScheduledAt, ttl, required.param)
	}
	if added {
		return len(ids), err
	}
	return 0, err
}
