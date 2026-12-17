package tammarpg

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

// PublishEvent returns false when the matching event ID was already published.
// A zero TTL has no expiry. For scheduled events, TTL starts at ScheduledAt.
func (q *Queue) PublishEvent(ctx context.Context, lane int64, event Event, ttl time.Duration) (bool, error) {
	if len(event.Payload) > maxPayloadBytes {
		return false, errPayloadSize
	}
	if err := checkTTL(ttl); err != nil {
		return false, err
	}
	body, changed := encodePayload(event.Payload, q.compression)
	var added bool
	if !changed {
		err := q.pool.QueryRow(ctx, "SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6)",
			lane, event.ID, event.Type, body, event.ScheduledAt, ttlInterval(ttl)).Scan(&added)
		return added, err
	}
	hash := sha256.Sum256(event.Payload)
	var dates []*time.Time
	if event.ScheduledAt != nil {
		dates = []*time.Time{event.ScheduledAt}
	}
	err := q.pool.QueryRow(ctx, `SELECT (tammarpg.publish_encoded_events($1,
		ARRAY[$2::uuid],ARRAY[$3::text],ARRAY[$4::bytea],$5,$6,ARRAY[$7::bytea]))[1]`,
		lane, event.ID, event.Type, body, dates, ttlInterval(ttl), hash[:]).Scan(&added)
	return added, err
}

// PublishEvents writes 1..1000 events atomically and returns the number inserted.
func (q *Queue) PublishEvents(ctx context.Context, lane int64, events []Event, ttl time.Duration) (int, error) {
	if err := limit(len(events)); err != nil {
		return 0, err
	}
	if len(events) == 1 {
		added, err := q.PublishEvent(ctx, lane, events[0], ttl)
		if added {
			return 1, err
		}
		return 0, err
	}
	if err := checkTTL(ttl); err != nil {
		return 0, err
	}
	ids := make([]UUID, len(events))
	homogeneous := q.compression
	for i, event := range events {
		if len(event.Payload) > maxPayloadBytes {
			return 0, errPayloadSize
		}
		ids[i] = event.ID
		if homogeneous && (event.Type != events[0].Type || !sameSchedule(event.ScheduledAt, events[0].ScheduledAt)) {
			homogeneous = false
		}
	}
	var hashes [][]byte
	keep := ttlInterval(ttl)
	if homogeneous {
		if frames := packFrames(events); frames != nil {
			hashes = eventDigests(events)
			n, err := q.publishFrames(ctx, lane, events[0], ids, hashes, frames, keep)
			if sqlState(err) != "TP001" {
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
		body, changed := encodePayload(event.Payload, q.compression)
		size += int64(len(body))
		// Leave room for the array headers and remaining query arguments.
		if size > (1<<30)-(1<<20) {
			return 0, errors.New("publication exceeds PostgreSQL's message size")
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
		return q.count(ctx, "SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6)", lane, ids, types, bodies, dates, keep)
	}
	if hashes == nil {
		hashes = eventDigests(events)
	}
	return q.count(ctx, `SELECT count(*)::integer FROM
		unnest(tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7)) AS inserted(value) WHERE value`,
		lane, ids, types, bodies, dates, keep, hashes)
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

func packFrames(events []Event) [][]byte {
	frames := make([][]byte, 0, (len(events)+frameMembers-1)/frameMembers)
	var scratch []byte
	for start := 0; start < len(events); {
		end := min(start+frameMembers, len(events))
		if len(events)-end == 1 {
			end-- // The final two frames contain 63 and 2 members.
		}
		frame, spare := encodeFrame(events[start:end], scratch)
		if frame == nil {
			return nil
		}
		frames = append(frames, frame)
		scratch = spare
		start = end
	}
	return frames
}

func (q *Queue) publishFrames(ctx context.Context, lane int64, first Event, ids []UUID, hashes, frames [][]byte, ttl pgtype.Interval) (int, error) {
	var added bool
	var err error
	if len(frames) == 1 {
		err = q.pool.QueryRow(ctx, "SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7))[1]",
			lane, ids, first.Type, hashes, frames[0], first.ScheduledAt, ttl).Scan(&added)
	} else {
		err = q.pool.QueryRow(ctx, "SELECT (tammarpg.publish_frames($1,$2,$3,$4,$5,$6,$7))[1]",
			lane, ids, first.Type, hashes, frames, first.ScheduledAt, ttl).Scan(&added)
	}
	if added {
		return len(ids), err
	}
	return 0, err
}
