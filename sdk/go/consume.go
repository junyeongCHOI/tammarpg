package tammarpg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

// ClaimOptions selects immediate or scheduled events and an optional worker label.
type ClaimOptions struct {
	Scheduled bool
	Worker    string
}

type LanePage struct {
	Lanes []int64
	// Next is a consumer group ID. A page with Next set can be empty.
	Next *int64
	// Weights has one weight, 1..1000, per lane in Lanes. It is nil when every
	// lane has weight 1 or the database predates weights.
	Weights []int16
}

func (q *Queue) ReadyEventLanes(ctx context.Context, group string, scheduled bool, after int64, max int) (LanePage, error) {
	var page LanePage
	if !q.legacyTurns.Load() {
		err := q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.ready_event_turns($1,$2,$3,$4)",
			group, scheduled, after, max).Scan(&page.Lanes, &page.Next, &page.Weights)
		if code := sqlState(err); code != "42883" && code != "42501" {
			return page, err
		}
		// Older databases lack weights, so every lane takes equal turns.
		q.legacyTurns.Store(true)
		page = LanePage{}
	}
	err := q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.ready_event_lanes($1,$2,$3,$4)",
		group, scheduled, after, max).Scan(&page.Lanes, &page.Next)
	return page, err
}

// EventWait returns the time until a claim of this mode can return an event. It
// counts schedules, retries, expired leases and rate limits; ok is false when
// nothing will come due by itself.
func (q *Queue) EventWait(ctx context.Context, lane int64, group string, scheduled bool) (wait time.Duration, ok bool, err error) {
	var ms *int64
	err = q.pool.QueryRow(ctx, "SELECT tammarpg.event_wait_ms($1,$2,$3)::bigint", lane, group, scheduled).Scan(&ms)
	if ms == nil || err != nil {
		return 0, false, err
	}
	return time.Duration(*ms) * time.Millisecond, true, nil
}

// ConsumeEvent returns nil when there is no eligible event.
func (q *Queue) ConsumeEvent(ctx context.Context, lane int64, group string, options ClaimOptions) (*DeliveredEvent, error) {
	events, err := q.ConsumeEvents(ctx, lane, group, 1, options)
	if len(events) == 0 || err != nil {
		return nil, err
	}
	return &events[0], nil
}

// ConsumeEvents claims up to max deliveries and decompresses their payloads. It
// fails each event whose payload cannot be decoded and returns the others, so
// none may be left.
func (q *Queue) ConsumeEvents(ctx context.Context, lane int64, group string, max int, options ClaimOptions) ([]DeliveredEvent, error) {
	claim, err := q.claim(ctx, lane, group, max, options)
	if err == nil {
		err = q.reject(ctx, lane, group, claim)
	}
	return claim.events, err
}

type eventClaim struct {
	events []DeliveredEvent
	count  int  // events claimed, including the rejected ones
	pack   bool // the claim began with a pack
	// Receipts of the events whose payload cannot be decoded, by reason.
	rejected map[string][]UUID
}

func (c *eventClaim) refuse(receipt UUID, err error) {
	if c.rejected == nil {
		c.rejected = make(map[string][]UUID)
	}
	reason := handlerReason(fmt.Errorf("Payload cannot be decoded: %w", err))
	c.rejected[reason] = append(c.rejected[reason], receipt)
}

func (q *Queue) reject(ctx context.Context, lane int64, group string, claim eventClaim) error {
	for reason, receipts := range claim.rejected {
		// Without this call their leases end on their own, so do not lose the events that can be handled.
		if _, err := q.FailEvents(ctx, lane, group, receipts, reason); err != nil && len(claim.events) == 0 {
			return err
		}
	}
	return nil
}

func (q *Queue) claim(ctx context.Context, lane int64, group string, max int, options ClaimOptions) (eventClaim, error) {
	if err := limit(max); err != nil {
		return eventClaim{}, err
	}
	if max == 1 {
		gate, err := q.singles.acquire(ctx, lane, group)
		if err != nil {
			return eventClaim{}, err
		}
		defer q.singles.release(gate)
	}
	worker := pgtype.Text{String: options.Worker, Valid: options.Worker != ""}
	if worker.Valid {
		if err := checkConsumerName(options.Worker); err != nil {
			return eventClaim{}, err
		}
	}
	if q.codec.mode == Raw {
		return q.consumeEvents(ctx, "SELECT * FROM tammarpg.consume_events($1,$2,$3,$4,$5)", lane, group, max, options.Scheduled, worker)
	}
	if !q.legacyReader.Load() {
		claim, err := q.consumeEvents(ctx, "SELECT * FROM tammarpg.consume_event_frames($1,$2,$3,$4,$5)", lane, group, max, options.Scheduled, worker)
		if code := sqlState(err); code != "42883" && code != "42501" {
			return claim, err
		}
		q.legacyReader.Store(true)
	}
	return q.consumeEvents(ctx, "SELECT w.*,NULL::uuid[] FROM tammarpg.consume_events_wire($1,$2,$3,$4,$5) w", lane, group, max, options.Scheduled, worker)
}

func (q *Queue) consumeEvents(ctx context.Context, sql string, lane int64, group string, max int, scheduled bool, worker pgtype.Text) (eventClaim, error) {
	var claim eventClaim
	rows, err := q.pool.Query(ctx, sql, lane, group, max, scheduled, worker)
	if err != nil {
		return claim, err
	}
	defer rows.Close()
	var events []DeliveredEvent
	var frames receivedFrames
	var item DeliveredEvent
	var id pgtype.UUID
	var frameID pgtype.Int8
	var index pgtype.Int4
	var packed []byte
	var members []UUID
	dest := []any{&id, &item.Type, &item.Payload, &item.Receipt, &item.Attempt,
		&item.ScheduledAt, &item.ExpiresAt, &item.AckDueAt, &frameID, &index, &packed, &members}
	if q.codec.mode == Raw {
		dest = dest[:8]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return eventClaim{}, err
		}
		if claim.count == 0 {
			claim.pack = item.Receipt[6]>>4 == 8
		}
		claim.count += len(members)
		if events == nil {
			events = make([]DeliveredEvent, 0, min(max, frameMembers))
		} else if len(events) == frameMembers && max > frameMembers {
			events = slices.Grow(events, max-frameMembers)
		}
		if len(members) != 0 {
			var frame frameBodies
			err := q.codec.decodeFrame(packed, &frame)
			if err == nil && frame.count != len(members) {
				err = errFrame
			}
			if err != nil {
				for i := range members {
					claim.refuse(frameReceipt(item.Receipt, i), err)
				}
				continue
			}
			scheduled := copyTimes(item.ScheduledAt, len(members))
			expires := copyTimes(item.ExpiresAt, len(members))
			for i, member := range members {
				event := item
				event.ID = member
				event.Receipt = frameReceipt(item.Receipt, i)
				event.Payload = frame.bodies[i]
				if scheduled != nil {
					event.ScheduledAt = &scheduled[i]
				}
				if expires != nil {
					event.ExpiresAt = &expires[i]
				}
				events = append(events, event)
			}
			continue
		}
		if !id.Valid {
			return eventClaim{}, errors.New("missing delivery event ID")
		}
		claim.count++
		item.ID = id.Bytes
		if frameID.Valid {
			frames.add(frameID.Int64, index, packed, len(events))
		} else if item.Payload, err = q.codec.Decode(item.Payload); err != nil {
			claim.refuse(item.Receipt, err)
			continue
		}
		events = append(events, item)
	}
	if err := rows.Err(); err != nil {
		return eventClaim{}, err
	}
	var broken []bool
	frames.fill(q.codec, func(i int, payload []byte, err error) {
		if err != nil {
			if broken == nil {
				broken = make([]bool, len(events))
			}
			broken[i] = true
			claim.refuse(events[i].Receipt, err)
		}
		events[i].Payload = payload
	})
	if broken != nil {
		kept := events[:0]
		for i, event := range events {
			if !broken[i] {
				kept = append(kept, event)
			}
		}
		clear(events[len(kept):])
		events = kept
	}
	claim.events = events
	return claim, nil
}

func copyTimes(t *time.Time, count int) []time.Time {
	if t == nil {
		return nil
	}
	times := make([]time.Time, count)
	for i := range times {
		times[i] = *t
	}
	return times
}

// The final three hexadecimal digits encode the one-based frame member.
func frameReceipt(first UUID, index int) UUID {
	member := index + 1
	first[14] = first[14]&0xf0 | byte(member>>8)
	first[15] = byte(member)
	return first
}

type receivedMember struct {
	row   int
	index int
}

type receivedFrame struct {
	wire    []byte
	members []receivedMember
	seen    uint64
	broken  bool // a repeated or invalid member
}

type receivedFrames map[int64]*receivedFrame

func (frames *receivedFrames) add(id int64, index pgtype.Int4, wire []byte, row int) {
	if *frames == nil {
		*frames = make(receivedFrames)
	}
	frame := (*frames)[id]
	if frame == nil {
		frame = &receivedFrame{}
		(*frames)[id] = frame
	}
	bit := uint64(1) << (uint32(index.Int32) % frameMembers)
	if !index.Valid || index.Int32 < 0 || index.Int32 >= frameMembers || frame.seen&bit != 0 || wire != nil && frame.wire != nil {
		frame.broken = true
	}
	frame.seen |= bit
	frame.members = append(frame.members, receivedMember{row: row, index: int(index.Int32)})
	if wire != nil {
		frame.wire = wire
	}
}

// fill sets the payload of every member, or the error that its whole frame shares.
func (frames receivedFrames) fill(codec *PayloadCodec, set func(int, []byte, error)) {
	for _, received := range frames {
		var frame frameBodies
		err := codec.decodeFrame(received.wire, &frame)
		if err == nil && (received.broken || bits.Len64(received.seen) > frame.count) {
			err = errFrame
		}
		for _, member := range received.members {
			if err != nil {
				set(member.row, nil, err)
				continue
			}
			body := frame.bodies[member.index]
			if len(received.members) != frame.count {
				body = bytes.Clone(body)
			}
			set(member.row, body, nil)
		}
	}
}

func (q *Queue) AckEvent(ctx context.Context, lane int64, group string, receipt UUID) (bool, error) {
	gate, err := q.singles.acquire(ctx, lane, group)
	if err != nil {
		return false, err
	}
	defer q.singles.release(gate)
	n, err := q.count(ctx, "SELECT tammarpg.ack_events($1,$2,ARRAY[$3::uuid])", lane, group, receipt)
	return n == 1, err
}

// AckEvents returns the number of valid receipts, including retained ACKs.
func (q *Queue) AckEvents(ctx context.Context, lane int64, group string, receipts []UUID) (int, error) {
	if len(receipts)%frameMembers == 0 && !q.legacyAcker.Load() {
		if err := q.beginProcess(); err != nil {
			return 0, err
		}
		defer q.processing.Done()
	}
	return q.ackEvents(ctx, lane, group, receipts)
}

func (q *Queue) ackEvents(ctx context.Context, lane int64, group string, receipts []UUID) (int, error) {
	if err := limit(len(receipts)); err != nil {
		return 0, err
	}
	var starts [1000 / frameMembers]UUID
	if n := frameReceiptStarts(receipts, starts[:]); n != 0 && !q.legacyAcker.Load() {
		var count pgtype.Int4
		err := q.pool.QueryRow(ctx, "SELECT tammarpg.ack_event_frames($1,$2,$3)", lane, group, starts[:n]).Scan(&count)
		if err == nil && count.Valid {
			return int(count.Int32), nil
		}
		if code := sqlState(err); err != nil && code != "42883" && code != "42501" {
			return 0, err
		}
		if err != nil {
			q.legacyAcker.Store(true)
		}
		// A peer may have split the frame while its receipts were in use.
	}
	return q.count(ctx, "SELECT tammarpg.ack_events($1,$2,$3)", lane, group, receipts)
}

func frameReceiptStarts(receipts, starts []UUID) int {
	if len(receipts)%frameMembers != 0 || len(receipts) < frameMembers {
		return 0
	}
	n := 0
	for start := 0; start < len(receipts); start += frameMembers {
		first := receipts[start]
		if first[6]>>4 != 8 || first != frameReceipt(first, 0) {
			return 0
		}
		for _, preceding := range starts[:n] {
			if preceding == first {
				return 0
			}
		}
		for i := 1; i < frameMembers; i++ {
			if receipts[start+i] != frameReceipt(first, i) {
				return 0
			}
		}
		starts[n] = first
		n++
	}
	return n
}

func (q *Queue) FailEvent(ctx context.Context, lane int64, group string, receipt UUID, reason string) (bool, error) {
	n, err := q.count(ctx, "SELECT tammarpg.fail_events($1,$2,ARRAY[$3::uuid],$4)", lane, group, receipt, reason)
	return n == 1, err
}

// FailEvents reports the same reason for every receipt in a batch.
func (q *Queue) FailEvents(ctx context.Context, lane int64, group string, receipts []UUID, reason string) (int, error) {
	if err := limit(len(receipts)); err != nil {
		return 0, err
	}
	return q.count(ctx, "SELECT tammarpg.fail_events($1,$2,$3,$4)", lane, group, receipts, reason)
}

func (q *Queue) DeadLetters(ctx context.Context, lane int64, group string, max int) ([]DeadLetter, error) {
	if err := limit(max); err != nil {
		return nil, err
	}
	sql := "SELECT * FROM tammarpg.consumer_dead_letters_wire($1,$2,$3)"
	if q.codec.mode == Raw {
		sql = "SELECT w.*,NULL::bigint,NULL::int,NULL::bytea FROM tammarpg.consumer_dead_letters($1,$2,$3) w"
	}
	rows, err := q.pool.Query(ctx, sql, lane, group, max)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var letters []DeadLetter
	var frames receivedFrames
	var item DeadLetter
	var frameID pgtype.Int8
	var index pgtype.Int4
	var packed []byte
	for rows.Next() {
		if err := rows.Scan(&item.ID, &item.Type, &item.Payload, &item.Attempt, &item.Reason, &item.FailedAt, &item.Worker,
			&item.ScheduledAt, &item.ExpiresAt, &frameID, &index, &packed); err != nil {
			return nil, err
		}
		if letters == nil {
			letters = make([]DeadLetter, 0, min(max, frameMembers))
		}
		if frameID.Valid {
			frames.add(frameID.Int64, index, packed, len(letters))
		} else if item.Payload, item.PayloadError = q.codec.Decode(item.Payload); item.PayloadError != nil {
			item.Payload = nil
		}
		letters = append(letters, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	frames.fill(q.codec, func(i int, payload []byte, err error) {
		letters[i].Payload, letters[i].PayloadError = payload, err
	})
	return letters, nil
}

func (q *Queue) RedriveEvent(ctx context.Context, lane int64, group string, id UUID) (bool, error) {
	n, err := q.RedriveEvents(ctx, lane, group, []UUID{id})
	return n == 1, err
}

func (q *Queue) RedriveEvents(ctx context.Context, lane int64, group string, ids []UUID) (int, error) {
	if err := limit(len(ids)); err != nil {
		return 0, err
	}
	return q.count(ctx, "SELECT tammarpg.redrive_events($1,$2,$3)", lane, group, ids)
}

func (q *Queue) DiscardEvent(ctx context.Context, lane int64, group string, id UUID) (bool, error) {
	n, err := q.DiscardEvents(ctx, lane, group, []UUID{id})
	return n == 1, err
}

func (q *Queue) DiscardEvents(ctx context.Context, lane int64, group string, ids []UUID) (int, error) {
	if err := limit(len(ids)); err != nil {
		return 0, err
	}
	return q.count(ctx, "SELECT tammarpg.discard_events($1,$2,$3)", lane, group, ids)
}

// CancelResult says what CancelEvent did.
type CancelResult string

const (
	Cancelled CancelResult = "cancelled"
	// Processing means that a worker holds the event, so nothing changed.
	Processing CancelResult = "processing"
	// NotWaiting means finished, expired, a dead letter or unknown.
	NotWaiting CancelResult = "not_waiting"
)

// CancelEvent cancels an event that waits for its first attempt, its scheduled
// time or a retry: in one group or, with an empty group, in every group that
// still waits for it. If a worker holds it in any of them, nothing changes. The
// ID stays published.
func (q *Queue) CancelEvent(ctx context.Context, lane int64, group string, id UUID) (CancelResult, error) {
	var name *string
	if group != "" {
		if err := checkConsumerName(group); err != nil {
			return "", err
		}
		name = &group
	}
	var result *string
	if err := q.pool.QueryRow(ctx, "SELECT tammarpg.cancel_event($1,$2,$3)", lane, id, name).Scan(&result); err != nil {
		return "", err
	}
	if result == nil {
		return "", errors.New("missing cancel result")
	}
	return CancelResult(*result), nil
}

func settlementError(action string, got, want int, err error) error {
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("%s accepted %d of %d receipts", action, got, want)
	}
	return nil
}
