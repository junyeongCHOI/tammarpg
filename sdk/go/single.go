package tammarpg

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

// OneTicket identifies a delivery from the independent single-message queue.
type OneTicket struct {
	ID      UUID
	Receipt UUID
	hint    pgtype.TID
}

type OneMessage struct {
	OneTicket
	Payload     []byte
	ScheduledAt *time.Time
	ExpiresAt   *time.Time
	AckDueAt    time.Time
}

type OneTurn struct {
	Acknowledged bool
	Message      *OneMessage
}

// ShardFor returns the single-message shard for id.
func ShardFor(id UUID) int {
	return int(sha256.Sum256(id[:])[0] & 15)
}

// PutOne publishes one message to the independent single-message queue.
// Retries must preserve the same body encoding, lane and schedule.
func (q *Queue) PutOne(ctx context.Context, lane int64, id UUID, payload []byte, at *time.Time, ttl time.Duration) (bool, error) {
	if len(payload) > q.codec.max {
		return false, errPayloadSize
	}
	if err := checkTTL(ttl); err != nil {
		return false, err
	}
	if q.auto != nil {
		return q.auto.push(ctx, singleSend, lane, ttl, Event{ID: id, Payload: payload, ScheduledAt: at}, "")
	}
	body, _ := q.codec.encode(payload)
	var added bool
	err := q.send(ctx, &added, "SELECT tammarpg.s1_put($1,$2,$3,$4,$5)", lane, id, body, at, ttlInterval(ttl))
	return added, err
}

// TurnOne optionally acknowledges previous and claims one message. After a
// successful handoff, callers can rotate shards within the same lane and mode.
func (q *Queue) TurnOne(ctx context.Context, lane int64, shard int, scheduled bool, previous *OneTicket, timeout time.Duration) (OneTurn, error) {
	if timeout == 0 {
		timeout = 15 * time.Minute
	}
	var turn OneTurn
	var next OneMessage
	var previousID, previousReceipt *UUID
	var hint pgtype.TID
	if previous != nil {
		previousID, previousReceipt, hint = &previous.ID, &previous.Receipt, previous.hint
	}
	var id, receipt pgtype.UUID
	var deadline *time.Time
	err := q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.s1_turn($1,$2,$3,$4,$5,$6,$7)",
		lane, shard, scheduled, previousID, previousReceipt, interval(timeout), hint).
		Scan(&turn.Acknowledged, &id, &receipt, &next.Payload, &next.ScheduledAt, &next.ExpiresAt, &deadline, &next.hint)
	if err != nil || !id.Valid {
		return turn, err
	}
	next.ID, next.Receipt, next.AckDueAt = id.Bytes, receipt.Bytes, *deadline
	next.Payload, err = q.codec.Decode(next.Payload)
	if err != nil {
		return turn, err
	}
	turn.Message = &next
	return turn, nil
}

func (q *Queue) AckOne(ctx context.Context, id, receipt UUID) (bool, error) {
	var ok bool
	err := q.pool.QueryRow(ctx, "SELECT tammarpg.s1_ack($1,$2)", id, receipt).Scan(&ok)
	return ok, err
}

func (q *Queue) FailOne(ctx context.Context, id, receipt UUID, reason string) (bool, error) {
	var ok bool
	err := q.pool.QueryRow(ctx, "SELECT tammarpg.s1_fail($1,$2,$3)", id, receipt, reason).Scan(&ok)
	return ok, err
}
