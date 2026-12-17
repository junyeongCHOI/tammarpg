package tammarpg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const DefaultAckTimeout = 15 * time.Minute

func timeoutInterval(d time.Duration) pgtype.Interval {
	if d == 0 {
		d = DefaultAckTimeout
	}
	return interval(d)
}

// Ticket identifies one receipt. Pass the original ticket to TurnShard for its row hint.
type Ticket = OneTicket

type Message struct {
	Ticket
	Payload   string
	ExpiresAt *time.Time
	AckDueAt  time.Time
}

type Turn struct {
	Acknowledged bool
	Message      *Message
}

func (q *Queue) Enqueue(ctx context.Context, lane int64, id UUID, payload string, ttl time.Duration) (bool, error) {
	if err := checkTTL(ttl); err != nil {
		return false, err
	}
	body, err := q.codec.EncodeText(payload)
	if err != nil {
		return false, err
	}
	if q.auto != nil {
		return q.auto.push(ctx, textSend, lane, ttl, Event{ID: id}, body)
	}
	sql := "SELECT tammarpg.enqueue_once($1,$2,$3,$4)"
	if q.fastSingle {
		sql = "SELECT tammarpg.solo_put($1,$2,$3,$4)"
	}
	var added bool
	err = q.send(ctx, &added, sql, lane, id, body, ttlInterval(ttl))
	return added, err
}

func checkPairs(ids []UUID, n int) error {
	if n < 1 || n > 10000 || len(ids) != n {
		return errors.New("expected 1..10000 pairs")
	}
	return nil
}

func (q *Queue) EnqueueBatch(ctx context.Context, lane int64, ids []UUID, payloads []string, ttl time.Duration) (int, error) {
	if err := checkPairs(ids, len(payloads)); err != nil {
		return 0, err
	}
	if err := checkTTL(ttl); err != nil {
		return 0, err
	}
	bodies := make([]string, len(ids))
	var size int64
	for i, payload := range payloads {
		body, err := q.codec.EncodeText(payload)
		if err != nil {
			return 0, err
		}
		size += int64(len(body))
		if size > maxBind {
			return 0, errBind
		}
		bodies[i] = body
	}
	var added int
	err := q.send(ctx, &added, "SELECT tammarpg.enqueue_once_batch($1,$2,$3,$4)", lane, ids, bodies, ttlInterval(ttl))
	return added, err
}

func (q *Queue) Consume(ctx context.Context, lane int64, timeout time.Duration) (*Message, error) {
	if q.fastSingle {
		turn, err := q.Turn(ctx, lane, nil, timeout)
		return turn.Message, err
	}
	var m Message
	err := q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.consume_once($1,$2,1)", lane, timeoutInterval(timeout)).Scan(&m.ID, &m.Receipt, &m.Payload, &m.ExpiresAt, &m.AckDueAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m.Payload, err = q.codec.DecodeText(m.Payload)
	if err != nil {
		return nil, err
	}
	return &m, nil
}

func (q *Queue) ConsumeBatch(ctx context.Context, lane int64, maxItems int, timeout time.Duration) ([]Message, error) {
	if maxItems < 1 || maxItems > 10000 {
		return nil, errors.New("expected a limit of 1..10000")
	}
	rows, err := q.pool.Query(ctx, "SELECT * FROM tammarpg.consume_once($1,$2,$3)", lane, timeoutInterval(timeout), maxItems)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var messages []Message
	var m Message
	for rows.Next() {
		if err := rows.Scan(&m.ID, &m.Receipt, &m.Payload, &m.ExpiresAt, &m.AckDueAt); err != nil {
			return nil, err
		}
		m.Payload, err = q.codec.DecodeText(m.Payload)
		if err != nil {
			return nil, err
		}
		if messages == nil {
			messages = make([]Message, 0, min(maxItems, 64))
		}
		messages = append(messages, m)
	}
	return messages, rows.Err()
}

func (q *Queue) boolean(ctx context.Context, sql string, args ...any) (bool, error) {
	var ok bool
	err := q.pool.QueryRow(ctx, sql, args...).Scan(&ok)
	return ok, err
}

func (q *Queue) Ack(ctx context.Context, id, receipt UUID) (bool, error) {
	return q.boolean(ctx, "SELECT tammarpg.ack_once($1,$2)", id, receipt)
}

func (q *Queue) Fail(ctx context.Context, id, receipt UUID, reason string) (bool, error) {
	return q.boolean(ctx, "SELECT tammarpg.fail_once($1,$2,$3)", id, receipt, reason)
}

func (q *Queue) AckBatch(ctx context.Context, ids, receipts []UUID) (int, error) {
	if err := checkPairs(ids, len(receipts)); err != nil {
		return 0, err
	}
	return q.count(ctx, "SELECT tammarpg.ack_once_batch($1,$2)", ids, receipts)
}

func (q *Queue) Turn(ctx context.Context, lane int64, previous *Ticket, timeout time.Duration) (Turn, error) {
	return q.turn(ctx, lane, nil, previous, timeout)
}

func (q *Queue) TurnShard(ctx context.Context, lane int64, shard int, previous *Ticket, timeout time.Duration) (Turn, error) {
	return q.turn(ctx, lane, &shard, previous, timeout)
}

func (q *Queue) turn(ctx context.Context, lane int64, shard *int, previous *Ticket, timeout time.Duration) (Turn, error) {
	var id, receipt *UUID
	var hint pgtype.TID
	if previous != nil {
		id, receipt, hint = &previous.ID, &previous.Receipt, previous.hint
	}
	var result Turn
	var m Message
	var next, token pgtype.UUID
	var payload pgtype.Text
	var due pgtype.Timestamptz
	dest := []any{&result.Acknowledged, &next, &token, &payload, &m.ExpiresAt, &due}
	var row pgx.Row
	if shard != nil {
		row = q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.scale_turn($1,$2,$3,$4,$5,$6)", lane, *shard, id, receipt, timeoutInterval(timeout), hint)
		dest = append(dest, &m.hint)
	} else {
		sql := "SELECT * FROM tammarpg.ack_and_consume_once($1,$2,$3,$4)"
		if q.fastSingle {
			sql = "SELECT * FROM tammarpg.solo_turn($1,$2,$3,$4)"
		}
		row = q.pool.QueryRow(ctx, sql, lane, id, receipt, timeoutInterval(timeout))
	}
	if err := row.Scan(dest...); err != nil || !next.Valid {
		return result, err
	}
	m.ID, m.Receipt, m.AckDueAt = next.Bytes, token.Bytes, due.Time
	text, err := q.codec.DecodeText(payload.String)
	if err != nil {
		return result, err
	}
	m.Payload = text
	result.Message = &m
	return result, nil
}
