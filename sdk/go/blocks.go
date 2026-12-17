package tammarpg

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// Block represents one claimed range. Body and EventID take a zero-based index within this range.
type Block struct {
	ID, Receipt            UUID
	First, Count           int
	ExpiresAt, ScheduledAt *time.Time
	AckDueAt               time.Time
	Shard                  int
	codec                  *PayloadCodec
	data                   []byte
	offsets                []uint32
	buffered               bool
	mu                     sync.Mutex
	decoded                [][]byte
}

type BlockTurn struct {
	Acknowledged bool
	Group        *Block
}

type BlockOptions struct {
	Limit   int
	Timeout time.Duration
	// Fixed selects blocks without individual IDs. The default selects buffered UUIDs.
	Fixed   bool
	Shard   *int
	MaxPoll time.Duration
	// Scheduled only applies to TurnBlockShard.
	Scheduled bool
}

func (b *Block) index(i int) error {
	if i < 0 || i >= b.Count {
		return errors.New("index outside received range")
	}
	return nil
}

// EventID returns false for a fixed block or an invalid index.
func (b *Block) EventID(i int) (UUID, bool) {
	if b == nil || !b.buffered || b.index(i) != nil || i >= len(b.offsets)-1 {
		return UUID{}, false
	}
	return UUID(b.data[b.offsets[i]:]), true
}

// Body lazily decompresses a message. The read-only slice can outlive its block.
func (b *Block) Body(i int) ([]byte, error) {
	if b == nil || i >= len(b.offsets)-1 {
		return nil, errFrame
	}
	if err := b.index(i); err != nil {
		return nil, err
	}
	start, end := b.offsets[i], b.offsets[i+1]-4
	if b.buffered {
		start += 16
	}
	raw := b.data[start:end:end]
	if !marked(raw) || b.codec.mode == Raw {
		if err := b.codec.CheckSize(raw); err != nil {
			return nil, err
		}
		if b.Count > 1 {
			raw = bytes.Clone(raw)
		}
		return raw, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.decoded == nil {
		b.decoded = make([][]byte, len(b.offsets)-1)
	}
	if body := b.decoded[i]; body != nil {
		return body, nil
	}
	body, err := b.codec.Decode(raw)
	if err == nil && b.Count > 1 && raw[9] == wireEscaped {
		body = bytes.Clone(body)
	}
	b.decoded[i] = body
	return body, err
}

// array_send encodes a bytea[] as a 20-byte header followed by length-prefixed bodies.
func (b *Block) parse(solo bool) error {
	if b.Count < 1 || b.Count > 1000 || b.First < 0 || b.First > 1000-b.Count {
		return errFrame
	}
	data := b.data
	if solo {
		if b.Count != 1 || len(data) < 16 {
			return errFrame
		}
		b.offsets = []uint32{0, uint32(len(data) + 4)}
		return nil
	}
	if len(data) < arrayHeader || binary.BigEndian.Uint64(data) != 1<<32 || binary.BigEndian.Uint32(data[8:]) != 17 ||
		binary.BigEndian.Uint32(data[12:]) != uint32(b.Count) || binary.BigEndian.Uint32(data[16:]) != 1 {
		return errFrame
	}
	b.offsets = make([]uint32, b.Count+1)
	pos := arrayHeader
	for i := 0; i < b.Count; i++ {
		if len(data)-pos < 4 {
			return errFrame
		}
		n := int(binary.BigEndian.Uint32(data[pos:]))
		pos += 4
		if n < 0 || n > len(data)-pos || b.buffered && n < 16 {
			return errFrame
		}
		b.offsets[i] = uint32(pos)
		pos += n
	}
	if pos != len(data) {
		return errFrame
	}
	b.offsets[b.Count] = uint32(pos + 4)
	return nil
}

func (q *Queue) encodeBodies(values [][]byte, ttl time.Duration) ([][]byte, error) {
	if err := limit(len(values)); err != nil {
		return nil, err
	}
	if err := checkTTL(ttl); err != nil {
		return nil, err
	}
	result := make([][]byte, len(values))
	var size int64
	for i, value := range values {
		wire, err := q.codec.Encode(value)
		if err != nil {
			return nil, err
		}
		size += int64(len(wire))
		if size > maxBind {
			return nil, errBind
		}
		result[i] = wire
	}
	return result, nil
}

func (q *Queue) EnqueueBlock(ctx context.Context, lane int64, id UUID, bodies [][]byte, ttl time.Duration) (bool, error) {
	wire, err := q.encodeBodies(bodies, ttl)
	if err != nil {
		return false, err
	}
	var added bool
	err = q.send(ctx, &added, "SELECT tammarpg.enqueue_block($1,$2,$3,$4)", lane, id, wire, ttlInterval(ttl))
	return added, err
}

func (q *Queue) SendAtBlock(ctx context.Context, lane int64, id UUID, bodies [][]byte, at time.Time, ttl time.Duration) (bool, error) {
	wire, err := q.encodeBodies(bodies, ttl)
	if err != nil {
		return false, err
	}
	var added bool
	err = q.send(ctx, &added, "SELECT tammarpg.send_at_block($1,$2,$3,$4,$5)", lane, id, wire, at, ttlInterval(ttl))
	return added, err
}

func (q *Queue) SendAt(ctx context.Context, lane int64, id UUID, body []byte, at time.Time, ttl time.Duration) (bool, error) {
	if err := checkTTL(ttl); err != nil {
		return false, err
	}
	if err := q.codec.CheckSize(body); err != nil {
		return false, err
	}
	if q.auto != nil {
		return q.auto.push(ctx, scheduledSend, lane, ttl, Event{ID: id, Payload: body, ScheduledAt: &at}, "")
	}
	wire, _ := q.codec.encode(body)
	sql := "SELECT tammarpg.send_at($1,$2,$3,$4,$5)"
	if q.fastSingle {
		sql = "SELECT tammarpg.solo_send_at($1,$2,$3,$4,$5)"
	}
	var added bool
	err := q.send(ctx, &added, sql, lane, id, wire, at, ttlInterval(ttl))
	return added, err
}

func (q *Queue) EnqueueBuffered(ctx context.Context, lane int64, ids []UUID, bodies [][]byte, ttl time.Duration) (int, error) {
	positions, err := q.sendBuffered(ctx, lane, ids, bodies, nil, nil, ttl)
	return len(positions), err
}

func (q *Queue) SendAtBatch(ctx context.Context, lane int64, ids []UUID, bodies [][]byte, at time.Time, ttl time.Duration) (int, error) {
	positions, err := q.sendBuffered(ctx, lane, ids, bodies, &at, nil, ttl)
	return len(positions), err
}

func (q *Queue) SendAtTimes(ctx context.Context, lane int64, ids []UUID, bodies [][]byte, times []time.Time, ttl time.Duration) (int, error) {
	if len(times) != len(ids) {
		return 0, errors.New("expected one timestamp per ID")
	}
	positions, err := q.sendBuffered(ctx, lane, ids, bodies, nil, times, ttl)
	return len(positions), err
}

func (q *Queue) sendBuffered(ctx context.Context, lane int64, ids []UUID, bodies [][]byte, at *time.Time, times []time.Time, ttl time.Duration) ([]int32, error) {
	if len(ids) != len(bodies) {
		return nil, errors.New("expected one body per ID")
	}
	wire, err := q.encodeBodies(bodies, ttl)
	if err != nil {
		return nil, err
	}
	var positions []int32
	switch {
	case at != nil:
		err = q.send(ctx, &positions, "SELECT tammarpg.send_at_batch($1,$2,$3,$4::timestamptz,$5)", lane, ids, wire, *at, ttlInterval(ttl))
	case times != nil:
		err = q.send(ctx, &positions, "SELECT tammarpg.send_at_batch($1,$2,$3,$4::timestamptz[],$5)", lane, ids, wire, times, ttlInterval(ttl))
	default:
		err = q.send(ctx, &positions, "SELECT tammarpg.enqueue_buffered($1,$2,$3,$4)", lane, ids, wire, ttlInterval(ttl))
	}
	return positions, err
}

func (q *Queue) scanBlock(row pgx.Row, ack *bool, buffered, extended, solo bool) (*Block, error) {
	var id, receipt pgtype.UUID
	var first, count, shard pgtype.Int4
	var deadline pgtype.Timestamptz
	b := &Block{codec: q.codec, buffered: buffered}
	dest := make([]any, 0, 10)
	if ack != nil {
		dest = append(dest, ack)
	}
	dest = append(dest, &id, &first, &receipt, &count, &b.data, &b.ExpiresAt, &deadline)
	if extended {
		dest = append(dest, &b.ScheduledAt, &shard)
	}
	err := row.Scan(dest...)
	if errors.Is(err, pgx.ErrNoRows) && ack == nil {
		return nil, nil
	}
	if err != nil || !id.Valid {
		return nil, err
	}
	b.ID, b.First, b.Receipt, b.Count, b.AckDueAt = id.Bytes, int(first.Int32), receipt.Bytes, int(count.Int32), deadline.Time
	b.Shard = ShardFor(b.ID)
	if shard.Valid {
		b.Shard = int(shard.Int32)
	}
	if err = b.parse(solo); err != nil {
		return nil, err
	}
	return b, nil
}

func (q *Queue) ConsumeBlock(ctx context.Context, lane int64, maxItems int, timeout time.Duration) (*Block, error) {
	return q.consumeBlock(ctx, lane, maxItems, timeout, false)
}

func (q *Queue) ConsumeBuffered(ctx context.Context, lane int64, maxItems int, timeout time.Duration) (*Block, error) {
	return q.consumeBlock(ctx, lane, maxItems, timeout, true)
}

func (q *Queue) consumeBlock(ctx context.Context, lane int64, maxItems int, timeout time.Duration, buffered bool) (*Block, error) {
	if maxItems == 0 {
		maxItems = 1000
	}
	sql := "SELECT * FROM tammarpg.consume_block($1,$2,$3)"
	if buffered {
		sql = "SELECT * FROM tammarpg.consume_buffered($1,$2,$3)"
	}
	row := q.pool.QueryRow(ctx, sql, lane, maxItems, timeoutInterval(timeout))
	return q.scanBlock(row, nil, buffered, false, false)
}

func (q *Queue) blockLimit(opt BlockOptions) int {
	if opt.Limit != 0 {
		return opt.Limit
	}
	if q.fastSingle {
		return 1
	}
	return 1000
}

func (q *Queue) ConsumeScheduled(ctx context.Context, lane int64, opt BlockOptions) (*Block, error) {
	n := q.blockLimit(opt)
	if q.fastSingle && n == 1 && !opt.Fixed && opt.Shard == nil {
		result, err := q.TurnScheduled(ctx, lane, nil, opt)
		return result.Group, err
	}
	row := q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.consume_scheduled($1,$2,$3,$4,$5)", lane, n, timeoutInterval(opt.Timeout), !opt.Fixed, opt.Shard)
	return q.scanBlock(row, nil, !opt.Fixed, true, false)
}

func (q *Queue) TurnBlockShard(ctx context.Context, lane int64, shard int, previous *Block, opt BlockOptions) (BlockTurn, error) {
	return q.turnBlock(ctx, lane, &shard, previous, opt)
}

func (q *Queue) TurnScheduled(ctx context.Context, lane int64, previous *Block, opt BlockOptions) (BlockTurn, error) {
	return q.turnBlock(ctx, lane, nil, previous, opt)
}

func (q *Queue) turnBlock(ctx context.Context, lane int64, shard *int, previous *Block, opt BlockOptions) (BlockTurn, error) {
	var id, receipt *UUID
	var first *int
	if previous != nil {
		id, first, receipt = &previous.ID, &previous.First, &previous.Receipt
	}
	timeout := timeoutInterval(opt.Timeout)
	n := q.blockLimit(opt)
	var row pgx.Row
	solo := false
	switch {
	case shard != nil:
		if opt.Limit == 0 {
			n = 1
		}
		row = q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.scale_block_turn($1,$2,$3,$4,$5,$6,$7,$8,$9)", lane, *shard, id, first, receipt, n, timeout, !opt.Fixed, opt.Scheduled)
	case q.fastSingle && n == 1 && !opt.Fixed && opt.Shard == nil && (previous == nil || previous.Count == 1):
		solo = true
		row = q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.solo_scheduled($1,$2,$3,$4,$5)", lane, id, first, receipt, timeout)
	default:
		row = q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.ack_and_consume_scheduled($1,$2,$3,$4,$5,$6,$7,$8)", lane, id, first, receipt, n, timeout, !opt.Fixed, opt.Shard)
	}
	var turn BlockTurn
	var err error
	turn.Group, err = q.scanBlock(row, &turn.Acknowledged, !opt.Fixed, true, solo)
	return turn, err
}

func (q *Queue) ScheduleWait(ctx context.Context, lane int64, opt BlockOptions) (time.Duration, error) {
	cap := opt.MaxPoll
	if cap == 0 {
		cap = 200 * time.Millisecond
	}
	if cap < time.Millisecond || cap > time.Second {
		return 0, errors.New("max poll must be 1ms..1s")
	}
	var ms int
	var err error
	if q.fastSingle && !opt.Fixed && opt.Shard == nil && q.blockLimit(opt) == 1 {
		err = q.pool.QueryRow(ctx, "SELECT tammarpg.solo_wait_ms($1,$2)", lane, cap.Milliseconds()).Scan(&ms)
	} else {
		err = q.pool.QueryRow(ctx, "SELECT tammarpg.schedule_wait_ms($1,$2,$3,$4)", lane, !opt.Fixed, opt.Shard, cap.Milliseconds()).Scan(&ms)
	}
	if ms < 0 || int64(ms) > cap.Milliseconds() {
		return 0, errors.New("invalid schedule delay")
	}
	return time.Duration(ms) * time.Millisecond, err
}

func (q *Queue) WaitScheduled(ctx context.Context, lane int64, opt BlockOptions) (*Block, error) {
	if opt.MaxPoll != 0 && (opt.MaxPoll < time.Millisecond || opt.MaxPoll > time.Second) {
		return nil, errors.New("max poll must be 1ms..1s")
	}
	for {
		select {
		case <-q.stopping:
			return nil, ErrClosed
		default:
		}
		b, err := q.ConsumeScheduled(ctx, lane, opt)
		if err != nil || b != nil {
			return b, err
		}
		d, err := q.ScheduleWait(ctx, lane, opt)
		if err != nil {
			return nil, err
		}
		timer := time.NewTimer(max(d, time.Millisecond))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-q.stopping:
			timer.Stop()
			return nil, ErrClosed
		case <-timer.C:
		}
	}
}

func (q *Queue) AckBlock(ctx context.Context, b *Block) (bool, error) {
	if b == nil {
		return false, errFrame
	}
	return q.boolean(ctx, "SELECT tammarpg.ack_block($1,$2,$3)", b.ID, b.First, b.Receipt)
}

func (q *Queue) AckItem(ctx context.Context, b *Block, index int) (bool, error) {
	if b == nil {
		return false, errFrame
	}
	if err := b.index(index); err != nil {
		return false, err
	}
	return q.boolean(ctx, "SELECT tammarpg.ack_item($1,$2,$3,$4)", b.ID, b.First, b.Receipt, b.First+index)
}

func (q *Queue) FailItem(ctx context.Context, b *Block, index int, reason string) (bool, error) {
	if b == nil {
		return false, errFrame
	}
	if err := b.index(index); err != nil {
		return false, err
	}
	return q.boolean(ctx, "SELECT tammarpg.fail_item($1,$2,$3,$4,$5)", b.ID, b.First, b.Receipt, b.First+index, reason)
}
