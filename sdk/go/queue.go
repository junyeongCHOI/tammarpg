// Package tammarpg runs background jobs in PostgreSQL with consumer groups,
// scheduled delivery, retries and shared rate limits.
package tammarpg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// UUID stores the exact 16 bytes of an event ID or delivery receipt.
type UUID [16]byte

// NewUUID makes a random version-4 UUID.
func NewUUID() UUID {
	var id UUID
	rand.Read(id[:])
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return id
}

// NewUUIDv7 makes a time-ordered version-7 UUID: 48 bits of Unix milliseconds,
// then 74 random bits. Use it for event and job IDs. New keys land near the end
// of PostgreSQL's B-tree indexes instead of on a random page, so each write logs
// far fewer full-page images to WAL than with NewUUID.
func NewUUIDv7() UUID {
	id := NewUUID()
	ms := uint64(time.Now().UnixMilli())
	for i := 5; i >= 0; i-- {
		id[i] = byte(ms)
		ms >>= 8
	}
	id[6] = id[6]&0x0f | 0x70
	return id
}

// ParseUUID reads a hyphenated UUID.
func ParseUUID(s string) (UUID, error) {
	var id UUID
	err := id.UnmarshalText([]byte(s))
	return id, err
}

func (id UUID) String() string { return string(id.text()) }

func (id UUID) MarshalText() ([]byte, error) {
	return id.text(), nil
}

func (id UUID) text() []byte {
	text := [36]byte{8: '-', 13: '-', 18: '-', 23: '-'}
	hex.Encode(text[:8], id[:4])
	hex.Encode(text[9:13], id[4:6])
	hex.Encode(text[14:18], id[6:8])
	hex.Encode(text[19:23], id[8:10])
	hex.Encode(text[24:], id[10:])
	return text[:]
}

func (id *UUID) UnmarshalText(text []byte) error {
	if len(text) != 36 || text[8] != '-' || text[13] != '-' || text[18] != '-' || text[23] != '-' {
		return errors.New("expected a hyphenated UUID")
	}
	var digits [32]byte
	copy(digits[:8], text[:8])
	copy(digits[8:12], text[9:13])
	copy(digits[12:16], text[14:18])
	copy(digits[16:20], text[19:23])
	copy(digits[20:], text[24:])
	var parsed UUID
	if _, err := hex.Decode(parsed[:], digits[:]); err != nil {
		return fmt.Errorf("invalid UUID: %w", err)
	}
	*id = parsed
	return nil
}

func (id UUID) UUIDValue() (pgtype.UUID, error) {
	return pgtype.UUID{Bytes: id, Valid: true}, nil
}

func (id *UUID) ScanUUID(value pgtype.UUID) error {
	if !value.Valid {
		return errors.New("unexpected NULL UUID")
	}
	*id = value.Bytes
	return nil
}

// Event is one publish. Reuse ID when retrying. Nil Payload means empty bytes.
type Event struct {
	ID          UUID
	Type        string
	Payload     []byte
	ScheduledAt *time.Time
	// Required consumers each receive the event whatever their filters. Every
	// event in one PublishEvents call must name the same set. Publishing reads
	// it; delivered events leave it empty.
	Required RequiredConsumers
}

// DeliveredEvent includes the receipt for this consumer's current attempt.
type DeliveredEvent struct {
	Event
	Receipt   UUID
	Attempt   int
	ExpiresAt *time.Time
	AckDueAt  time.Time
}

type DeadLetter struct {
	Event
	Attempt   int
	ExpiresAt *time.Time
	Reason    string
	FailedAt  time.Time
	Worker    *string
}

// Options configures a Queue. A nil AutoBatch sends each single call directly.
type Options struct {
	DisableCompression                 bool
	Compression                        CompressionOptions
	FastSingle                         bool
	AutoBatch                          *AutoBatchOptions
	SingleConcurrency                  int
	PipelineDepth, PipelineConnections int
	PipelineTimeout                    time.Duration
	// Open calls OnIdleError when an idle connection fails a health check.
	OnIdleError func(error)
}

// Queue is safe for concurrent use.
type Queue struct {
	pool                      *pgxpool.Pool
	codec                     *PayloadCodec
	fastSingle                bool
	singles                   singleLimiter
	pipeline                  *publisher
	auto                      *batcher
	legacyReader, legacyAcker atomic.Bool
	legacyTurns               atomic.Bool
	topics                    topicCache

	mu               sync.Mutex
	lanes            map[*BufferedLane]int // Active producer batchers and range handlers.
	processing       sync.WaitGroup
	stopping, closed chan struct{}
	closeErr         error
}

var (
	ErrClosed   = errors.New("tammarpg queue closed")
	ErrCapacity = errors.New("tammarpg producer capacity exceeded")
	errBind     = errors.New("publication exceeds PostgreSQL's message size")
)

const maxBind = (1 << 30) - (1 << 20)

// Open creates a queue and checks the database connection.
// An empty connString uses pgx's PostgreSQL environment defaults.
func Open(ctx context.Context, connString string, options Options) (*Queue, error) {
	config, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	if report := options.OnIdleError; report != nil {
		timeout := config.PingTimeout
		config.ShouldPing = func(ctx context.Context, p pgxpool.ShouldPingParams) bool {
			if p.IdleDuration <= time.Second {
				return false
			}
			probe := ctx
			if timeout > 0 {
				var cancel context.CancelFunc
				probe, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}
			if err := p.Conn.Ping(probe); err != nil {
				if ctx.Err() == nil {
					report(err)
				}
				return true // Let pgx discard the failed connection.
			}
			return false
		}
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	if err = pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	q, err := NewWithOptions(pool, options)
	if err != nil {
		pool.Close()
	}
	return q, err
}

// New uses an existing pool. It panics on invalid options. Closing the queue closes the pool.
func New(pool *pgxpool.Pool, options Options) *Queue {
	q, err := NewWithOptions(pool, options)
	if err != nil {
		panic(err)
	}
	return q
}

func NewWithOptions(pool *pgxpool.Pool, options Options) (*Queue, error) {
	if options.DisableCompression {
		options.Compression.Mode = DecodeOnly
	}
	codec, err := NewPayloadCodec(options.Compression)
	if err != nil {
		return nil, err
	}
	if options.SingleConcurrency < 0 {
		return nil, errors.New("invalid single concurrency")
	}
	if options.SingleConcurrency == 0 {
		options.SingleConcurrency = 2
	}
	q := &Queue{pool: pool, codec: codec, fastSingle: options.FastSingle, stopping: make(chan struct{}), closed: make(chan struct{})}
	if pool != nil && options.SingleConcurrency < int(pool.Config().MaxConns) {
		q.singles.limit = options.SingleConcurrency
		q.singles.gates = make(map[gateKey]*singleGate)
	}
	if options.AutoBatch != nil {
		q.auto, err = newBatcher(q, *options.AutoBatch)
		if err != nil {
			return nil, err
		}
	}
	q.pipeline, err = newPublisher(pool, options)
	if err != nil {
		return nil, err
	}
	return q, nil
}

func (q *Queue) beginProcess() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case <-q.stopping:
		return ErrClosed
	default:
	}
	q.processing.Add(1)
	return nil
}

func (q *Queue) buffers() []*BufferedLane {
	q.mu.Lock()
	defer q.mu.Unlock()
	lanes := make([]*BufferedLane, 0, len(q.lanes))
	for lane := range q.lanes {
		lanes = append(lanes, lane)
	}
	return lanes
}

func (q *Queue) beginBuffer(lane *BufferedLane) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case <-q.stopping:
		return false
	default:
	}
	if q.lanes == nil {
		q.lanes = make(map[*BufferedLane]int)
	}
	q.lanes[lane]++
	return true
}

func (q *Queue) endBuffer(lane *BufferedLane) {
	q.mu.Lock()
	if remaining := q.lanes[lane] - 1; remaining > 0 {
		q.lanes[lane] = remaining
	} else {
		delete(q.lanes, lane)
		if len(q.lanes) == 0 {
			q.lanes = nil
		}
	}
	q.mu.Unlock()
}

// Flush dispatches accepted automatic and buffered writes and waits for their commits.
func (q *Queue) Flush(ctx context.Context) error {
	var pending submissions
	if q.auto != nil {
		pending = q.auto.submit(pending, false)
	}
	for _, l := range q.buffers() {
		pending = l.b.submit(pending, false)
	}
	return pending.wait(ctx)
}

func (q *Queue) Close() { _ = q.Shutdown(context.Background()) }

// Shutdown stops accepting buffered writes and drains accepted work. Cancellation
// stops waiting for shutdown without abandoning a committed delivery.
func (q *Queue) Shutdown(ctx context.Context) error {
	q.mu.Lock()
	select {
	case <-q.stopping:
	default:
		close(q.stopping)
		go q.drain()
	}
	q.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-q.closed:
		return q.closeErr
	}
}

func (q *Queue) drain() {
	var pending submissions
	if q.auto != nil {
		pending = q.auto.submit(nil, true)
	}
	lanes := q.buffers()
	for _, l := range lanes {
		l.startClose()
	}
	q.closeErr = pending.wait(context.Background())
	for _, l := range lanes {
		<-l.closed
		if l.closeErr != nil {
			q.closeErr = errors.Join(q.closeErr, l.closeErr)
		}
	}
	q.processing.Wait()
	if q.pipeline != nil {
		q.pipeline.close()
	}
	if q.pool != nil {
		q.pool.Close()
	}
	close(q.closed)
}

// CreateLane initializes a lane using the schema owner's connection.
func (q *Queue) CreateLane(ctx context.Context, lane int64) error {
	return q.exec(ctx, "INSERT INTO tammarpg.lane (lane_id) VALUES ($1) ON CONFLICT DO NOTHING", lane)
}

func (q *Queue) exec(ctx context.Context, sql string, args ...any) error {
	_, err := q.pool.Exec(ctx, sql, args...)
	return err
}

func (q *Queue) count(ctx context.Context, sql string, args ...any) (int, error) {
	var count int
	err := q.pool.QueryRow(ctx, sql, args...).Scan(&count)
	return count, err
}

func limit(n int) error {
	if n < 1 || n > 1000 {
		return fmt.Errorf("expected 1..1000 events, got %d", n)
	}
	return nil
}

func checkConsumerName(name string) error {
	trimSpace := func(r rune) bool { return unicode.IsSpace(r) || r == '\ufeff' }
	if len(name) < 1 || len(name) > 128 || !utf8.ValidString(name) ||
		strings.TrimFunc(name, trimSpace) != name || strings.ContainsFunc(name, unicode.IsControl) {
		return errors.New("expected a trimmed group or worker name of 1..128 UTF-8 bytes without control characters")
	}
	return nil
}

func interval(value time.Duration) pgtype.Interval {
	return pgtype.Interval{Microseconds: value.Microseconds(), Valid: true}
}

func sqlState(err error) string {
	var postgres *pgconn.PgError
	if errors.As(err, &postgres) {
		return postgres.Code
	}
	return ""
}
