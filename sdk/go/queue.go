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

// Options configures a Queue. Reads always recognize the tammarpg wire encoding.
type Options struct {
	// DisableCompression keeps new payloads uncompressed. Reserved payload
	// prefixes are still escaped.
	DisableCompression bool
}

// Queue is safe for concurrent use.
type Queue struct {
	pool        *pgxpool.Pool
	compression bool
}

// Open creates a queue and checks the database connection.
// An empty connString uses pgx's PostgreSQL environment defaults.
func Open(ctx context.Context, connString string, options Options) (*Queue, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return New(pool, options), nil
}

// New uses an existing pool. Closing the queue closes the pool.
func New(pool *pgxpool.Pool, options Options) *Queue {
	return &Queue{pool: pool, compression: !options.DisableCompression}
}

func (q *Queue) Close() { q.pool.Close() }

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
