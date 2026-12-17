package tammarpg

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type gateKey struct {
	lane  int64
	group string
}
type singleGate struct {
	key   gateKey
	slots chan struct{}
	refs  int
}
type singleLimiter struct {
	sync.Mutex
	gates map[gateKey]*singleGate
	idle  *singleGate
	limit int
}

// Bound competing single-row operations without retaining idle lanes.
func (l *singleLimiter) acquire(ctx context.Context, lane int64, group string) (*singleGate, error) {
	if l.limit == 0 {
		return nil, nil
	}
	key := gateKey{lane, group}
	l.Lock()
	gate := l.gates[key]
	if gate == nil {
		gate = l.idle
		l.idle = nil
		if gate == nil {
			gate = &singleGate{slots: make(chan struct{}, l.limit)}
		}
		gate.key = key
		l.gates[key] = gate
	}
	gate.refs++
	l.Unlock()
	select {
	case <-ctx.Done():
		l.drop(gate)
		return nil, ctx.Err()
	case gate.slots <- struct{}{}:
		return gate, nil
	}
}

func (l *singleLimiter) release(gate *singleGate) {
	if gate != nil {
		<-gate.slots
		l.drop(gate)
	}
}

func (l *singleLimiter) drop(gate *singleGate) {
	l.Lock()
	gate.refs--
	if gate.refs == 0 {
		delete(l.gates, gate.key)
		gate.key = gateKey{}
		l.idle = gate
	}
	l.Unlock()
}

type publication struct {
	ctx    context.Context
	sql    string
	args   []any
	result any
	done   chan error
	desc   *pgconn.StatementDescription
	err    error
}

type publisher struct {
	pool    *pgxpool.Pool
	depth   int
	timeout time.Duration
	mu      sync.RWMutex
	closed  bool
	queue   chan *publication
	workers sync.WaitGroup
}

func newPublisher(pool *pgxpool.Pool, o Options) (*publisher, error) {
	if o.PipelineDepth == 0 {
		o.PipelineDepth = 1
	}
	if o.PipelineConnections == 0 {
		o.PipelineConnections = 1
	}
	if o.PipelineTimeout == 0 {
		o.PipelineTimeout = 30 * time.Second
	}
	if o.PipelineDepth < 1 || o.PipelineDepth > 64 || o.PipelineConnections < 1 || o.PipelineConnections > 32 || o.PipelineTimeout < 0 {
		return nil, errors.New("expected pipeline depth 1..64, connections 1..32 and a positive timeout")
	}
	if o.PipelineDepth == 1 {
		return nil, nil
	}
	if pool == nil || o.PipelineConnections >= int(pool.Config().MaxConns) {
		return nil, errors.New("leave at least one pool connection for consumers")
	}
	p := &publisher{pool: pool, depth: o.PipelineDepth, timeout: o.PipelineTimeout, queue: make(chan *publication, o.PipelineDepth*o.PipelineConnections)}
	for range o.PipelineConnections {
		p.workers.Go(p.loop)
	}
	return p, nil
}

func (p *publisher) close() {
	p.mu.Lock()
	p.closed = true
	close(p.queue)
	p.mu.Unlock()
	p.workers.Wait()
}

func (q *Queue) send(ctx context.Context, result any, sql string, args ...any) error {
	p := q.pipeline
	if p == nil {
		return q.pool.QueryRow(ctx, sql, args...).Scan(result)
	}
	r := &publication{ctx: ctx, sql: sql, args: args, result: result, done: make(chan error, 1)}
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return ErrClosed
	}
	select {
	case p.queue <- r:
		p.mu.RUnlock()
		// The caller owns args and result until its commit has been read.
		return <-r.done
	case <-ctx.Done():
		p.mu.RUnlock()
		return ctx.Err()
	}
}

func (p *publisher) loop() {
	batch := make([]*publication, 0, p.depth)
	for first := range p.queue {
		batch = append(batch, first)
	collect:
		for len(batch) < p.depth {
			select {
			case next, ok := <-p.queue:
				if !ok {
					break collect
				}
				batch = append(batch, next)
			default:
				break collect
			}
		}
		parent := context.Background()
		if len(batch) == 1 {
			parent = first.ctx
		}
		ctx, cancel := context.WithTimeout(parent, p.timeout)
		err := p.publish(ctx, batch)
		cancel()
		for _, r := range batch {
			if r.err == nil {
				r.err = err
			}
			r.done <- r.err
		}
		clear(batch)
		batch = batch[:0]
	}
}

// Each Sync closes one implicit transaction. A rejected write cannot roll back
// unrelated publications sharing the same socket.
func (p *publisher) publish(ctx context.Context, batch []*publication) error {
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	c := conn.Conn()
	if len(batch) == 1 {
		r := batch[0]
		if err := r.ctx.Err(); err != nil {
			return err
		}
		return c.QueryRow(ctx, r.sql, r.args...).Scan(r.result)
	}
	for _, r := range batch {
		if r.err = r.ctx.Err(); r.err == nil {
			r.desc, r.err = c.Prepare(ctx, r.sql, r.sql)
		}
	}
	pipe := c.PgConn().StartPipeline(ctx)
	var b pgx.ExtendedQueryBuilder
	for _, r := range batch {
		if r.err != nil {
			continue
		}
		if r.err = b.Build(c.TypeMap(), r.desc, r.args); r.err != nil {
			continue
		}
		pipe.SendQueryPrepared(r.desc.Name, b.ParamValues, b.ParamFormats, b.ResultFormats)
		pipe.SendPipelineSync()
	}
	if err := pipe.Flush(); err != nil {
		_ = pipe.Close()
		return err
	}
	for _, r := range batch {
		if r.err != nil {
			continue
		}
		result, err := pipe.GetResults()
		if err != nil {
			r.err = err
		} else if rows, ok := result.(*pgconn.ResultReader); ok {
			if rows.NextRow() && len(rows.Values()) == 1 {
				f := rows.FieldDescriptions()[0]
				r.err = c.TypeMap().Scan(f.DataTypeOID, f.Format, rows.Values()[0], r.result)
			} else {
				r.err = pgx.ErrNoRows
			}
			if _, err := rows.Close(); err != nil {
				r.err = err
			}
		} else {
			r.err = errors.New("invalid pipeline result")
		}
		marker, err := pipe.GetResults()
		if err != nil {
			r.err = err
		}
		if _, ok := marker.(*pgconn.PipelineSync); !ok && err == nil {
			r.err = errors.New("missing pipeline sync")
		}
	}
	return pipe.Close()
}
