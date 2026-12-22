package tammarpg

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const shardsPerLane = 16

func WorkerShards(id, workers int) ([]int, error) {
	if workers < 1 || workers > shardsPerLane || id < 0 || id >= workers {
		return nil, errors.New("expected 1..16 workers and a zero-based worker ID")
	}
	out := make([]int, 0, 1+(shardsPerLane-1-id)/workers)
	for i := id; i < shardsPerLane; i += workers {
		out = append(out, i)
	}
	return out, nil
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func WorkersForCapacity(capacity, workersPerUnit float64, minimum, maximum int) (int, error) {
	if !finite(capacity) || capacity < 0 || !finite(workersPerUnit) || workersPerUnit <= 0 || minimum < 1 || maximum > 256 || minimum > maximum {
		return 0, errors.New("invalid worker capacity, factor or bounds")
	}
	return max(minimum, int(min(float64(maximum), capacity*workersPerUnit))), nil
}

type WorkerLoad struct {
	Capacity *float64
	Backlog  *int64
}

type WorkerSample struct {
	WorkerLoad
	Elapsed     time.Duration
	Completed   int64
	HitRatio    float64
	MeanLatency time.Duration
}

type ScalingOptions struct {
	Min, Max, Initial int
	WorkersPerUnit    float64
	TargetLatency     time.Duration
}

// AdaptiveWorkers consumes complete measurement windows in order.
type AdaptiveWorkers struct {
	options                 ScalingOptions
	width, limit, ceiling   int
	idle, slow, busy, retry int
	settle                  bool
	prior, samples          int
	baseline, rate          float64
}

func NewAdaptiveWorkers(o ScalingOptions) (*AdaptiveWorkers, error) {
	if o.Min == 0 {
		o.Min = 1
	}
	if o.Max == 0 {
		o.Max = shardsPerLane
	}
	if o.Initial == 0 {
		o.Initial = o.Min
	}
	if o.WorkersPerUnit == 0 {
		o.WorkersPerUnit = 1
	}
	if o.TargetLatency == 0 {
		o.TargetLatency = 25 * time.Millisecond
	}
	if _, err := WorkersForCapacity(1, o.WorkersPerUnit, o.Min, o.Max); err != nil {
		return nil, err
	}
	if o.Initial < o.Min || o.Initial > o.Max || o.TargetLatency < 0 {
		return nil, errors.New("invalid initial worker count or target latency")
	}
	return &AdaptiveWorkers{options: o, width: o.Initial, limit: o.Max, ceiling: o.Max}, nil
}

func (a *AdaptiveWorkers) Concurrency() int { return a.width }
func (a *AdaptiveWorkers) resize(n int) int {
	a.width = n
	a.busy, a.idle, a.slow, a.prior = 0, 0, 0, 0
	a.settle = true
	return n
}
func streak(n int, yes bool) int {
	if yes {
		return n + 1
	}
	return 0
}

func (a *AdaptiveWorkers) Update(s WorkerSample) (int, error) {
	if s.Elapsed <= 0 || s.Completed < 0 || !finite(s.HitRatio) || s.HitRatio < 0 || s.HitRatio > 1 || s.MeanLatency < 0 || s.Backlog != nil && *s.Backlog < 0 {
		return 0, errors.New("invalid worker sample")
	}
	o := a.options
	if s.Capacity != nil {
		limit, err := WorkersForCapacity(*s.Capacity, o.WorkersPerUnit, o.Min, o.Max)
		if err != nil {
			return 0, err
		}
		if a.limit != limit {
			a.limit, a.ceiling, a.retry, a.prior, a.busy = limit, limit, 0, 0, 0
			if a.width > limit {
				return a.resize(limit), nil
			}
		}
	}
	if a.settle {
		a.settle = false
		return a.width, nil
	}
	rate := float64(s.Completed) / s.Elapsed.Seconds()
	busy, idle := s.HitRatio >= .7, s.HitRatio < .1
	if s.Backlog != nil {
		busy, idle = *s.Backlog > int64(a.width), *s.Backlog == 0 && s.HitRatio < .4
	}
	busy = busy && s.Completed > 0
	a.idle = streak(a.idle, idle)
	a.slow = streak(a.slow, float64(s.MeanLatency) > 1.25*float64(o.TargetLatency))
	if a.idle >= 3 {
		a.ceiling = a.limit
		return a.resize(max(o.Min, a.width/2)), nil
	}
	if a.slow >= 2 && a.width > o.Min {
		a.ceiling, a.retry = a.width-1, 0
		return a.resize(max(o.Min, a.width*3/4)), nil
	}
	if busy && a.ceiling < a.limit {
		a.retry++
		if a.retry >= 30 {
			a.ceiling, a.retry = a.limit, 0
		}
	}
	// Keep a wider pool only if two busy windows show at least 5% more throughput.
	if a.prior != 0 && busy {
		a.rate += rate
		a.samples++
		if a.samples == 2 {
			if a.rate/2 < a.baseline*1.05 {
				a.ceiling, a.retry = a.prior, 0
				return a.resize(a.prior), nil
			}
			a.prior = 0
		}
		return a.width, nil
	}
	if !busy {
		a.prior = 0
	}
	a.busy = streak(a.busy, busy && s.MeanLatency <= o.TargetLatency)
	if a.busy >= 2 && a.width < a.ceiling {
		from := a.width
		a.resize(min(a.ceiling, from+(from+1)/2))
		a.prior, a.baseline, a.rate, a.samples = from, rate, 0, 0
	}
	return a.width, nil
}

type WorkerPoolOptions struct {
	ScalingOptions
	Interval, IdleWait time.Duration
	ReadLoad           func(context.Context) (WorkerLoad, error)
	OnSample           func(context.Context, WorkerSample, int) error
	// MaxIdleWait lets consecutive empty polls double IdleWait up to this.
	// Defaults to IdleWait, a fixed delay.
	MaxIdleWait time.Duration
}

// RunWorkers polls the 16 shards in rotation. A shard has at most one active callback.
func RunWorkers(ctx context.Context, handle func(context.Context, int) (int, error), options WorkerPoolOptions) error {
	return runPool(ctx, shardsPerLane, handle, options, nil)
}

// poolWake is for handlers that share one source of work.
type poolWake struct {
	count  atomic.Uint64
	signal chan struct{} // capacity 1
	// idleWait replaces the delay of each slot.
	idleWait func() time.Duration
}

// all polls the idle slots now.
func (w *poolWake) all() {
	w.count.Add(1)
	select {
	case w.signal <- struct{}{}:
	default:
	}
}

type pollResult struct {
	slot, count int
	elapsed     time.Duration
}

func runPool(ctx context.Context, slots int, handle func(context.Context, int) (int, error), o WorkerPoolOptions, shared *poolWake) error {
	if o.Interval == 0 {
		o.Interval = time.Second
	}
	if o.IdleWait == 0 {
		o.IdleWait = 25 * time.Millisecond
	}
	if o.MaxIdleWait == 0 {
		o.MaxIdleWait = o.IdleWait
	}
	if o.Max == 0 {
		o.Max = slots
	}
	if slots < 1 || slots > 256 || o.Max > slots || o.Interval < time.Millisecond || o.IdleWait < time.Millisecond || o.MaxIdleWait < o.IdleWait || handle == nil {
		return errors.New("invalid worker pool options")
	}
	a, err := NewAdaptiveWorkers(o.ScalingOptions)
	if err != nil {
		return err
	}
	control, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	// Reuse a bounded set of goroutines. Only the dispatcher owns slot state.
	jobs := make(chan int, o.Max)
	done := make(chan pollResult, o.Max)
	var workers sync.WaitGroup
	worker := func() {
		for id := range jobs {
			if control.Err() != nil {
				continue
			}
			start := time.Now()
			n, err := handle(control, id)
			if err == nil && n < 0 {
				err = errors.New("worker returned a negative completion count")
			}
			if err != nil {
				cancel(err)
			}
			done <- pollResult{id, n, time.Since(start)}
		}
	}
	defer func() { close(jobs); workers.Wait() }()
	// Measurement callbacks run off the polling path and never overlap.
	type window struct {
		sample WorkerSample
		width  int
	}
	ticks := make(chan WorkerLoad, 1)
	samples := make(chan window, 1)
	workers.Go(func() {
		timer := time.NewTimer(o.Interval)
		defer timer.Stop()
		for {
			select {
			case <-control.Done():
				return
			case <-timer.C:
			}
			var load WorkerLoad
			if o.ReadLoad != nil {
				value, e := o.ReadLoad(control)
				if e != nil {
					cancel(e)
					return
				}
				load = value
			}
			ticks <- load
			select {
			case <-control.Done():
				return
			case w := <-samples:
				if o.OnSample != nil {
					if e := o.OnSample(control, w.sample, w.width); e != nil {
						cancel(e)
						return
					}
				}
			}
			timer.Reset(o.Interval)
		}
	})
	idle := time.NewTimer(o.IdleWait)
	defer idle.Stop()
	ready := make([]time.Time, slots)
	active := make([]bool, slots)
	waits := make([]time.Duration, slots)
	for i := range waits {
		waits[i] = o.IdleWait
	}
	seen := make([]uint64, slots)
	var signal <-chan struct{}
	if shared != nil {
		signal = shared.signal
	}
	cursor, running, started := 0, 0, 0
	start := time.Now()
	var polls, hits, completed int64
	var latency time.Duration
	for control.Err() == nil {
		now := time.Now()
		var wake time.Time
		for i := 0; i < slots && running < a.width; i++ {
			id := cursor
			cursor = (cursor + 1) % slots
			if active[id] {
				continue
			}
			if ready[id].After(now) {
				if wake.IsZero() || ready[id].Before(wake) {
					wake = ready[id]
				}
				continue
			}
			active[id] = true
			if shared != nil {
				seen[id] = shared.count.Load()
			}
			running++
			if running > started {
				started++
				workers.Go(worker)
			}
			jobs <- id
		}
		var timer <-chan time.Time
		if running < a.width && !wake.IsZero() {
			idle.Reset(time.Until(wake))
			timer = idle.C
		}
		select {
		case <-control.Done():
		case <-timer:
		case <-signal:
			clear(ready)
		case r := <-done:
			running--
			active[r.slot] = false
			polls++
			if r.count > 0 {
				hits++
				latency += r.elapsed
				completed += int64(r.count)
				if o.MaxIdleWait > o.IdleWait {
					soon := time.Now().Add(o.IdleWait)
					for i := range waits {
						waits[i] = o.IdleWait
						if ready[i].After(soon) {
							ready[i] = soon
						}
					}
				}
			} else if shared == nil {
				ready[r.slot] = time.Now().Add(waits[r.slot])
				waits[r.slot] = min(o.MaxIdleWait, 2*waits[r.slot])
			} else if shared.count.Load() == seen[r.slot] {
				// A wake during this poll may announce work it missed.
				ready[r.slot] = time.Now().Add(shared.idleWait())
			}
		case load := <-ticks:
			now := time.Now()
			s := WorkerSample{WorkerLoad: load, Elapsed: now.Sub(start), Completed: completed}
			if hits > 0 {
				s.HitRatio = float64(hits) / float64(polls)
				s.MeanLatency = latency / time.Duration(hits)
			}
			start, polls, hits, completed, latency = now, 0, 0, 0, 0
			width, e := a.Update(s)
			if e != nil {
				cancel(e)
				continue
			}
			samples <- window{s, width}
		}
	}
	return context.Cause(control)
}

type AuroraMetricRequest struct {
	Namespace, MetricName string
	Dimensions            map[string]string
	StartTime, EndTime    time.Time
	Period                int
	Statistics            []string
}

type AuroraDatapoint struct {
	Timestamp time.Time
	Average   *float64
}

type AuroraWriterOptions struct {
	InstanceID          string
	FallbackCapacity    float64
	Refresh, Stale      time.Duration
	GetMetricStatistics func(context.Context, AuroraMetricRequest) ([]AuroraDatapoint, error)
}

// AuroraWriterLoad shares one CloudWatch request and expires observations by sample time.
func AuroraWriterLoad(o AuroraWriterOptions) (func(context.Context) (WorkerLoad, error), error) {
	o.InstanceID = strings.TrimSpace(o.InstanceID)
	if o.Refresh == 0 {
		o.Refresh = time.Minute
	}
	if o.Stale == 0 {
		o.Stale = 3 * time.Minute
	}
	if o.InstanceID == "" || o.GetMetricStatistics == nil || !finite(o.FallbackCapacity) || o.FallbackCapacity < 0 || o.Refresh < time.Minute || o.Stale < o.Refresh || o.Stale > time.Hour {
		return nil, errors.New("invalid writer metric options")
	}
	var mu sync.Mutex
	var next, latest time.Time
	var capacity float64
	var pending chan struct{}
	return func(ctx context.Context) (WorkerLoad, error) {
		mu.Lock()
		now := time.Now()
		if wait := pending; wait != nil {
			mu.Unlock()
			select {
			case <-ctx.Done():
				return WorkerLoad{}, context.Cause(ctx)
			case <-wait:
			}
			mu.Lock()
		} else if !now.Before(next) {
			next = now.Add(o.Refresh)
			pending = make(chan struct{})
			mu.Unlock()
			points, err := o.GetMetricStatistics(ctx, AuroraMetricRequest{
				Namespace: "AWS/RDS", MetricName: "ServerlessDatabaseCapacity",
				Dimensions: map[string]string{"DBInstanceIdentifier": o.InstanceID},
				StartTime:  now.Add(-o.Stale), EndTime: now, Period: 60, Statistics: []string{"Average"},
			})
			mu.Lock()
			if err == nil {
				for _, p := range points {
					if p.Average != nil && finite(*p.Average) && *p.Average >= 0 && !p.Timestamp.After(now) && p.Timestamp.After(now.Add(-o.Stale)) && !p.Timestamp.Before(latest) {
						latest, capacity = p.Timestamp, *p.Average
					}
				}
			}
			close(pending)
			pending = nil
		}
		value := o.FallbackCapacity
		if age := time.Since(latest); age >= 0 && age < o.Stale {
			value = capacity
		}
		mu.Unlock()
		return WorkerLoad{Capacity: &value}, nil
	}, nil
}
