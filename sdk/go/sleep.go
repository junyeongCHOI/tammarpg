package tammarpg

import (
	"context"
	"crypto/tls"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	quietBeforeSleep = 250 * time.Millisecond
	forever          = 24 * 365 * time.Hour
)

// eventSleeper owns the listening session of one RunEventWorkers call.
type eventSleeper struct {
	q         *Queue
	group     string
	scheduled bool
	conn      *pgx.Conn
	signalled bool
}

func (s *eventSleeper) connect(ctx context.Context) error {
	if s.conn != nil && !s.conn.IsClosed() {
		return nil
	}
	s.conn = nil
	config := s.q.pool.Config()
	if config.BeforeConnect != nil {
		if err := config.BeforeConnect(ctx, config.ConnConfig); err != nil {
			return err
		}
	}
	config.ConnConfig.OnNotification = func(*pgconn.PgConn, *pgconn.Notification) { s.signalled = true }
	conn, err := pgx.ConnectConfig(ctx, config.ConnConfig)
	if err != nil {
		return err
	}
	if config.AfterConnect != nil {
		err = config.AfterConnect(ctx, conn)
	}
	socket := conn.PgConn().Conn()
	if secure, ok := socket.(*tls.Conn); ok {
		socket = secure.NetConn()
	}
	if tcp, ok := socket.(*net.TCPConn); ok && err == nil {
		// Without frequent probes, a silently dropped session would go unnoticed.
		err = tcp.SetKeepAliveConfig(net.KeepAliveConfig{Enable: true, Idle: 30 * time.Second, Interval: 10 * time.Second, Count: 3})
	}
	if err == nil {
		_, err = conn.Exec(ctx, "SELECT tammarpg.listen_events($1,$2)", s.group, s.scheduled)
	}
	if err != nil {
		_ = conn.Close(ctx)
		return err
	}
	s.conn = conn
	return nil
}

// sleep returns once there may be work or ctx is done. rise runs first, before
// the session has settled. slept is false if there was work already.
func (s *eventSleeper) sleep(ctx context.Context, rise func(slept bool)) (slept bool, err error) {
	defer func() {
		// A lost session may have missed notifications, so look for work and then sleep on a new one.
		if err != nil && s.conn != nil && s.conn.IsClosed() {
			s.signalled, slept, err = true, true, nil
		}
	}()
	if err := s.connect(ctx); err != nil {
		return false, err
	}
	s.signalled = false
	// Canceling a query would cost the session, so only the waits end early.
	query := context.WithoutCancel(ctx)
	var id, wait *int32
	if err := s.conn.QueryRow(query, "SELECT * FROM tammarpg.arm_event_sleep($1,$2)", s.group, s.scheduled).Scan(&id, &wait); err != nil || id == nil {
		return false, err
	}
	defer func() {
		if s.conn.IsClosed() {
			return
		}
		if err == nil {
			rise(slept)
		}
		if _, e := s.conn.Exec(query, "SELECT tammarpg.disarm_event_sleep($1,$2,$3)", s.group, s.scheduled, *id); err == nil {
			err = e
		}
	}()
	until := time.Now().Add(forever)
	sooner := func(ms *int32) {
		if ms != nil {
			if at := time.Now().Add(time.Duration(*ms) * time.Millisecond); at.Before(until) {
				until = at
			}
		}
	}
	sooner(wait)
	// Transactions that were open before the sleeper became visible may still commit work without a signal.
	var holders []string
	for pause := time.Millisecond; ; pause = min(quietBeforeSleep, 2*pause) {
		if err := s.conn.QueryRow(query, "SELECT * FROM tammarpg.check_event_sleep($1,$2,$3)", s.group, s.scheduled, holders).Scan(&holders, &wait); err != nil {
			return false, err
		}
		sooner(wait)
		if s.signalled || ctx.Err() != nil || !time.Now().Before(until) {
			return false, nil
		}
		if len(holders) == 0 {
			return true, s.wait(ctx, until)
		}
		if err := s.wait(ctx, minTime(until, time.Now().Add(pause))); err != nil {
			return false, err
		}
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// wait returns nil on a notification, at the deadline or when ctx is done.
func (s *eventSleeper) wait(ctx context.Context, until time.Time) error {
	if s.signalled {
		return nil
	}
	timed, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	err := s.conn.PgConn().WaitForNotification(timed)
	if err != nil && s.conn.IsClosed() {
		return err
	}
	return nil
}

func (s *eventSleeper) close() {
	if s.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.conn.Close(ctx)
	}
}

// dozer lets a scan's workers sleep whenever they have found nothing for a while.
type dozer struct {
	ctx      context.Context // of the worker pool
	requests chan context.Context
	// Guarded by laneScan.mu. busy lasts until the sleeper has settled, even if the scan has moved on.
	asleep, busy bool
	rouse        context.CancelFunc
	quiet        time.Time
	retry        time.Duration
}

// tire is called with s.mu held after a scan that found nothing.
func (s *laneScan) tire() {
	d := s.dozer
	if d == nil {
		return
	}
	if d.quiet.IsZero() {
		d.quiet = s.scanned
	}
	if d.busy || s.scanned.Sub(d.quiet) < quietBeforeSleep {
		return
	}
	ctx, cancel := context.WithCancel(d.ctx)
	d.asleep, d.busy, d.rouse = true, true, cancel
	s.idleUntil = s.scanned.Add(forever)
	d.requests <- ctx
}

// stir is called with s.mu held before a scan.
func (s *laneScan) stir() {
	if d := s.dozer; d != nil && d.asleep {
		d.asleep = false
		d.rouse()
	}
}

func (s *laneScan) runDozer(wake *poolWake) error {
	d := s.dozer
	sleeper := &eventSleeper{q: s.q, group: s.group, scheduled: s.options.Scheduled}
	defer sleeper.close()
	for {
		var request context.Context
		select {
		case <-d.ctx.Done():
			return nil
		case request = <-d.requests:
		}
		rose := false
		rise := func(slept bool) {
			if rose {
				return
			}
			rose = true
			s.mu.Lock()
			defer s.mu.Unlock()
			if !d.asleep {
				return
			}
			d.asleep = false
			// Work it cannot claim, such as rows locked by others, must not make it spin.
			s.idleUntil = time.Now().Add(d.retry)
			if slept {
				d.retry = 0
			} else {
				d.retry = min(quietBeforeSleep, max(s.options.IdleWait, 2*d.retry))
			}
			if sleeper.signalled {
				d.quiet = time.Time{}
			}
			wake.all()
		}
		slept, err := sleeper.sleep(request, rise)
		if d.ctx.Err() != nil {
			return nil
		}
		if err != nil && request.Err() == nil {
			return err
		}
		rise(slept)
		s.mu.Lock()
		d.rouse()
		d.busy = false
		s.mu.Unlock()
	}
}
