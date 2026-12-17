package tammarpg

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSingleLimiterReusesOnlyIdleGates(t *testing.T) {
	limiter := singleLimiter{limit: 2, gates: make(map[gateKey]*singleGate)}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first, err := limiter.acquire(ctx, 1, "worker")
	if err != nil {
		t.Fatal(err)
	}
	second, err := limiter.acquire(ctx, 1, "worker")
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatal("same lane and group got different gates")
	}

	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err = limiter.acquire(canceled, 1, "worker"); !errors.Is(err, context.Canceled) {
		t.Fatalf("saturated gate returned %v, want cancellation", err)
	}
	limiter.release(first)
	if limiter.idle != nil {
		t.Fatal("a gate with an active caller was considered idle")
	}
	limiter.release(second)
	if len(limiter.gates) != 0 {
		t.Fatal("idle gate still registered to its old key")
	}

	next, err := limiter.acquire(ctx, 2, "other")
	if err != nil {
		t.Fatal(err)
	}
	defer limiter.release(next)
	if next != first {
		t.Fatal("idle gate was not reused")
	}
}
