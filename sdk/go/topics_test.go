package tammarpg

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTopicPathsMatchTheSQLCharacterSet(t *testing.T) {
	for _, ok := range []string{"a", "a:b:c", "orders:한국:paid", "x.y-z_1", "a\u00a0b", "a\u00ffb", "\u2028", strings.Repeat("x", 1024)} {
		if err := checkTopicPath(ok, false); err != nil {
			t.Fatalf("rejected %q", ok)
		}
	}
	for _, bad := range []string{"", ":a", "a:", "a::b", "a b", "a*", "a\tb", "a\x7f", "a\x00", "\xff", "a\u0080", "a\u0085b", "\u009f",
		"a\xc2", "a\xc2b", strings.Repeat("x", 1025)} {
		if err := checkTopicPath(bad, false); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	if checkTopicPath("", true) != nil || checkTopicPath(":", true) == nil {
		t.Fatal("root prefix check")
	}
	if checkLimitPrefix(strings.Repeat("x", 250)) != nil || checkLimitPrefix(strings.Repeat("x", 251)) == nil || checkLimitPrefix("") != nil {
		t.Fatal("limit prefix check")
	}
}

func TestTopicPatternsAndDropTypesAreChecked(t *testing.T) {
	if err := checkTopicPatterns([]string{"a:**", "*:b", "~^a(:.*)?$", strings.Repeat("x", 1024)}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]string{nil, {}, make([]string, 65), {""}, {"a\nb"}, {"a\u0085"}, {"\xff"}, {strings.Repeat("x", 1025)}} {
		if checkTopicPatterns(bad) == nil {
			t.Fatalf("accepted patterns %q", bad)
		}
	}
	if err := checkEventFilters([]string{"*", "job", "job.*", "a.b-c_d"}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", ".*", "job.", "a b", "job.**", strings.Repeat("a", 129)} {
		if checkEventFilters([]string{bad}) == nil {
			t.Fatalf("accepted filter %q", bad)
		}
	}
	for _, size := range []int{-1, 50001} {
		if _, err := dropBatch(size); err == nil {
			t.Fatalf("accepted batch size %d", size)
		}
	}
	if size, _ := dropBatch(0); size != 5000 {
		t.Fatal("default batch size")
	}
}

func TestTopicLoadsCoalesceAndOnlySuccessIsCached(t *testing.T) {
	var c topicCache
	var calls atomic.Int32
	release := make(chan struct{})
	ensure := func(ctx context.Context, path string) (int64, error) {
		calls.Add(1)
		<-release
		return 42, nil
	}
	ctx := context.Background()
	var wg sync.WaitGroup
	lanes := make([]int64, 32)
	for i := range lanes {
		wg.Go(func() {
			lane, err := c.load(ctx, "a:b", ensure)
			if err != nil {
				t.Error(err)
			}
			lanes[i] = lane
		})
	}
	for calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond)
	close(release)
	wg.Wait()
	for _, lane := range lanes {
		if lane != 42 {
			t.Fatalf("got lane %d", lane)
		}
	}
	if calls.Load() != 1 || c.entries() != 1 || len(c.loading) != 0 {
		t.Fatalf("%d queries for one path, cache size %d", calls.Load(), c.entries())
	}
	if _, err := c.load(ctx, "a b", ensure); err == nil || calls.Load() != 1 {
		t.Fatal("an invalid path reached the database")
	}

	failed := errors.New("unavailable")
	fail := func(context.Context, string) (int64, error) { calls.Add(1); return 0, failed }
	for range 2 {
		if _, err := c.load(ctx, "x", fail); !errors.Is(err, failed) {
			t.Fatalf("got %v", err)
		}
	}
	if calls.Load() != 3 {
		t.Fatal("a failure was cached")
	}
}

func TestTopicWaiterRetriesAfterTheLeaderGivesUp(t *testing.T) {
	var c topicCache
	var calls atomic.Int32
	ensure := func(ctx context.Context, path string) (int64, error) {
		if calls.Add(1) == 1 {
			<-ctx.Done()
			return 0, ctx.Err()
		}
		return 7, nil
	}
	leader, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := c.load(leader, "a", ensure)
		done <- err
	}()
	for calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	waiter := make(chan int64, 1)
	go func() {
		lane, err := c.load(context.Background(), "a", ensure)
		if err != nil {
			t.Error(err)
		}
		waiter <- lane
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader returned %v", err)
	}
	if lane := <-waiter; lane != 7 || calls.Load() != 2 {
		t.Fatalf("waiter got %d after %d queries", lane, calls.Load())
	}
}

// entries counts cached paths. Caller holds no lock and runs no loads.
func (c *topicCache) entries() int { return len(c.snapshot()) + len(c.dirty) }

func TestTopicCacheIsBounded(t *testing.T) {
	var c topicCache
	ensure := func(context.Context, string) (int64, error) { return 1, nil }
	for i := range topicCacheLimit + 1 {
		if _, err := c.load(context.Background(), fmt.Sprint("t", i), ensure); err != nil {
			t.Fatal(err)
		}
	}
	if n := c.entries(); n != 1 {
		t.Fatalf("cache kept %d entries", n)
	}
}

// Lookups that take the lock pay for one rebuild of the lock-free map.
func TestTopicCachePromotesLoadedPaths(t *testing.T) {
	var c topicCache
	ctx := context.Background()
	ensure := func(_ context.Context, path string) (int64, error) { return int64(len(path)), nil }
	for _, path := range []string{"a", "bb", "ccc"} {
		if _, err := c.load(ctx, path, ensure); err != nil {
			t.Fatal(err)
		}
	}
	// The first load promoted itself. The next two wait for lookups.
	if len(c.snapshot()) != 1 || len(c.dirty) != 2 {
		t.Fatalf("read %d, dirty %d", len(c.snapshot()), len(c.dirty))
	}
	for range 2 {
		if lane, err := c.load(ctx, "ccc", ensure); err != nil || lane != 3 {
			t.Fatalf("got %d, %v", lane, err)
		}
	}
	if read := c.snapshot(); len(read) != 3 || read["bb"] != 2 || len(c.dirty) != 0 {
		t.Fatalf("read %v, dirty %v", read, c.dirty)
	}
}

// A panic in the query reaches its caller, and the path stays loadable.
func TestTopicLoadSurvivesAPanic(t *testing.T) {
	var c topicCache
	var calls atomic.Int32
	release := make(chan struct{})
	ensure := func(context.Context, string) (int64, error) {
		if calls.Add(1) == 1 {
			<-release
			panic("driver bug")
		}
		return 9, nil
	}
	panicked := make(chan any, 1)
	go func() {
		defer func() { panicked <- recover() }()
		c.load(context.Background(), "p", ensure)
	}()
	for calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	waiter := make(chan int64, 1)
	go func() {
		lane, _ := c.load(context.Background(), "p", ensure)
		waiter <- lane
	}()
	time.Sleep(10 * time.Millisecond)
	close(release)
	if r := <-panicked; r != "driver bug" {
		t.Fatalf("recovered %v", r)
	}
	if lane := <-waiter; lane != 9 || len(c.loading) != 0 {
		t.Fatalf("waiter got %d, %d loads pending", lane, len(c.loading))
	}
}

func heapInUse() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// Run with -v to see the cost of a full cache.
func TestTopicCacheMemoryPerEntry(t *testing.T) {
	paths := make([]string, topicCacheLimit-1)
	for i := range paths {
		paths[i] = fmt.Sprintf("orders:region%05d:paid", i)
	}
	ensure := func(context.Context, string) (int64, error) { return 4503599627370496, nil }
	before := heapInUse()
	var c topicCache
	for _, path := range paths {
		if _, err := c.load(context.Background(), path, ensure); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range paths {
		c.load(context.Background(), path, ensure)
	}
	if len(c.dirty) != 0 {
		t.Fatalf("%d paths not promoted", len(c.dirty))
	}
	t.Logf("%.1f bytes per cached 24-byte path", float64(heapInUse()-before)/float64(len(paths)))
	runtime.KeepAlive(&c)
}

func TestTopicCacheBoundsPathBytes(t *testing.T) {
	var c topicCache
	ensure := func(context.Context, string) (int64, error) { return 1, nil }
	long := strings.Repeat("x", 1000)
	for i := range 2 * topicCacheBytes / len(long) {
		if _, err := c.load(context.Background(), fmt.Sprintf("%s%05d", long, i), ensure); err != nil {
			t.Fatal(err)
		}
		if c.bytes > topicCacheBytes {
			t.Fatalf("cache holds %d path bytes", c.bytes)
		}
	}
}

// Concurrent loads, promotions and byte-budget resets always return the
// path's own lane.
func TestTopicCacheUnderConcurrentChurn(t *testing.T) {
	var c topicCache
	var queries atomic.Int32
	laneOf := func(path string) int64 { return int64(len(path))<<20 | int64(path[len(path)-1]) }
	ensure := func(_ context.Context, path string) (int64, error) {
		queries.Add(1)
		return laneOf(path), nil
	}
	long := strings.Repeat("x", 900)
	paths := make([]string, 6000) // About 4.5 MB of paths, over the budget.
	for i := range paths {
		paths[i] = fmt.Sprintf("%s:%d", long[:900-i%300], i)
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 4 * len(paths) {
				path := paths[(i*7919+g*104729)%len(paths)]
				lane, ok := c.snapshot()[path]
				if !ok {
					var err error
					if lane, err = c.load(context.Background(), path, ensure); err != nil {
						t.Error(err)
						return
					}
				}
				if lane != laneOf(path) {
					t.Errorf("%s: lane %d, want %d", path, lane, laneOf(path))
					return
				}
			}
		})
	}
	wg.Wait()
	// More queries than paths means the budget reset the cache mid-run.
	if c.bytes > topicCacheBytes || len(c.loading) != 0 || int(queries.Load()) <= len(paths) {
		t.Fatalf("%d path bytes, %d loads pending, %d queries", c.bytes, len(c.loading), queries.Load())
	}
}

func TestTurnWeightDefaultsAndClamps(t *testing.T) {
	weights := []int16{3, 0, -5, 1000}
	for index, want := range []int{3, 1, 1, 1000, 1} {
		if got := turnWeight(weights, index); got != want {
			t.Fatalf("weight %d: got %d, want %d", index, got, want)
		}
	}
	if turnWeight(nil, 0) != 1 || 1024*turnWeight([]int16{math.MaxInt16}, 0) <= 0 {
		t.Fatal("missing or largest weight")
	}
}

func topicPaths() []string {
	paths := make([]string, 1024)
	for i := range paths {
		paths[i] = fmt.Sprintf("orders:region%d:paid", i)
	}
	return paths
}

// Publishers resolve a cached path before every publish.
func BenchmarkTopicCached(b *testing.B) {
	q := &Queue{}
	paths := topicPaths()
	ensure := func(_ context.Context, path string) (int64, error) { return int64(len(path)), nil }
	for range 2 {
		for _, path := range paths {
			if _, err := q.topics.load(context.Background(), path, ensure); err != nil {
				b.Fatal(err)
			}
		}
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, err := q.Topic(ctx, paths[i&1023]); err != nil {
				b.Fatal(err)
			}
			i++
		}
	})
}

// The alternative design: one map behind a reader-writer lock.
func BenchmarkTopicCachedRWMutex(b *testing.B) {
	var mu sync.RWMutex
	lanes := make(map[string]int64)
	paths := topicPaths()
	for i, path := range paths {
		lanes[path] = int64(i)
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			mu.RLock()
			_, ok := lanes[paths[i&1023]]
			mu.RUnlock()
			if !ok {
				b.Fatal("miss")
			}
			i++
		}
	})
}
