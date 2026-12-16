package tsm1_test

import (
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/influxdata/influxdb/tsdb"
	"github.com/influxdata/influxdb/tsdb/engine/tsm1"
	"github.com/stretchr/testify/require"
)

func requireCacheTimeRange(t *testing.T, c *tsm1.Cache, expMin, expMax int64) {
	t.Helper()
	minT, maxT := c.TimeRange()
	require.Equal(t, expMin, minT, "minimum time")
	require.Equal(t, expMax, maxT, "maximum time")
}

func requireEmptyCacheTimeRange(t *testing.T, c *tsm1.Cache) {
	t.Helper()
	requireCacheTimeRange(t, c, math.MaxInt64, math.MinInt64)
}

func TestCache_TimeRange(t *testing.T) {
	fv := func(ts int64) tsm1.Value { return tsm1.NewFloatValue(ts, 1) }

	for _, tt := range []struct {
		name     string
		values   map[string][]tsm1.Value
		min, max int64
	}{
		{"single value", map[string][]tsm1.Value{"a": {fv(5)}}, 5, 5},
		{"out of order", map[string][]tsm1.Value{"a": {fv(5), fv(9), fv(2), fv(7)}}, 2, 9},
		{"several keys", map[string][]tsm1.Value{"a": {fv(5)}, "b": {fv(1)}, "c": {fv(8)}}, 1, 8},
		{"all negative", map[string][]tsm1.Value{"a": {fv(-5), fv(-20)}, "b": {fv(-3)}}, -20, -3},
		{"extremes", map[string][]tsm1.Value{"a": {fv(math.MaxInt64), fv(math.MinInt64)}}, math.MinInt64, math.MaxInt64},
		{"all types", map[string][]tsm1.Value{
			"f": {tsm1.NewFloatValue(5, 1)},
			"i": {tsm1.NewIntegerValue(1, 1)},
			"u": {tsm1.NewUnsignedValue(9, 1)},
			"s": {tsm1.NewStringValue(4, "x")},
			"b": {tsm1.NewBooleanValue(6, true)},
		}, 1, 9},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := tsm1.NewCache(0)
			requireEmptyCacheTimeRange(t, c)
			require.NoError(t, c.WriteMulti(tt.values))
			requireCacheTimeRange(t, c, tt.min, tt.max)
		})
	}

	// Each type alone, so that none can be hidden by another.
	for name, v := range map[string]tsm1.Value{
		"float":    tsm1.NewFloatValue(7, 1),
		"integer":  tsm1.NewIntegerValue(7, 1),
		"unsigned": tsm1.NewUnsignedValue(7, 1),
		"string":   tsm1.NewStringValue(7, "x"),
		"boolean":  tsm1.NewBooleanValue(7, true),
	} {
		t.Run("type "+name, func(t *testing.T) {
			c := tsm1.NewCache(0)
			require.NoError(t, c.Write([]byte("a"), []tsm1.Value{v}))
			requireCacheTimeRange(t, c, 7, 7)
		})
	}
}

func TestCache_TimeRange_Snapshot(t *testing.T) {
	c := tsm1.NewCache(0)
	write := func(key string, times ...int64) {
		t.Helper()
		var vals []tsm1.Value
		for _, ts := range times {
			vals = append(vals, tsm1.NewFloatValue(ts, 1))
		}
		require.NoError(t, c.Write([]byte(key), vals))
	}

	// Snapshot only.
	write("a", 100, 10)
	snap, err := c.Snapshot()
	require.NoError(t, err)
	requireCacheTimeRange(t, c, 10, 100)
	requireCacheTimeRange(t, snap, 10, 100)

	// Snapshot holds both ends, then the live store holds each in turn.
	write("a", 50)
	requireCacheTimeRange(t, c, 10, 100)
	write("b", 200)
	requireCacheTimeRange(t, c, 10, 200)
	write("b", 5)
	requireCacheTimeRange(t, c, 5, 200)

	// A failed snapshot keeps its points, and a retry returns them again.
	c.ClearSnapshot(false)
	requireCacheTimeRange(t, c, 5, 200)
	_, err = c.Snapshot()
	require.NoError(t, err)
	requireCacheTimeRange(t, c, 5, 200)

	// A successful one leaves only the live points: 50, 200 and 5.
	c.ClearSnapshot(true)
	requireCacheTimeRange(t, c, 5, 200)

	_, err = c.Snapshot()
	require.NoError(t, err)
	write("a", 60)
	c.ClearSnapshot(true)
	requireCacheTimeRange(t, c, 60, 60)

	_, err = c.Snapshot()
	require.NoError(t, err)
	c.ClearSnapshot(true)
	requireEmptyCacheTimeRange(t, c)
}

func TestCache_TimeRange_Delete(t *testing.T) {
	c := tsm1.NewCache(0)
	a, b := []byte("a"), []byte("b")
	require.NoError(t, c.Write(a, []tsm1.Value{
		tsm1.NewFloatValue(30, 1), tsm1.NewFloatValue(10, 1), tsm1.NewFloatValue(20, 1), tsm1.NewFloatValue(40, 1),
	}))
	require.NoError(t, c.Write(b, []tsm1.Value{tsm1.NewFloatValue(25, 1)}))
	requireCacheTimeRange(t, c, 10, 40)

	c.DeleteRange([][]byte{a}, 40, 50)
	requireCacheTimeRange(t, c, 10, 30)
	c.DeleteRange([][]byte{a}, 0, 10)
	requireCacheTimeRange(t, c, 20, 30)
	c.Delete([][]byte{a})
	requireCacheTimeRange(t, c, 25, 25)
	c.Delete([][]byte{b})
	requireEmptyCacheTimeRange(t, c)
}

// Points rejected for a type conflict must not affect the range.
func TestCache_TimeRange_TypeConflict(t *testing.T) {
	c := tsm1.NewCache(0)
	require.NoError(t, c.Write([]byte("a"), []tsm1.Value{tsm1.NewFloatValue(10, 1)}))
	require.ErrorIs(t, c.WriteMulti(map[string][]tsm1.Value{
		"a": {tsm1.NewIntegerValue(99, 1)},
	}), tsdb.ErrFieldTypeConflict)
	requireCacheTimeRange(t, c, 10, 10)
}

// Unflushed points are reloaded from the WAL and counted after a reopen.
func TestEngine_TimeRange_ReloadWAL(t *testing.T) {
	for _, index := range tsdb.RegisteredIndexes() {
		t.Run(index, func(t *testing.T) {
			e := MustOpenEngine(index)
			defer func() { require.NoError(t, e.Close()) }()

			require.NoError(t, e.WritePointsString("cpu,host=a v=1 300", "cpu,host=b v=1 100"))
			check := func() {
				t.Helper()
				require.Zero(t, e.FileStore.Count(), "points must not be in TSM files")
				minT, maxT, err := e.TimeRange()
				require.NoError(t, err)
				require.Equal(t, int64(100), minT)
				require.Equal(t, int64(300), maxT)
			}
			check()
			require.NoError(t, e.Reopen())
			check()
		})
	}
}

// A snapshot that finishes while TimeRange is running moves points from the
// cache to a TSM file. They must not be missed in both, which would happen if
// the files were read before the cache.
func TestEngine_TimeRange_SnapshotDuringCall(t *testing.T) {
	e := MustOpenEngine(tsdb.InmemIndexName)
	defer func() { require.NoError(t, e.Close()) }()
	require.NoError(t, e.WritePointsString("cpu,host=a v=1 300", "cpu,host=b v=1 100"))

	var called bool
	var snapErr error
	e.Cache.HookApplySerial(func() {
		called = true
		snapErr = e.WriteSnapshot()
	})

	minT, maxT, err := e.TimeRange()
	require.NoError(t, err)
	require.True(t, called, "no snapshot was written during the call")
	require.NoError(t, snapErr)
	require.Zero(t, e.Cache.Size(), "points must have left the cache")
	require.Equal(t, 1, e.FileStore.Count())
	require.Equal(t, int64(100), minT)
	require.Equal(t, int64(300), maxT)
}

// The range must stay exact while snapshots move its end points from the cache
// to TSM files and other points are written inside it.
func TestEngine_TimeRange_Concurrent(t *testing.T) {
	const (
		base    = int64(1_000_000_000)
		rounds  = 50
		writers = 4
		readers = 8
		ops     = 20 // per goroutine, per round
	)

	e := MustOpenEngine(tsdb.InmemIndexName)
	defer func() { require.NoError(t, e.Close()) }()

	for round := int64(1); round <= rounds; round++ {
		// Widen the range. Nothing wider is written until the next round, so
		// later points cannot hide the loss of these.
		minExp, maxExp := base-round*1000, base+round*1000
		require.NoError(t, e.WritePointsString(
			fmt.Sprintf("cpu,host=ends v=1 %d", minExp),
			fmt.Sprintf("cpu,host=ends v=1 %d", maxExp),
		))

		// Every goroutine arrives at the barrier before any does its work, so
		// all of them overlap.
		var ready, wg sync.WaitGroup
		ready.Add(writers + readers + 1)
		errC := make(chan error, writers+readers+1)
		spawn := func(fn func() error) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ready.Done()
				ready.Wait()
				errC <- fn()
			}()
		}

		spawn(e.WriteSnapshot)
		for w := range writers {
			spawn(func() error {
				for i := range ops {
					// Alternate between existing and new series.
					p := fmt.Sprintf("cpu,host=w%d-%d v=1 %d", w, (i%2)*int(round), base+int64(i))
					if err := e.WritePointsString(p); err != nil {
						return fmt.Errorf("writing %q: %w", p, err)
					}
				}
				return nil
			})
		}
		for range readers {
			spawn(func() error {
				for range ops {
					minT, maxT, err := e.TimeRange()
					if err != nil {
						return fmt.Errorf("round %d: %w", round, err)
					}
					if minT != minExp || maxT != maxExp {
						return fmt.Errorf("round %d: expected range [%d, %d], got [%d, %d]",
							round, minExp, maxExp, minT, maxT)
					}
				}
				return nil
			})
		}

		wg.Wait()
		close(errC)
		for err := range errC {
			require.NoError(t, err)
		}
		// Do not count TSM files: background compactions can merge them.
		require.Empty(t, e.Cache.Values(tsm1.SeriesFieldKeyBytes("cpu,host=ends", "v")),
			"the snapshot must move the end points out of the cache")
	}
}

// Files whose points are all before 1970 must report their real maximum.
func TestEngine_TimeRange_NegativeFlushed(t *testing.T) {
	e := MustOpenEngine(tsdb.InmemIndexName)
	defer func() { require.NoError(t, e.Close()) }()
	require.NoError(t, e.WritePointsString("cpu,host=a v=1 -20", "cpu,host=a v=1 -3"))

	check := func() {
		t.Helper()
		minT, maxT, err := e.TimeRange()
		require.NoError(t, err)
		require.Equal(t, int64(-20), minT)
		require.Equal(t, int64(-3), maxT)
	}
	check()
	require.NoError(t, e.WriteSnapshot())
	require.Zero(t, e.Cache.Size())
	check()
}

// A closed FileStore must not look like one that has no files.
func TestFileStore_TimeRange_Closed(t *testing.T) {
	fs := tsm1.NewFileStore(t.TempDir())
	requireEmpty := func() {
		t.Helper()
		minT, maxT, err := fs.TimeRange()
		require.NoError(t, err)
		require.Equal(t, int64(math.MaxInt64), minT)
		require.Equal(t, int64(math.MinInt64), maxT)
	}

	require.NoError(t, fs.Open())
	requireEmpty()
	require.NoError(t, fs.Close())
	_, _, err := fs.TimeRange()
	require.ErrorIs(t, err, tsdb.ErrEngineClosed)
	require.NoError(t, fs.Open())
	requireEmpty()
	require.NoError(t, fs.Close())
}

func BenchmarkCache_TimeRange(b *testing.B) {
	for _, bm := range []struct{ keys, values int }{{1000, 1000}, {100000, 10}, {100000, 100}} {
		b.Run(fmt.Sprintf("keys=%d/values=%d", bm.keys, bm.values), func(b *testing.B) {
			c := tsm1.NewCache(0)
			for k := range bm.keys {
				vals := make([]tsm1.Value, bm.values)
				for i := range vals {
					vals[i] = tsm1.NewFloatValue(int64(i), 1)
				}
				require.NoError(b, c.Write([]byte(fmt.Sprintf("cpu,host=%d", k)), vals))
			}
			b.ResetTimer()
			for range b.N {
				c.TimeRange()
			}
		})
	}
}
