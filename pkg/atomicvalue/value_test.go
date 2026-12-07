package atomicvalue_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/influxdata/influxdb/pkg/atomicvalue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type config struct {
	Name  string
	Count uint64
	Other uint64
}

// errRefused is returned by Update callbacks that refuse to update.
var errRefused = errors.New("test: update refused")

// incrementCount is an Update callback that increments Count.
func incrementCount(cur config) (config, error) {
	cur.Count++
	return cur, nil
}

func TestValue_Zero(t *testing.T) {
	var v atomicvalue.Value[config]

	require.False(t, v.IsSet())

	got := v.Load()
	require.NotNil(t, got)
	require.Equal(t, config{}, *got)

	got, gen := v.LoadWithGeneration()
	require.NotNil(t, got)
	require.Equal(t, config{}, *got)
	require.Equal(t, uint64(0), gen)

	// The zero T handed out is not shared: changing it must not leak into
	// later loads.
	got.Name = "modified"
	require.Equal(t, config{}, *v.Load())
	require.False(t, v.IsSet(), "Load must not set the Value")
}

func TestValue_Init(t *testing.T) {
	t.Run("zero T sets the Value", func(t *testing.T) {
		var v atomicvalue.Value[config]
		require.True(t, v.Init(config{}))

		require.True(t, v.IsSet())
		got, gen := v.LoadWithGeneration()
		require.Equal(t, config{}, *got)
		require.Equal(t, uint64(1), gen)
	})

	t.Run("stores a copy", func(t *testing.T) {
		var v atomicvalue.Value[config]
		c := config{Name: "a", Count: 1}
		require.True(t, v.Init(c))

		c.Name = "b"
		require.Equal(t, config{Name: "a", Count: 1}, *v.Load())
	})

	t.Run("set Value is unchanged", func(t *testing.T) {
		var v atomicvalue.Value[config]
		require.True(t, v.Init(config{Name: "first"}))
		require.NoError(t, v.Update(incrementCount))

		require.False(t, v.Init(config{Name: "second"}))

		got, gen := v.LoadWithGeneration()
		require.Equal(t, config{Name: "first", Count: 1}, *got)
		require.Equal(t, uint64(2), gen)
	})
}

func TestValue_Update(t *testing.T) {
	t.Run("unset Value", func(t *testing.T) {
		var v atomicvalue.Value[config]
		err := v.Update(func(cur config) (config, error) {
			require.Fail(t, "f must not be called on an unset Value")
			return cur, nil
		})
		require.ErrorIs(t, err, atomicvalue.ErrNotSet)
		require.False(t, v.IsSet())
	})

	t.Run("applies f to the current value", func(t *testing.T) {
		var v atomicvalue.Value[config]
		require.True(t, v.Init(config{Name: "a", Count: 1}))

		for i := uint64(2); i <= 4; i++ {
			require.NoError(t, v.Update(incrementCount))

			got, gen := v.LoadWithGeneration()
			require.Equal(t, config{Name: "a", Count: i}, *got)
			require.Equal(t, i, gen)
		}
	})

	t.Run("f gets a copy", func(t *testing.T) {
		var v atomicvalue.Value[config]
		require.True(t, v.Init(config{Name: "a"}))

		err := v.Update(func(cur config) (config, error) {
			cur.Name = "b"
			require.Equal(t, config{Name: "a"}, *v.Load(), "changing f's argument must not change the Value")
			return cur, nil
		})
		require.NoError(t, err)
		require.Equal(t, config{Name: "b"}, *v.Load())
	})

	t.Run("f returns an error", func(t *testing.T) {
		var v atomicvalue.Value[config]
		require.True(t, v.Init(config{Name: "a"}))

		err := v.Update(func(cur config) (config, error) {
			cur.Name = "b"
			return cur, errRefused
		})
		require.ErrorIs(t, err, errRefused)

		got, gen := v.LoadWithGeneration()
		require.Equal(t, config{Name: "a"}, *got)
		require.Equal(t, uint64(1), gen)
	})
}

func TestValue_CompareAndSwap(t *testing.T) {
	initial := config{Name: "initial"}
	replacement := config{Name: "replacement"}

	tests := []struct {
		name string
		// set is whether Init sets the Value before CompareAndSwap.
		set bool
		// updates is how many times the Value is updated after Init, so a set
		// Value is at generation updates+1.
		updates int
		gen     uint64
		swapped bool
	}{
		{name: "current generation", set: true, updates: 1, gen: 2, swapped: true},
		{name: "outdated generation", set: true, updates: 1, gen: 1, swapped: false},
		{name: "future generation", set: true, updates: 1, gen: 3, swapped: false},
		{name: "set Value, generation 0", set: true, gen: 0, swapped: false},
		{name: "unset Value, generation 0", set: false, gen: 0, swapped: false},
		{name: "unset Value, generation 1", set: false, gen: 1, swapped: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var v atomicvalue.Value[config]
			if tt.set {
				require.True(t, v.Init(initial))
			}
			for range tt.updates {
				require.NoError(t, v.Update(incrementCount))
			}
			before, beforeGen := v.LoadWithGeneration()

			require.Equal(t, tt.swapped, v.CompareAndSwap(tt.gen, replacement))

			got, gen := v.LoadWithGeneration()
			if tt.swapped {
				require.Equal(t, replacement, *got)
				require.Equal(t, tt.gen+1, gen)
			} else {
				require.Equal(t, *before, *got)
				require.Equal(t, beforeGen, gen)
			}
			require.Equal(t, tt.set, v.IsSet())
		})
	}

	t.Run("stores a copy", func(t *testing.T) {
		var v atomicvalue.Value[config]
		require.True(t, v.Init(initial))

		c := replacement
		require.True(t, v.CompareAndSwap(1, c))
		c.Name = "modified"
		require.Equal(t, replacement, *v.Load())
	})
}

// TestValue_ConcurrentInit checks that exactly one of many concurrent Inits
// sets the Value.
func TestValue_ConcurrentInit(t *testing.T) {
	const initializers = 16

	var v atomicvalue.Value[config]
	var wins atomic.Int64
	var winner atomic.Uint64

	var wg sync.WaitGroup
	for i := range initializers {
		wg.Go(func() {
			if v.Init(config{Count: uint64(i)}) {
				wins.Add(1)
				winner.Store(uint64(i))
			}
		})
	}
	wg.Wait()

	require.Equal(t, int64(1), wins.Load())
	got, gen := v.LoadWithGeneration()
	require.Equal(t, config{Count: winner.Load()}, *got)
	require.Equal(t, uint64(1), gen)
}

// TestValue_ConcurrentUpdate updates two different fields from two groups of
// goroutines. No update to either field may be lost to an update of the other.
func TestValue_ConcurrentUpdate(t *testing.T) {
	const (
		writers = 4
		updates = 1000
	)

	var v atomicvalue.Value[config]
	require.True(t, v.Init(config{}))

	incrementOther := func(cur config) (config, error) {
		cur.Other++
		return cur, nil
	}

	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for range updates {
				if !assert.NoError(t, v.Update(incrementCount)) {
					return
				}
			}
		})
		wg.Go(func() {
			for range updates {
				if !assert.NoError(t, v.Update(incrementOther)) {
					return
				}
			}
		})
	}
	wg.Wait()

	got, gen := v.LoadWithGeneration()
	require.Equal(t, config{Count: writers * updates, Other: writers * updates}, *got)
	require.Equal(t, uint64(2*writers*updates+1), gen)
}

// TestValue_ConcurrentCompareAndSwap increments a counter with
// LoadWithGeneration and CompareAndSwap loops in many goroutines while others
// read. No increment may be lost, and every read must see a T together with
// its own generation.
func TestValue_ConcurrentCompareAndSwap(t *testing.T) {
	const (
		writers    = 8
		increments = 1000
		readers    = 4
	)

	var v atomicvalue.Value[config]
	// Count tracks the generation: the write that makes generation g writes
	// Count g, so a reader can check that it saw a matching pair.
	require.True(t, v.Init(config{Count: 1}))

	var readersWG, writersWG sync.WaitGroup
	done := make(chan struct{})

	for range readers {
		readersWG.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				got, gen := v.LoadWithGeneration()
				if !assert.Equal(t, gen, got.Count, "T and generation from different writes") {
					return
				}
			}
		})
	}

	for range writers {
		writersWG.Go(func() {
			for range increments {
				for {
					cur, gen := v.LoadWithGeneration()
					if v.CompareAndSwap(gen, config{Count: cur.Count + 1}) {
						break
					}
				}
			}
		})
	}

	writersWG.Wait()
	close(done)
	readersWG.Wait()

	got, gen := v.LoadWithGeneration()
	require.Equal(t, uint64(writers*increments+1), got.Count)
	require.Equal(t, uint64(writers*increments+1), gen)
}
