package safeatomic_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/influxdata/influxdb/pkg/safeatomic"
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
func incrementCount(cur *config) error {
	cur.Count++
	return nil
}

func TestPointer_Zero(t *testing.T) {
	var p safeatomic.Pointer[config]

	require.False(t, p.IsSet())

	got := p.Load()
	require.NotNil(t, got)
	require.Equal(t, config{}, *got)

	got, gen := p.LoadWithGeneration()
	require.NotNil(t, got)
	require.Equal(t, config{}, *got)
	require.Equal(t, uint64(0), gen)

	// The zero T handed out is not shared: changing it must not leak into
	// later loads.
	got.Name = "modified"
	require.Equal(t, config{}, *p.Load())
	require.False(t, p.IsSet(), "Load must not set the Pointer")
}

func TestPointer_Init(t *testing.T) {
	t.Run("zero T sets the Pointer", func(t *testing.T) {
		var p safeatomic.Pointer[config]
		require.True(t, p.Init(config{}))

		require.True(t, p.IsSet())
		got, gen := p.LoadWithGeneration()
		require.Equal(t, config{}, *got)
		require.Equal(t, uint64(1), gen)
	})

	t.Run("stores a copy", func(t *testing.T) {
		var p safeatomic.Pointer[config]
		c := config{Name: "a", Count: 1}
		require.True(t, p.Init(c))

		c.Name = "b"
		require.Equal(t, config{Name: "a", Count: 1}, *p.Load())
	})

	t.Run("set Pointer is unchanged", func(t *testing.T) {
		var p safeatomic.Pointer[config]
		require.True(t, p.Init(config{Name: "first"}))
		require.NoError(t, p.Update(incrementCount))

		require.False(t, p.Init(config{Name: "second"}))

		got, gen := p.LoadWithGeneration()
		require.Equal(t, config{Name: "first", Count: 1}, *got)
		require.Equal(t, uint64(2), gen)
	})
}

func TestPointer_Update(t *testing.T) {
	t.Run("unset Pointer", func(t *testing.T) {
		var p safeatomic.Pointer[config]
		err := p.Update(func(cur *config) error {
			require.Fail(t, "f must not be called on an unset Pointer")
			return nil
		})
		require.ErrorIs(t, err, safeatomic.ErrNotSet)
		require.False(t, p.IsSet())
	})

	t.Run("applies f to the current value", func(t *testing.T) {
		var p safeatomic.Pointer[config]
		require.True(t, p.Init(config{Name: "a", Count: 1}))

		for i := uint64(2); i <= 4; i++ {
			require.NoError(t, p.Update(incrementCount))

			got, gen := p.LoadWithGeneration()
			require.Equal(t, config{Name: "a", Count: i}, *got)
			require.Equal(t, i, gen)
		}
	})

	t.Run("f gets a copy", func(t *testing.T) {
		var p safeatomic.Pointer[config]
		require.True(t, p.Init(config{Name: "a"}))

		err := p.Update(func(cur *config) error {
			cur.Name = "b"
			require.Equal(t, config{Name: "a"}, *p.Load(), "changing f's argument must not change the Pointer")
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, config{Name: "b"}, *p.Load())
	})

	t.Run("f replaces the whole value", func(t *testing.T) {
		var p safeatomic.Pointer[config]
		require.True(t, p.Init(config{Name: "a", Count: 1}))

		replacement := config{Name: "b"}
		err := p.Update(func(cur *config) error {
			*cur = replacement
			return nil
		})
		require.NoError(t, err)

		got, gen := p.LoadWithGeneration()
		require.Equal(t, replacement, *got)
		require.Equal(t, uint64(2), gen)
	})

	t.Run("f returns an error", func(t *testing.T) {
		var p safeatomic.Pointer[config]
		require.True(t, p.Init(config{Name: "a"}))

		err := p.Update(func(cur *config) error {
			cur.Name = "b"
			return errRefused
		})
		require.ErrorIs(t, err, errRefused)

		got, gen := p.LoadWithGeneration()
		require.Equal(t, config{Name: "a"}, *got)
		require.Equal(t, uint64(1), gen)
	})
}

func TestPointer_CompareAndSwap(t *testing.T) {
	initial := config{Name: "initial"}
	replacement := config{Name: "replacement"}

	tests := []struct {
		name string
		// set is whether Init sets the Pointer before CompareAndSwap.
		set bool
		// updates is how many times the Pointer is updated after Init, so a set
		// Pointer is at generation updates+1.
		updates int
		gen     uint64
		swapped bool
	}{
		{name: "current generation", set: true, updates: 1, gen: 2, swapped: true},
		{name: "outdated generation", set: true, updates: 1, gen: 1, swapped: false},
		{name: "future generation", set: true, updates: 1, gen: 3, swapped: false},
		{name: "set Pointer, generation 0", set: true, gen: 0, swapped: false},
		{name: "unset Pointer, generation 0", set: false, gen: 0, swapped: false},
		{name: "unset Pointer, generation 1", set: false, gen: 1, swapped: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var p safeatomic.Pointer[config]
			if tt.set {
				require.True(t, p.Init(initial))
			}
			for range tt.updates {
				require.NoError(t, p.Update(incrementCount))
			}
			before, beforeGen := p.LoadWithGeneration()

			require.Equal(t, tt.swapped, p.CompareAndSwap(tt.gen, replacement))

			got, gen := p.LoadWithGeneration()
			if tt.swapped {
				require.Equal(t, replacement, *got)
				require.Equal(t, tt.gen+1, gen)
			} else {
				require.Equal(t, *before, *got)
				require.Equal(t, beforeGen, gen)
			}
			require.Equal(t, tt.set, p.IsSet())
		})
	}

	t.Run("stores a copy", func(t *testing.T) {
		var p safeatomic.Pointer[config]
		require.True(t, p.Init(initial))

		c := replacement
		require.True(t, p.CompareAndSwap(1, c))
		c.Name = "modified"
		require.Equal(t, replacement, *p.Load())
	})
}

// TestPointer_ConcurrentInit checks that exactly one of many concurrent Inits
// sets the Pointer. A lost race needs Inits to overlap within nanoseconds, so
// it runs many rounds.
func TestPointer_ConcurrentInit(t *testing.T) {
	const (
		rounds       = 1000
		initializers = 16
	)

	for range rounds {
		var p safeatomic.Pointer[config]
		var wins atomic.Int64
		var winner atomic.Uint64

		// start releases the initializers together so their Inits overlap.
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range initializers {
			wg.Go(func() {
				<-start
				if p.Init(config{Count: uint64(i)}) {
					wins.Add(1)
					winner.Store(uint64(i))
				}
			})
		}
		close(start)
		wg.Wait()

		require.Equal(t, int64(1), wins.Load())
		got, gen := p.LoadWithGeneration()
		require.Equal(t, config{Count: winner.Load()}, *got)
		require.Equal(t, uint64(1), gen)
	}
}

// TestPointer_ConcurrentUpdate updates two different fields from two groups of
// goroutines. No update to either field may be lost to an update of the other.
func TestPointer_ConcurrentUpdate(t *testing.T) {
	const (
		writers = 4
		updates = 1000
	)

	var p safeatomic.Pointer[config]
	require.True(t, p.Init(config{}))

	incrementOther := func(cur *config) error {
		cur.Other++
		return nil
	}

	// start releases the writers together so their Updates overlap.
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			<-start
			for range updates {
				if !assert.NoError(t, p.Update(incrementCount)) {
					return
				}
			}
		})
		wg.Go(func() {
			<-start
			for range updates {
				if !assert.NoError(t, p.Update(incrementOther)) {
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()

	got, gen := p.LoadWithGeneration()
	require.Equal(t, config{Count: writers * updates, Other: writers * updates}, *got)
	require.Equal(t, uint64(2*writers*updates+1), gen)
}

// TestPointer_ConcurrentCompareAndSwap increments a counter with
// LoadWithGeneration and CompareAndSwap loops in many goroutines while others
// read. No increment may be lost, and every read must see a T together with
// its own generation.
func TestPointer_ConcurrentCompareAndSwap(t *testing.T) {
	const (
		writers    = 8
		increments = 1000
		readers    = 4
	)

	var p safeatomic.Pointer[config]
	// Count tracks the generation: the write that makes generation g writes
	// Count g, so a reader can check that it saw a matching pair.
	require.True(t, p.Init(config{Count: 1}))

	var readersWG, writersWG sync.WaitGroup
	// start releases the readers and writers together so their calls overlap.
	start := make(chan struct{})
	done := make(chan struct{})

	for range readers {
		readersWG.Go(func() {
			<-start
			for {
				select {
				case <-done:
					return
				default:
				}
				got, gen := p.LoadWithGeneration()
				if !assert.Equal(t, gen, got.Count, "T and generation from different writes") {
					return
				}
			}
		})
	}

	for range writers {
		writersWG.Go(func() {
			<-start
			for range increments {
				for {
					cur, gen := p.LoadWithGeneration()
					if p.CompareAndSwap(gen, config{Count: cur.Count + 1}) {
						break
					}
				}
			}
		})
	}
	close(start)

	writersWG.Wait()
	close(done)
	readersWG.Wait()

	got, gen := p.LoadWithGeneration()
	require.Equal(t, uint64(writers*increments+1), got.Count)
	require.Equal(t, uint64(writers*increments+1), gen)
}
