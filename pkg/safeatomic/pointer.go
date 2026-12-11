// Package safeatomic provides Pointer, an atomic.Pointer that avoids two common
// mistakes: Load never returns nil, and no write can silently discard another
// writer's change.
//
// It is not a drop-in replacement for atomic.Pointer. There is no Store: Init
// sets the first value, and Update changes it.
//
// Reading never needs a lock: Load returns a complete snapshot. Writing:
//
//   - Init sets the first value, typically in a constructor.
//   - Update changes the value, retrying rather than lose a concurrent write.
//   - When state outside the Pointer must stay in step with it, hold a mutex
//     while updating both, and still use Update for the Pointer. The mutex
//     keeps the two in step; Update keeps the Pointer's own update from being
//     lost, even to a writer that does not hold the mutex. Readers need no lock
//     unless they read both and need them to agree; prefer putting such state
//     in the Pointer's T instead.
//   - CompareAndSwap is for a write prepared from one read and made later,
//     which should fail rather than retry if the Pointer changed in between.
package safeatomic

import (
	"errors"
	"sync/atomic"
)

// ErrNotSet is returned by Update on a Pointer that Init has not set.
var ErrNotSet = errors.New("safeatomic: Pointer has not been set by Init")

// Pointer points to a T that is read and replaced atomically. Unlike
// atomic.Pointer, Load never returns nil: a Pointer that Init has not set
// loads the zero T.
//
// Only Init sets an unset Pointer, and a set Pointer never becomes unset
// again. Code can therefore check IsSet once, at a single entry point, and from
// then on rely on every Load returning a T that was written to the Pointer.
//
// Init and every successful Update or CompareAndSwap give the Pointer a new
// generation, one higher than the last. An unset Pointer has generation 0.
//
// Writes take a T, but Load returns a *T. Writes copy the T so that a caller
// cannot store nil, or keep a pointer to the stored T and modify it. Load
// returns a pointer so that reads copy nothing. All readers share that T, so
// never modify it; use Update instead.
//
// A Pointer must not be copied after first use.
type Pointer[T any] struct {
	ptr atomic.Pointer[entry[T]]
}

// entry pairs a T with its generation. They share one allocation so that a
// load sees both from the same write.
type entry[T any] struct {
	gen uint64
	val T
}

// Init sets the Pointer to a copy of val if it is unset, and reports whether it
// did. Init is the only way to set an unset Pointer.
func (p *Pointer[T]) Init(val T) bool {
	return p.ptr.CompareAndSwap(nil, &entry[T]{gen: 1, val: val})
}

// IsSet reports whether Init has set the Pointer.
func (p *Pointer[T]) IsSet() bool {
	return p.ptr.Load() != nil
}

// Load returns the current T. It never returns nil. If the Pointer is unset,
// Load returns the zero T; use IsSet to tell that case apart.
func (p *Pointer[T]) Load() *T {
	val, _ := p.LoadWithGeneration()
	return val
}

// LoadWithGeneration returns the current T and its generation, both from the
// same write. It never returns a nil T. If the Pointer is unset, it returns the
// zero T and generation 0.
func (p *Pointer[T]) LoadWithGeneration() (*T, uint64) {
	if e := p.ptr.Load(); e != nil {
		return &e.val, e.gen
	}
	return new(T), 0
}

// Update replaces the current T with the T that f returns for a copy of it,
// retrying if another write comes first. If f returns an error, Update leaves
// the Pointer unchanged and returns that error. Update returns ErrNotSet,
// without calling f, if the Pointer is unset.
//
// f can run more than once and must not have side effects. The copy is
// shallow: f must not modify slices or maps it shares with the current T.
func (p *Pointer[T]) Update(f func(T) (T, error)) error {
	for {
		cur := p.ptr.Load()
		if cur == nil {
			return ErrNotSet
		}
		val, err := f(cur.val)
		if err != nil {
			return err
		}
		if p.ptr.CompareAndSwap(cur, &entry[T]{gen: cur.gen + 1, val: val}) {
			return nil
		}
	}
}

// CompareAndSwap replaces the current T with a copy of val if the Pointer's
// generation is still gen, and reports whether it did. gen normally comes from
// LoadWithGeneration, so a write prepared from that read fails rather than
// overwrite a later write. CompareAndSwap never sets an unset Pointer.
func (p *Pointer[T]) CompareAndSwap(gen uint64, val T) bool {
	cur := p.ptr.Load()
	if cur == nil || cur.gen != gen {
		return false
	}
	// Generations only increase, so the pointer is still cur exactly when the
	// generation is still gen.
	return p.ptr.CompareAndSwap(cur, &entry[T]{gen: gen + 1, val: val})
}
