// Package atomicvalue provides a value that can be read and replaced
// atomically without a mutex.
//
// Reading never needs a lock: Load returns a complete snapshot. Writing:
//
//   - Init sets the first value, typically in a constructor.
//   - Update changes the value, retrying rather than lose a concurrent write.
//   - When state outside the Value must stay in step with it, hold a mutex
//     while updating both, and still use Update for the Value. The mutex keeps
//     the two in step; Update keeps the Value's own update from being lost,
//     even to a writer that does not hold the mutex. Readers need no lock
//     unless they read both and need them to agree; prefer putting such state
//     in the Value's T instead.
//   - CompareAndSwap is for a write prepared from one read and made later,
//     which should fail rather than retry if the Value changed in between.
//
// No write can silently discard another writer's change.
package atomicvalue

import (
	"errors"
	"sync/atomic"
)

// ErrNotSet is returned by Update on a Value that Init has not set.
var ErrNotSet = errors.New("atomicvalue: Value has not been set by Init")

// Value holds a T that is read and replaced atomically. Unlike
// atomic.Pointer, Load never returns nil: a Value that Init has not set holds
// the zero T.
//
// Only Init sets an unset Value, and a set Value never becomes unset again.
// Code can therefore check IsSet once, at a single entry point, and from then
// on rely on every Load returning a T that was written to the Value.
//
// Init and every successful Update or CompareAndSwap give the Value a new
// generation, one higher than the last. An unset Value has generation 0.
//
// Load returns the T shared by all readers. Never modify it; use Update
// instead.
//
// A Value must not be copied after first use.
type Value[T any] struct {
	p atomic.Pointer[entry[T]]
}

// entry pairs a T with its generation. They share one allocation so that a
// load sees both from the same write.
type entry[T any] struct {
	gen uint64
	val T
}

// Init sets the Value to a copy of val if it is unset, and reports whether it
// did. Init is the only way to set an unset Value.
func (v *Value[T]) Init(val T) bool {
	return v.p.CompareAndSwap(nil, &entry[T]{gen: 1, val: val})
}

// IsSet reports whether Init has set the Value.
func (v *Value[T]) IsSet() bool {
	return v.p.Load() != nil
}

// Load returns the current T. It never returns nil. If the Value is unset,
// Load returns the zero T; use IsSet to tell that case apart.
func (v *Value[T]) Load() *T {
	val, _ := v.LoadWithGeneration()
	return val
}

// LoadWithGeneration returns the current T and its generation, both from the
// same write. It never returns a nil T. If the Value is unset, it returns the
// zero T and generation 0.
func (v *Value[T]) LoadWithGeneration() (*T, uint64) {
	if e := v.p.Load(); e != nil {
		return &e.val, e.gen
	}
	return new(T), 0
}

// Update replaces the current T with the T that f returns for a copy of it,
// retrying if another write comes first. If f returns an error, Update leaves
// the Value unchanged and returns that error. Update returns ErrNotSet, without
// calling f, if the Value is unset.
//
// f can run more than once and must not have side effects. The copy is
// shallow: f must not modify slices or maps it shares with the current T.
func (v *Value[T]) Update(f func(T) (T, error)) error {
	for {
		cur := v.p.Load()
		if cur == nil {
			return ErrNotSet
		}
		val, err := f(cur.val)
		if err != nil {
			return err
		}
		if v.p.CompareAndSwap(cur, &entry[T]{gen: cur.gen + 1, val: val}) {
			return nil
		}
	}
}

// CompareAndSwap replaces the current T with a copy of val if the Value's
// generation is still gen, and reports whether it did. gen normally comes from
// LoadWithGeneration, so a write prepared from that read fails rather than
// overwrite a later write. CompareAndSwap never sets an unset Value.
func (v *Value[T]) CompareAndSwap(gen uint64, val T) bool {
	cur := v.p.Load()
	if cur == nil || cur.gen != gen {
		return false
	}
	// Generations only increase, so the pointer is still cur exactly when the
	// generation is still gen.
	return v.p.CompareAndSwap(cur, &entry[T]{gen: gen + 1, val: val})
}
