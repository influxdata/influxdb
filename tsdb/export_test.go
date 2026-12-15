package tsdb

import (
	"errors"
	"sync/atomic"

	"github.com/influxdata/influxql"
)

// Test-only hooks into Store and Shard internals for the tsdb_test package.

// epochForTest returns the shard's epoch tracker, or nil if it has none.
func (s *Store) epochForTest(shardID uint64) *epochTracker {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.epochs[shardID]
}

// HoldDeleteForTest installs a delete guard on the shard's epoch tracker the
// way DeleteSeries and DeleteMeasurement do, and returns the func that ends the
// delete. It returns nil if the shard has no epoch tracker.
func (s *Store) HoldDeleteForTest(shardID uint64) func() {
	epoch := s.epochForTest(shardID)
	if epoch == nil {
		return nil
	}
	waiter := epoch.WaitDelete(newGuard(influxql.MinTime, influxql.MaxTime, nil, nil))
	waiter.Wait()
	return waiter.Done
}

// HoldWriteForTest enters the shard's epoch tracker the way WriteToShard does.
// A delete that reaches the shard's tracker after this blocks inside its
// operation until endWrite is called. deleteHeld reports whether such a delete
// exists; once true, it stays true until endWrite. Both are nil if the shard has
// no epoch tracker.
func (s *Store) HoldWriteForTest(shardID uint64) (deleteHeld func() bool, endWrite func()) {
	epoch := s.epochForTest(shardID)
	if epoch == nil {
		return nil, nil
	}
	_, gen := epoch.StartWrite()
	deleteHeld = func() bool {
		epoch.mu.Lock()
		defer epoch.mu.Unlock()
		for deleteGen := range epoch.deletes {
			if deleteGen > gen {
				return true
			}
		}
		return false
	}
	return deleteHeld, func() { epoch.EndWrite(gen) }
}

// SetDeleteShardSeriesHookForTest makes DeleteShard call fn before it removes
// each series from the series file, with the number it has removed so far. It
// is not synchronized, so it must be set before any DeleteShard is started.
func (s *Store) SetDeleteShardSeriesHookForTest(fn func(removed uint64)) {
	s.deleteShardSeriesHook = fn
}

// ClosingForTest returns a channel that is closed when a Close of the store
// begins, which is also when deletions in progress are cancelled.
func (s *Store) ClosingForTest() <-chan struct{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closing
}

// failCloseOnceEngine fails its first Close. If closeFirst is set, that Close
// closes the wrapped engine before it fails, as a real engine does when part
// of its close fails, so the next Close closes the wrapped engine a second
// time. Otherwise the first Close leaves the wrapped engine open.
type failCloseOnceEngine struct {
	Engine
	err        error
	closeFirst bool
	failed     atomic.Bool
}

func (e *failCloseOnceEngine) Close(flush bool) error {
	if e.failed.CompareAndSwap(false, true) {
		if e.closeFirst {
			return errors.Join(e.err, e.Engine.Close(flush))
		}
		return e.err
	}
	return e.Engine.Close(flush)
}

// FailNextEngineCloseForTest makes the next Close of the shard's engine return
// err, after closing the engine if closeFirst is set and without closing it
// otherwise. Later Closes close the engine. It returns false if the shard is
// not open.
func (s *Store) FailNextEngineCloseForTest(shardID uint64, err error, closeFirst bool) bool {
	sh := s.Shard(shardID)
	if sh == nil {
		return false
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh._engine == nil {
		return false
	}
	sh._engine = &failCloseOnceEngine{Engine: sh._engine, err: err, closeFirst: closeFirst}
	return true
}

// failCloseOnceIndex fails its first Close without closing the wrapped index.
// Later Closes close it.
type failCloseOnceIndex struct {
	Index
	err    error
	failed atomic.Bool
}

func (i *failCloseOnceIndex) Close() error {
	if i.failed.CompareAndSwap(false, true) {
		return i.err
	}
	return i.Index.Close()
}

// FailNextIndexCloseForTest makes the next Close of the shard's index return
// err without closing it. Later Closes close the index. It returns false if
// the shard is not open.
func (s *Store) FailNextIndexCloseForTest(shardID uint64, err error) bool {
	sh := s.Shard(shardID)
	if sh == nil {
		return false
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh._engine == nil || sh.index == nil {
		return false
	}
	sh.index = &failCloseOnceIndex{Index: sh.index, err: err}
	return true
}

// IndexClosedForTest reports whether the shard has closed and dropped its index.
func (s *Shard) IndexClosedForTest() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.index == nil
}
