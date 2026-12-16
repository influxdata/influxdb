package tsm1

// hookedStore is a storer that calls hook once, before its entries are first
// walked by applySerial.
type hookedStore struct {
	storer
	hook func()
}

func (s *hookedStore) applySerial(f func([]byte, *entry) error) error {
	if hook := s.hook; hook != nil {
		s.hook = nil
		hook()
	}
	return s.storer.applySerial(f)
}

// HookApplySerial arranges for hook to be called once, when the entries now in
// the live store are next walked serially. The hook runs without the cache's
// lock held. It must not be used while other goroutines use the cache.
func (c *Cache) HookApplySerial(hook func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.store = &hookedStore{storer: c.store, hook: hook}
}
