package safeatomic_test

import (
	"fmt"
	"sync"

	"github.com/influxdata/influxdb/pkg/safeatomic"
)

type settings struct {
	Addr    string
	Verbose bool
}

// server keeps settings in step with listener, state outside the Pointer.
type server struct {
	settings safeatomic.Pointer[settings]

	// mu is held by writers of settings and listener.
	mu sync.Mutex

	// listener stands in for state such as a TLS manager.
	listener string
}

func newServer(initial settings) *server {
	s := &server{listener: "listening on " + initial.Addr}
	s.settings.Init(initial)
	return s
}

// setAddr updates listener and settings together. The mutex keeps them in
// step; Update alone guards only the Pointer. The update that can fail goes
// first, so a failure changes neither.
func (s *server) setAddr(addr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.settings.Update(func(cur settings) (settings, error) {
		cur.Addr = addr
		return cur, nil
	})
	if err != nil {
		return err
	}
	s.listener = "listening on " + addr
	return nil
}

// Addr reads only the Pointer, so it needs no lock.
func (s *server) Addr() string {
	return s.settings.Load().Addr
}

// A Pointer kept in step with other state: writers hold a mutex across both
// updates and use Update for the Pointer, while readers of the Pointer alone need
// no lock.
func Example_coordinatedWriters() {
	s := newServer(settings{Addr: ":8086", Verbose: true})

	var wg sync.WaitGroup
	for _, addr := range []string{":8087", ":8088", ":8089"} {
		wg.Go(func() {
			if err := s.setAddr(addr); err != nil {
				fmt.Println(err)
			}
		})
	}
	wg.Wait()

	// Reading listener and settings together needs the lock.
	s.mu.Lock()
	inStep := s.listener == "listening on "+s.Addr()
	s.mu.Unlock()

	fmt.Println(inStep, s.settings.Load().Verbose)
	// Output: true true
}
