package safeatomic_test

import (
	"fmt"
	"sync"

	"github.com/influxdata/influxdb/pkg/safeatomic"
)

// A write that depends on the current value uses Update, so concurrent
// writes are retried rather than lost.
func ExamplePointer_Update() {
	type stats struct{ Requests int }

	var p safeatomic.Pointer[stats]
	p.Init(stats{})

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			err := p.Update(func(cur stats) (stats, error) {
				cur.Requests++
				return cur, nil
			})
			if err != nil {
				fmt.Println(err)
			}
		})
	}
	wg.Wait()

	fmt.Println(p.Load().Requests)
	// Output: 10
}
