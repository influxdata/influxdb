package atomicvalue_test

import (
	"fmt"
	"sync"

	"github.com/influxdata/influxdb/pkg/atomicvalue"
)

// A write that depends on the current value uses Update, so concurrent
// writes are retried rather than lost.
func ExampleValue_Update() {
	type stats struct{ Requests int }

	var v atomicvalue.Value[stats]
	v.Init(stats{})

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			err := v.Update(func(cur stats) (stats, error) {
				cur.Requests++
				return cur, nil
			})
			if err != nil {
				fmt.Println(err)
			}
		})
	}
	wg.Wait()

	fmt.Println(v.Load().Requests)
	// Output: 10
}
