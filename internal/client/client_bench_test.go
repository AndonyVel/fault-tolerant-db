package client

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/AndonyVel/fault-tolerant-db/internal/server"
	"github.com/AndonyVel/fault-tolerant-db/internal/store"
)

// BenchmarkRoundTrip measures end-to-end requests over loopback TCP. Each client
// sends commands one at a time (80% GET, 20% SET) and waits for every reply.
// It reports throughput and the median and 99th percentile request latency.
func BenchmarkRoundTrip(b *testing.B) {
	for _, clients := range []int{1, 16, 64} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			benchmarkRoundTrip(b, clients)
		})
	}
}

func benchmarkRoundTrip(b *testing.B, clients int) {
	ln := listen(b)
	go server.New(store.New()).Serve(ln)

	conns := make([]*Client, clients)
	for i := range conns {
		conns[i] = dial(b, ln.Addr().String())
	}
	latencies := make([][]time.Duration, clients)

	b.ResetTimer()
	var wg sync.WaitGroup
	for i, c := range conns {
		n := b.N / clients
		if i < b.N%clients {
			n++
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("user%d", i)
			set, get := "SET "+key+" shoes", "GET "+key
			lat := make([]time.Duration, 0, n)
			for j := range n {
				cmd := get
				if j%5 == 0 {
					cmd = set
				}
				start := time.Now()
				if _, err := c.Do(cmd); err != nil {
					b.Error(err)
					return
				}
				lat = append(lat, time.Since(start))
			}
			latencies[i] = lat
		}()
	}
	wg.Wait()
	b.StopTimer()

	all := slices.Concat(latencies...)
	if len(all) == 0 {
		return
	}
	slices.Sort(all)
	b.ReportMetric(float64(len(all))/b.Elapsed().Seconds(), "ops/s")
	b.ReportMetric(float64(all[len(all)*50/100])/1e3, "p50-µs")
	b.ReportMetric(float64(all[len(all)*99/100])/1e3, "p99-µs")
}
