package client

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// BenchmarkRoundTrip measures end-to-end requests over loopback TCP. Each client
// sends commands one at a time and waits for every reply. Workloads range from
// reads only to writes only, because every write waits for an fsync to disk.
// It reports throughput and the median and 99th percentile request latency.
func BenchmarkRoundTrip(b *testing.B) {
	workloads := []struct {
		name         string
		writePercent int
	}{
		{"reads", 0},
		{"mixed", 20},
		{"writes", 100},
	}
	for _, w := range workloads {
		for _, clients := range []int{1, 16, 64} {
			b.Run(fmt.Sprintf("%s/clients=%d", w.name, clients), func(b *testing.B) {
				benchmarkRoundTrip(b, clients, w.writePercent)
			})
		}
	}
}

func benchmarkRoundTrip(b *testing.B, clients, writePercent int) {
	ln := listen(b)
	serve(b, ln)

	conns := make([]*Client, clients)
	for i := range conns {
		conns[i] = dial(b, ln.Addr().String())
		if _, err := conns[i].Do(fmt.Sprintf("SET user%d shoes", i)); err != nil {
			b.Fatal(err)
		}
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
				// Spread writes evenly: at 20%, every fifth command is a SET.
				cmd := get
				if j*writePercent%100 < writePercent {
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
