package store

import (
	"strconv"
	"testing"
)

// BenchmarkStoreParallel measures raw store throughput with every CPU running
// a mix of 80% reads and 20% writes over 1,000 keys.
func BenchmarkStoreParallel(b *testing.B) {
	s := New()
	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = "key" + strconv.Itoa(i)
		s.Set(keys[i], "value")
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := keys[i%len(keys)]
			if i%5 == 0 {
				s.Set(key, "value")
			} else {
				s.Get(key)
			}
			i++
		}
	})
}
