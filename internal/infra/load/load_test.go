package load_test

import (
	"testing"
	"time"

	"github.com/mastmq/bench/internal/infra/load"
)

func TestPayloadCarriesTimeAndOrigin(t *testing.T) {
	t.Parallel()

	sent := time.Now()

	for _, size := range []int{0, 10, 256} {
		d, ok := load.Decode(load.Payload(size, sent, 513), sent.Add(time.Millisecond))
		if !ok || d.Origin != 513 || d.Latency != time.Millisecond {
			t.Fatalf("size %d: got %+v %v", size, d, ok)
		}
	}

	if _, ok := load.Decode([]byte("not ours"), sent); ok {
		t.Fatal("a short payload decoded as ours")
	}
}

func TestCollectorCountsWhatItDoesNotTime(t *testing.T) {
	t.Parallel()

	c := load.NewCollector()
	c.Observe(time.Millisecond)
	c.Count()

	if c.Received() != 2 || c.Latency().Count() != 1 {
		t.Fatalf("received %d, timed %d", c.Received(), c.Latency().Count())
	}
}
