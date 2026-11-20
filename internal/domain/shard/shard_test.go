package shard_test

import (
	"testing"

	"github.com/mastmq/bench/internal/domain/shard"
)

func TestRangeCoversEveryClientOnce(t *testing.T) {
	t.Parallel()

	for _, total := range []int{0, 1, 2, 7, 10, 1000, 1001} {
		for workers := 1; workers <= 9; workers++ {
			owner := make([]int, total)
			for i := range owner {
				owner[i] = -1
			}

			for w := range workers {
				first, n := shard.Range(total, workers, w)
				for i := first; i < first+n; i++ {
					if owner[i] != -1 {
						t.Fatalf("total %d workers %d: client %d owned by %d and %d", total, workers, i, owner[i], w)
					}

					owner[i] = w
				}
			}

			for i, w := range owner {
				if w == -1 {
					t.Fatalf("total %d workers %d: client %d owned by nobody", total, workers, i)
				}
			}
		}
	}
}

func TestRangeOnePublisherGoesToTheFirstWorker(t *testing.T) {
	t.Parallel()

	if first, n := shard.Range(1, 4, 0); first != 0 || n != 1 {
		t.Fatalf("worker 0: got %d+%d, want 0+1", first, n)
	}

	for w := 1; w < 4; w++ {
		if _, n := shard.Range(1, 4, w); n != 0 {
			t.Fatalf("worker %d: got %d publishers, want 0", w, n)
		}
	}
}

func TestRangeRejectsBadIndex(t *testing.T) {
	t.Parallel()

	if _, n := shard.Range(10, 2, 2); n != 0 {
		t.Fatalf("index past the end owns %d", n)
	}
}
