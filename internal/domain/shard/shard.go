// Package shard splits a run's clients between the processes generating it.
package shard

// Range returns the slice of total that worker index of workers owns, as the
// first global index and a count.
//
// Shares differ by at most one, with the remainder going to the lowest
// indexes, and the ranges are contiguous. Contiguous matters: client ids are
// built from the global index, so the ids a run uses are the same whether it
// ran in one process or ten, and two workers can never collide on one.
func Range(total, workers, index int) (int, int) {
	if workers <= 0 || index < 0 || index >= workers || total <= 0 {
		return 0, 0
	}

	base, extra := total/workers, total%workers

	first := index*base + min(index, extra)

	n := base
	if index < extra {
		n++
	}

	return first, n
}
