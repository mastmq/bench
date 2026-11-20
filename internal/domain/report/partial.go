package report

import (
	"errors"
	"fmt"
	"time"
)

// Partial is what one generator process measured in a run shared by
// several. It carries counts and a histogram rather than a finished
// [Result], because neither the expected deliveries nor the percentiles of
// the whole run can be derived from per-process results: expected is
// everything sent times every subscriber, wherever they ran, and a p99 of
// p99s is not a p99 of anything.
type Partial struct {
	Worker  int `json:"worker"`
	Workers int `json:"workers"`

	// Clients is how many connections this process held, and Subscribers
	// how many of them were subscribed to the scenario's topic.
	Clients     int `json:"clients"`
	Subscribers int `json:"subscribers"`

	Sent     int64         `json:"sent"`
	Received int64         `json:"received"`
	Errors   int64         `json:"errors"`
	Duration time.Duration `json:"duration_ns"`

	// Latency holds only the deliveries whose latency could be trusted; see
	// Sampled in [Merged].
	Latency *Histogram `json:"latency,omitempty"`
}

// Merged is the sum of every worker's [Partial].
type Merged struct {
	Workers     int
	Clients     int
	Subscribers int
	Sent        int64
	Received    int64
	Errors      int64
	// Expected is the deliveries the run asked for: every message sent, by
	// any worker, reaches every subscriber, on any worker.
	Expected int64
	// Duration is the slowest worker's, since the run lasted until it was
	// done.
	Duration time.Duration
	Latency  *Histogram
}

// Errors reported when partials do not add up to one run.
var (
	ErrNoPartials   = errors.New("report: no partial results")
	ErrPartialSet   = errors.New("report: partial results are not one run")
	ErrMissingShare = errors.New("report: a worker's result is missing")
)

// Merge combines one run's partials. It refuses a set that is not exactly
// one result from each of the workers the run was started with, because a
// run missing a worker has not produced a smaller result, it has produced a
// wrong one.
func Merge(parts []Partial) (Merged, error) {
	if len(parts) == 0 {
		return Merged{}, ErrNoPartials
	}

	workers := parts[0].Workers
	if workers < 1 {
		return Merged{}, fmt.Errorf("%w: a run of %d workers", ErrPartialSet, workers)
	}

	seen := make([]bool, workers)
	m := Merged{
		Workers: workers, Clients: 0, Subscribers: 0, Sent: 0, Received: 0, Errors: 0,
		Expected: 0, Duration: 0, Latency: NewHistogram(),
	}

	for _, p := range parts {
		if p.Workers != workers || p.Worker < 0 || p.Worker >= workers {
			return Merged{}, fmt.Errorf("%w: worker %d of %d in a run of %d", ErrPartialSet, p.Worker, p.Workers, workers)
		}

		if seen[p.Worker] {
			return Merged{}, fmt.Errorf("%w: worker %d reported twice", ErrPartialSet, p.Worker)
		}

		seen[p.Worker] = true

		m.Clients += p.Clients
		m.Subscribers += p.Subscribers
		m.Sent += p.Sent
		m.Received += p.Received
		m.Errors += p.Errors
		m.Duration = max(m.Duration, p.Duration)
		m.Latency.Merge(p.Latency)
	}

	for i, ok := range seen {
		if !ok {
			return Merged{}, fmt.Errorf("%w: worker %d", ErrMissingShare, i)
		}
	}

	m.Expected = m.Sent * int64(m.Subscribers)

	return m, nil
}
