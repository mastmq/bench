package scenario

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/mastmq/bench/internal/domain/report"
	"github.com/mastmq/bench/internal/infra/coord"
	"github.com/mastmq/bench/internal/infra/load"
	"github.com/urfave/cli/v3"
)

// defaultRendezvous is how long a worker waits for the others, at the start
// and at the end. Long, because in a Job the pods are scheduled and pull
// their image one by one.
const defaultRendezvous = 5 * time.Minute

// ErrWorkers is returned for a --workers / --worker-index pair that cannot
// describe a run.
var ErrWorkers = errors.New("scenario: invalid workers")

// workerFlags describe one process's place in a run spread over several.
func workerFlags() []cli.Flag {
	return []cli.Flag{
		&cli.IntFlag{
			Name: "workers",
			Usage: "how many processes generate this run between them. Each takes an equal share of " +
				"the clients and worker 0 merges the results",
			Value:   1,
			Sources: cli.EnvVars("BENCH_WORKERS"),
		},
		&cli.IntFlag{
			Name:  "worker-index",
			Usage: "this process's index, from 0. An Indexed Job sets JOB_COMPLETION_INDEX",
			Value: 0,
			// JOB_COMPLETION_INDEX is what an Indexed Job gives each pod,
			// so the same pod template serves every worker.
			Sources: cli.EnvVars("BENCH_WORKER_INDEX", "JOB_COMPLETION_INDEX"),
		},
		&cli.StringFlag{
			Name:    "run-id",
			Usage:   "names the run's control topics, so two runs on one broker do not meet. Defaults to --prefix",
			Sources: cli.EnvVars("BENCH_RUN_ID"),
		},
		&cli.DurationFlag{
			Name:  "rendezvous-timeout",
			Usage: "how long a worker waits for the others to be ready, and the coordinator for their results",
			Value: defaultRendezvous,
		},
		&cli.BoolFlag{
			Name: "trust-clocks",
			Usage: "measure latency on deliveries published by another worker too. Only true when " +
				"every worker reads the same clock, such as processes on one host",
		},
	}
}

// workers is this process's share of a run.
type workers struct {
	count       int
	index       int
	run         string
	wait        time.Duration
	trustClocks bool
}

func workersFrom(cmd *cli.Command) (workers, error) {
	w := workers{
		count:       cmd.Int("workers"),
		index:       cmd.Int("worker-index"),
		run:         cmd.String("run-id"),
		wait:        cmd.Duration("rendezvous-timeout"),
		trustClocks: cmd.Bool("trust-clocks"),
	}

	if w.run == "" {
		w.run = cmd.String("prefix")
	}

	if w.count < 1 || w.index < 0 || w.index >= w.count {
		return w, fmt.Errorf("%w: worker %d of %d", ErrWorkers, w.index, w.count)
	}

	if w.count > load.MaxWorkers {
		return w, fmt.Errorf("%w: at most %d, the payload has room for no more", ErrWorkers, load.MaxWorkers)
	}

	return w, nil
}

// shared reports whether this run is split across processes.
func (w workers) shared() bool { return w.count > 1 }

// join connects to the run's control topics, or returns nil for a run in
// one process, which needs none.
func (w workers) join(cfg load.Config) (*coord.Session, error) {
	if !w.shared() {
		return nil, nil //nolint:nilnil // nil session is the single-process run, not a failure
	}

	return coord.Join(cfg, w.run, w.index, w.count)
}

// rendezvous waits for the other workers, if there are any.
func (w workers) rendezvous(ctx context.Context, s *coord.Session) error {
	if s == nil {
		return nil
	}

	if err := s.Rendezvous(ctx, w.wait); err != nil {
		return fmt.Errorf("scenario: worker %d of %d: %w", w.index, w.count, err)
	}

	return nil
}

// gather merges the run. It returns false on a worker that is not the
// coordinator, which has handed its share over and has nothing to report.
func (w workers) gather(ctx context.Context, s *coord.Session, own report.Partial) (report.Merged, bool, error) {
	var none report.Merged

	own.Worker, own.Workers = w.index, w.count
	parts := []report.Partial{own}

	if s != nil {
		var err error

		parts, err = s.Gather(ctx, own, w.wait)
		if err != nil {
			return none, false, fmt.Errorf("scenario: worker %d of %d: %w", w.index, w.count, err)
		}

		if !s.Coordinator() {
			_, _ = fmt.Fprintf(os.Stderr, "worker %d of %d: %d clients, sent %d, received %d, "+
				"handed to worker 0\n", w.index, w.count, own.Clients, own.Sent, own.Received)

			return none, false, nil
		}
	}

	m, err := report.Merge(parts)
	if err != nil {
		return none, false, fmt.Errorf("scenario: %w", err)
	}

	return m, true, nil
}

// accept reports whether a delivery's latency is measured on this worker:
// only when the publisher's clock is this process's clock, unless told the
// clocks agree.
func (w workers) accept(origin int) bool {
	return w.trustClocks || origin == w.index
}

// latencyNote says what the latency figures cover when they do not cover
// every delivery, so a reader does not take a sample for the whole.
func (w workers) latencyNote(m report.Merged) []string {
	if !w.shared() || m.Latency.Count() == uint64(m.Received) { //nolint:gosec // a count is never negative
		return nil
	}

	return []string{fmt.Sprintf(
		"latency from %d of %d deliveries: those a worker published and received itself, since only "+
			"they were stamped and read on one clock (--trust-clocks uses all)",
		m.Latency.Count(), m.Received)}
}
