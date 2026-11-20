// Package scenario implements the benchmark scenarios.
package scenario

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/mastmq/bench/internal/domain/report"
	"github.com/mastmq/bench/internal/domain/shard"
	"github.com/mastmq/bench/internal/infra/load"
	"github.com/urfave/cli/v3"
)

// Defaults for the connect scenario and for every scenario's transport.
const (
	defaultClients     = 1000
	defaultHold        = 30 * time.Second
	defaultConcurrency = 50
	defaultTimeout     = 10 * time.Second
)

// Commands returns every scenario.
func Commands() []*cli.Command {
	return []*cli.Command{connectCommand(), throughputCommand(), fanoutCommand()}
}

// commonFlags are shared by every scenario.
func commonFlags() []cli.Flag {
	return append([]cli.Flag{
		&cli.StringFlag{
			Name:    "broker",
			Usage:   "broker address, for example tcp://emq-emqx:1883",
			Value:   "tcp://127.0.0.1:1883",
			Sources: cli.EnvVars("BENCH_BROKER"),
		},
		&cli.StringFlag{
			Name: "sub-broker",
			Usage: "where subscribers connect, when it is not --broker. Pointing publishers and " +
				"subscribers at different nodes of one cluster measures the hop between them, " +
				"which a single address never crosses",
			Sources: cli.EnvVars("BENCH_SUB_BROKER"),
		},
		&cli.StringFlag{
			Name:    "username",
			Usage:   "username, or the token these deployments carry there",
			Sources: cli.EnvVars("BENCH_USERNAME"),
		},
		&cli.StringFlag{
			Name:    "password",
			Sources: cli.EnvVars("BENCH_PASSWORD"),
		},
		&cli.StringFlag{
			Name:  "prefix",
			Usage: "client id prefix, so this run is distinguishable from real traffic",
			Value: "bench",
		},
		&cli.IntFlag{
			Name:  "qos",
			Usage: "0, 1 or 2",
			Value: 0,
		},
		&cli.DurationFlag{
			Name:  "timeout",
			Value: defaultTimeout,
		},
		&cli.BoolFlag{
			Name:  "json",
			Usage: "emit the result as JSON instead of text",
		},
	}, workerFlags()...)
}

func configFrom(cmd *cli.Command) load.Config {
	return load.Config{
		Broker:       cmd.String("broker"),
		SubBroker:    cmd.String("sub-broker"),
		Username:     cmd.String("username"),
		Password:     cmd.String("password"),
		ClientPrefix: cmd.String("prefix"),
		QoS:          byte(cmd.Int("qos")), //nolint:gosec // validated by the flag's range in practice
		Timeout:      cmd.Duration("timeout"),
	}
}

func emit(cmd *cli.Command, res report.Result) error {
	if cmd.Bool("json") {
		return res.WriteJSON(os.Stdout)
	}

	return res.WriteText(os.Stdout)
}

// connectCommand measures how fast connections can be established and how
// many can be held.
//
// This is the scenario that matters most for a broker replacing another one,
// because the cutover itself is a reconnect storm: every client that was
// connected arrives at once.
func connectCommand() *cli.Command {
	return &cli.Command{
		Name:  "connect",
		Usage: "open N connections as fast as possible and hold them",
		Flags: append(commonFlags(),
			&cli.IntFlag{Name: "clients", Value: defaultClients},
			&cli.DurationFlag{Name: "hold", Value: defaultHold},
			&cli.IntFlag{Name: "concurrency", Usage: "parallel dials, in each worker", Value: defaultConcurrency},
		),
		Action: runConnect,
	}
}

// dialAll opens connections first .. first+n-1 with bounded parallelism and
// reports how long it took, which is the number that matters during a
// reconnect storm.
func dialAll(cfg load.Config, first, n, concurrency int) ([]paho.Client, int64, time.Duration) {
	var (
		mu      sync.Mutex
		clients []paho.Client
		errs    int64
		sem     = make(chan struct{}, concurrency)
		wg      sync.WaitGroup
	)

	start := time.Now()

	for i := first; i < first+n; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			sem <- struct{}{}
			defer func() { <-sem }()

			c, err := load.Connect(cfg, fmt.Sprintf("%s-conn-%d", cfg.ClientPrefix, i))

			mu.Lock()
			defer mu.Unlock()

			if err != nil {
				errs++

				return
			}

			clients = append(clients, c)
		}(i)
	}

	wg.Wait()

	return clients, errs, time.Since(start)
}

func runConnect(ctx context.Context, cmd *cli.Command) error {
	cfg := configFrom(cmd)
	want := cmd.Int("clients")

	w, err := workersFrom(cmd)
	if err != nil {
		return err
	}

	first, n := shard.Range(want, w.count, w.index)

	session, err := w.join(cfg)
	if err != nil {
		return err
	}

	if session != nil {
		defer session.Close()
	}

	// A storm is only a storm if the workers dial at once.
	if err := w.rendezvous(ctx, session); err != nil {
		return err
	}

	clients, errs, elapsed := dialAll(cfg, first, n, cmd.Int("concurrency"))
	defer disconnectAll(clients)

	merged, ok, err := w.gather(ctx, session, report.Partial{
		Worker:      w.index,
		Workers:     w.count,
		Clients:     len(clients),
		Subscribers: 0,
		Sent:        0,
		Received:    0,
		Errors:      errs,
		Duration:    elapsed,
		Latency:     nil,
	})
	if err != nil {
		return err
	}

	if ok {
		if err := emitConnect(cmd, cfg, want, merged); err != nil {
			return err
		}
	}

	return hold(ctx, cmd, len(clients))
}

// hold keeps the connections open, so whoever is watching the broker sees
// steady-state memory rather than the peak during a dial storm. Every worker
// holds, not only the one that reported.
func hold(ctx context.Context, cmd *cli.Command, n int) error {
	if _, err := fmt.Fprintf(cmd.Root().Writer, "\nholding %d connections for %s\n",
		n, cmd.Duration("hold")); err != nil {
		return fmt.Errorf("scenario: writing progress: %w", err)
	}

	select {
	case <-time.After(cmd.Duration("hold")):
	case <-ctx.Done():
	}

	return nil
}

// emitConnect reports a connect run. The rate is the whole run's
// connections over the slowest worker's time, which is how long the storm
// lasted.
func emitConnect(cmd *cli.Command, cfg load.Config, want int, m report.Merged) error {
	res := report.Result{
		Scenario: fmt.Sprintf("connect x%d", want),
		Broker:   cfg.Broker,
		Started:  time.Now().Add(-m.Duration),
		Duration: m.Duration,
		Workers:  m.Workers,
		Clients:  m.Clients,
		Sent:     0,
		Received: 0,
		Errors:   m.Errors,
		Expected: 0,
		Latency:  nil,
		Notes: []string{fmt.Sprintf("established %d/%d in %s (%.0f conn/s)",
			m.Clients, want, m.Duration.Round(time.Millisecond),
			float64(m.Clients)/m.Duration.Seconds())},
	}

	return emit(cmd, res)
}
