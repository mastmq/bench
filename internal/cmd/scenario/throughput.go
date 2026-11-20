package scenario

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/mastmq/bench/internal/domain/report"
	"github.com/mastmq/bench/internal/domain/shard"
	"github.com/mastmq/bench/internal/infra/load"
	"github.com/urfave/cli/v3"
)

// settleDelay lets in-flight messages arrive before the count is taken, so
// the tail of a run is not reported as loss.
const settleDelay = 3 * time.Second

// Defaults for the throughput scenario.
const (
	defaultPublishers  = 10
	defaultSubscribers = 10
	defaultRatePerPub  = 100
	defaultPayloadSize = 256
	defaultRunDuration = 30 * time.Second
)

// throughputCommand drives a target message rate and measures what actually
// arrives, and how late.
func throughputCommand() *cli.Command {
	return &cli.Command{
		Name:  "throughput",
		Usage: "publish at a target rate and measure delivery latency",
		Flags: append(commonFlags(),
			&cli.IntFlag{Name: "publishers", Value: defaultPublishers},
			&cli.IntFlag{Name: "subscribers", Value: defaultSubscribers},
			&cli.IntFlag{Name: "rate", Usage: "messages per second per publisher", Value: defaultRatePerPub},
			&cli.IntFlag{Name: "size", Usage: "payload bytes", Value: defaultPayloadSize},
			&cli.DurationFlag{Name: "duration", Value: defaultRunDuration},
			&cli.StringFlag{Name: "topic", Value: "bench/throughput"},
		),
		Action: runThroughput,
	}
}

func runThroughput(ctx context.Context, cmd *cli.Command) error {
	pubs, subs := cmd.Int("publishers"), cmd.Int("subscribers")
	rate := cmd.Int("rate")

	return runTraffic(ctx, cmd, traffic{
		label: func(qos byte) string {
			return fmt.Sprintf("throughput %dpub x%d/s -> %dsub qos%d", pubs, rate, subs, qos)
		},
		publishers:  pubs,
		subscribers: subs,
		rate:        rate,
		size:        cmd.Int("size"),
		duration:    cmd.Duration("duration"),
		topic:       cmd.String("topic"),
		note: func(report.Merged) string {
			return fmt.Sprintf("each message fans out to %d subscribers, so received is about sent x %d", subs, subs)
		},
	})
}

// traffic is a run of publishers and subscribers on one topic, which
// throughput and fanout both are.
type traffic struct {
	label       func(qos byte) string
	publishers  int
	subscribers int
	rate        int // per publisher
	size        int
	duration    time.Duration
	topic       string
	note        func(report.Merged) string
}

// runTraffic runs this process's share of t and, on the process that merges
// the run, reports the whole.
func runTraffic(ctx context.Context, cmd *cli.Command, t traffic) error {
	cfg := configFrom(cmd)

	w, err := workersFrom(cmd)
	if err != nil {
		return err
	}

	pubFirst, pubs := shard.Range(t.publishers, w.count, w.index)
	subFirst, subs := shard.Range(t.subscribers, w.count, w.index)

	session, err := w.join(cfg)
	if err != nil {
		return err
	}

	if session != nil {
		defer session.Close()
	}

	collector := load.NewCollector()

	subClients, err := startSubscribers(cfg.Subscribers(), subFirst, subs, t.topic, collector, w.accept)
	if err != nil {
		return err
	}

	defer disconnectAll(subClients)

	// Every worker's subscribers are connected once the rendezvous returns,
	// so the first publish anywhere finds the whole run listening.
	if err := w.rendezvous(ctx, session); err != nil {
		return err
	}

	// Interest has to propagate before the first publish, or the early
	// messages are counted as loss that never happened.
	time.Sleep(time.Second)

	sent, elapsed, errs := publish(ctx, cfg, w.index, pubFirst, pubs, t, t.topic)

	time.Sleep(settleDelay)

	merged, ok, err := w.gather(ctx, session, report.Partial{
		Worker:      w.index,
		Workers:     w.count,
		Clients:     pubs + subs,
		Subscribers: subs,
		Sent:        sent,
		Received:    collector.Received(),
		Errors:      errs,
		Duration:    elapsed,
		Latency:     collector.Latency(),
	})
	if err != nil || !ok {
		return err
	}

	return emit(cmd, t.result(cfg, w, merged))
}

// result is the report for the whole run.
func (t traffic) result(cfg load.Config, w workers, merged report.Merged) report.Result {
	return report.Result{
		Scenario: t.label(cfg.QoS),
		Broker:   cfg.Target(),
		Started:  time.Now().Add(-merged.Duration),
		Duration: merged.Duration,
		Workers:  merged.Workers,
		Clients:  merged.Clients,
		Sent:     merged.Sent,
		Received: merged.Received,
		Expected: merged.Expected,
		Errors:   merged.Errors,
		Latency:  merged.Latency.Summary(),
		Notes:    append([]string{t.note(merged)}, w.latencyNote(merged)...),
	}
}

// startSubscribers connects subscribers first .. first+n-1 and waits for
// every subscription to be acknowledged. Every delivery is counted; its
// latency is recorded only when accept trusts the clock that stamped it.
func startSubscribers(
	cfg load.Config,
	first, n int,
	topic string,
	collector *load.Collector,
	accept func(origin int) bool,
) ([]paho.Client, error) {
	clients := make([]paho.Client, 0, n)

	for i := first; i < first+n; i++ {
		c, err := load.Connect(cfg, fmt.Sprintf("%s-sub-%d", cfg.ClientPrefix, i))
		if err != nil {
			disconnectAll(clients)

			return nil, err
		}

		token := c.Subscribe(topic, cfg.QoS, func(_ paho.Client, m paho.Message) {
			d, ok := load.Decode(m.Payload(), time.Now())

			switch {
			case !ok:
			case accept(d.Origin):
				collector.Observe(d.Latency)
			default:
				collector.Count()
			}
		})
		if !token.WaitTimeout(cfg.Timeout) || token.Error() != nil {
			disconnectAll(clients)

			return nil, fmt.Errorf("%w: %s: %w", load.ErrSubscribe, topic, token.Error())
		}

		clients = append(clients, c)
	}

	return clients, nil
}

// publish runs publishers first .. first+n-1 against a fixed schedule.
func publish(
	ctx context.Context,
	cfg load.Config,
	worker, first, n int,
	t traffic,
	topic string,
) (int64, time.Duration, int64) {
	var (
		sent, errs atomic.Int64
		wg         sync.WaitGroup
	)

	start := time.Now()

	// A worker with no publisher of its own, which in fanout is every worker
	// but the first, still has subscribers receiving for the whole run. It
	// once returned at once and counted its deliveries three seconds in,
	// which reported most of a clean run as lost.
	if n == 0 {
		select {
		case <-time.After(t.duration):
		case <-ctx.Done():
		}
	}

	for i := first; i < first+n; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			c, err := load.Connect(cfg, fmt.Sprintf("%s-pub-%d", cfg.ClientPrefix, i))
			if err != nil {
				errs.Add(1)

				return
			}

			defer c.Disconnect(load.DisconnectQuiesce)

			load.Pace(ctx, t.rate, t.duration, func(int64) {
				token := c.Publish(topic, cfg.QoS, false, load.Payload(t.size, time.Now(), worker))
				if cfg.QoS > 0 && !token.WaitTimeout(cfg.Timeout) {
					errs.Add(1)

					return
				}

				sent.Add(1)
			})
		}(i)
	}

	wg.Wait()

	return sent.Load(), time.Since(start), errs.Load()
}

func disconnectAll(clients []paho.Client) {
	for _, c := range clients {
		c.Disconnect(load.DisconnectQuiesce)
	}
}
