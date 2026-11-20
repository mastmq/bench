package coord_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mastmq/bench/internal/domain/report"
	"github.com/mastmq/bench/internal/infra/coord"
	"github.com/mastmq/bench/internal/infra/load"
	mqtt "github.com/mastmq/mochi/v2"
	"github.com/mastmq/mochi/v2/hooks/auth"
	"github.com/mastmq/mochi/v2/listeners"
)

// broker starts an in-process MQTT broker. Coordination only needs a broker,
// any broker, which is the point of doing it over MQTT.
func broker(t *testing.T) load.Config {
	t.Helper()

	server := mqtt.New(&mqtt.Options{InlineClient: false, Logger: slog.New(slog.DiscardHandler)})
	if err := server.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatal(err)
	}

	tcp := listeners.NewTCP(listeners.Config{Type: "tcp", ID: "t", Address: "127.0.0.1:0"})
	if err := server.AddListener(tcp); err != nil {
		t.Fatal(err)
	}

	if err := server.Serve(); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = server.Close() })

	return load.Config{Broker: "tcp://" + tcp.Address(), ClientPrefix: t.Name(), QoS: 0, Timeout: 5 * time.Second}
}

func TestWorkersMeetAndMerge(t *testing.T) {
	cfg := broker(t)

	const workers = 3

	var (
		wg     sync.WaitGroup
		merged []report.Partial
		errs   = make([]error, workers)
	)

	// Worker 2 starts first and the coordinator last: announcements repeat,
	// so the order the pods come up in must not matter.
	for i := workers - 1; i >= 0; i-- {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			s, err := coord.Join(cfg, "meet", i, workers)
			if err != nil {
				errs[i] = err

				return
			}
			defer s.Close()

			if err := s.Rendezvous(t.Context(), 10*time.Second); err != nil {
				errs[i] = err

				return
			}

			h := report.NewHistogram()
			h.Record(time.Duration(i+1) * time.Millisecond)

			parts, err := s.Gather(t.Context(), report.Partial{
				Worker: i, Workers: workers, Sent: int64(10 * (i + 1)), Subscribers: 1, Latency: h,
			}, 10*time.Second)
			if err != nil {
				errs[i] = err

				return
			}

			if i == 0 {
				merged = parts
			}
		}(i)

		time.Sleep(200 * time.Millisecond)
	}

	wg.Wait()

	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}

	m, err := report.Merge(merged)
	if err != nil {
		t.Fatal(err)
	}

	if m.Sent != 60 || m.Latency.Count() != 3 || m.Latency.Summary().Max != 3*time.Millisecond {
		t.Fatalf("merged %+v, latency %+v", m, m.Latency.Summary())
	}
}

func TestCoordinatorRefusesAWorkerFromAnotherShape(t *testing.T) {
	cfg := broker(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// A worker told the run has 3 workers, against a coordinator told 2.
	stray, err := coord.Join(cfg, "shape", 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer stray.Close()

	go func() { _ = stray.Rendezvous(ctx, 10*time.Second) }()

	lead, err := coord.Join(cfg, "shape", 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer lead.Close()

	if err := lead.Rendezvous(t.Context(), 10*time.Second); !errors.Is(err, coord.ErrMismatch) {
		t.Fatalf("got %v, want a mismatch", err)
	}
}

func TestCoordinatorNamesTheMissingWorker(t *testing.T) {
	cfg := broker(t)

	lead, err := coord.Join(cfg, "alone", 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer lead.Close()

	err = lead.Rendezvous(t.Context(), time.Second)
	if !errors.Is(err, coord.ErrTimeout) || !strings.Contains(err.Error(), "missing 1") {
		t.Fatalf("got %v", err)
	}
}
