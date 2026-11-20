// Package load drives MQTT clients against a broker.
//
// Two decisions shape everything here.
//
// Publishing is paced against a fixed schedule rather than by sleeping
// between sends. Sleeping makes a slow broker look fast: the loop simply
// sends less, the measured latency stays low, and the number that matters —
// how far behind the intended rate the system fell — disappears. This is
// coordinated omission, and correcting for it is the difference between a
// benchmark and a reassurance.
//
// Latency is measured from a timestamp inside the payload, so it spans the
// whole path a message actually takes: publisher, broker, and subscriber.
// Measuring the publish call alone would time the local socket write.
package load

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/mastmq/bench/internal/domain/report"
)

// Config is what every scenario needs to reach the broker.
type Config struct {
	Broker string
	// SubBroker is where subscribers connect. Empty means Broker. Against a
	// cluster, a different node here is what makes a run cross the fabric.
	SubBroker string
	Username  string
	Password  string
	// ClientPrefix distinguishes this run's clients from anything else
	// connected, which matters when benchmarking a shared environment.
	ClientPrefix string
	QoS          byte
	Timeout      time.Duration
}

// Subscribers returns the config subscribers connect with.
func (c Config) Subscribers() Config {
	if c.SubBroker != "" {
		c.Broker = c.SubBroker
	}

	return c
}

// Target describes where a run's traffic went, for the report.
func (c Config) Target() string {
	if c.SubBroker == "" || c.SubBroker == c.Broker {
		return c.Broker
	}

	return c.Broker + " -> " + c.SubBroker
}

// DisconnectQuiesce is how long a client waits for in-flight work before
// closing. Short: a benchmark's clients have nothing worth draining.
const DisconnectQuiesce = 100

// The payload starts with the nanosecond send time and then the index of
// the worker that sent it, followed by filler.
const (
	timestampBytes = 8
	originBytes    = 2
	headerBytes    = timestampBytes + originBytes
)

// MaxWorkers is how many workers the payload's origin field can tell apart.
const MaxWorkers = math.MaxUint16 + 1

// Errors reported by this package.
var (
	// ErrConnect is returned when a client cannot reach the broker.
	ErrConnect = errors.New("load: connect failed")
	// ErrSubscribe is returned when a subscription is refused.
	ErrSubscribe = errors.New("load: subscribe failed")
)

// Connect opens one client.
//
//nolint:ireturn // paho.Client is an interface in the library, not a type.
func Connect(cfg Config, id string) (paho.Client, error) {
	opts := paho.NewClientOptions().
		AddBroker(cfg.Broker).
		SetClientID(id).
		SetUsername(cfg.Username).
		SetPassword(cfg.Password).
		SetConnectTimeout(cfg.Timeout).
		SetAutoReconnect(false).
		SetCleanSession(true)

	client := paho.NewClient(opts)

	token := client.Connect()
	if !token.WaitTimeout(cfg.Timeout) || token.Error() != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrConnect, id, token.Error())
	}

	return client, nil
}

// Payload builds a message of the requested size carrying the send time and
// the worker that sent it.
//
// The timestamp is in the payload rather than an MQTT 5 property so the same
// harness works against a v3.1.1 broker. The worker index is there because a
// latency is only as good as the agreement between the clock that stamped it
// and the clock that reads it, and with several generator processes on
// several hosts those are often not the same clock.
func Payload(size int, sent time.Time, worker int) []byte {
	if size < headerBytes {
		size = headerBytes
	}

	buf := make([]byte, size)
	binary.BigEndian.PutUint64(buf, uint64(sent.UnixNano()))
	binary.BigEndian.PutUint16(buf[timestampBytes:], uint16(worker)) //nolint:gosec // bounded by --workers

	return buf
}

// Delivery is what a subscriber can recover from one of our payloads.
type Delivery struct {
	Latency time.Duration
	// Origin is the index of the worker that published it.
	Origin int
}

// Decode recovers how long a payload took to arrive and who sent it. It
// returns false for anything too short to carry both, which is how traffic
// that is not ours is ignored.
func Decode(payload []byte, now time.Time) (Delivery, bool) {
	if len(payload) < headerBytes {
		return Delivery{Latency: 0, Origin: 0}, false
	}

	sent := int64(binary.BigEndian.Uint64(payload)) //nolint:gosec // round-trips our own value

	return Delivery{
		Latency: now.Sub(time.Unix(0, sent)),
		Origin:  int(binary.BigEndian.Uint16(payload[timestampBytes:])),
	}, true
}

// Collector counts deliveries from concurrent subscribers and keeps the
// latency of those it can trust.
type Collector struct {
	mu       sync.Mutex
	latency  *report.Histogram
	received atomic.Int64
}

// NewCollector returns an empty collector.
func NewCollector() *Collector {
	return &Collector{
		mu:       sync.Mutex{},
		latency:  report.NewHistogram(),
		received: atomic.Int64{},
	}
}

// Count records a delivery whose latency is not to be trusted: it counts
// towards what arrived but not towards how late.
func (c *Collector) Count() { c.received.Add(1) }

// Observe records a delivery and its latency.
func (c *Collector) Observe(latency time.Duration) {
	c.received.Add(1)

	c.mu.Lock()
	defer c.mu.Unlock()

	c.latency.Record(latency)
}

// Received returns how many deliveries were seen.
func (c *Collector) Received() int64 { return c.received.Load() }

// Latency returns a copy of the latency histogram.
func (c *Collector) Latency() *report.Histogram {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.latency.Clone()
}

// Pace calls send on a fixed schedule for the given duration and reports how
// many sends were issued.
//
// It does not sleep for the interval after each send; it sleeps until the
// next scheduled instant. If the broker slows down, the schedule does not,
// and the backlog shows up in latency instead of quietly reducing the rate.
func Pace(ctx context.Context, rate int, duration time.Duration, send func(seq int64)) int64 {
	if rate <= 0 {
		return 0
	}

	interval := time.Second / time.Duration(rate)
	deadline := time.Now().Add(duration)

	var seq int64

	next := time.Now()

	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return seq
		default:
		}

		send(seq)
		seq++

		next = next.Add(interval)

		if wait := time.Until(next); wait > 0 {
			time.Sleep(wait)
		}
	}

	return seq
}
