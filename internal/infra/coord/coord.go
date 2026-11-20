// Package coord lines up several generator processes into one run, using the
// broker under test as the only channel between them.
//
// One process cannot drive a broker past what that process can do, and the
// first results from this harness hit that well before the broker did. The
// fix is several processes, each owning a share of the clients, and that
// needs two things: they have to start publishing together, and somebody
// has to add up what they saw.
//
// Both go over MQTT on the broker being measured, so a coordinated run needs
// nothing the benchmark did not already need: no headless Service, no
// shared volume, no extra pod. The traffic is a handful of small messages at
// the start and end, outside the measured window.
//
// Worker 0 is the coordinator. Every other worker announces it is ready, with
// its subscribers already connected, and repeats that until the coordinator
// says go; repeating rather than retaining is what lets the workers start in
// any order on a broker that may not keep retained messages. At the end the
// workers send their partial results, again repeating until the coordinator
// confirms, and the coordinator merges them.
package coord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/mastmq/bench/internal/domain/report"
	"github.com/mastmq/bench/internal/infra/load"
)

// TopicRoot is where every run's control topics live, under the run id.
const TopicRoot = "bench/control"

// The control topics, under the run's root.
const (
	kindReady  = "ready"
	kindGo     = "go"
	kindResult = "result"
	kindDone   = "done"
)

// repeatEvery is how often a worker repeats a message the coordinator has
// not confirmed yet.
const repeatEvery = 500 * time.Millisecond

// Errors reported by this package.
var (
	ErrTimeout  = errors.New("coord: timed out waiting for the other workers")
	ErrMismatch = errors.New("coord: workers disagree about the run")
	ErrPublish  = errors.New("coord: publish failed")
)

// Session is one worker's connection to the run's control topics.
type Session struct {
	client  paho.Client
	qos     byte
	timeout time.Duration
	root    string
	index   int
	workers int

	mu       sync.Mutex
	ready    map[int]bool
	results  map[int]report.Partial
	problems []error
	changed  chan struct{} // closed and replaced whenever anything arrives

	started   chan struct{}
	done      chan struct{}
	startOnce sync.Once
	doneOnce  sync.Once
}

// announce is what a worker says when it is ready: who it is and how big it
// thinks the run is, so a worker started with the wrong --workers stops the
// run instead of skewing it.
type announce struct {
	Worker  int `json:"worker"`
	Workers int `json:"workers"`
}

// Join connects worker index of workers to the control topics of run.
//
// cfg is the publishers' config: control traffic goes to --broker.
func Join(cfg load.Config, run string, index, workers int) (*Session, error) {
	client, err := load.Connect(cfg, fmt.Sprintf("%s-ctl-%d", cfg.ClientPrefix, index))
	if err != nil {
		return nil, err
	}

	s := &Session{
		client:    client,
		qos:       1,
		timeout:   cfg.Timeout,
		root:      TopicRoot + "/" + run,
		index:     index,
		workers:   workers,
		mu:        sync.Mutex{},
		ready:     map[int]bool{},
		results:   map[int]report.Partial{},
		problems:  nil,
		changed:   make(chan struct{}),
		started:   make(chan struct{}),
		done:      make(chan struct{}),
		startOnce: sync.Once{},
		doneOnce:  sync.Once{},
	}

	token := client.Subscribe(s.root+"/#", s.qos, s.handle)
	if !token.WaitTimeout(cfg.Timeout) || token.Error() != nil {
		client.Disconnect(load.DisconnectQuiesce)

		return nil, fmt.Errorf("%w: %s: %w", load.ErrSubscribe, s.root, token.Error())
	}

	return s, nil
}

// Close disconnects the control client.
func (s *Session) Close() { s.client.Disconnect(load.DisconnectQuiesce) }

// Coordinator reports whether this worker merges the results.
func (s *Session) Coordinator() bool { return s.index == 0 }

// Rendezvous returns once every worker is ready, at about the same instant
// on all of them. Call it after this worker's subscribers are connected, so
// the coordinator's go means every subscriber in the run is listening.
func (s *Session) Rendezvous(ctx context.Context, wait time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()

	if err := s.signalReady(ctx); err != nil {
		return err
	}

	// The coordinator waits for its own go too, so every worker starts on
	// the same broker delivery rather than the coordinator a round trip
	// early.
	select {
	case <-s.started:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w: no go from the coordinator", ErrTimeout)
	}
}

// Gather hands this worker's partial result to the coordinator. On the
// coordinator it returns every worker's partial, its own included; on the
// others it returns nil once the coordinator has confirmed.
func (s *Session) Gather(ctx context.Context, own report.Partial, wait time.Duration) ([]report.Partial, error) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()

	if !s.Coordinator() {
		msg, err := json.Marshal(own)
		if err != nil {
			return nil, fmt.Errorf("coord: encoding result: %w", err)
		}

		return nil, s.repeat(ctx, kindResult+"/"+strconv.Itoa(s.index), msg, s.done)
	}

	if err := s.await(ctx, kindResult, func() int { return len(s.results) }); err != nil {
		return nil, err
	}

	if err := s.publish(kindDone, nil); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	parts := []report.Partial{own}
	for w := 1; w < s.workers; w++ {
		parts = append(parts, s.results[w])
	}

	return parts, nil
}

// signalReady is the coordinator saying go once everyone is ready, or
// another worker saying it is ready until it hears go.
func (s *Session) signalReady(ctx context.Context) error {
	if s.Coordinator() {
		if err := s.await(ctx, kindReady, func() int { return len(s.ready) }); err != nil {
			return err
		}

		return s.publish(kindGo, nil)
	}

	msg, err := json.Marshal(announce{Worker: s.index, Workers: s.workers})
	if err != nil {
		return fmt.Errorf("coord: encoding announcement: %w", err)
	}

	return s.repeat(ctx, kindReady+"/"+strconv.Itoa(s.index), msg, s.started)
}

// await blocks the coordinator until count reaches the other workers, a
// worker reports something inconsistent, or ctx ends.
func (s *Session) await(ctx context.Context, what string, count func() int) error {
	for {
		s.mu.Lock()
		n, changed := count(), s.changed
		problem := errors.Join(s.problems...)
		s.mu.Unlock()

		if problem != nil {
			return problem
		}

		if n >= s.workers-1 {
			return nil
		}

		select {
		case <-changed:
		case <-ctx.Done():
			return fmt.Errorf("%w: %d of %d workers sent %s: %s",
				ErrTimeout, n, s.workers-1, what, s.missing(what))
		}
	}
}

// missing names the workers the coordinator has not heard from, which is
// the first thing anyone debugging a stuck run needs.
func (s *Session) missing(what string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	var out []string

	for w := 1; w < s.workers; w++ {
		_, gotResult := s.results[w]
		if (what == kindReady && !s.ready[w]) || (what == kindResult && !gotResult) {
			out = append(out, strconv.Itoa(w))
		}
	}

	return "missing " + strings.Join(out, ", ")
}

// repeat publishes payload until the coordinator confirms by closing
// until, or ctx ends.
func (s *Session) repeat(ctx context.Context, suffix string, payload []byte, until <-chan struct{}) error {
	tick := time.NewTicker(repeatEvery)
	defer tick.Stop()

	for {
		if err := s.publish(suffix, payload); err != nil {
			return err
		}

		select {
		case <-until:
			return nil
		case <-tick.C:
		case <-ctx.Done():
			return fmt.Errorf("%w: the coordinator never confirmed %s", ErrTimeout, suffix)
		}
	}
}

func (s *Session) handle(_ paho.Client, m paho.Message) {
	kind, arg, _ := strings.Cut(strings.TrimPrefix(m.Topic(), s.root+"/"), "/")

	switch kind {
	case kindGo:
		s.startOnce.Do(func() { close(s.started) })
	case kindDone:
		s.doneOnce.Do(func() { close(s.done) })
	case kindReady, kindResult:
		if s.Coordinator() {
			s.record(kind, arg, m.Payload())
		}
	}
}

// record keeps a worker's announcement or result, for the coordinator.
func (s *Session) record(kind, arg string, payload []byte) {
	worker, err := strconv.Atoi(arg)
	if err != nil {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch kind {
	case kindReady:
		var a announce
		if err := json.Unmarshal(payload, &a); err != nil || a.Workers != s.workers || a.Worker != worker {
			s.problems = append(s.problems, fmt.Errorf("%w: worker %s announced %q, this run has %d workers",
				ErrMismatch, arg, payload, s.workers))
		} else {
			s.ready[worker] = true
		}
	case kindResult:
		var p report.Partial
		if err := json.Unmarshal(payload, &p); err != nil {
			s.problems = append(s.problems, fmt.Errorf("%w: worker %s sent an unreadable result: %w",
				ErrMismatch, arg, err))
		} else {
			s.results[worker] = p
		}
	}

	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *Session) publish(suffix string, payload []byte) error {
	token := s.client.Publish(s.root+"/"+suffix, s.qos, false, payload)
	if !token.WaitTimeout(s.timeout) || token.Error() != nil {
		return fmt.Errorf("%w: %s/%s: %w", ErrPublish, s.root, suffix, token.Error())
	}

	return nil
}
