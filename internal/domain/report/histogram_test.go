package report_test

import (
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/mastmq/bench/internal/domain/report"
)

// exact is the nearest-rank percentile of raw samples, which the histogram
// has to approximate from above within its stated precision.
func exact(samples []time.Duration, p float64) time.Duration {
	sorted := slices.Clone(samples)
	slices.Sort(sorted)

	idx := max(int(math.Ceil(p*float64(len(sorted))))-1, 0)

	return sorted[idx]
}

// within checks the histogram's promise: never below the true value, and at
// most 1/128 above it.
func within(t *testing.T, name string, got, want time.Duration) {
	t.Helper()

	if got < want || float64(got-want) > float64(want)/128+1 {
		t.Errorf("%s: got %s, want %s within 0.8%% above", name, got, want)
	}
}

func samples(seed uint64, n int) []time.Duration {
	r := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // reproducible test data, not security

	out := make([]time.Duration, n)
	for i := range out {
		// A long-tailed shape like a broker's: mostly around a millisecond,
		// with a tail out to seconds.
		out[i] = time.Duration(math.Exp(r.NormFloat64()*1.5) * float64(time.Millisecond))
	}

	return out
}

func TestHistogramPercentilesAreCloseToExact(t *testing.T) {
	t.Parallel()

	data := samples(1, 50_000)
	h := report.NewHistogram()

	for _, d := range data {
		h.Record(d)
	}

	s := h.Summary()

	within(t, "p50", s.P50, exact(data, 0.50))
	within(t, "p95", s.P95, exact(data, 0.95))
	within(t, "p99", s.P99, exact(data, 0.99))

	if s.Min != slices.Min(data) || s.Max != slices.Max(data) {
		t.Errorf("min/max: got %s/%s, want %s/%s", s.Min, s.Max, slices.Min(data), slices.Max(data))
	}
}

func TestHistogramSmallValuesAreExact(t *testing.T) {
	t.Parallel()

	h := report.NewHistogram()
	for v := range 200 {
		h.Record(time.Duration(v))
	}

	if got := h.Percentile(0.5); got != 99 {
		t.Fatalf("p50 of 0..199ns: got %d, want 99", got)
	}
}

// TestMergedHistogramIsTheWholeRun is the reason the histogram exists: two
// workers with very different latency must merge into the distribution of
// all their deliveries together, which neither the mean nor the max of
// their separate percentiles is.
func TestMergedHistogramIsTheWholeRun(t *testing.T) {
	t.Parallel()

	fast := samples(2, 30_000)

	slow := samples(3, 10_000)
	for i := range slow {
		slow[i] *= 20
	}

	a, b := report.NewHistogram(), report.NewHistogram()
	for _, d := range fast {
		a.Record(d)
	}

	for _, d := range slow {
		b.Record(d)
	}

	a.Merge(b)

	all := slices.Concat(fast, slow)

	if a.Count() != uint64(len(all)) {
		t.Fatalf("count: got %d, want %d", a.Count(), len(all))
	}

	for _, p := range []float64{0.5, 0.95, 0.99} {
		within(t, "merged", a.Percentile(p), exact(all, p))
	}
}

func TestHistogramJSONRoundTrip(t *testing.T) {
	t.Parallel()

	h := report.NewHistogram()
	for _, d := range samples(4, 10_000) {
		h.Record(d)
	}

	raw, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}

	got := report.NewHistogram()
	if err := json.Unmarshal(raw, got); err != nil {
		t.Fatal(err)
	}

	if *got.Summary() != *h.Summary() || got.Count() != h.Count() {
		t.Fatalf("round trip: got %+v, want %+v", got.Summary(), h.Summary())
	}

	if err := json.Unmarshal([]byte(`{"buckets":[[99999,1]]}`), got); !errors.Is(err, report.ErrHistogram) {
		t.Fatalf("out-of-range bucket: got %v", err)
	}
}

func TestHistogramNegativeCountsAsZero(t *testing.T) {
	t.Parallel()

	h := report.NewHistogram()
	h.Record(-time.Millisecond)

	if h.Count() != 1 || h.Summary().Max != 0 {
		t.Fatalf("got count %d max %s", h.Count(), h.Summary().Max)
	}
}

func TestMergeExpectedCrossesWorkers(t *testing.T) {
	t.Parallel()

	// Worker 0 publishes and has 2 subscribers; worker 1 only has 3. Every
	// message reaches all 5, so expected is 100 x 5, not 100 x 2.
	parts := []report.Partial{
		{Worker: 1, Workers: 2, Clients: 3, Subscribers: 3, Received: 300, Duration: 2 * time.Second},
		{Worker: 0, Workers: 2, Clients: 3, Subscribers: 2, Sent: 100, Received: 200, Duration: time.Second},
	}

	m, err := report.Merge(parts)
	if err != nil {
		t.Fatal(err)
	}

	if m.Expected != 500 || m.Received != 500 || m.Clients != 6 || m.Duration != 2*time.Second {
		t.Fatalf("got %+v", m)
	}
}

func TestMergeRefusesAnIncompleteRun(t *testing.T) {
	t.Parallel()

	_, err := report.Merge([]report.Partial{{Worker: 0, Workers: 3}, {Worker: 2, Workers: 3}})
	if !errors.Is(err, report.ErrMissingShare) {
		t.Fatalf("missing worker 1: got %v", err)
	}

	_, err = report.Merge([]report.Partial{{Worker: 0, Workers: 2}, {Worker: 0, Workers: 2}})
	if !errors.Is(err, report.ErrPartialSet) {
		t.Fatalf("duplicate: got %v", err)
	}

	_, err = report.Merge([]report.Partial{{Worker: 0, Workers: 2}, {Worker: 1, Workers: 3}})
	if !errors.Is(err, report.ErrPartialSet) {
		t.Fatalf("disagreeing worker counts: got %v", err)
	}
}
