package report

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"time"
)

// Histogram is a log-linear latency histogram that can be merged.
//
// It replaced a slice of raw samples for two reasons. Several generator
// processes have to combine their latencies into one distribution, and the
// only correct way to do that is to add the underlying counts: averaging
// each process's p99, or taking the worst of them, gives a number that no
// run actually produced. Shipping raw samples between processes would be
// exact but is tens of megabytes for a minute at 100k deliveries a second.
// And that same slice was preallocated at subscribers x rate x duration
// entries, so a large fan-out run spent its memory on bookkeeping and was
// one of the reasons a single generator gave up before the broker did.
//
// Values below 2^histSubBits nanoseconds are counted exactly. Above that,
// every power of two is split into 2^(histSubBits-1) equal buckets, so a
// reported percentile is at most 1/128 (under 0.8%) above the true value.
// That is far finer than run-to-run noise on any broker measured so far.
type Histogram struct {
	counts []uint64
	total  uint64
	min    time.Duration
	max    time.Duration
}

const (
	// histSubBits sets the precision: the top histSubBits bits of a value
	// pick its bucket.
	histSubBits = 8
	histExact   = 1 << histSubBits       // values below this have their own bucket
	histHalf    = 1 << (histSubBits - 1) // buckets per power of two above that
	valueBits   = 64
	histBuckets = histExact + (valueBits-histSubBits)*histHalf
)

// ErrHistogram is returned when an encoded histogram cannot be decoded.
var ErrHistogram = errors.New("report: invalid histogram")

// NewHistogram returns an empty histogram.
func NewHistogram() *Histogram {
	return &Histogram{counts: make([]uint64, histBuckets), total: 0, min: 0, max: 0}
}

// bucketOf maps a non-negative value to its bucket.
func bucketOf(v uint64) int {
	if v < histExact {
		return int(v)
	}

	shift := bits.Len64(v) - histSubBits
	mantissa := v >> shift // in [histHalf, histExact)

	return histExact + (shift-1)*histHalf + int(mantissa-histHalf) //nolint:gosec // bounded by histBuckets
}

// upperOf returns the largest value that falls into bucket b, which is what a
// percentile reports: rounding up never makes a broker look faster than it
// was.
func upperOf(b int) uint64 {
	if b < histExact {
		return uint64(b) //nolint:gosec // b is a non-negative index
	}

	off := b - histExact
	shift := off/histHalf + 1
	mantissa := uint64(off%histHalf + histHalf)

	return (mantissa+1)<<shift - 1
}

// Record adds one observation. A negative latency can only come from two
// clocks that disagree; it is counted as zero rather than dropped, so the
// count still matches the deliveries it stands for.
func (h *Histogram) Record(d time.Duration) {
	d = max(d, 0)

	h.counts[bucketOf(uint64(d))]++

	if h.total == 0 || d < h.min {
		h.min = d
	}

	if d > h.max {
		h.max = d
	}

	h.total++
}

// Count returns how many observations the histogram holds.
func (h *Histogram) Count() uint64 { return h.total }

// Merge adds every observation in o to h.
func (h *Histogram) Merge(o *Histogram) {
	if o == nil || o.total == 0 {
		return
	}

	for i, c := range o.counts {
		h.counts[i] += c
	}

	if h.total == 0 || o.min < h.min {
		h.min = o.min
	}

	h.max = max(h.max, o.max)
	h.total += o.total
}

// Clone returns an independent copy.
func (h *Histogram) Clone() *Histogram {
	c := NewHistogram()
	c.Merge(h)

	return c
}

// Percentile returns the nearest-rank value at p, clamped to the observed
// minimum and maximum so the bucket width never reports a value no message
// had.
func (h *Histogram) Percentile(p float64) time.Duration {
	if h.total == 0 {
		return 0
	}

	rank := max(uint64(math.Ceil(p*float64(h.total))), 1)

	var seen uint64

	for b, c := range h.counts {
		seen += c
		if seen >= rank {
			v := time.Duration(upperOf(b)) //nolint:gosec // latencies are far below 2^63ns

			return min(max(v, h.min), h.max)
		}
	}

	return h.max
}

// Summary computes the reported percentiles, or nil when nothing was
// observed.
func (h *Histogram) Summary() *Latency {
	if h == nil || h.total == 0 {
		return nil
	}

	return &Latency{
		Min: h.min,
		P50: h.Percentile(p50),
		P95: h.Percentile(p95),
		P99: h.Percentile(p99),
		Max: h.max,
	}
}

// histogramWire is the encoded form: only non-empty buckets, as
// [index, count] pairs, because a latency distribution touches a few hundred
// of the seven thousand buckets.
type histogramWire struct {
	Min     time.Duration `json:"min_ns"`
	Max     time.Duration `json:"max_ns"`
	Buckets [][2]uint64   `json:"buckets"`
}

// MarshalJSON encodes the non-empty buckets.
func (h *Histogram) MarshalJSON() ([]byte, error) {
	w := histogramWire{Min: h.min, Max: h.max, Buckets: [][2]uint64{}}

	for i, c := range h.counts {
		if c > 0 {
			w.Buckets = append(w.Buckets, [2]uint64{uint64(i), c})
		}
	}

	out, err := json.Marshal(w)
	if err != nil {
		return nil, fmt.Errorf("report: encoding histogram: %w", err)
	}

	return out, nil
}

// UnmarshalJSON decodes what MarshalJSON wrote.
func (h *Histogram) UnmarshalJSON(data []byte) error {
	var w histogramWire

	if err := json.Unmarshal(data, &w); err != nil {
		return fmt.Errorf("%w: %w", ErrHistogram, err)
	}

	*h = *NewHistogram()

	for _, b := range w.Buckets {
		if b[0] >= histBuckets {
			return fmt.Errorf("%w: bucket %d out of range", ErrHistogram, b[0])
		}

		h.counts[b[0]] += b[1]
		h.total += b[1]
	}

	h.min, h.max = w.Min, w.Max

	return nil
}
