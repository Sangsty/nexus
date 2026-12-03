// Package metrics is a tiny, dependency-free Prometheus text-format exporter.
// It covers exactly what the extractor needs: labelled counters, one histogram, one gauge.
package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Buckets in seconds, covering fast text files up to slow multi-hundred-page PDFs.
var defaultBuckets = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

type Registry struct {
	mu       sync.Mutex
	results  map[string]uint64 // extractor_events_total{result=...}
	buckets  []float64
	counts   []uint64 // cumulative counts per bucket
	sum      float64
	total    uint64
	inFlight atomic.Int64
}

func NewRegistry() *Registry {
	return &Registry{
		results: map[string]uint64{},
		buckets: defaultBuckets,
		counts:  make([]uint64, len(defaultBuckets)),
	}
}

// Result counts one handled event by outcome: ok, duplicate, dead_lettered, skipped, error.
func (r *Registry) Result(result string) {
	r.mu.Lock()
	r.results[result]++
	r.mu.Unlock()
}

// Observe records how long one extraction took.
func (r *Registry) Observe(d time.Duration) {
	s := d.Seconds()
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, b := range r.buckets {
		if s <= b {
			r.counts[i]++
		}
	}
	r.sum += s
	r.total++
}

func (r *Registry) InFlight(delta int64) { r.inFlight.Add(delta) }

// Count returns the counter value for a result (used in tests).
func (r *Registry) Count(result string) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.results[result]
}

func (r *Registry) WriteText(sb *strings.Builder) {
	r.mu.Lock()
	defer r.mu.Unlock()

	sb.WriteString("# HELP extractor_events_total Events handled by outcome.\n")
	sb.WriteString("# TYPE extractor_events_total counter\n")
	keys := make([]string, 0, len(r.results))
	for k := range r.results {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(sb, "extractor_events_total{result=%q} %d\n", k, r.results[k])
	}

	sb.WriteString("# HELP extractor_processing_seconds Time to download, extract, chunk and store one document.\n")
	sb.WriteString("# TYPE extractor_processing_seconds histogram\n")
	for i, b := range r.buckets {
		fmt.Fprintf(sb, "extractor_processing_seconds_bucket{le=\"%g\"} %d\n", b, r.counts[i])
	}
	fmt.Fprintf(sb, "extractor_processing_seconds_bucket{le=\"+Inf\"} %d\n", r.total)
	fmt.Fprintf(sb, "extractor_processing_seconds_sum %g\n", r.sum)
	fmt.Fprintf(sb, "extractor_processing_seconds_count %d\n", r.total)

	sb.WriteString("# HELP extractor_in_flight Events currently being processed.\n")
	sb.WriteString("# TYPE extractor_in_flight gauge\n")
	fmt.Fprintf(sb, "extractor_in_flight %d\n", r.inFlight.Load())
}

func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var sb strings.Builder
		r.WriteText(&sb)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(sb.String()))
	})
}
