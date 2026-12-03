package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestExposition(t *testing.T) {
	r := NewRegistry()
	r.Result("ok")
	r.Result("ok")
	r.Result("duplicate")
	r.Observe(30 * time.Millisecond)
	r.Observe(3 * time.Second)
	r.InFlight(2)

	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()

	for _, want := range []string{
		`extractor_events_total{result="duplicate"} 1`,
		`extractor_events_total{result="ok"} 2`,
		`extractor_processing_seconds_bucket{le="0.05"} 1`,
		`extractor_processing_seconds_bucket{le="5"} 2`,
		`extractor_processing_seconds_bucket{le="+Inf"} 2`,
		`extractor_processing_seconds_count 2`,
		`extractor_in_flight 2`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
}
