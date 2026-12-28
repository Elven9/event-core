package exporter_test

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Elven9/event-core/client"
	eventcoretestv1 "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1"
	"github.com/Elven9/event-core/testkit"
)

// clientName is the Config.Name of the test client, so the Ec-Source of
// everything it publishes.
const clientName = "e2e-client"

func TestExporterCountsJobsFinishedThroughClient(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t)
	e := newExporter()
	nc := connect(t, srv.URL())
	if err := e.Start(nc); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// The subscription must reach the server before anything is pushed.
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	metrics := httptest.NewServer(e.Handler())
	t.Cleanup(metrics.Close)

	ctx := t.Context()
	conn, err := client.Connect(ctx, client.Config{
		URL:    srv.URL(),
		Name:   clientName,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	// The payload text tells the worker how to finish the job. "retry"
	// is retried once and then done, so it runs twice.
	for _, text := range []string{"done", "retry", "permanent", "review"} {
		if _, err := client.Push(ctx, conn, &eventcoretestv1.EchoJob{Text: text}); err != nil {
			t.Fatalf("Push(%s) error = %v", text, err)
		}
	}
	deliveries, err := client.Subscribe[*eventcoretestv1.EchoJob](ctx, conn)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	go func() {
		for d := range deliveries {
			var err error
			switch {
			case d.Job.Payload.GetText() == "permanent":
				err = d.Fail(client.Permanent(errors.New("bad input")))
			case d.Job.Payload.GetText() == "review":
				err = d.RequestReview()
			case d.Job.Payload.GetText() == "retry" && d.Job.Attempt == 1:
				err = d.Fail(client.Retry(errors.New("busy"), 50*time.Millisecond))
			default:
				err = d.Done()
			}
			if err != nil {
				t.Errorf("finishing job %q attempt %d: %v", d.Job.Payload.GetText(), d.Job.Attempt, err)
			}
		}
	}()

	want := []string{
		`eventcore_events_total{source="e2e-client",type="eventcore.v1.Job"} 4`,
		`eventcore_events_total{source="e2e-client",type="eventcore.v1.JobStarted"} 5`,
		`eventcore_events_total{source="e2e-client",type="eventcore.v1.JobCompleted"} 2`,
		`eventcore_events_total{source="e2e-client",type="eventcore.v1.JobReviewRequested"} 1`,
		`eventcore_events_total{source="e2e-client",type="eventcore.v1.JobFailed"} 2`,
		`eventcore_jobs_total{kind="echo",outcome="started"} 5`,
		`eventcore_jobs_total{kind="echo",outcome="completed"} 2`,
		`eventcore_jobs_total{kind="echo",outcome="review_requested"} 1`,
		`eventcore_jobs_total{kind="echo",outcome="retry"} 1`,
		`eventcore_jobs_total{kind="echo",outcome="failed"} 1`,
		`eventcore_job_duration_seconds_count{kind="echo",outcome="completed"} 2`,
		`eventcore_job_duration_seconds_count{kind="echo",outcome="review_requested"} 1`,
		`eventcore_job_duration_seconds_count{kind="echo",outcome="retry"} 1`,
		`eventcore_job_duration_seconds_count{kind="echo",outcome="failed"} 1`,
	}
	var got map[string]float64
	deadline := time.Now().Add(testTimeout)
	for {
		// The job metrics are matched summed over their pools, so this
		// test holds whichever pool the client puts on lifecycle events.
		got = sumOverLabel(scrape(t, metrics.URL), "pool")
		if missing := mismatches(t, got, want); len(missing) == 0 {
			return
		} else if time.Now().After(deadline) {
			t.Fatalf("/metrics after %s: want %s", testTimeout, strings.Join(missing, "; "))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// scrape fetches /metrics and returns its samples by series, written as
// in the text format, e.g. name{label="value"}.
func scrape(t *testing.T, base string) map[string]float64 {
	t.Helper()
	resp, err := http.Get(base + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	samples := map[string]float64{}
	for line := range strings.Lines(string(body)) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			t.Fatalf("parse /metrics line %q: %v", line, err)
		}
		samples[line[:i]] = v
	}
	return samples
}

// sumOverLabel returns samples with the label dropped from every series
// that has it, summing the series that differ only in that label.
func sumOverLabel(samples map[string]float64, label string) map[string]float64 {
	re := regexp.MustCompile(`(,?)` + regexp.QuoteMeta(label) + `="(?:[^"\\]|\\.)*"(,?)`)
	out := make(map[string]float64, len(samples))
	for series, v := range samples {
		series = re.ReplaceAllStringFunc(series, func(m string) string {
			// Keep one comma only when the label sat between two others.
			if strings.HasPrefix(m, ",") && strings.HasSuffix(m, ",") {
				return ","
			}
			return ""
		})
		series = strings.Replace(series, "{}", "", 1)
		out[series] += v
	}
	return out
}

// mismatches returns the "series value" lines of want that got doesn't
// match, each with the value got has.
func mismatches(t *testing.T, got map[string]float64, want []string) []string {
	t.Helper()
	var out []string
	for _, w := range want {
		i := strings.LastIndexByte(w, ' ')
		v, err := strconv.ParseFloat(w[i+1:], 64)
		if err != nil {
			t.Fatalf("bad want line %q: %v", w, err)
		}
		if g, ok := got[w[:i]]; !ok || g != v {
			out = append(out, w+" (got "+strconv.FormatFloat(g, 'g', -1, 64)+")")
		}
	}
	return out
}
