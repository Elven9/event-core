package topology

import (
	"errors"
	"strings"
	"testing"

	"github.com/Elven9/event-core/internal/bus"
	_ "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1" // registers the echo kind
)

func TestCurrentSchemaValidates(t *testing.T) {
	t.Parallel()
	if err := Validate([]string{"company", "default"}); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
}

func TestValidateInvalidPoolFails(t *testing.T) {
	t.Parallel()
	for _, pools := range [][]string{{"Bad"}, {"default", "default"}} {
		if err := Validate(pools); !errors.Is(err, ErrInvalidPool) {
			t.Fatalf("Validate(%q) error = %v, want ErrInvalidPool", pools, err)
		}
	}
}

func TestValidateRouteNotCoveredByItsStreamFails(t *testing.T) {
	t.Parallel()
	routes := []bus.Route{{Type: "test.v1.Odd", Subject: "job.odd.{kind}", Stream: "JOBS"}}
	err := validate(routes, Streams(), nil)
	if !errors.Is(err, ErrUncoveredRoute) || !strings.Contains(err.Error(), "test.v1.Odd") {
		t.Fatalf("validate() error = %v, want ErrUncoveredRoute naming the route", err)
	}
}

func TestValidateRouteToUndefinedStreamFails(t *testing.T) {
	t.Parallel()
	routes := []bus.Route{{Type: "test.v1.Odd", Subject: "odd.{kind}", Stream: "ODD"}}
	err := validate(routes, Streams(), nil)
	if !errors.Is(err, ErrUncoveredRoute) || !strings.Contains(err.Error(), "ODD") {
		t.Fatalf("validate() error = %v, want ErrUncoveredRoute naming the stream", err)
	}
}

func TestValidateUnstoredRouteNeedsNoStream(t *testing.T) {
	t.Parallel()
	routes := []bus.Route{{Type: "test.v1.Plain", Subject: "plain.{kind}"}}
	if err := validate(routes, Streams(), nil); err != nil {
		t.Fatalf("validate() error = %v, want nil", err)
	}
}

func TestValidateDuplicateKindFails(t *testing.T) {
	t.Parallel()
	kinds := []bus.JobKind{
		{Kind: "echo", PayloadType: "a.v1.Echo", MaxAttempts: 5},
		{Kind: "echo", PayloadType: "b.v1.Echo", MaxAttempts: 5},
	}
	if err := validate(nil, Streams(), kinds); !errors.Is(err, ErrInvalidKind) {
		t.Fatalf("validate() error = %v, want ErrInvalidKind", err)
	}
}

func TestValidateInvalidKindFails(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"", "Echo", "_echo", "a.b", "*", strings.Repeat("a", 64)} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			kinds := []bus.JobKind{{Kind: kind, PayloadType: "a.v1.Bad", MaxAttempts: 5}}
			if err := validate(nil, Streams(), kinds); !errors.Is(err, ErrInvalidKind) {
				t.Fatalf("validate() error = %v, want ErrInvalidKind", err)
			}
		})
	}
}

func TestCoversFollowsNATSWildcardRules(t *testing.T) {
	t.Parallel()
	tests := []struct {
		filter, subject string
		want            bool
	}{
		{"job.run.>", "job.run.*", true},
		{"job.run.>", "job.run.echo.x", true},
		{"job.run.>", "job.run", false},
		{"job.run.>", "job.started.*", false},
		{"job.*.echo", "job.run.echo", true},
		{"job.*.echo", "job.*.echo", true},
		{"job.run.echo", "job.run.*", false},
		{"job.run.*", "job.run.*", true},
		{"job.run.*", "job.run.*.x", false},
		{"job.run.*", "job.run.>", false},
		{"job.run", "job.run.echo", false},
		{">", "a.b.c", true},
	}
	for _, tt := range tests {
		t.Run(tt.filter+" "+tt.subject, func(t *testing.T) {
			t.Parallel()
			if got := covers(tt.filter, tt.subject); got != tt.want {
				t.Fatalf("covers(%q, %q) = %v, want %v", tt.filter, tt.subject, got, tt.want)
			}
		})
	}
}
