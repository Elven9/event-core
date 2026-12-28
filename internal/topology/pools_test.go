package topology_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/Elven9/event-core/internal/topology"
)

func TestPoolsAddsDefaultAndSorts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		names []string
		want  []string
	}{
		{"nil", nil, []string{"default"}},
		{"default listed", []string{"company", "default"}, []string{"company", "default"}},
		{"unsorted", []string{"personal", "company"}, []string{"company", "default", "personal"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := topology.Pools(tt.names)
			if err != nil {
				t.Fatalf("Pools(%q) error = %v", tt.names, err)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("Pools(%q) = %q, want %q", tt.names, got, tt.want)
			}
		})
	}
}

func TestPoolsInvalidOrDuplicateFailsWithErrInvalidPool(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		names []string
		pool  string
	}{
		{"duplicate", []string{"a", "a"}, "a"},
		{"uppercase", []string{"A"}, "A"},
		{"empty", []string{""}, `""`},
		{"too long", []string{strings.Repeat("a", 33)}, strings.Repeat("a", 33)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := topology.Pools(tt.names)
			if !errors.Is(err, topology.ErrInvalidPool) || !strings.Contains(err.Error(), tt.pool) {
				t.Fatalf("Pools(%q) error = %v, want ErrInvalidPool naming %s", tt.names, err, tt.pool)
			}
		})
	}
}

func TestConsumersArePerPoolAndKindSortedByPoolThenKind(t *testing.T) {
	t.Parallel()

	consumers := topology.Consumers([]string{"company", "default"})

	var names []string
	for _, c := range consumers {
		names = append(names, c.Durable)
		pool, kind, _ := strings.Cut(strings.TrimPrefix(c.Durable, "worker-"), "_")
		if want := "job.run." + pool + "." + kind; c.FilterSubject != want {
			t.Fatalf("consumer %s filter = %q, want %q", c.Durable, c.FilterSubject, want)
		}
	}
	if !slices.IsSorted(names) {
		t.Fatalf("consumer names = %v, want sorted by pool, then kind", names)
	}
	if !slices.Contains(names, "worker-company_echo") || !slices.Contains(names, "worker-default_echo") {
		t.Fatalf("consumer names = %v, want worker-company_echo and worker-default_echo", names)
	}
	if len(names)%2 != 0 {
		t.Fatalf("consumer names = %v, want the same kinds in both pools", names)
	}
}
