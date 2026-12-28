package client_test

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Elven9/event-core/client"
	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	"github.com/Elven9/event-core/testkit"
)

func TestCodeImplementationJobPiAgentOptionsArriveUnchanged(t *testing.T) {
	t.Parallel()
	want := &eventcorev1.CodeImplementationJob{
		WorkingDirectory: "/work",
		PlanPath:         "/work/plan.md",
		PiAgent: &eventcorev1.PiAgentOptions{
			Scenario: "code-writer",
			Project:  "event-core",
			Prompt:   "/prompt implement the plan",
		},
	}

	got := pushAndReceive(t, want)

	if !proto.Equal(got, want) {
		t.Fatalf("payload = %v, want %v", got, want)
	}
}

func TestResearchJobPiAgentOptionsArriveUnchanged(t *testing.T) {
	t.Parallel()
	want := &eventcorev1.ResearchJob{
		Type:             eventcorev1.ResearchType_RESEARCH_TYPE_GITHUB_REPO,
		WorkingDirectory: "/work",
		Url:              "https://github.com/Elven9/event-core",
		PiAgent: &eventcorev1.PiAgentOptions{
			Scenario: "researcher",
			Project:  "research",
			Prompt:   "/prompt study the repository",
		},
	}

	got := pushAndReceive(t, want)

	if !proto.Equal(got, want) {
		t.Fatalf("payload = %v, want %v", got, want)
	}
}

func TestPiAgentPromptOf16KiBArrivesUnchanged(t *testing.T) {
	t.Parallel()
	prompt := strings.Repeat("p", 16384)
	want := &eventcorev1.CodeImplementationJob{
		WorkingDirectory: "/work",
		PlanPath:         "/work/plan.md",
		PiAgent:          &eventcorev1.PiAgentOptions{Prompt: prompt},
	}

	got := pushAndReceive(t, want)

	if p := got.GetPiAgent().GetPrompt(); p != prompt {
		t.Fatalf("prompt length = %d, want %d bytes unchanged", len(p), len(prompt))
	}
}

// pushAndReceive pushes payload to a fresh server, receives it as a
// subscriber, finishes the delivery with Done and returns its payload.
func pushAndReceive[T proto.Message](t *testing.T, payload T) T {
	t.Helper()
	srv := testkit.RunServer(t)
	conn := connect(t, srv)
	if _, err := client.Push(ctxTimeout(t), conn, payload); err != nil {
		t.Fatalf("Push() error = %v", err)
	}
	ch, err := client.Subscribe[T](t.Context(), conn)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	var d *client.Delivery[T]
	select {
	case d = <-ch:
	case <-time.After(testTimeout):
		t.Fatalf("no delivery after %s", testTimeout)
	}
	if err := d.Done(); err != nil {
		t.Fatalf("Done() error = %v", err)
	}
	return d.Job.Payload
}
