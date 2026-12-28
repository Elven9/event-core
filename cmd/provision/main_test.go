package main

import (
	"bytes"
	"strings"
	"testing"

	_ "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1" // registers the echo kind
	"github.com/Elven9/event-core/testkit"
)

// unreachableURL is a loopback port nothing listens on.
const unreachableURL = "nats://127.0.0.1:1"

func runProvision(t *testing.T, env map[string]string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = run(args, func(k string) string { return env[k] }, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestProvisionOnEmptyServerCreatesAndExitsZero(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())

	code, stdout, stderr := runProvision(t, nil, "--nats-url", srv.URL())

	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr: %s", code, stderr)
	}
	for _, want := range []string{"stream JOBS create", "stream JOB_EVENTS create", "consumer worker-default_echo create"} {
		if !strings.Contains(stdout, want+"\n") {
			t.Fatalf("stdout = %q, want line %q", stdout, want)
		}
	}
}

func TestProvisionSecondRunReportsUnchangedAndExitsZero(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	if code, _, stderr := runProvision(t, nil, "--nats-url", srv.URL()); code != 0 {
		t.Fatalf("first run exit code = %d, want 0; stderr: %s", code, stderr)
	}

	code, stdout, stderr := runProvision(t, nil, "--nats-url", srv.URL())

	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr: %s", code, stderr)
	}
	for _, want := range []string{"stream JOBS unchanged", "stream JOB_EVENTS unchanged", "consumer worker-default_echo unchanged"} {
		if !strings.Contains(stdout, want+"\n") {
			t.Fatalf("stdout = %q, want line %q", stdout, want)
		}
	}
}

func TestProvisionReportsJobEventsSubjectsUpdateOnOldServer(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	createOldJobEvents(t, srv.URL())

	code, stdout, stderr := runProvision(t, nil, "--nats-url", srv.URL())

	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr: %s", code, stderr)
	}
	if want := "stream JOB_EVENTS update Subjects"; !strings.Contains(stdout, want+"\n") {
		t.Fatalf("stdout = %q, want line %q", stdout, want)
	}
}

func TestProvisionUnreachableURLExitsTwo(t *testing.T) {
	t.Parallel()

	code, _, stderr := runProvision(t, nil, "--nats-url", unreachableURL, "--timeout", "2s")

	if code != 2 {
		t.Fatalf("exit code = %d, want 2; stderr: %s", code, stderr)
	}
}

func TestProvisionUsesNATSURLFromEnv(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())

	code, _, stderr := runProvision(t, map[string]string{"NATS_URL": srv.URL()})

	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr: %s", code, stderr)
	}
}

func TestProvisionURLFlagWinsOverEnv(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())

	code, _, stderr := runProvision(t, map[string]string{"NATS_URL": unreachableURL}, "--nats-url", srv.URL())

	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr: %s", code, stderr)
	}
}

func TestProvisionWarnsAboutUnknownStream(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	if code, _, stderr := runProvision(t, nil, "--nats-url", srv.URL()); code != 0 {
		t.Fatalf("first run exit code = %d, want 0; stderr: %s", code, stderr)
	}
	createStream(t, srv.URL(), "EXTRA")

	code, _, stderr := runProvision(t, nil, "--nats-url", srv.URL())

	if code != 0 || !strings.Contains(stderr, "warning: stream EXTRA") {
		t.Fatalf("exit code = %d, stderr = %q; want 0 and a warning about EXTRA", code, stderr)
	}
}

func TestProvisionDryRunOnEmptyServerExitsZero(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())

	code, stdout, stderr := runProvision(t, nil, "--nats-url", srv.URL(), "--dry-run")

	if code != 0 || !strings.Contains(stdout, "stream JOBS create\n") {
		t.Fatalf("exit code = %d, stdout = %q, stderr = %q; want 0 and JOBS create", code, stdout, stderr)
	}
	code, stdout, _ = runProvision(t, nil, "--nats-url", srv.URL(), "--dry-run")
	if code != 0 || !strings.Contains(stdout, "stream JOBS create\n") {
		t.Fatalf("second dry run: exit code = %d, stdout = %q; want JOBS still to be created", code, stdout)
	}
}

func TestProvisionPoolsFlagWinsOverEnv(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())

	code, stdout, stderr := runProvision(t, map[string]string{"EVENT_CORE_POOLS": "personal"},
		"--nats-url", srv.URL(), "--pools", "company")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr: %s", code, stderr)
	}
	for _, want := range []string{"consumer worker-company_echo create", "consumer worker-default_echo create"} {
		if !strings.Contains(stdout, want+"\n") {
			t.Fatalf("stdout = %q, want line %q", stdout, want)
		}
	}
	if strings.Contains(stdout, "worker-personal_") {
		t.Fatalf("stdout = %q, want no consumers of pool personal from the env", stdout)
	}
}

func TestProvisionUsesPoolsFromEnv(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())

	code, stdout, stderr := runProvision(t, map[string]string{"EVENT_CORE_POOLS": "company, personal"}, "--nats-url", srv.URL())

	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr: %s", code, stderr)
	}
	for _, want := range []string{"consumer worker-company_echo create", "consumer worker-personal_echo create", "consumer worker-default_echo create"} {
		if !strings.Contains(stdout, want+"\n") {
			t.Fatalf("stdout = %q, want line %q", stdout, want)
		}
	}
}

func TestProvisionInvalidPoolExitsOne(t *testing.T) {
	t.Parallel()

	code, _, stderr := runProvision(t, nil, "--nats-url", unreachableURL, "--pools", "Bad")

	if code != 1 || !strings.Contains(stderr, "Bad") {
		t.Fatalf("exit code = %d, stderr = %q; want 1 naming the pool Bad", code, stderr)
	}
}

func TestProvisionWarnsAboutConsumerOfUnlistedPool(t *testing.T) {
	t.Parallel()
	srv := testkit.RunServer(t, testkit.WithoutTopology())
	if code, _, stderr := runProvision(t, nil, "--nats-url", srv.URL(), "--pools", "company"); code != 0 {
		t.Fatalf("first run exit code = %d, want 0; stderr: %s", code, stderr)
	}

	code, _, stderr := runProvision(t, nil, "--nats-url", srv.URL())

	if code != 0 || !strings.Contains(stderr, "warning: consumer worker-company_echo") {
		t.Fatalf("exit code = %d, stderr = %q; want 0 and a warning about worker-company_echo", code, stderr)
	}
}
