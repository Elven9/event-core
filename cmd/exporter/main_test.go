package main

import (
	"io"
	"testing"
)

func TestNATSURLComesFromFlagThenEnvThenDefault(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		args []string
		env  string
		want string
	}{
		{name: "default", want: "nats://localhost:4222"},
		{name: "env overrides default", env: "nats://env:4222", want: "nats://env:4222"},
		{name: "flag wins over env", args: []string{"--nats-url", "nats://flag:4222"}, env: "nats://env:4222", want: "nats://flag:4222"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			getenv := func(key string) string {
				if key == "NATS_URL" {
					return tt.env
				}
				return ""
			}
			cfg, err := parseConfig(tt.args, getenv, io.Discard)
			if err != nil {
				t.Fatalf("parseConfig: %v", err)
			}
			if cfg.NATSURL != tt.want {
				t.Errorf("NATSURL = %q, want %q", cfg.NATSURL, tt.want)
			}
		})
	}
}

func TestListenAddressDefaultsToPort9108(t *testing.T) {
	t.Parallel()
	cfg, err := parseConfig(nil, func(string) string { return "" }, io.Discard)
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	if cfg.Listen != ":9108" {
		t.Errorf("Listen = %q, want :9108", cfg.Listen)
	}
}
