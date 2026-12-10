package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestParseConfig(t *testing.T) {
	tests := []struct {
		name      string
		arguments []string
		wantError bool
	}{
		{name: "default configuration", arguments: nil},
		{name: "guarded scheduler", arguments: []string{"-scheduler", "capacity-fit-guarded", "-max-bypasses", "3"}},
		{name: "negative read timeout", arguments: []string{"-read-timeout", "-1s"}, wantError: true},
		{name: "unknown scheduler", arguments: []string{"-scheduler", "unknown"}, wantError: true},
		{name: "guard without bypasses", arguments: []string{"-scheduler", "capacity-fit-guarded"}, wantError: true},
		{name: "bypasses without guard", arguments: []string{"-max-bypasses", "2"}, wantError: true},
		{name: "invalid concurrency", arguments: []string{"-concurrency", "0"}, wantError: true},
		{name: "invalid duration", arguments: []string{"-duration", "0s"}, wantError: true},
		{name: "unexpected positional argument", arguments: []string{"unexpected"}, wantError: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config, err := parseConfig(test.arguments)
			if test.wantError {
				if err == nil {
					t.Fatal("parseConfig() error = nil; want an error")
				}

				return
			}

			if err != nil {
				t.Fatalf("parseConfig() = %v; want valid configuration", err)
			}

			if config.transport.ReadTimeout != 0 {
				t.Fatalf("ReadTimeout = %s; want disabled (0)", config.transport.ReadTimeout)
			}
		})
	}
}

func TestServeClosesOnContextCancellation(t *testing.T) {
	config, err := parseConfig([]string{"-addr", "127.0.0.1:0", "-duration", "10ms"})
	if err != nil {
		t.Fatalf("parseConfig() = %v; want nil", err)
	}

	serverContext, cancelServer := context.WithCancel(context.Background())
	cancelServer()

	var output bytes.Buffer
	serveError := serve(serverContext, config, &output)
	if serveError != nil && !errors.Is(serveError, context.Canceled) {
		t.Fatalf("serve() = %v; want nil or context cancellation", serveError)
	}

	if !strings.Contains(output.String(), "Pondus stream TCP listening on") {
		t.Fatalf("serve() output = %q; want listening announcement", output.String())
	}
}

func TestParseConfigMaxInFlight(t *testing.T) {
	config, err := parseConfig([]string{"-max-inflight=7"})
	if err != nil {
		t.Fatalf("parseConfig() error = %v, want nil", err)
	}

	if config.transport.MaxInFlight != 7 {
		t.Fatalf("MaxInFlight = %d, want 7", config.transport.MaxInFlight)
	}
}

func TestParseConfigRejectsNegativeMaxInFlight(t *testing.T) {
	_, err := parseConfig([]string{"-max-inflight=-1"})
	if err == nil {
		t.Fatal("parseConfig() error = nil, want invalid transport configuration")
	}
}

func TestParseConfigOwnerQuotasAndIdleTimeout(t *testing.T) {
	configuration, err := parseConfig([]string{
		"-max-owner-active=2",
		"-max-owner-pending=3",
		"-idle-timeout=750ms",
	})
	if err != nil {
		t.Fatalf("parseConfig() = %v, want nil", err)
	}

	if configuration.ownerLimits.MaxActive != 2 || configuration.ownerLimits.MaxPending != 3 {
		t.Fatalf("owner limits = %+v, want MaxActive=2 MaxPending=3", configuration.ownerLimits)
	}
	if configuration.transport.IdleTimeout != 750*time.Millisecond {
		t.Fatalf("IdleTimeout = %s, want 750ms", configuration.transport.IdleTimeout)
	}
}

func TestParseConfigOwnerQuotasAndIdleTimeoutDefaultDisabled(t *testing.T) {
	configuration, err := parseConfig(nil)
	if err != nil {
		t.Fatalf("parseConfig(nil) = %v, want nil", err)
	}
	if configuration.ownerLimits.MaxActive != 0 || configuration.ownerLimits.MaxPending != 0 || configuration.transport.IdleTimeout != 0 {
		t.Fatalf("defaults = (owner=%+v, idle=%s), want zero limits", configuration.ownerLimits, configuration.transport.IdleTimeout)
	}
}

func TestParseConfigRejectsInvalidOwnerQuotasAndIdleTimeout(t *testing.T) {
	scenarios := []struct {
		name     string
		argument string
	}{
		{name: "negative active quota", argument: "-max-owner-active=-1"},
		{name: "negative pending quota", argument: "-max-owner-pending=-1"},
		{name: "negative idle timeout", argument: "-idle-timeout=-1s"},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			if _, err := parseConfig([]string{scenario.argument}); err == nil {
				t.Fatalf("parseConfig(%q) error = nil, want invalid configuration", scenario.argument)
			}
		})
	}
}
