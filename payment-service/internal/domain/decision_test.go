package domain

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestLoadFixture(t *testing.T) {
	id := uuid.MustParse("00000000-0000-4000-8000-000000000902")
	fixture, err := LoadFixture(strings.NewReader(`{"version":1,"defaultDecision":"AUTHORIZED","orders":{"00000000-0000-4000-8000-000000000902":"FAILED"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if fixture.Decision(id) != Failed || fixture.Decision(uuid.New()) != Authorized {
		t.Fatal("wrong deterministic fixture decisions")
	}
	for _, test := range []struct{ name, raw string }{{"version", `{"version":2,"defaultDecision":"AUTHORIZED"}`}, {"default", `{"version":1,"defaultDecision":"UNKNOWN"}`}, {"order", `{"version":1,"defaultDecision":"AUTHORIZED","orders":{"bad":"FAILED"}}`}, {"decision", `{"version":1,"defaultDecision":"AUTHORIZED","orders":{"00000000-0000-4000-8000-000000000902":"UNKNOWN"}}`}, {"extra", `{"version":1,"defaultDecision":"AUTHORIZED","extra":true}`}, {"trailing", `{"version":1,"defaultDecision":"AUTHORIZED"}{}`}} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := LoadFixture(strings.NewReader(test.raw)); err == nil {
				t.Fatal("invalid fixture accepted")
			}
		})
	}
}
