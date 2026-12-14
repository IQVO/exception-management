package exceptioncase

import (
	"errors"
	"testing"
	"time"
)

// Invariant: a touch that carries the latest source payload counts the
// occurrence like Touch and replaces the recorded payload in the SAME
// transition (one version bump, no event); an empty payload is refused and
// a resolved case keeps the payload it was resolved with.
func TestTouchWithPayloadRecordsTheLatestSourceFact(t *testing.T) {
	t.Parallel()
	c := openedCase(t)
	at := openedAt.Add(time.Minute)
	latest := []byte(`{"shortfall_quantity":7}`)
	if err := c.TouchWithPayload(at, nil); !errors.Is(err, ErrEmptySourcePayload) {
		t.Fatalf("empty payload: %v, want ErrEmptySourcePayload", err)
	}
	if c.Version() != 1 || c.Occurrence() != 1 {
		t.Fatalf("a refused touch changed the case: version=%d occurrence=%d", c.Version(), c.Occurrence())
	}
	if err := c.TouchWithPayload(at, latest); err != nil {
		t.Fatal(err)
	}
	if string(c.SourcePayload()) != string(latest) || c.Occurrence() != 2 || c.Version() != 2 || len(c.DomainEvents()) != 1 {
		t.Fatalf("payload=%s occurrence=%d version=%d events=%d", c.SourcePayload(), c.Occurrence(), c.Version(), len(c.DomainEvents()))
	}
	latest[0] = 'X' // the case holds its own copy
	if c.SourcePayload()[0] != '{' {
		t.Error("the recorded payload aliases the caller's slice")
	}
	if err := c.Resolve("NO_ACTION_NEEDED", "SYSTEM_GLITCH", "", operator(t), at); err != nil {
		t.Fatal(err)
	}
	if err := c.TouchWithPayload(at.Add(time.Minute), []byte(`{"late":true}`)); err != nil {
		t.Fatal(err)
	}
	if string(c.SourcePayload()) != `{"shortfall_quantity":7}` || c.Occurrence() != 3 {
		t.Errorf("resolved case: payload=%s occurrence=%d, want the resolved payload kept and the occurrence counted", c.SourcePayload(), c.Occurrence())
	}
}
