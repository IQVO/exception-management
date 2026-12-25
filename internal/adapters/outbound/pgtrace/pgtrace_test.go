package pgtrace

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestRedactDropsTextAndKeepsTheClass(t *testing.T) {
	const secret = "jane.doe"
	pg := redact(fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "22P02", Message: `bad value "` + secret + `"`}))
	var state *pgconn.PgError
	if !errors.As(pg, &state) || state.Code != "22P02" || strings.Contains(pg.Error(), secret) {
		t.Errorf("redacted pg error = %v", pg)
	}
	if got := redact(errors.New("failed to encode args[0]: " + secret)); strings.Contains(got.Error(), secret) {
		t.Errorf("redacted driver error = %v", got)
	}
	for _, known := range []error{pgx.ErrNoRows, context.Canceled, context.DeadlineExceeded} {
		if got := redact(fmt.Errorf("%s: %w", secret, known)); !errors.Is(got, known) || got.Error() != known.Error() {
			t.Errorf("redact(%v) = %v", known, got)
		}
	}
	if redact(nil) != nil {
		t.Error("redact(nil) != nil")
	}
}
