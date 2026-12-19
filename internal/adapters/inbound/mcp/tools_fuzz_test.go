package mcp

import (
	"strings"
	"testing"

	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/application/usecases"
)

func fuzzDeps() Deps {
	cases := memory.NewCases()
	return Deps{List: &usecases.ListOpenExceptions{Cases: cases}, Get: &usecases.GetException{Cases: cases}}
}

// FuzzListOpenExceptionsArguments: any filter strings, limit and cursor never panic the tool and never leak an
// internal error (the in-memory store cannot fail): the answer is a page, or the typed `invalid-query` tool error
// for a limit outside 0..500 or a cursor that is not a page token.
func FuzzListOpenExceptionsArguments(f *testing.F) {
	f.Add("", "", "", "", 0, "")
	f.Add("OPEN", "q", "S", "t", 500, "")
	f.Add("", "", "", "", 501, "")
	f.Add("", "", "", "", -1, "")
	f.Add("", "", "", "", 10, "e30")
	f.Add("\x00", "\x00", "\x00", "\x00", 1, "!")
	d := fuzzDeps()
	f.Fuzz(func(t *testing.T, status, queue, site, source string, limit int, cursor string) {
		out, err := d.listOpenExceptions(t.Context(), listOpenExceptionsInput{
			Status: status, Queue: queue, SiteID: site, SourceType: source, Limit: limit, Cursor: cursor,
		})
		switch {
		case err == nil && (limit < 0 || limit > usecases.MaxListLimit):
			t.Fatalf("limit %d accepted", limit)
		case err == nil && (len(out.Items) != 0 || out.NextCursor != ""):
			t.Fatalf("an empty store served %+v", out)
		case err != nil && !strings.HasPrefix(err.Error(), "invalid-query: "):
			t.Fatalf("error %q for limit %d cursor %q, want the invalid-query tool error", err, limit, cursor)
		}
	})
}

// FuzzGetExceptionID: any case id never panics the tool: a blank id is the `invalid-case-id` tool error, anything
// else on an empty store is the typed `case-not-found`, never an internal error.
func FuzzGetExceptionID(f *testing.F) {
	for _, s := range []string{"", "case-1", "case-\x00", " ", "../x", "case-" + strings.Repeat("é", 100)} {
		f.Add(s)
	}
	d := fuzzDeps()
	f.Fuzz(func(t *testing.T, id string) {
		_, err := d.getException(t.Context(), getExceptionInput{CaseID: id})
		want := "case-not-found: "
		if id == "" {
			want = "invalid-case-id: "
		}
		if err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Fatalf("getException(%q) = %v, want an error starting %q", id, err, want)
		}
	})
}
