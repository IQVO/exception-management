package usecases_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/application/usecases"
)

// pagedRow is what the model remembers about one seeded case.
type pagedRow struct {
	id       string
	openedAt time.Time
	status   string
}

// pbtSeedCases opens n cases (opened-at drawn from few distinct instants, so ties are common) in the in-memory
// store, resolves a random subset, and returns the model rows plus the list use case over the store.
func pbtSeedCases(t *rapid.T, n int) ([]pagedRow, *usecases.ListOpenExceptions) {
	ctx := context.Background()
	cases, pol, ev, ids := memory.NewCases(), memory.NewPolicies(), &memory.Events{}, memory.NewIDGen()
	base := time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC)
	const src = "com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed"
	declare := &usecases.DeclareExceptionPolicy{Policies: pol, Events: ev, Clock: memory.Clock{T: base}}
	if _, err := declare.Execute(ctx, usecases.PolicyDeclaration{SourceType: src, Severity: "HIGH", Queue: "ps-main", SLAMinutes: 30, Actor: "op-1"}); err != nil {
		t.Fatalf("declare: %v", err)
	}
	rows := make([]pagedRow, 0, n)
	for i := range n {
		// fractional seconds, so a cursor that kept only whole seconds would skip or repeat rows
		at := base.Add(time.Duration(rapid.IntRange(0, 4).Draw(t, "tick")) * 300 * time.Millisecond)
		open := &usecases.OpenOrTouchException{Cases: cases, Policies: pol, Events: ev, IDs: ids, Clock: memory.Clock{T: at}}
		c, err := open.Execute(ctx, usecases.Fact{
			SourceType: src, SourceSubject: fmt.Sprintf("subj-%d", i), SourceEventID: fmt.Sprintf("ev-%d", i), Payload: []byte(`{}`),
		})
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		row := pagedRow{id: c.ID(), openedAt: at, status: "OPEN"}
		if rapid.IntRange(0, 3).Draw(t, "resolve") == 0 {
			resolve := &usecases.ResolveException{Cases: cases, Events: ev, Clock: memory.Clock{T: at}}
			if _, err := resolve.Execute(ctx, c.ID(), "FIXED", "ROOT_CAUSE", "done", "op-1"); err != nil {
				t.Fatalf("resolve: %v", err)
			}
			row.status = "RESOLVED"
		}
		rows = append(rows, row)
	}
	return rows, &usecases.ListOpenExceptions{Cases: cases}
}

// wantOrder is the contract order of the listing: newest opened first, then case id descending.
func wantOrder(rows []pagedRow, status string) []string {
	var keep []pagedRow
	for _, r := range rows {
		if status == "" || r.status == status {
			keep = append(keep, r)
		}
	}
	slices.SortFunc(keep, func(a, b pagedRow) int {
		if !a.openedAt.Equal(b.openedAt) {
			if a.openedAt.After(b.openedAt) {
				return -1
			}
			return 1
		}
		switch {
		case a.id > b.id:
			return -1
		case a.id < b.id:
			return 1
		}
		return 0
	})
	ids := make([]string, len(keep))
	for i, r := range keep {
		ids[i] = r.id
	}
	return ids
}

// walkPages follows next_cursor from the first page and returns the ids in the order served, checking the shape of
// every page on the way: at most limit rows, every page but the last full and carrying a cursor, no empty page after
// a cursor, and a walk that terminates.
func walkPages(t *rapid.T, list *usecases.ListOpenExceptions, status string, limit, total int) []string {
	var got []string
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > total+1 {
			t.Fatalf("the walk does not terminate after %d pages (%d cases)", pages, total)
		}
		page, err := list.Paged(t.Context(), status, "", "", "", limit, cursor)
		if err != nil {
			t.Fatalf("Paged(cursor %q): %v", cursor, err)
		}
		if len(page.Items) > limit {
			t.Fatalf("page of %d rows exceeds limit %d", len(page.Items), limit)
		}
		if len(page.Items) == 0 && cursor != "" {
			t.Fatalf("an empty page after cursor %q: the previous page advertised more rows than exist", cursor)
		}
		for _, v := range page.Items {
			got = append(got, v.ID)
		}
		if page.NextCursor == "" {
			return got
		}
		if len(page.Items) != limit {
			t.Fatalf("a non-last page holds %d rows, want a full page of %d", len(page.Items), limit)
		}
		cursor = page.NextCursor
	}
}

// TestPagedWalkVisitsEveryCaseOnceInOrderProp: following next_cursor from the first page visits exactly the cases
// matching the filter, once each, newest opened first with the id as tiebreak, however the page size cuts the list and
// however many cases share an opened-at; every page but the last is full and carries a cursor, the last carries none.
func TestPagedWalkVisitsEveryCaseOnceInOrderProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rows, list := pbtSeedCases(t, rapid.IntRange(0, 40).Draw(t, "cases"))
		status := rapid.SampledFrom([]string{"", "OPEN", "RESOLVED"}).Draw(t, "status")
		limit := rapid.IntRange(1, 12).Draw(t, "limit")
		want := wantOrder(rows, status)
		if got := walkPages(t, list, status, limit, len(want)); !slices.Equal(got, want) {
			t.Fatalf("walk = %v\nwant   %v", got, want)
		}
	})
}

// FuzzPagedLimitAndCursor: any limit and any cursor string either serve a page or fail with ErrInvalidListQuery,
// nothing else and never a panic; a limit outside 0..500 is always the invalid-query error; with a valid limit, a
// cursor is accepted exactly when it is base64url JSON {"s": RFC 3339 time, "i": non-empty id}.
func FuzzPagedLimitAndCursor(f *testing.F) {
	f.Add(0, "")
	f.Add(500, "")
	f.Add(501, "")
	f.Add(-1, "")
	f.Add(10, "e30")
	f.Add(10, "eyJzIjoiMjAyNi0xMS0xNFQwODowMDowMFoiLCJpIjoiY2FzZS0xIn0")
	f.Add(10, "eyJzIjoiMjAyNi0xMS0xNFQwODowMDowMFoiLCJpIjoiIn0")
	// ids whose base64url form uses the '-' and '_' of the URL alphabet (not '+' and '/')
	f.Add(10, base64.RawURLEncoding.EncodeToString([]byte(`{"s":"2026-11-14T08:00:00.5Z","i":"??>>"}`)))
	f.Add(10, base64.RawURLEncoding.EncodeToString([]byte(`{"s":"2026-11-14T08:00:00Z","i":"case-1"}`)))
	f.Add(10, "!!!")
	f.Add(10, `{"s":"x","i":"y"}`)
	f.Fuzz(func(t *testing.T, limit int, cursor string) {
		list := &usecases.ListOpenExceptions{Cases: memory.NewCases()}
		page, err := list.Paged(t.Context(), "", "", "", "", limit, cursor)
		badLimit := limit < 0 || limit > usecases.MaxListLimit
		switch {
		case err == nil && badLimit:
			t.Fatalf("limit %d accepted", limit)
		case err != nil && !errors.Is(err, usecases.ErrInvalidListQuery):
			t.Fatalf("Paged(%d, %q) = %v, want nil or ErrInvalidListQuery", limit, cursor, err)
		case !badLimit && (err == nil) != pbtCursorWellFormed(cursor):
			t.Fatalf("limit %d, cursor %q: err = %v, but the cursor is well formed = %v", limit, cursor, err, pbtCursorWellFormed(cursor))
		case err == nil && (len(page.Items) != 0 || page.NextCursor != ""):
			t.Fatalf("an empty store served %+v", page)
		}
	})
}

// pbtCursorWellFormed is the cursor grammar written out independently of the use case: empty (first page), or
// base64url (no padding) of a JSON object whose "i" is non-empty and whose "s" is an RFC 3339 time.
func pbtCursorWellFormed(cursor string) bool {
	if cursor == "" {
		return true
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return false
	}
	var p struct {
		S string `json:"s"`
		I string `json:"i"`
	}
	if json.Unmarshal(raw, &p) != nil || p.I == "" {
		return false
	}
	_, err = time.Parse(time.RFC3339Nano, p.S)
	return err == nil
}
