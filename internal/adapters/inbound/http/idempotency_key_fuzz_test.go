package http

import (
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// FuzzIdempotencyRequestKey: any Idempotency-Key header value never panics requestKey; a key it accepts is exactly
// 1 to 128 printable ASCII characters, returned untouched; every other value (empty, too long, a control or non-ASCII
// byte) is answered 400 and reported as not ok.
func FuzzIdempotencyRequestKey(f *testing.F) {
	for _, s := range []string{"", "k", "abc-123", " ", "a\tb", "a\x7f", "é", strings.Repeat("k", 128), strings.Repeat("k", 129), "a\nb", "~"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, key string) {
		r := httptest.NewRequest(nethttp.MethodPost, "/exceptions", nil)
		r.Header.Set(IdempotencyKeyHeader, key)
		w := httptest.NewRecorder()
		got, ok := requestKey(w, r)
		valid := key != "" && len(key) <= 128
		for i := 0; valid && i < len(key); i++ {
			valid = key[i] >= 0x20 && key[i] <= 0x7e
		}
		switch {
		case ok && (!valid || got != key):
			t.Fatalf("requestKey accepted %q (returned %q)", key, got)
		case !ok && valid:
			t.Fatalf("requestKey refused the valid key %q (status %d)", key, w.Code)
		case !ok && w.Code != nethttp.StatusBadRequest:
			t.Fatalf("a refused key %q answered %d, want 400", key, w.Code)
		}
	})
}
