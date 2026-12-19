package shared_test

import (
	"errors"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"pgregory.net/rapid"

	"github.com/claudioed/exception-management/internal/domain/shared"
)

// pbtText draws strings from an alphabet heavy on the characters the text rules care about: code characters,
// ECMA-262 white space (including NBSP, BOM, NEL which is NOT white space, line separators), NUL and non-ASCII.
func pbtText() *rapid.Generator[string] {
	return rapid.StringOf(rapid.SampledFrom([]rune("AZaz09_- /\n\t\v\f\r\u00a0\u0085\ufeff\u2028\u2029\u2003\u1680\u202f\u205f\u3000\u200a\x00\x1fé\ufffd")))
}

var pbtCodePattern = regexp.MustCompile(`^[A-Z0-9_]+$`)

// pbtBlankPattern is the ECMA-262 white space set (what the contract's pattern '\S' means), written out from the
// spec: tab, LF, VT, FF, CR, space, NBSP, U+1680, U+2000..U+200A, U+2028, U+2029, U+202F, U+205F, U+3000, BOM.
// U+0085 (NEL) is deliberately absent.
var pbtBlankPattern = regexp.MustCompile(`^[\t\n\x0b\f\r \x{00a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}]*$`)

// TestValidCodeMatchesTheContractPatternProp: ValidCode is exactly the contract's ^[A-Z0-9_]+$ (apis/openapi.yaml),
// byte-wise, for any string (a trailing newline included: RE2's $ only matches at the end of the text).
func TestValidCodeMatchesTheContractPatternProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pbtText().Draw(t, "s")
		if got, want := shared.ValidCode(s), pbtCodePattern.MatchString(s); got != want {
			t.Fatalf("ValidCode(%q) = %v, pattern says %v", s, got, want)
		}
	})
}

// TestTextRulesProp: ValidText is "not blank and no NUL"; blank is empty or only white space; a string with any
// visible character is never blank, whatever surrounds it.
func TestTextRulesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pbtText().Draw(t, "s")
		hasNUL := strings.ContainsRune(s, 0)
		if shared.HasNUL(s) != hasNUL {
			t.Fatalf("HasNUL(%q) = %v", s, !hasNUL)
		}
		if got, want := shared.IsBlank(s), pbtBlankPattern.MatchString(s); got != want {
			t.Fatalf("IsBlank(%q) = %v, the ECMA-262 white space set says %v", s, got, want)
		}
		if got, want := shared.ValidText(s), !shared.IsBlank(s) && !hasNUL; got != want {
			t.Fatalf("ValidText(%q) = %v, want %v", s, got, want)
		}
		pad := rapid.SampledFrom([]string{"", " ", "\t\n", "\u00a0", "\ufeff"}).Draw(t, "pad")
		if shared.IsBlank(pad + "x" + pad) {
			t.Fatalf("a string with a visible character is blank: %q", pad+"x"+pad)
		}
		if !shared.IsBlank(pad) {
			t.Fatalf("white space %q is not blank", pad)
		}
	})
}

// TestIDAndActorConstructorsProp: NewID and the actor constructors accept exactly the valid text, keep it untouched,
// and an actor built by a constructor is always Valid().
func TestIDAndActorConstructorsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pbtText().Draw(t, "s")
		id, err := shared.NewID(s)
		if shared.ValidText(s) {
			if err != nil || id.String() != s || id.IsZero() {
				t.Fatalf("NewID(%q) = %q, %v", s, id, err)
			}
		} else if !errors.Is(err, shared.ErrBlankID) {
			t.Fatalf("NewID(%q) = %v, want ErrBlankID", s, err)
		}
		for _, build := range []func(string) (shared.Actor, error){shared.Operator, shared.Policy} {
			a, err := build(s)
			if shared.ValidText(s) != (err == nil) || (err == nil && (!a.Valid() || a.String() != s)) {
				t.Fatalf("actor constructor on %q: %+v, %v", s, a, err)
			}
		}
	})
}

// pbtKeyError is the error NewDedupKey must return for the parts (nil when they are acceptable), in the documented
// order: type, then subject, then site.
func pbtKeyError(typ, subj, site string) error {
	switch {
	case !shared.ValidText(typ):
		return shared.ErrBlankSourceType
	case !shared.ValidText(subj):
		return shared.ErrBlankSourceSubject
	case site != "" && (shared.IsBlank(site) || shared.HasNUL(site)):
		return shared.ErrInvalidSite
	}
	return nil
}

// TestDedupKeyProp: NewDedupKey accepts exactly (valid type, valid subject, empty-or-valid site: non-blank, no NUL) and keeps the
// parts; for keys whose parts hold no U+001F the String() form splits back into the same parts (see PBT.md O-1 for
// U+001F).
func TestDedupKeyProp(t *testing.T) {
	part := rapid.StringOf(rapid.SampledFrom([]rune("ab-./ \t\u00a0\x00é")))
	rapid.Check(t, func(t *rapid.T) {
		typ, subj, site := part.Draw(t, "type"), part.Draw(t, "subject"), part.Draw(t, "site")
		k, err := shared.NewDedupKey(typ, subj, site)
		if want := pbtKeyError(typ, subj, site); want != nil {
			if !errors.Is(err, want) {
				t.Fatalf("NewDedupKey(%q, %q, %q) = %v, want %v", typ, subj, site, err, want)
			}
			return
		}
		if err != nil || k.SourceType != typ || k.SourceSubject != subj || k.SiteID != site {
			t.Fatalf("valid key refused or altered: %+v, %v", k, err)
		}
		parts := strings.Split(k.String(), "\x1f")
		if len(parts) != 3 || parts[0] != typ || parts[1] != subj || parts[2] != site {
			t.Fatalf("String() %q does not split back into the parts", k.String())
		}
		same := k
		if !k.Equal(same) {
			t.Fatalf("a key is not equal to its copy")
		}
	})
}

// TestWorkUnitRefRoundTripProp: ParseWorkUnitRef reverses FormatWorkUnitRef for every order id (including ids that
// themselves contain "-line-") and every positive line number up to nine digits.
func TestWorkUnitRefRoundTripProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		segments := rapid.SliceOfN(rapid.SampledFrom([]string{"ORD", "7", "é", "a b", "line", "0"}), 1, 4).Draw(t, "segments")
		order := strings.Join(segments, rapid.SampledFrom([]string{"-", "-line-", ""}).Draw(t, "joiner"))
		n := rapid.IntRange(1, 999_999_999).Draw(t, "line")
		got, ok := shared.ParseWorkUnitRef(shared.FormatWorkUnitRef(order, n))
		if !ok || got.OrderID != order || got.LineNo != n {
			t.Fatalf("round trip of (%q, %d) = %+v, %v", order, n, got, ok)
		}
		// ten or more digits are refused (the parser caps the number at nine digits), never wrapped around
		long := shared.FormatWorkUnitRef(order, 1) + strings.Repeat("0", rapid.IntRange(9, 12).Draw(t, "zeros"))
		if _, ok := shared.ParseWorkUnitRef(long); ok {
			t.Fatalf("ParseWorkUnitRef(%q) accepted a number of more than nine digits", long)
		}
	})
}

// FuzzParseWorkUnitRef: any string never panics the parser; an accepted reference is canonical (it is exactly what
// FormatWorkUnitRef builds from the parsed parts), has a non-empty order id and a positive line number.
func FuzzParseWorkUnitRef(f *testing.F) {
	for _, s := range []string{"", "ord-1-line-3", "-line-1", "ord-line-0", "ord-line-01", "ord-line--1", "a-line-b-line-2", "ord-line-1234567890", "ord-line-+1", "é-line-9"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, ref string) {
		got, ok := shared.ParseWorkUnitRef(ref)
		if !ok {
			return
		}
		if got.OrderID == "" || got.LineNo < 1 || shared.FormatWorkUnitRef(got.OrderID, got.LineNo) != ref {
			t.Fatalf("ParseWorkUnitRef(%q) = %+v is not canonical", ref, got)
		}
		if !utf8.ValidString(got.OrderID) && utf8.ValidString(ref) {
			t.Fatalf("order id of a valid string is invalid UTF-8: %q", got.OrderID)
		}
	})
}

// FuzzTextRules: the blank/NUL/code predicates never panic and agree with their definitions on arbitrary bytes.
func FuzzTextRules(f *testing.F) {
	for _, s := range []string{"", " ", "A_1", "a\x00", "\u00a0", "\u0085", "CODE\n", "é"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if shared.ValidCode(s) != pbtCodePattern.MatchString(s) {
			t.Fatalf("ValidCode(%q) disagrees with the contract pattern", s)
		}
		if shared.ValidText(s) != (!shared.IsBlank(s) && !strings.ContainsRune(s, 0)) {
			t.Fatalf("ValidText(%q) disagrees with its definition", s)
		}
		if shared.ValidCode(s) && !shared.ValidText(s) {
			t.Fatalf("a valid code %q is not valid text", s)
		}
	})
}
