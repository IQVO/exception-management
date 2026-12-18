package a2a

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"

	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
)

// FuzzValidCaseIDMatchesTheContract: any string never panics validCaseID, and an accepted id obeys the OpenAPI
// rule it mirrors: `case-` prefix, 6 to 64 characters, no `/`, no ASCII white space, no control character.
func FuzzValidCaseIDMatchesTheContract(f *testing.F) {
	for _, s := range []string{"", "case-", "case-1", "case-1b4e28ba", "case-a/b", "case-a b", "case-a\nb", "case-\x7f", "CASE-1", "case-" + strings.Repeat("x", 59), "case-" + strings.Repeat("x", 60), "case-é€"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, id string) {
		if validCaseID(id) {
			if why := pbtCaseIDViolation(id); why != "" {
				t.Fatalf("validCaseID(%q) accepted it: %s", id, why)
			}
		}
	})
}

// pbtCaseIDViolation states the OpenAPI rule for a case id independently of the implementation ("" = conforms).
func pbtCaseIDViolation(id string) string {
	if n := utf8.RuneCountInString(id); !strings.HasPrefix(id, "case-") || n < 6 || n > 64 {
		return "wrong prefix or length"
	}
	for _, r := range id[len("case-"):] {
		if r == '/' || r == ' ' || r == '\t' || r == '\n' || r == '\r' || r == '\f' || r == '\v' || r < 0x20 || r == 0x7f {
			return "forbidden rune " + string(r)
		}
	}
	return ""
}

// FuzzFindExceptionsArguments: any bytes as the find_exceptions arguments never panic and never reach a 500 (the
// in-memory store cannot fail): the answer is a list whose count matches its cases, or a 400/404 problem. A NUL in
// any string argument is always a 400 (Postgres text cannot hold it), caseId cannot be combined with a filter, and a
// status outside the machine is a 400.
func FuzzFindExceptionsArguments(f *testing.F) {
	for _, s := range []string{
		``, `{}`, `{"status":"OPEN"}`, `{"status":"open"}`, `{"caseId":"case-1"}`, `{"caseId":"case-1","queue":"q"}`,
		`{"queue":"a\u0000b"}`, `{"caseId":"case-\u0000"}`, `{"siteId":"S","sourceType":"t"}`, `{"nope":1}`, `{"caseId":null}`,
		`{"STATUS":"RESOLVED"}`, `{} {}`, `{}}`, `[]`, `{"caseId":5}`,
	} {
		f.Add([]byte(s))
	}
	deps := depsOver(memory.NewCases(), memory.NewPolicies())
	f.Fuzz(func(t *testing.T, raw []byte) {
		out, prob := deps.findExceptions(t.Context(), json.RawMessage(raw))
		if prob == nil {
			if out.Count != len(out.Cases) {
				t.Fatalf("count %d but %d cases for %q", out.Count, len(out.Cases), raw)
			}
			return
		}
		if prob.Status != 400 && prob.Status != 404 {
			t.Fatalf("status %d (%s) for %q", prob.Status, prob.Detail, raw)
		}
		var args findExceptionsArgs
		if decodeStrict(raw, &args) != nil {
			return
		}
		fields := []string{args.Status, args.Queue, args.SiteID, args.SourceType}
		if args.CaseID != nil {
			fields = append(fields, *args.CaseID)
		}
		for _, v := range fields {
			if strings.ContainsRune(v, 0) && prob.Status != 400 {
				t.Fatalf("a NUL argument answered %d for %q", prob.Status, raw)
			}
		}
	})
}

// FuzzFindExceptionsAcceptedArgumentsAreClean: whatever decodes and passes validation holds no NUL in any argument,
// no caseId together with a filter, and a status that is empty or in the machine.
func FuzzFindExceptionsAcceptedArgumentsAreClean(f *testing.F) {
	for _, s := range []string{`{}`, `{"status":"OPEN"}`, `{"caseId":"case-12345"}`, `{"queue":"q","siteId":"S"}`, `{"status":"X"}`, `{"queue":"\u0000"}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var args findExceptionsArgs
		if decodeStrict(raw, &args) != nil || validateFindArgs(args) != nil {
			return
		}
		for _, v := range []string{args.Status, args.Queue, args.SiteID, args.SourceType} {
			if strings.ContainsRune(v, 0) {
				t.Fatalf("validateFindArgs accepted a NUL argument in %q", raw)
			}
		}
		if args.CaseID != nil {
			if strings.ContainsRune(*args.CaseID, 0) || args.Status != "" || args.Queue != "" || args.SiteID != "" || args.SourceType != "" || !validCaseID(*args.CaseID) {
				t.Fatalf("validateFindArgs accepted a bad caseId request %q", raw)
			}
			return
		}
		if args.Status != "" && !caseStatuses[args.Status] {
			t.Fatalf("validateFindArgs accepted the status %q", args.Status)
		}
	})
}

// FuzzSkillRequestText: any text in the first message part never panics the request parser or the executor body: it is
// either a skill request (a non-empty skill id) or an in-band 400 problem, and `answer` always returns a reply event.
func FuzzSkillRequestText(f *testing.F) {
	for _, s := range []string{
		``, `{}`, `{"skill":"sla_status"}`, `{"skill":"sla_status","arguments":{"includePolicies":true}}`,
		`{"skill":"find_exceptions","arguments":{"status":"OPEN"}}`, `{"skill":"find_exceptions","arguments":{"caseId":"case-1"}}`,
		`{"skill":"nope"}`, `{"skill":"x","extra":1}`, `{"skill":"find_exceptions","arguments":[1]}`, `{"skill":"\u0000"}`, `not json`,
	} {
		f.Add(s)
	}
	deps := depsOver(memory.NewCases(), memory.NewPolicies())
	f.Fuzz(func(t *testing.T, text string) {
		ec := &a2asrv.ExecutorContext{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))}
		req, prob := parseSkillRequest(ec)
		if prob != nil && prob.Status != 400 {
			t.Fatalf("parse problem status %d for %q", prob.Status, text)
		}
		if prob == nil && req.Skill == "" {
			t.Fatalf("an accepted request without a skill: %q", text)
		}
		if answer(t.Context(), deps, ec) == nil {
			t.Fatalf("no reply event for %q", text)
		}
	})
}
