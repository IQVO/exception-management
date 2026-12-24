package http

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/exception-management/internal/application/usecases"
)

// One test per route (the route table of .claude/rules/rest-api.md), plus
// the problem mapping each handler owns.

// casePage and policyPage are the {items, nextCursor} envelopes the list
// routes answer.
type casePage struct {
	Items      []caseDTO `json:"items"`
	NextCursor string    `json:"nextCursor"`
}

type policyPage struct {
	Items      []policyDTO `json:"items"`
	NextCursor string      `json:"nextCursor"`
}

func TestListExceptionsEmptyIs200WithEmptyPage(t *testing.T) {
	f := newFixture(t)
	rec := mustCall(t, f.router(), http.MethodGet, "/exceptions", "", http.StatusOK, nil)
	if strings.TrimSpace(rec.Body.String()) != `{"items":[]}` {
		t.Fatalf("empty list = %q, want {\"items\":[]}", rec.Body.String())
	}
}

func TestListExceptionsFiltersAndNewestFirst(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	older := f.openCase(t, "ord-1-line-1", "SIM1", 0)
	newer := f.openCase(t, "ord-2-line-1", "SIM2", time.Minute)
	resolved := f.openCase(t, "ord-3-line-1", "SIM1", 2*time.Minute)
	f.resolveAt(t, resolved, 3*time.Minute)

	var allPage casePage
	decodeBody(t, mustCall(t, f.router(), http.MethodGet, "/exceptions", "", http.StatusOK, nil), &allPage)
	all := allPage.Items
	if len(all) != 3 || allPage.NextCursor != "" {
		t.Fatalf("all = %d cases, want 3 (resolved activity is part of the record)", len(all))
	}
	if all[0].CaseID != resolved || all[1].CaseID != newer || all[2].CaseID != older {
		t.Fatalf("order = %s,%s,%s, want newest first %s,%s,%s", all[0].CaseID, all[1].CaseID, all[2].CaseID, resolved, newer, older)
	}

	var onlyResolved casePage
	decodeBody(t, mustCall(t, f.router(), http.MethodGet, "/exceptions?status=RESOLVED", "", http.StatusOK, nil), &onlyResolved)
	if len(onlyResolved.Items) != 1 || onlyResolved.Items[0].CaseID != resolved {
		t.Fatalf("status=RESOLVED = %+v", onlyResolved)
	}

	var bySite casePage
	decodeBody(t, mustCall(t, f.router(), http.MethodGet, "/exceptions?site=SIM2&status=OPEN", "", http.StatusOK, nil), &bySite)
	if len(bySite.Items) != 1 || bySite.Items[0].CaseID != newer {
		t.Fatalf("site=SIM2&status=OPEN = %+v", bySite)
	}

	bySite = casePage{}
	decodeBody(t, mustCall(t, f.router(), http.MethodGet, "/exceptions?queue=ps-main&sourceType="+testSourceType, "", http.StatusOK, nil), &bySite)
	if len(bySite.Items) != 3 {
		t.Fatalf("queue+sourceType = %d, want 3", len(bySite.Items))
	}
}

func TestListExceptionsRejectsUnknownStatus(t *testing.T) {
	f := newFixture(t)
	wantProblem(t, mustCall(t, f.router(), http.MethodGet, "/exceptions?status=CLOSED", "", http.StatusBadRequest, nil),
		http.StatusBadRequest, "invalid-status")
}

func TestGetException(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	id := f.openCase(t, "ord-1-line-1", "", 0)

	var got caseDTO
	decodeBody(t, mustCall(t, f.router(), http.MethodGet, "/exceptions/"+id, "", http.StatusOK, nil), &got)
	if got.CaseID != id || got.Status != "OPEN" || got.Severity != "HIGH" || got.Queue != testQueue {
		t.Fatalf("case = %+v", got)
	}
	if got.DedupKey.SourceType != testSourceType || got.DedupKey.SourceSubject != "ord-1-line-1" || got.DedupKey.SiteID != nil {
		t.Fatalf("dedup key = %+v, want the site null", got.DedupKey)
	}
	if string(got.SourcePayload) != `{"task_id":"task-8a1f","order_ref":"wu-8a1f"}` {
		t.Fatalf("frozen payload = %s", got.SourcePayload)
	}
	if got.AuditTrail[0].Actor != "system" || got.AuditTrail[0].Action != "OPENED" {
		t.Fatalf("audit = %+v", got.AuditTrail)
	}
	if got.OccurrenceCount != 1 || got.Version != 1 || got.Escalated {
		t.Fatalf("counters = %+v", got)
	}
}

func TestGetExceptionAbsentFieldsStayAbsent(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	id := f.openCase(t, "ord-1-line-1", "", 0)

	var got caseDTO
	decodeBody(t, mustCall(t, f.router(), http.MethodGet, "/exceptions/"+id, "", http.StatusOK, nil), &got)
	if got.Assignee != nil || got.ResolutionCode != nil || got.Note != nil || got.ResolvedAt != nil || got.AutoResolveRuleID != nil {
		t.Fatalf("absent fields leaked: %+v", got)
	}
}

func TestGetExceptionNotFound(t *testing.T) {
	f := newFixture(t)
	wantProblem(t, mustCall(t, f.router(), http.MethodGet, "/exceptions/case-404", "", http.StatusNotFound, nil),
		http.StatusNotFound, "case-not-found")
}

func TestGetExceptionInvalidCaseID(t *testing.T) {
	f := newFixture(t)
	// A '/' in the id cannot reach the handler (chi routes it elsewhere and
	// the 404 not-found answers); everything else the OpenAPI pattern
	// rejects is the 400 invalid-case-id.
	for _, id := range []string{"nope", "case-a b", "case-", "case-0123456789012345678901234567890123456789012345678901234567890123"} {
		wantProblem(t, mustCall(t, f.router(), http.MethodGet, "/exceptions/"+id, "", http.StatusBadRequest, nil),
			http.StatusBadRequest, "invalid-case-id")
	}
	wantProblem(t, mustCall(t, f.router(), http.MethodGet, "/exceptions/case-x/slash", "", http.StatusNotFound, nil),
		http.StatusNotFound, "not-found")
}

func TestTriageException(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	id := f.openCase(t, "ord-1-line-1", "SIM1", 0)

	var got caseDTO
	decodeBody(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/triage-decisions",
		`{"severity":"CRITICAL","queue":"cps-inbound"}`, http.StatusOK, idemKey("k-tri")), &got)
	if got.Status != "TRIAGED" || got.Severity != "CRITICAL" || got.Queue != "cps-inbound" {
		t.Fatalf("triaged = %+v", got)
	}
	// The command records its actor: with no X-Actor header the audit
	// trail keeps recording system.
	last := got.AuditTrail[len(got.AuditTrail)-1]
	if last.Action != "TRIAGED" || last.Actor != "system" {
		t.Fatalf("audit = %+v, want TRIAGED by system", last)
	}
}

// TestCaseCommandsRecordTheXActorHeader covers the operator identity of the
// optional X-Actor header on the three case commands: named on triage and
// assign, absent falls back to system on resolve, and a NUL value is the
// 400 invalid-actor problem.
func TestCaseCommandsRecordTheXActorHeader(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	id := f.openCase(t, "ord-1-line-1", "SIM1", 0)

	var triaged caseDTO
	actorKey := func(k string) map[string]string {
		return map[string]string{IdempotencyKeyHeader: k, "X-Actor": "op-jane"}
	}
	decodeBody(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/triage-decisions",
		`{"severity":"HIGH","queue":"cps-inbound"}`, http.StatusOK, actorKey("k-actor-1")), &triaged)
	if last := triaged.AuditTrail[len(triaged.AuditTrail)-1]; last.Actor != "op-jane" {
		t.Fatalf("triage audit actor = %q, want op-jane", last.Actor)
	}

	var assigned caseDTO
	decodeBody(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/assignments",
		`{"assignee":"op-7"}`, http.StatusOK, actorKey("k-actor-2")), &assigned)
	if last := assigned.AuditTrail[len(assigned.AuditTrail)-1]; last.Action != "ASSIGNED" || last.Actor != "op-jane" {
		t.Fatalf("assign audit = %+v, want ASSIGNED by op-jane", last)
	}

	var resolved caseDTO
	decodeBody(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/resolutions",
		`{"resolutionCode":"WORK_COMPLETED","rootCause":"OPERATOR_UNAVAILABLE"}`, http.StatusOK, idemKey("k-actor-3")), &resolved)
	if last := resolved.AuditTrail[len(resolved.AuditTrail)-1]; last.Action != "RESOLVED" || last.Actor != "system" {
		t.Fatalf("resolve audit = %+v, want RESOLVED by system", last)
	}

	wantProblem(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/resolutions",
		`{"resolutionCode":"WORK_COMPLETED","rootCause":"OPERATOR_UNAVAILABLE"}`, http.StatusBadRequest,
		map[string]string{IdempotencyKeyHeader: "k-actor-4", "X-Actor": "op-\x00"}),
		http.StatusBadRequest, "invalid-actor")
}

func TestTriageExceptionProblems(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	id := f.openCase(t, "ord-1-line-1", "SIM1", 0)
	h := f.router()

	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions/"+id+"/triage-decisions", `{"severity":"SEV1","queue":"q"}`, http.StatusBadRequest, idemKey("k1")),
		http.StatusBadRequest, "invalid-severity")
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions/"+id+"/triage-decisions", `{"severity":"HIGH","queue":"  "}`, http.StatusBadRequest, idemKey("k2")),
		http.StatusBadRequest, "invalid-queue")
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions/"+id+"/triage-decisions", `{"severity":"HIGH"}`, http.StatusBadRequest, idemKey("k3")),
		http.StatusBadRequest, "invalid-queue")
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions/"+id+"/triage-decisions", `{"severity":"HIGH","queue":"q","x":1}`, http.StatusBadRequest, idemKey("k4")),
		http.StatusBadRequest, "malformed-request-body")
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions/case-404/triage-decisions", `{"severity":"HIGH","queue":"q"}`, http.StatusNotFound, idemKey("k5")),
		http.StatusNotFound, "case-not-found")
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions/nope/triage-decisions", `{"severity":"HIGH","queue":"q"}`, http.StatusBadRequest, idemKey("k6")),
		http.StatusBadRequest, "invalid-case-id")
}

func TestAssignException(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	id := f.openCase(t, "ord-1-line-1", "SIM1", 0)

	var got caseDTO
	decodeBody(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/assignments",
		`{"assignee":"op-marc"}`, http.StatusOK, idemKey("k-as")), &got)
	if got.Status != "ASSIGNED" || got.Assignee == nil || *got.Assignee != "op-marc" {
		t.Fatalf("assigned = %+v", got)
	}

	// Reassignment is allowed while the case is not resolved.
	decodeBody(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/assignments",
		`{"assignee":"op-eva"}`, http.StatusOK, idemKey("k-as2")), &got)
	if *got.Assignee != "op-eva" {
		t.Fatalf("reassigned = %v", *got.Assignee)
	}

	wantProblem(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/assignments", `{"assignee":" "}`, http.StatusBadRequest, idemKey("k-as3")),
		http.StatusBadRequest, "invalid-assignee")
}

func TestResolveException(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	id := f.openCase(t, "ord-1-line-1", "SIM1", 0)

	var got caseDTO
	decodeBody(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/resolutions",
		`{"resolutionCode":"WORK_COMPLETED","rootCause":"OPERATOR_UNAVAILABLE"}`, http.StatusOK, idemKey("k-rs")), &got)
	if got.Status != "RESOLVED" || *got.ResolutionCode != "WORK_COMPLETED" || *got.RootCause != "OPERATOR_UNAVAILABLE" {
		t.Fatalf("resolved = %+v", got)
	}
	// note exists once resolved, null when there is none (an explicit JSON
	// null, not an omitted field).
	raw := mustCall(t, f.router(), http.MethodGet, "/exceptions/"+id, "", http.StatusOK, nil).Body.String()
	if !strings.Contains(raw, `"note":null`) {
		t.Fatalf("note of a noteless resolve must be an explicit null: %s", raw)
	}
	if got.ResolvedAt == nil {
		t.Fatal("resolvedAt is absent on a resolved case")
	}

	// RESOLVED is terminal: any later command is the 409 problem.
	wantProblem(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/resolutions",
		`{"resolutionCode":"WORK_COMPLETED","rootCause":"OPERATOR_UNAVAILABLE"}`, http.StatusConflict, idemKey("k-rs2")),
		http.StatusConflict, "case-already-resolved")
	wantProblem(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id+"/triage-decisions",
		`{"severity":"HIGH","queue":"q"}`, http.StatusConflict, idemKey("k-rs3")),
		http.StatusConflict, "case-already-resolved")

	// A note round trips as a string.
	id2 := f.openCase(t, "ord-2-line-1", "SIM1", 0)
	decodeBody(t, mustCall(t, f.router(), http.MethodPost, "/exceptions/"+id2+"/resolutions",
		`{"resolutionCode":"WORK_COMPLETED","rootCause":"OPERATOR_UNAVAILABLE","note":"moved by hand"}`, http.StatusOK, idemKey("k-rs4")), &got)
	raw2 := mustCall(t, f.router(), http.MethodGet, "/exceptions/"+id2, "", http.StatusOK, nil).Body.String()
	if !strings.Contains(raw2, `"note":"moved by hand"`) {
		t.Fatalf("note = %s", raw2)
	}
}

func TestResolveExceptionValidation(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	id := f.openCase(t, "ord-1-line-1", "SIM1", 0)
	h := f.router()

	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions/"+id+"/resolutions", `{"resolutionCode":"","rootCause":"X"}`, http.StatusBadRequest, idemKey("k1")),
		http.StatusBadRequest, "invalid-resolution")
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions/"+id+"/resolutions", `{"resolutionCode":"WORK_COMPLETED","rootCause":"not a code"}`, http.StatusBadRequest, idemKey("k2")),
		http.StatusBadRequest, "invalid-resolution")
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions/"+id+"/resolutions", `{"resolutionCode":"WORK_COMPLETED"}`, http.StatusBadRequest, idemKey("k3")),
		http.StatusBadRequest, "invalid-resolution")
}

func TestListExceptionPolicies(t *testing.T) {
	f := newFixture(t)
	rec := mustCall(t, f.router(), http.MethodGet, "/exception-policies", "", http.StatusOK, nil)
	if strings.TrimSpace(rec.Body.String()) != `{"items":[]}` {
		t.Fatalf("empty list = %q, want {\"items\":[]}", rec.Body.String())
	}

	f.declarePolicy(t, testSourceType, 30)
	f.declarePolicy(t, "com.warehouse.wes.work-planning.workpool.BacklogThresholdBreached", 15)
	var gotPage policyPage
	decodeBody(t, mustCall(t, f.router(), http.MethodGet, "/exception-policies", "", http.StatusOK, nil), &gotPage)
	got := gotPage.Items
	if len(got) != 2 || gotPage.NextCursor != "" || got[0].SourceType != testSourceType || got[1].SourceType != "com.warehouse.wes.work-planning.workpool.BacklogThresholdBreached" {
		t.Fatalf("policies = %+v, want both, ordered by source type", got)
	}
	if got[0].Version != 1 || got[0].Severity != "HIGH" || got[0].SLAMinutes != 30 || got[0].AutoResolve != nil {
		t.Fatalf("policy = %+v, autoResolve must be null", got[0])
	}
}

func TestDeclareExceptionPolicy(t *testing.T) {
	f := newFixture(t)

	var got policyDTO
	decodeBody(t, mustCall(t, f.router(), http.MethodPut, "/exception-policies/"+testSourceType,
		`{"severity":"HIGH","queue":"cps-front","slaMinutes":30,"autoResolve":{"onType":"com.warehouse.wes.order-management.order.OrderRepromised","withinMinutes":60}}`,
		http.StatusCreated, idemKey("k-pol")), &got)
	if got.SourceType != testSourceType || got.Version != 1 || got.SLAMinutes != 30 {
		t.Fatalf("declared = %+v", got)
	}
	if got.AutoResolve == nil || got.AutoResolve.OnType != "com.warehouse.wes.order-management.order.OrderRepromised" || got.AutoResolve.WithinMinutes != 60 {
		t.Fatalf("rule = %+v", got.AutoResolve)
	}

	// The second declaration is version +1 (append-only).
	decodeBody(t, mustCall(t, f.router(), http.MethodPut, "/exception-policies/"+testSourceType,
		`{"severity":"LOW","queue":"cps-back","slaMinutes":90}`, http.StatusCreated, idemKey("k-pol2")), &got)
	if got.Version != 2 || got.Severity != "LOW" || got.AutoResolve != nil {
		t.Fatalf("redeclared = %+v", got)
	}
}

func TestDeclareExceptionPolicyProblems(t *testing.T) {
	f := newFixture(t)
	h := f.router()

	wantProblem(t, mustCall(t, h, http.MethodPut, "/exception-policies/nope", `{"severity":"HIGH","queue":"q","slaMinutes":30}`, http.StatusBadRequest, idemKey("k1")),
		http.StatusBadRequest, "invalid-source-type")
	wantProblem(t, mustCall(t, h, http.MethodPut, "/exception-policies/"+testSourceType, `{"severity":"HIGH","queue":"q"}`, http.StatusBadRequest, idemKey("k2")),
		http.StatusBadRequest, "invalid-policy")
	wantProblem(t, mustCall(t, h, http.MethodPut, "/exception-policies/"+testSourceType, `{"severity":"HIGH","queue":"q","slaMinutes":0}`, http.StatusBadRequest, idemKey("k3")),
		http.StatusBadRequest, "invalid-policy")
	wantProblem(t, mustCall(t, h, http.MethodPut, "/exception-policies/"+testSourceType,
		`{"severity":"HIGH","queue":"q","slaMinutes":30,"autoResolve":{"onType":"not-a-type","withinMinutes":60}}`, http.StatusBadRequest, idemKey("k4")),
		http.StatusBadRequest, "invalid-policy")
	wantProblem(t, mustCall(t, h, http.MethodPut, "/exception-policies/"+testSourceType,
		`{"severity":"HIGH","queue":"q","slaMinutes":30,"autoResolve":{"onType":"com.warehouse.wes.order-management.order.OrderRepromised","withinMinutes":0}}`, http.StatusBadRequest, idemKey("k5")),
		http.StatusBadRequest, "invalid-policy")
	wantProblem(t, mustCall(t, h, http.MethodPut, "/exception-policies/"+testSourceType, `{"severity":"SEV1","queue":"q","slaMinutes":30}`, http.StatusBadRequest, idemKey("k6")),
		http.StatusBadRequest, "invalid-severity")
}

const manualBody = `{"sourceType":"com.warehouse.wes.exception-management.exceptioncase.ManualException","sourceSubject":"bin-A-12","siteId":"SIM1","note":"pallet split across two bins","payload":{"bin":"A-12"}}`

func (f *fixture) declareManualPolicy(t *testing.T) {
	t.Helper()
	f.declarePolicy(t, usecases.ManualExceptionType, 120)
}

func operator(key string) map[string]string {
	h := idemKey(key)
	h["X-Actor"] = "ops-amy"
	return h
}

// POST /exceptions (ADR 0017): 201, Location, the case with the operator on
// its OPENED audit entry and the manual marker in the frozen payload.
func TestOpenExceptionCreatesTheCaseAndRecordsTheOperator(t *testing.T) {
	f := newFixture(t)
	f.declareManualPolicy(t)
	h, _ := f.withIdempotency(t)

	rec := mustCall(t, h, http.MethodPost, "/exceptions", manualBody, http.StatusCreated, operator("k-open"))
	var got caseDTO
	decodeBody(t, rec, &got)
	if got.Status != "OPEN" || got.Version != 1 || got.DedupKey.SourceSubject != "bin-A-12" || got.DedupKey.SiteID == nil || *got.DedupKey.SiteID != "SIM1" {
		t.Fatalf("case = %+v", got)
	}
	if loc := rec.Header().Get("Location"); loc != "/exceptions/"+got.CaseID {
		t.Fatalf("Location = %q, want /exceptions/%s", loc, got.CaseID)
	}
	if len(got.AuditTrail) != 1 || got.AuditTrail[0].Action != "OPENED" || got.AuditTrail[0].Actor != "ops-amy" {
		t.Fatalf("audit = %+v, want OPENED by ops-amy", got.AuditTrail)
	}
	for _, want := range []string{`"manual":true`, `"opened_by":"ops-amy"`, `"note":"pallet split across two bins"`, `"bin":"A-12"`} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("the case does not carry %s: %s", want, rec.Body.String())
		}
	}
	if names := f.ev.CaseEventNames(); len(names) != 1 || names[0] != "ExceptionOpened" {
		t.Fatalf("events = %v", names)
	}
	mustCall(t, h, http.MethodGet, "/exceptions/"+got.CaseID, "", http.StatusOK, nil)
}

func TestOpenExceptionRequiresTheOperator(t *testing.T) {
	f := newFixture(t)
	f.declareManualPolicy(t)
	h, _ := f.withIdempotency(t)
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions", manualBody, http.StatusBadRequest, idemKey("k-1")),
		http.StatusBadRequest, "invalid-actor")
	hdr := idemKey("k-2")
	hdr["X-Actor"] = "system"
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions", manualBody, http.StatusBadRequest, hdr),
		http.StatusBadRequest, "invalid-actor")
	if len(f.ev.CaseEventNames()) != 0 {
		t.Fatal("a refused open published an event")
	}
}

func TestOpenExceptionRefusals(t *testing.T) {
	const manualType = usecases.ManualExceptionType
	for name, tc := range map[string]struct {
		body   string
		status int
		slug   string
	}{
		"a producer's type":       {`{"sourceType":"` + testSourceType + `","sourceSubject":"s","note":"n"}`, http.StatusUnprocessableEntity, "manual-source-type-not-allowed"},
		"an undeclared type":      {`{"sourceType":"` + manualType + `x","sourceSubject":"s","note":"n"}`, http.StatusUnprocessableEntity, "manual-source-type-not-allowed"},
		"blank subject":           {`{"sourceType":"` + manualType + `","sourceSubject":" ","note":"n"}`, http.StatusBadRequest, "invalid-exception"},
		"blank note":              {`{"sourceType":"` + manualType + `","sourceSubject":"s","note":" "}`, http.StatusBadRequest, "invalid-exception"},
		"blank site":              {`{"sourceType":"` + manualType + `","sourceSubject":"s","siteId":" ","note":"n"}`, http.StatusBadRequest, "invalid-exception"},
		"payload not an object":   {`{"sourceType":"` + manualType + `","sourceSubject":"s","note":"n","payload":[1]}`, http.StatusBadRequest, "invalid-exception"},
		"unknown field":           {`{"sourceType":"` + manualType + `","sourceSubject":"s","note":"n","severity":"LOW"}`, http.StatusBadRequest, "malformed-request-body"},
		"empty body":              {`{}`, http.StatusUnprocessableEntity, "manual-source-type-not-allowed"},
		"trailing data":           {manualBody + ` {}`, http.StatusBadRequest, "malformed-request-body"},
		"the policy is not there": {`{"sourceType":"` + manualType + `","sourceSubject":"s","note":"n"}`, http.StatusUnprocessableEntity, "policy-undeclared"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			h, _ := f.withIdempotency(t)
			if name != "the policy is not there" {
				f.declareManualPolicy(t)
			}
			wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions", tc.body, tc.status, operator("k")), tc.status, tc.slug)
			if len(f.ev.CaseEventNames()) != 0 {
				t.Fatal("a refused open published an event")
			}
		})
	}
}

// A manual open never touches a case: a case for the key is 409, a
// retryable refusal, and the case keeps its occurrence.
func TestOpenExceptionOnAnExistingCaseIs409AndTouchesNothing(t *testing.T) {
	f := newFixture(t)
	f.declareManualPolicy(t)
	h, _ := f.withIdempotency(t)
	var first caseDTO
	decodeBody(t, mustCall(t, h, http.MethodPost, "/exceptions", manualBody, http.StatusCreated, operator("k-1")), &first)

	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions", manualBody, http.StatusConflict, operator("k-2")),
		http.StatusConflict, "exception-already-open")
	var got caseDTO
	decodeBody(t, mustCall(t, h, http.MethodGet, "/exceptions/"+first.CaseID, "", http.StatusOK, nil), &got)
	if got.OccurrenceCount != 1 || len(f.ev.CaseEventNames()) != 1 {
		t.Fatalf("the open case was touched: occurrence %d, events %v", got.OccurrenceCount, f.ev.CaseEventNames())
	}
	// the dedup key spans the case's whole life (ADR 0002): once resolved it
	// still owns the key, so the operator names a new subject.
	f.resolveAt(t, first.CaseID, time.Minute)
	wantProblem(t, mustCall(t, h, http.MethodPost, "/exceptions", manualBody, http.StatusConflict, operator("k-3")),
		http.StatusConflict, "exception-already-open")
}

func TestUnknownMethodAndPath(t *testing.T) {
	f := newFixture(t)
	wantProblem(t, mustCall(t, f.router(), http.MethodDelete, "/exceptions/case-1", "", http.StatusMethodNotAllowed, nil),
		http.StatusMethodNotAllowed, "method-not-allowed")
	wantProblem(t, mustCall(t, f.router(), http.MethodGet, "/nope", "", http.StatusNotFound, nil),
		http.StatusNotFound, "not-found")
}

func TestAutoResolvedCaseCarriesItsRuleID(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, testSourceType, 30)
	id := f.openCase(t, "ord-1-line-1", "SIM1", 0)
	if err := f.cases.Save(bgCtx, mustAutoResolve(t, f, id)); err != nil {
		t.Fatal(err)
	}
	var got caseDTO
	decodeBody(t, mustCall(t, f.router(), http.MethodGet, "/exceptions/"+id, "", http.StatusOK, nil), &got)
	if got.AutoResolveRuleID == nil || *got.AutoResolveRuleID == "" {
		t.Fatalf("autoResolveRuleId = %v", got.AutoResolveRuleID)
	}
}
