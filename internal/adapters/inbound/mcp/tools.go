package mcp

import (
	"context"
	"encoding/json"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/application/views"
)

// Authority levels (Agentic Standard v2, AS-1). Every registered tool
// declares exactly one of these in its Meta under authorityMetaKey; the fleet
// rule is agent-authority (warehouse-docs agents/fleet/agent-authority.md).
// This surface is read-only, so every tool here is L1 (a pure read of this
// context's own state); L4 is never granted in this context.
const (
	// authorityMetaKey is the tools/list _meta key carrying a tool's level.
	authorityMetaKey = "com.warehouse/authority"
	// authorityL1 reads facts and changes nothing.
	authorityL1 = "L1"
	// authorityL2 is a pure recommendation: computes a proposal, changes
	// nothing. Unused here today (this surface is read-only) but part of the
	// fleet's pinned declaration vocabulary.
	//
	//nolint:unused // the fleet vocabulary is L1..L4 (contracts G1); L2/L3/L4 name the levels a future tool may declare.
	authorityL2 = "L2"
	// authorityL3 mutates state; the caller is accountable.
	//
	//nolint:unused // the fleet vocabulary is L1..L4 (contracts G1); L2/L3/L4 name the levels a future tool may declare.
	authorityL3 = "L3"
	// authorityL4 acts autonomously; only an ADR in the owning context grants
	// it.
	//
	//nolint:unused // the fleet vocabulary is L1..L4 (contracts G1); L2/L3/L4 name the levels a future tool may declare.
	authorityL4 = "L4"
)

// authorityMeta is the Meta a tool registers to declare its authority level.
//
//nolint:unparam // every tool here is L1 today; the level parameter keeps the pinned fleet shape authorityMeta(authorityLn).
func authorityMeta(level string) mcp.Meta { return mcp.Meta{authorityMetaKey: level} }

// Deps is everything the MCP tools need, injected by the composition root.
// It carries the SAME read use cases the REST adapter uses (GET /exceptions,
// GET /exceptions/{caseId}, GET /exception-policies and the SLA report read
// the application layer serves); the adapter never constructs an outbound
// adapter itself, and it holds no write use case at all. Triage, assign,
// resolve and declare stay on REST.
type Deps struct {
	List      *usecases.ListOpenExceptions
	Get       *usecases.GetException
	Policies  *usecases.ListExceptionPolicies
	SLAReport *usecases.GetSLAReport
}

// --- inputs -------------------------------------------------------------------

type listOpenExceptionsInput struct {
	Status     string `json:"status,omitempty" jsonschema:"keep only cases in this status: OPEN, TRIAGED, ASSIGNED or RESOLVED; omitted means every status, open and resolved alike"`
	Queue      string `json:"queue,omitempty" jsonschema:"keep only cases of this queue; omitted means every queue"`
	SiteID     string `json:"site_id,omitempty" jsonschema:"keep only cases of this site; omitted means every site"`
	SourceType string `json:"source_type,omitempty" jsonschema:"keep only cases opened by this CloudEvents source type; omitted means every source type"`
	Limit      int    `json:"limit,omitempty" jsonschema:"page size, 1 to 500; omitted or 0 means 100"`
	Cursor     string `json:"cursor,omitempty" jsonschema:"the opaque next_cursor returned by the previous page; omitted means the first page"`
}

type getExceptionInput struct {
	CaseID string `json:"case_id" jsonschema:"the exception case id, starting with case-, e.g. case-1b4e28ba"`
}

// --- outputs (the REST bodies with snake_case names) --------------------------

type caseView struct {
	CaseID            string         `json:"case_id"`
	SourceType        string         `json:"source_type"`
	SourceSubject     string         `json:"source_subject"`
	SiteID            string         `json:"site_id,omitempty"`
	Status            string         `json:"status"`
	Severity          string         `json:"severity"`
	Queue             string         `json:"queue"`
	OccurrenceCount   int64          `json:"occurrence_count"`
	Escalated         bool           `json:"escalated"`
	Assignee          string         `json:"assignee,omitempty"`
	ResolutionCode    string         `json:"resolution_code,omitempty"`
	RootCause         string         `json:"root_cause,omitempty"`
	Note              string         `json:"note,omitempty"`
	ResolvedAt        string         `json:"resolved_at,omitempty"`
	AutoResolveRuleID string         `json:"auto_resolve_rule_id,omitempty"`
	CorrelatedType    string         `json:"correlated_type,omitempty"`
	CorrelatedEventID string         `json:"correlated_event_id,omitempty"`
	OpenedAt          string         `json:"opened_at"`
	LastSeenAt        string         `json:"last_seen_at"`
	SLAMinutes        int64          `json:"sla_minutes"`
	SLADueAt          string         `json:"sla_due_at"`
	SourceEventID     string         `json:"source_event_id"`
	SourcePayload     map[string]any `json:"source_payload"`
	Audit             []auditView    `json:"audit"`
	Version           int64          `json:"version"`
}

type auditView struct {
	Action string `json:"action"`
	Actor  string `json:"actor"`
	At     string `json:"at"`
}

type policyView struct {
	SourceType  string           `json:"source_type"`
	Version     int64            `json:"version"`
	Severity    string           `json:"severity"`
	Queue       string           `json:"queue"`
	SLAMinutes  int64            `json:"sla_minutes"`
	AutoResolve *autoResolveView `json:"auto_resolve"`
	DeclaredAt  string           `json:"declared_at"`
}

type autoResolveView struct {
	OnType        string `json:"on_type"`
	WithinMinutes int64  `json:"within_minutes"`
}

type slaReportView struct {
	GeneratedAt string         `json:"generated_at"`
	OpenCases   int            `json:"open_cases"`
	Breached    int            `json:"breached"`
	Escalated   int            `json:"escalated"`
	BySeverity  map[string]int `json:"by_severity"`
	ByQueue     map[string]int `json:"by_queue"`
}

type exceptionListView struct {
	Items      []caseView `json:"items"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

type policyListView struct {
	Items []policyView `json:"items"`
}

// --- mapping ------------------------------------------------------------------

// instant formats an instant as RFC 3339 UTC; the zero time is "" (omitted).
func instant(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func toCase(v views.CaseView) caseView {
	out := caseView{
		CaseID: v.ID, SourceType: v.SourceType, SourceSubject: v.SourceSubject, SiteID: v.SiteID,
		Status: v.Status, Severity: v.Severity, Queue: v.Queue,
		OccurrenceCount: v.Occurrence, Escalated: v.Escalated, Assignee: v.Assignee,
		ResolutionCode: v.ResolutionCode, RootCause: v.RootCause, Note: v.Note,
		ResolvedAt:        instant(v.ResolvedAt),
		AutoResolveRuleID: v.RuleID, CorrelatedType: v.CorrelatedType, CorrelatedEventID: v.CorrelatedEventID,
		OpenedAt: instant(v.OpenedAt), LastSeenAt: instant(v.LastSeenAt),
		SLAMinutes: v.SLAMinutes, SLADueAt: instant(v.SLADueAt),
		SourceEventID: v.SourceEventID,
		Audit:         make([]auditView, 0, len(v.Audit)),
		Version:       v.Version,
	}
	// The payload is the frozen JSON object of the opening fact (for
	// StagedHoldShortfall the latest shortfall's, ADR 0018); the REST
	// adapter serves the same bytes as sourcePayload.
	if len(v.SourcePayload) > 0 {
		_ = json.Unmarshal(v.SourcePayload, &out.SourcePayload)
	}
	for _, a := range v.Audit {
		out.Audit = append(out.Audit, auditView{Action: a.Action, Actor: a.Actor, At: instant(a.At)})
	}
	return out
}

func toPolicy(v views.PolicyView) policyView {
	out := policyView{
		SourceType: v.SourceType, Version: v.Version, Severity: v.Severity,
		Queue: v.Queue, SLAMinutes: v.SLAMinutes, DeclaredAt: instant(v.DeclaredAt),
	}
	if v.AutoResolve != nil {
		out.AutoResolve = &autoResolveView{OnType: v.AutoResolve.OnType, WithinMinutes: v.AutoResolve.WithinMinutes}
	}
	return out
}

func toSLAReport(v views.SLAReport) slaReportView {
	return slaReportView{
		GeneratedAt: instant(v.GeneratedAt), OpenCases: v.OpenCases,
		Breached: v.Breached, Escalated: v.Escalated,
		BySeverity: v.BySeverity, ByQueue: v.ByQueue,
	}
}

// --- handlers -----------------------------------------------------------------

func (d Deps) listOpenExceptions(ctx context.Context, in listOpenExceptionsInput) (exceptionListView, error) {
	page, err := d.List.Paged(ctx, in.Status, in.Queue, in.SiteID, in.SourceType, in.Limit, in.Cursor)
	if err != nil {
		return exceptionListView{}, mapError(err)
	}
	out := exceptionListView{Items: make([]caseView, 0, len(page.Items)), NextCursor: page.NextCursor}
	for _, v := range page.Items {
		out.Items = append(out.Items, toCase(v))
	}
	return out, nil
}

func (d Deps) getException(ctx context.Context, in getExceptionInput) (caseView, error) {
	if in.CaseID == "" {
		return caseView{}, toolError("invalid-case-id", "case_id must name the case to read, starting with case-")
	}
	v, err := d.Get.Execute(ctx, in.CaseID)
	if err != nil {
		return caseView{}, mapError(err)
	}
	return toCase(v), nil
}

func (d Deps) getExceptionPolicies(ctx context.Context, _ struct{}) (policyListView, error) {
	items, err := d.Policies.Execute(ctx)
	if err != nil {
		return policyListView{}, mapError(err)
	}
	out := policyListView{Items: make([]policyView, 0, len(items))}
	for _, v := range items {
		out.Items = append(out.Items, toPolicy(v))
	}
	return out, nil
}

func (d Deps) getSLAReport(ctx context.Context, _ struct{}) (slaReportView, error) {
	v, err := d.SLAReport.Execute(ctx)
	if err != nil {
		return slaReportView{}, mapError(err)
	}
	return toSLAReport(v), nil
}

// --- registry -----------------------------------------------------------------

// registerTools adds the four read-only tools. Every tool is annotated
// read-only, idempotent and closed-world; TestToolSurface pins the set and
// fails the build on any write-verb name.
func (d Deps) registerTools(server *mcp.Server) {
	// The annotations stay a per-tool literal (not a shared variable) so the
	// static authority sensor in internal/architecture can read ReadOnlyHint.
	closedWorld := false

	addTool(server, &mcp.Tool{
		Name: "list_open_exceptions",
		Description: "List the exception cases of the warehouse, newest opened first, one page at a time (limit, 1 to 500, omitted means 100; pass the returned next_cursor as cursor to get the next page — it is absent on the last page), optionally narrowed by status " +
			"(OPEN, TRIAGED, ASSIGNED or RESOLVED; omitted means every status, open and resolved alike — resolve " +
			"activity is part of the record), queue, site and/or the CloudEvents source type that opened them. Each " +
			"case carries its dedup identity (source_type, source_subject, site_id), severity, queue, occurrence_count " +
			"(how often the same exception happened), escalated flag, assignee when one exists, the SLA clock " +
			"(sla_minutes, sla_due_at), the frozen source_payload of the opening fact (except StagedHoldShortfall, whose open case records the latest shortfall's payload (ADR 0018)) and the audit trail of accepted " +
			"transitions. Read-only.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: &closedWorld},
		// A pure read of this context's own state.
		Meta: authorityMeta(authorityL1),
	}, d.listOpenExceptions)

	addTool(server, &mcp.Tool{
		Name: "get_exception",
		Description: "Read one exception case by id: the dedup identity, status, severity, queue, occurrence_count, " +
			"escalated flag, assignee, the SLA clock (sla_minutes, sla_due_at), the frozen source_payload (" +
			"except StagedHoldShortfall, whose open case records the latest shortfall's payload (ADR 0018); source_event_id still names the opening event), the " +
			"resolution (resolution_code, root_cause, note, resolved_at) once resolved — manually or auto-resolved, " +
			"which also carries auto_resolve_rule_id and the correlated event — and the audit trail. Read-only; fails " +
			"with case-not-found for an unknown id and invalid-case-id for a blank one.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: &closedWorld},
		// A pure read of this context's own state.
		Meta: authorityMeta(authorityL1),
	}, d.getException)

	addTool(server, &mcp.Tool{
		Name: "get_exception_policies",
		Description: "List the exception policy declared for every source type, ordered by source type: the latest " +
			"version, the severity and queue a new case of that type opens with, sla_minutes, and auto_resolve — " +
			"null when the type has no rule, else {on_type, within_minutes}, the correlated CloudEvents type and " +
			"window within which it auto-resolves the case. Read-only.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: &closedWorld},
		// A pure read of this context's own state.
		Meta: authorityMeta(authorityL1),
	}, d.getExceptionPolicies)

	addTool(server, &mcp.Tool{
		Name: "get_sla_report",
		Description: "Read how the open caseload sits against its SLA clocks at generated_at: open_cases, breached " +
			"(open cases past their sla_due_at), escalated (cases the SLA sweeper flagged) and the open counts " +
			"by_severity and by_queue. Read-only.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: &closedWorld},
		// A pure read of this context's own state (the SLA report read model).
		Meta: authorityMeta(authorityL1),
	}, d.getSLAReport)
}

// addTool registers one tool. A handler error is returned to the SDK as the
// handler's error, which the SDK turns into an isError tool result (never a
// transport/protocol failure), carrying the error text.
func addTool[In, Out any](
	server *mcp.Server,
	tool *mcp.Tool,
	handle func(context.Context, In) (Out, error),
) {
	mcp.AddTool(server, tool, func(ctx context.Context, _ *mcp.CallToolRequest, in In) (*mcp.CallToolResult, Out, error) {
		out, err := handle(ctx, in)
		if err != nil {
			var zero Out
			return nil, zero, err
		}
		return nil, out, nil
	})
}
