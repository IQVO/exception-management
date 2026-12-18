package migrations_test

import (
	"strings"
	"testing"

	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/migrations"
)

// TestManualPolicyMigration_DeclaresThePlaceholderRow pins the default routing
// of the operator lane (ADR 0017): MEDIUM / ps-manual / 120 minutes under the
// one manual source type. Placeholders the owner confirms; operators
// redeclare through the policy API (append-only versions).
func TestManualPolicyMigration_DeclaresThePlaceholderRow(t *testing.T) {
	up, err := migrations.FS.ReadFile("0010_manual_exception_policy.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	sql := string(up)
	row := "('" + usecases.ManualExceptionType + "', 1, 'MEDIUM', 'ps-manual', 120, now())"
	if !strings.Contains(sql, row) {
		t.Errorf("up migration lacks row %s", row)
	}
	if !strings.Contains(sql, "ON CONFLICT (source_type, version) DO NOTHING") {
		t.Error("up migration must be re-runnable (ON CONFLICT DO NOTHING)")
	}
	down, err := migrations.FS.ReadFile("0010_manual_exception_policy.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(down), "DELETE FROM exception_policies") || !strings.Contains(string(down), usecases.ManualExceptionType) {
		t.Error("down migration must delete the manual row")
	}
}
