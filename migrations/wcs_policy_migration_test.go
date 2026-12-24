package migrations_test

import (
	"strings"
	"testing"

	"github.com/claudioed/exception-management/migrations"
)

// TestWCSPolicyMigration_DeclaresTheTwoPlaceholderRows pins the default
// routing of material-flow-control's facts (ADR 0016): HIGH / wcs-operations
// / 30 minutes for a held container, MEDIUM / wcs-operations / 60 minutes for
// a failed transport order. Placeholders the owner confirms; operators
// redeclare through the policy API (append-only versions).
func TestWCSPolicyMigration_DeclaresTheTwoPlaceholderRows(t *testing.T) {
	up, err := migrations.FS.ReadFile("0007_wcs_exception_policies.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	sql := string(up)
	for _, row := range []string{
		"('com.warehouse.wes.material-flow-control.containertrack.ContainerSentToClarification', 1, 'HIGH', 'wcs-operations', 30, now())",
		"('com.warehouse.wes.material-flow-control.transportorder.TransportFailed', 1, 'MEDIUM', 'wcs-operations', 60, now())",
	} {
		if !strings.Contains(sql, row) {
			t.Errorf("up migration lacks row %s", row)
		}
	}
	if !strings.Contains(sql, "ON CONFLICT (source_type, version) DO NOTHING") {
		t.Error("up migration must be re-runnable (ON CONFLICT DO NOTHING)")
	}
	down, err := migrations.FS.ReadFile("0007_wcs_exception_policies.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(down), "DELETE FROM exception_policies") {
		t.Error("down migration must delete the two rows")
	}
}
