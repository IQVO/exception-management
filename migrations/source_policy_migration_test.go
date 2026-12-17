package migrations_test

import (
	"strings"
	"testing"

	"github.com/claudioed/exception-management/migrations"
)

// policyMigration is one numbered policy-seed pair and the rows its up
// file must declare.
type policyMigration struct {
	name string
	rows []string
}

// assertPolicyMigration checks that the up file declares every row and is
// re-runnable, and that the down file deletes them.
func assertPolicyMigration(t *testing.T, m policyMigration) {
	t.Helper()
	up, err := migrations.FS.ReadFile(m.name + ".up.sql")
	if err != nil {
		t.Fatal(err)
	}
	sql := string(up)
	for _, row := range m.rows {
		if !strings.Contains(sql, row) {
			t.Errorf("%s up migration lacks row %s", m.name, row)
		}
	}
	if !strings.Contains(sql, "ON CONFLICT (source_type, version) DO NOTHING") {
		t.Errorf("%s up migration must be re-runnable (ON CONFLICT DO NOTHING)", m.name)
	}
	down, err := migrations.FS.ReadFile(m.name + ".down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(down), "DELETE FROM exception_policies") {
		t.Errorf("%s down migration must delete its rows", m.name)
	}
}

// TestStagedHoldShortfallPolicyMigration pins the default routing of a
// receiving-hold shortfall (ADR 0018): MEDIUM / inventory / 60 minutes.
func TestStagedHoldShortfallPolicyMigration(t *testing.T) {
	assertPolicyMigration(t, policyMigration{
		name: "0008_staged_hold_shortfall_policy",
		rows: []string{"('com.warehouse.wms.inventory-storage.stock.StagedHoldShortfall', 1, 'MEDIUM', 'inventory', 60, now())"},
	})
}

// TestStoragePositionBlockedPolicyMigration pins the default routing of a
// blocked rack position (ADR 0020): HIGH / asrs-operations / 30 minutes.
func TestStoragePositionBlockedPolicyMigration(t *testing.T) {
	assertPolicyMigration(t, policyMigration{
		name: "0009_storage_position_blocked_policy",
		rows: []string{"('com.warehouse.wes.asrs-control.positionblock.StoragePositionBlocked', 1, 'HIGH', 'asrs-operations', 30, now())"},
	})
}
