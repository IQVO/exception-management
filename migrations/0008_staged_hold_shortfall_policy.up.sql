-- 0008_staged_hold_shortfall_policy.up.sql: the default routing of
-- inventory-storage's StagedHoldShortfall (ADR 0018). A receiving hold named
-- more units than were still staged; the rest was already stowed and is not
-- held, so a person decides what to do with it: MEDIUM, queue inventory, 60
-- minutes. Operators redeclare through the policy API (append-only versions,
-- ADR 0002), which changes only new cases.
INSERT INTO exception_policies (source_type, version, severity, queue, sla_minutes, declared_at)
VALUES
    ('com.warehouse.wms.inventory-storage.stock.StagedHoldShortfall', 1, 'MEDIUM', 'inventory', 60, now())
ON CONFLICT (source_type, version) DO NOTHING;
