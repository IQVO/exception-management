-- 0009_storage_position_blocked_policy.up.sql: the default routing of
-- asrs-control's StoragePositionBlocked (ADR 0020). A storage map mismatch
-- took a rack position out of use until an operator releases it: HIGH,
-- queue asrs-operations, 30 minutes. StoragePositionUnblocked closes the
-- case and needs no policy. Operators redeclare through the policy API
-- (append-only versions, ADR 0002).
INSERT INTO exception_policies (source_type, version, severity, queue, sla_minutes, declared_at)
VALUES
    ('com.warehouse.wes.asrs-control.positionblock.StoragePositionBlocked', 1, 'HIGH', 'asrs-operations', 30, now())
ON CONFLICT (source_type, version) DO NOTHING;
