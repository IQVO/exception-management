-- 0009_storage_position_blocked_policy.down.sql: no StoragePositionBlocked
-- policy. With no declared version the fact is the ADR 0002 policy skip
-- (WARN, commit past).
DELETE FROM exception_policies
WHERE source_type = 'com.warehouse.wes.asrs-control.positionblock.StoragePositionBlocked';
