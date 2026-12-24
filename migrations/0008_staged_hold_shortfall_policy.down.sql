-- 0008_staged_hold_shortfall_policy.down.sql: no StagedHoldShortfall policy.
-- With no declared version the fact is the ADR 0002 policy skip (WARN,
-- commit past).
DELETE FROM exception_policies
WHERE source_type = 'com.warehouse.wms.inventory-storage.stock.StagedHoldShortfall';
