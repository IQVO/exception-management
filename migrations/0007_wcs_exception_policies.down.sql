-- 0007_wcs_exception_policies.down.sql: recreate the previous schema exactly —
-- no WCS policy rows. With no declared version a WCS fact is the ADR 0002
-- policy skip (WARN, commit past).
DELETE FROM exception_policies
WHERE source_type IN (
    'com.warehouse.wes.material-flow-control.containertrack.ContainerSentToClarification',
    'com.warehouse.wes.material-flow-control.transportorder.TransportFailed'
);
