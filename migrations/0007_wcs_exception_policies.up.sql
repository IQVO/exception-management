-- 0007_wcs_exception_policies.up.sql: the default routing of
-- material-flow-control's WCS facts (ADR 0016). Inert while
-- MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE is off: no consumer reads the topic,
-- so no fact reaches these rows.
--
-- ContainerSentToClarification: a container held at clarification is never
-- dispatched until a person resolves it through material-flow-control
-- (POST /container-tracks/{id}/clarification-resolution): HIGH, 30 minutes.
-- TransportFailed (reason SUBSYSTEM_FAULT or TIMEOUT only): the transport
-- order ended without reaching its destination: MEDIUM, 60 minutes.
-- Queue wcs-operations and both SLAs are PLACEHOLDERS the owner confirms
-- before the mode is flipped; operators redeclare through the policy API
-- (append-only versions, ADR 0002), which changes only new cases.
INSERT INTO exception_policies (source_type, version, severity, queue, sla_minutes, declared_at)
VALUES
    ('com.warehouse.wes.material-flow-control.containertrack.ContainerSentToClarification', 1, 'HIGH', 'wcs-operations', 30, now()),
    ('com.warehouse.wes.material-flow-control.transportorder.TransportFailed', 1, 'MEDIUM', 'wcs-operations', 60, now())
ON CONFLICT (source_type, version) DO NOTHING;
