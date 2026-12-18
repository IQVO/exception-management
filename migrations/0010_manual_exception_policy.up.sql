-- 0008_manual_exception_policy.up.sql: the default routing of the one source
-- type an operator may open a case under by hand (POST /exceptions, ADR 0017).
-- It is NOT a producer's type, so a person can never forge a producer's fact.
--
-- MEDIUM severity, queue ps-manual, 120 minutes: all three are PLACEHOLDERS
-- the owner confirms through ADR 0017 before the endpoint is released;
-- operators redeclare through the policy API (append-only versions, ADR 0002),
-- which changes only new cases. Without the row POST /exceptions answers
-- 422 policy-undeclared.
INSERT INTO exception_policies (source_type, version, severity, queue, sla_minutes, declared_at)
VALUES
    ('com.warehouse.wes.exception-management.exceptioncase.ManualException', 1, 'MEDIUM', 'ps-manual', 120, now())
ON CONFLICT (source_type, version) DO NOTHING;
