-- 0008_manual_exception_policy.down.sql: recreate the previous schema exactly —
-- no manual policy row. POST /exceptions then answers 422 policy-undeclared.
DELETE FROM exception_policies
WHERE source_type = 'com.warehouse.wes.exception-management.exceptioncase.ManualException';
