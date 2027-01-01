-- Shared by the database image and the isolated pg_restore verifier.
-- One boolean, no terminator so the healthcheck can embed it as a subquery.
WITH clients(role_name, admitted) AS (VALUES
    ('position_collector', true), ('report_collector', true),
    ('report_refresh_requester', true), ('control_writer', true),
    ('ozon_control_planner', true), ('ozon_control_executor', true),
    ('wb_automation_writer', true), ('report_worker', false),
    ('position_reader', false), ('report_cost_importer', false)
), routines AS (
    SELECT p.oid, p.prosecdef, p.proconfig, p.proname
    FROM (VALUES
        ('marketplace_quota.try_acquire(text,bigint)', 'bigint'),
        ('marketplace_quota.extend_cooldown(text,bigint)', 'void'),
        ('marketplace_quota.try_hold(text)', 'TABLE(ticket text, wait_ms bigint)'),
        ('marketplace_quota.release_hold(text,text)', 'boolean'),
        ('marketplace_quota.try_probe(text,bytea,bigint,bigint)', 'TABLE(ticket text, wait_ms bigint)'),
        ('marketplace_quota.confirm_probe(text,text)', 'boolean')
    ) AS required(signature, result_type)
    JOIN pg_catalog.pg_proc p ON p.oid = to_regprocedure(signature)
    WHERE p.prokind = 'f' AND pg_get_function_result(p.oid) = required.result_type
)
SELECT (SELECT count(*) = 6 FROM routines)
    AND NOT EXISTS (
        SELECT FROM pg_catalog.pg_proc f CROSS JOIN clients
        WHERE f.pronamespace = to_regnamespace('marketplace_quota')
          AND f.oid NOT IN (SELECT oid FROM routines)
          AND has_function_privilege(role_name, f.oid, 'EXECUTE')
    )
    AND (
        SELECT count(*) = 7
        FROM pg_catalog.pg_attribute
        WHERE attrelid = to_regclass('marketplace_quota.departures')
          AND NOT attisdropped AND NOT attnotnull
          AND (attname, atttypid) IN (
              ('hold_id', 'uuid'::regtype),
              ('hold_until', 'timestamptz'::regtype),
              ('probe_id', 'uuid'::regtype),
              ('probe_credential', 'bytea'::regtype),
              ('probe_until', 'timestamptz'::regtype),
              ('probe_interval_ms', 'bigint'::regtype),
              ('provider_until', 'timestamptz'::regtype)
          )
    )
    AND NOT EXISTS (
        SELECT FROM clients
        WHERE has_schema_privilege(role_name, 'marketplace_quota', 'USAGE') IS DISTINCT FROM admitted
           OR has_schema_privilege(role_name, 'marketplace_quota', 'CREATE')
           OR has_table_privilege(role_name, 'marketplace_quota.departures',
                                  'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
           OR has_any_column_privilege(role_name, 'marketplace_quota.departures',
                                       'SELECT,INSERT,UPDATE,REFERENCES')
    )
    AND NOT EXISTS (
        SELECT FROM routines CROSS JOIN clients
        WHERE NOT prosecdef OR proconfig IS DISTINCT FROM ARRAY['search_path=pg_catalog']
           OR has_function_privilege(role_name, oid, 'EXECUTE') IS DISTINCT FROM
              CASE WHEN proname IN ('try_probe', 'confirm_probe')
                   THEN role_name IN ('position_collector', 'report_collector')
                   ELSE admitted END
    )
