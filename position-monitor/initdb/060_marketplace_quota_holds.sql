-- Reserve the right to attempt a departure while the worker persists its
-- local intent. Do not spend the quota, advance a deadline or pin a session.
BEGIN;

ALTER TABLE marketplace_quota.departures
    ADD COLUMN IF NOT EXISTS hold_id uuid,
    ADD COLUMN IF NOT EXISTS hold_until timestamptz;

CREATE OR REPLACE FUNCTION marketplace_quota.try_hold(quota_key text)
RETURNS TABLE (ticket text, wait_ms bigint)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    deadline timestamptz;
    database_now timestamptz;
    new_hold uuid;
BEGIN
    IF quota_key IS NULL OR quota_key !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'invalid marketplace quota input' USING ERRCODE = '22023';
    END IF;

    INSERT INTO marketplace_quota.departures (key, next_allowed_at)
    VALUES (quota_key, '-infinity'::timestamptz)
    ON CONFLICT (key) DO NOTHING;

    SELECT greatest(next_allowed_at, hold_until) INTO STRICT deadline
    FROM marketplace_quota.departures WHERE key = quota_key FOR UPDATE;
    -- The lock may have waited longer than the previous hold.
    database_now := clock_timestamp();
    IF deadline = 'infinity'::timestamptz THEN
        RETURN QUERY SELECT NULL::text, 86400000::bigint;
    ELSIF deadline > database_now THEN
        RETURN QUERY SELECT NULL::text, ceil(extract(epoch FROM deadline - database_now) * 1000)::bigint;
    ELSE
        new_hold := gen_random_uuid();
        UPDATE marketplace_quota.departures
        SET hold_id = new_hold, hold_until = database_now + interval '6 seconds'
        WHERE key = quota_key;
        RETURN QUERY SELECT new_hold::text, 0::bigint;
    END IF;
END
$$;

-- A successful release and the final try_acquire run in one short transaction.
-- A cooldown arriving during the local write must survive the release.
CREATE OR REPLACE FUNCTION marketplace_quota.release_hold(quota_key text, ticket text)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    expires_at timestamptz;
BEGIN
    IF quota_key IS NULL OR quota_key !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'invalid marketplace quota input' USING ERRCODE = '22023';
    END IF;

    SELECT hold_until INTO expires_at
    FROM marketplace_quota.departures
    WHERE key = quota_key AND hold_id::text = ticket FOR UPDATE;
    IF expires_at IS NULL OR expires_at <= clock_timestamp() THEN
        RETURN false;
    END IF;

    UPDATE marketplace_quota.departures
    SET hold_id = NULL, hold_until = NULL
    WHERE key = quota_key;
    RETURN true;
END
$$;

REVOKE ALL ON FUNCTION marketplace_quota.try_hold(text),
    marketplace_quota.release_hold(text,text)
    FROM PUBLIC,position_reader,report_worker,position_collector,
         report_collector,report_refresh_requester,control_writer,
         ozon_control_planner,ozon_control_executor,wb_automation_writer;
GRANT EXECUTE ON FUNCTION marketplace_quota.try_hold(text),
    marketplace_quota.release_hold(text,text)
    TO position_collector,report_collector,report_refresh_requester,control_writer,
       ozon_control_planner,ozon_control_executor,wb_automation_writer;

COMMIT;
