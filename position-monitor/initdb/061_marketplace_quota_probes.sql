-- A successful probe may shorten only its own provisional reservation.
-- The old combined deadline has no provenance. Never infer a proof from it.
BEGIN;

ALTER TABLE marketplace_quota.departures
    ADD COLUMN IF NOT EXISTS probe_id uuid,
    ADD COLUMN IF NOT EXISTS probe_credential bytea,
    ADD COLUMN IF NOT EXISTS probe_until timestamptz,
    ADD COLUMN IF NOT EXISTS probe_interval_ms bigint,
    ADD COLUMN IF NOT EXISTS provider_until timestamptz;

-- Keep the provider's deadline even if it is currently hidden by the
-- conservative interval. Other clients still consult next_allowed_at.
CREATE OR REPLACE FUNCTION marketplace_quota.extend_cooldown(
    quota_key text, delay_millis bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    provider_deadline timestamptz;
BEGIN
    IF quota_key IS NULL OR quota_key !~ '^[0-9a-f]{64}$'
       OR delay_millis IS NULL OR delay_millis < 1 THEN
        RAISE EXCEPTION 'invalid marketplace quota input' USING ERRCODE = '22023';
    END IF;

    INSERT INTO marketplace_quota.departures (key, next_allowed_at)
    VALUES (quota_key, '-infinity'::timestamptz)
    ON CONFLICT (key) DO NOTHING;

    PERFORM 1 FROM marketplace_quota.departures WHERE key = quota_key FOR UPDATE;
    provider_deadline := CASE
        WHEN delay_millis > 31622400000 THEN 'infinity'::timestamptz
        ELSE clock_timestamp() + delay_millis * interval '1 millisecond'
    END;
    UPDATE marketplace_quota.departures
    SET next_allowed_at = greatest(next_allowed_at, provider_deadline),
        provider_until = greatest(provider_until, provider_deadline)
    WHERE key = quota_key;
END
$$;

-- An opaque credential digest identifies a proof within one seller bucket.
-- A pending probe is never proof, including after a cancellation or crash.
CREATE OR REPLACE FUNCTION marketplace_quota.try_probe(
    quota_key text, credential_hash bytea, provisional_ms bigint, confirmed_ms bigint
)
RETURNS TABLE (ticket text, wait_ms bigint)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    verified boolean;
    issued uuid;
    remaining_ms bigint;
BEGIN
    IF credential_hash IS NULL OR octet_length(credential_hash) <> 32
       OR provisional_ms IS NULL OR provisional_ms NOT BETWEEN 1 AND 86400000
       OR confirmed_ms IS NULL OR confirmed_ms NOT BETWEEN 1 AND provisional_ms THEN
        RAISE EXCEPTION 'invalid marketplace quota probe' USING ERRCODE = '22023';
    END IF;
    SELECT probe_id IS NULL AND probe_credential = credential_hash
    INTO verified FROM marketplace_quota.departures WHERE key = quota_key FOR UPDATE;

    -- try_acquire validates the key, locks even a newly created row and
    -- refuses outstanding reservations including legacy provider deadlines.
    remaining_ms := marketplace_quota.try_acquire(
        quota_key, CASE WHEN verified THEN confirmed_ms ELSE provisional_ms END
    );
    IF remaining_ms = 0 AND verified IS NOT TRUE THEN
        issued := gen_random_uuid();
        UPDATE marketplace_quota.departures
        SET probe_id = issued, probe_credential = credential_hash,
            probe_until = next_allowed_at, probe_interval_ms = confirmed_ms
        WHERE key = quota_key;
    END IF;
    RETURN QUERY SELECT issued::text, remaining_ms;
END
$$;

CREATE OR REPLACE FUNCTION marketplace_quota.confirm_probe(quota_key text, ticket text)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    expires_at timestamptz;
    database_now timestamptz;
BEGIN
    IF quota_key IS NULL OR quota_key !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'invalid marketplace quota input' USING ERRCODE = '22023';
    END IF;
    SELECT probe_until INTO expires_at
    FROM marketplace_quota.departures
    WHERE key = quota_key AND probe_id::text = ticket
      AND next_allowed_at = greatest(probe_until, provider_until)
    FOR UPDATE;
    database_now := clock_timestamp();
    IF expires_at IS NULL OR expires_at <= database_now THEN
        RETURN false;
    END IF;

    UPDATE marketplace_quota.departures
    SET next_allowed_at = greatest(
            provider_until,
            database_now + probe_interval_ms * interval '1 millisecond'
        ),
        probe_id = NULL, probe_until = NULL, probe_interval_ms = NULL
    WHERE key = quota_key;
    RETURN true;
END
$$;

REVOKE ALL ON FUNCTION marketplace_quota.try_probe(text,bytea,bigint,bigint),
    marketplace_quota.confirm_probe(text,text)
    FROM PUBLIC,position_reader,report_worker,position_collector,
         report_collector,report_refresh_requester,control_writer,
         ozon_control_planner,ozon_control_executor,wb_automation_writer;
GRANT EXECUTE ON FUNCTION marketplace_quota.try_probe(text,bytea,bigint,bigint),
    marketplace_quota.confirm_probe(text,text)
    TO position_collector,report_collector;
COMMIT;
