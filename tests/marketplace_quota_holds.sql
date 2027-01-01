-- Disposable fixture. Move the hold deadline directly to exercise expiry
-- without sleeping or changing the database clock.
BEGIN;
DO $$
DECLARE
    scope constant text := repeat('b', 64);
    started timestamptz;
    expires timestamptz;
    deadline timestamptz;
    old_ticket text;
    replacement text;
    denied text;
    delay_ms bigint;
BEGIN
    started := clock_timestamp();
    SELECT ticket, wait_ms INTO STRICT old_ticket, delay_ms
    FROM marketplace_quota.try_hold(scope);
    SELECT hold_until, next_allowed_at INTO STRICT expires, deadline
    FROM marketplace_quota.departures WHERE key = scope AND hold_id = old_ticket::uuid;
    IF delay_ms IS DISTINCT FROM 0 OR deadline <> '-infinity'
       OR expires IS NULL OR expires NOT BETWEEN started + interval '6 seconds'
                                            AND clock_timestamp() + interval '6 seconds' THEN
        RAISE EXCEPTION 'holding a free key must only set a six-second lease';
    END IF;
    SELECT ticket, wait_ms INTO STRICT denied, delay_ms FROM marketplace_quota.try_hold(scope);
    IF denied IS NOT NULL OR delay_ms IS NULL OR delay_ms NOT BETWEEN 1 AND 6000
       OR marketplace_quota.release_hold(repeat('c', 64), old_ticket)
       OR marketplace_quota.release_hold(scope, 'invalid') THEN
        RAISE EXCEPTION 'a conflicting caller must neither replace nor release a hold';
    END IF;

    UPDATE marketplace_quota.departures SET hold_until = '-infinity' WHERE key = scope;
    IF marketplace_quota.release_hold(scope, old_ticket) IS DISTINCT FROM false THEN
        RAISE EXCEPTION 'expired hold accepted';
    END IF;
    SELECT ticket, wait_ms INTO STRICT replacement, delay_ms FROM marketplace_quota.try_hold(scope);
    IF replacement IS NULL OR replacement = old_ticket OR delay_ms IS DISTINCT FROM 0
       OR marketplace_quota.release_hold(scope, old_ticket) IS DISTINCT FROM false THEN
        RAISE EXCEPTION 'stale holder could claim a replacement lease';
    END IF;

    PERFORM marketplace_quota.extend_cooldown(scope, 60000);
    SELECT next_allowed_at INTO STRICT deadline FROM marketplace_quota.departures WHERE key = scope;
    IF marketplace_quota.release_hold(scope, replacement) IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'valid owner failed to release a hold after cooldown';
    END IF;
    IF marketplace_quota.release_hold(scope, replacement) IS DISTINCT FROM false
       OR marketplace_quota.try_acquire(scope, 1) <= 0
       OR NOT EXISTS (SELECT FROM marketplace_quota.departures WHERE key = scope
                      AND next_allowed_at = deadline AND hold_id IS NULL AND hold_until IS NULL) THEN
        RAISE EXCEPTION 'release lost a concurrent cooldown or failed to consume the hold';
    END IF;
    SELECT ticket, wait_ms INTO STRICT denied, delay_ms FROM marketplace_quota.try_hold(scope);
    IF denied IS NOT NULL OR delay_ms IS NULL OR delay_ms NOT BETWEEN 1 AND 60000 THEN
        RAISE EXCEPTION 'cooldown must prevent another hold';
    END IF;
    PERFORM marketplace_quota.extend_cooldown(scope, 31622400001);
    SELECT ticket, wait_ms INTO STRICT denied, delay_ms FROM marketplace_quota.try_hold(scope);
    IF denied IS NOT NULL OR delay_ms IS DISTINCT FROM 86400000 THEN
        RAISE EXCEPTION 'infinite cooldown must return a bounded retry delay';
    END IF;

    BEGIN
        PERFORM marketplace_quota.try_hold('invalid');
        RAISE EXCEPTION 'hold accepted an invalid key';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    BEGIN
        PERFORM marketplace_quota.release_hold(NULL, old_ticket);
        RAISE EXCEPTION 'release accepted a null key';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
END
$$;
ROLLBACK;
