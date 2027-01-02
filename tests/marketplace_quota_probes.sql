-- Synthetic credentials and deadlines. Test expiration without changing time.
BEGIN;
DO $$
DECLARE
    seller constant text := repeat('6',64);
    initial_key constant bytea := sha256('fixture-a'::bytea);
    rotated_key constant bytea := sha256('fixture-b'::bytea);
    probe text;
    replacement text;
    remaining bigint;
BEGIN
    SELECT ticket, wait_ms INTO STRICT probe, remaining
    FROM marketplace_quota.try_probe(seller, initial_key, 43200000, 60000);
    IF probe IS NULL OR remaining IS DISTINCT FROM 0
       OR marketplace_quota.try_acquire(seller, 1) NOT BETWEEN 43190000 AND 43200000
       OR marketplace_quota.confirm_probe(seller, 'wrong ticket')
       OR marketplace_quota.confirm_probe(repeat('5',64), probe) THEN
        RAISE EXCEPTION 'a new probe requires a private ticket and a 12-hour reservation';
    END IF;
    PERFORM marketplace_quota.extend_cooldown(seller, 7200000);
    PERFORM marketplace_quota.extend_cooldown(seller, 5000);
    IF NOT marketplace_quota.confirm_probe(seller, probe) THEN
        RAISE EXCEPTION 'current probe rejected';
    END IF;
    IF marketplace_quota.confirm_probe(seller, probe)
       OR marketplace_quota.try_acquire(seller, 1) NOT BETWEEN 7190000 AND 7200000 THEN
        RAISE EXCEPTION 'reused ticket or lost provider deadline';
    END IF;

    UPDATE marketplace_quota.departures SET next_allowed_at = '-infinity',
        provider_until = '-infinity' WHERE key = seller;
    SELECT ticket, wait_ms INTO STRICT probe, remaining
    FROM marketplace_quota.try_probe(seller, initial_key, 43200000, 60000);
    IF probe IS NOT NULL OR remaining IS DISTINCT FROM 0
       OR marketplace_quota.try_acquire(seller, 1) NOT BETWEEN 50000 AND 60000 THEN
        RAISE EXCEPTION 'same credential needs the verified interval';
    END IF;

    UPDATE marketplace_quota.departures SET next_allowed_at = '-infinity' WHERE key = seller;
    SELECT ticket, wait_ms INTO STRICT probe, remaining
    FROM marketplace_quota.try_probe(seller, rotated_key, 43200000, 60000);
    IF probe IS NULL OR remaining IS DISTINCT FROM 0
       OR marketplace_quota.try_acquire(seller, 1) NOT BETWEEN 43190000 AND 43200000 THEN
        RAISE EXCEPTION 'rotated credential inherited a proof';
    END IF;
    UPDATE marketplace_quota.departures SET next_allowed_at = '-infinity',
        probe_until = '-infinity' WHERE key = seller;
    IF marketplace_quota.confirm_probe(seller, probe) THEN
        RAISE EXCEPTION 'expired probe accepted';
    END IF;
    SELECT ticket, wait_ms INTO STRICT replacement, remaining
    FROM marketplace_quota.try_probe(seller, rotated_key, 43200000, 60000);
    IF replacement IS NULL OR replacement = probe OR remaining IS DISTINCT FROM 0
       OR marketplace_quota.confirm_probe(seller, probe) THEN
        RAISE EXCEPTION 'expired probe affected its successor';
    END IF;
    PERFORM marketplace_quota.extend_cooldown(seller, 86400000);
    IF NOT marketplace_quota.confirm_probe(seller, replacement)
       OR marketplace_quota.try_acquire(seller, 1) NOT BETWEEN 86390000 AND 86400000 THEN
        RAISE EXCEPTION 'lost provider deadline above provisional interval';
    END IF;
    BEGIN
        PERFORM marketplace_quota.try_probe(seller, NULL, 3600000, 1000);
        RAISE EXCEPTION 'accepted a missing credential fingerprint';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    BEGIN
        PERFORM marketplace_quota.try_probe(seller, initial_key, 3600000, 0);
        RAISE EXCEPTION 'accepted a zero interval';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    BEGIN
        PERFORM marketplace_quota.confirm_probe(NULL, probe);
        RAISE EXCEPTION 'accepted a null quota key';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
END
$$;
ROLLBACK;
