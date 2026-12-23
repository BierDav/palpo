-- Take transaction-scoped advisory locks strictly in array order, then read
-- occur_sn_seq, in one statement. Sync token snapshots call this outside an
-- explicit transaction, so the locks are held for exactly one round trip and
-- released when the statement's implicit transaction commits.
--
-- Element i is a shared lock when modes[i] = 's' and exclusive when 'x'. Its
-- key is hashtextextended(scopes[i], keys[i]) when scopes[i] is set, the
-- two-integer key (keys[i], seconds[i]) when seconds[i] is set, and the
-- bigint keys[i] otherwise.
CREATE OR REPLACE FUNCTION palpo_locked_stream_sn(
    modes text[],
    keys bigint[],
    seconds integer[],
    scopes text[]
) RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    i integer;
    exclusive boolean;
BEGIN
    FOR i IN 1 .. coalesce(array_length(modes, 1), 0) LOOP
        IF modes[i] = 'x' THEN
            exclusive := true;
        ELSIF modes[i] = 's' THEN
            exclusive := false;
        ELSE
            RAISE EXCEPTION 'unknown advisory lock mode %', modes[i];
        END IF;
        IF scopes[i] IS NOT NULL THEN
            IF exclusive THEN
                PERFORM pg_advisory_xact_lock(hashtextextended(scopes[i], keys[i]));
            ELSE
                PERFORM pg_advisory_xact_lock_shared(hashtextextended(scopes[i], keys[i]));
            END IF;
        ELSIF seconds[i] IS NOT NULL THEN
            IF exclusive THEN
                PERFORM pg_advisory_xact_lock(keys[i]::integer, seconds[i]);
            ELSE
                PERFORM pg_advisory_xact_lock_shared(keys[i]::integer, seconds[i]);
            END IF;
        ELSIF exclusive THEN
            PERFORM pg_advisory_xact_lock(keys[i]);
        ELSE
            PERFORM pg_advisory_xact_lock_shared(keys[i]);
        END IF;
    END LOOP;
    RETURN (SELECT last_value FROM occur_sn_seq);
END
$$;
