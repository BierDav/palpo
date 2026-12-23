CREATE OR REPLACE FUNCTION palpo_locked_stream_sn(
    modes text[],
    keys bigint[],
    seconds int[],
    scopes text[]
) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    i int;
    sn bigint;
    lock_mode text;
BEGIN
    IF coalesce(array_length(modes, 1), 0) <> coalesce(array_length(keys, 1), 0)
        OR coalesce(array_length(modes, 1), 0) <> coalesce(array_length(seconds, 1), 0)
        OR coalesce(array_length(modes, 1), 0) <> coalesce(array_length(scopes, 1), 0)
    THEN
        RAISE EXCEPTION 'palpo_locked_stream_sn: lock arrays must have equal length';
    END IF;

    FOR i IN 1..coalesce(array_length(modes, 1), 0) LOOP
        -- Older fork instances encode the mode and key type separately.
        lock_mode := modes[i];
        IF lock_mode IN ('s', 'x') THEN
            lock_mode := (CASE lock_mode WHEN 's' THEN 'shared_' ELSE 'exclusive_' END)
                || (CASE WHEN scopes[i] IS NOT NULL THEN 'hash'
                         WHEN seconds[i] IS NOT NULL THEN 'pair'
                         ELSE 'key' END);
        END IF;

        IF lock_mode = 'shared_key' THEN
            PERFORM pg_advisory_xact_lock_shared(keys[i]);
        ELSIF lock_mode = 'exclusive_key' THEN
            PERFORM pg_advisory_xact_lock(keys[i]);
        ELSIF lock_mode = 'shared_pair' THEN
            PERFORM pg_advisory_xact_lock_shared(keys[i]::int, seconds[i]);
        ELSIF lock_mode = 'exclusive_pair' THEN
            PERFORM pg_advisory_xact_lock(keys[i]::int, seconds[i]);
        ELSIF lock_mode = 'shared_hash' THEN
            PERFORM pg_advisory_xact_lock_shared(hashtextextended(scopes[i], keys[i]));
        ELSIF lock_mode = 'exclusive_hash' THEN
            PERFORM pg_advisory_xact_lock(hashtextextended(scopes[i], keys[i]));
        ELSE
            RAISE EXCEPTION 'palpo_locked_stream_sn: unknown lock mode %', lock_mode;
        END IF;
    END LOOP;

    SELECT last_value INTO sn FROM occur_sn_seq;
    RETURN sn;
END;
$$;
