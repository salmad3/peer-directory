-- Run once as the database administrator in a dedicated database.
-- Give the application login membership in directory_api only.
BEGIN;
CREATE ROLE directory_owner NOLOGIN;
CREATE ROLE directory_api NOLOGIN;
GRANT pg_read_all_stats TO directory_owner;
CREATE SCHEMA directory AUTHORIZATION directory_owner;
SET LOCAL ROLE directory_owner;

CREATE TABLE directory.policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    max_entries integer NOT NULL CHECK (max_entries BETWEEN 1 AND 4096)
);

CREATE TABLE directory.lease (
    tenant text NOT NULL,
    key text NOT NULL,
    principal text NOT NULL,
    generation text NOT NULL,
    address inet NOT NULL,
    port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
    granted_ms integer NOT NULL CHECK (granted_ms BETWEEN 100 AND 3600000),
    expires timestamptz NOT NULL,
    PRIMARY KEY (tenant, key)
);
CREATE INDEX lease_expiry ON directory.lease (tenant, expires);
-- Each native adapter submits a single autocommit statement. The API role
-- never needs table privileges. Authentication happens in the adapter.
CREATE FUNCTION directory.apply(
    org text, actor text, capacity integer, command text, body bytea,
    OUT result text, OUT payload bytea
) RETURNS record
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    args text[] := string_to_array(command, ' ');
    op text := args[1];
    name text := args[2];
    item directory.lease%ROWTYPE;
    ttl integer;
    instant timestamptz;
    live boolean;
BEGIN
    result := 'ERR IO';
    payload := ''::bytea;
    -- Never route a request to an independent local store when the
    -- database is read-only, asynchronous, or missing its designated peer.
    IF pg_is_in_recovery()
       OR current_setting('fsync') <> 'on'
       OR current_setting('full_page_writes') <> 'on'
       OR current_setting('synchronous_commit') <> 'remote_apply'
       OR current_setting('transaction_isolation') <> 'read committed'
       OR current_setting('synchronous_standby_names') = ''
       OR NOT EXISTS (SELECT FROM pg_stat_replication
                      WHERE state = 'streaming' AND sync_state IN ('sync', 'quorum'))
       OR NOT EXISTS (SELECT FROM directory.policy WHERE max_entries = capacity)
    THEN
        RETURN;
    END IF;
    -- A connected standby can stop applying WAL. Three long waits
    -- indicate a shard-wide stall. Avoid feeding more requests into
    -- SyncRep after the clients have disconnected. Simultaneous calls
    -- can still race this check, so cap the service login separately.
    IF EXISTS (SELECT FROM pg_stat_activity
               WHERE datname = current_database() AND usename = session_user
                 AND wait_event = 'SyncRep'
                 AND query_start < statement_timestamp() - interval '2 seconds'
               OFFSET 2) THEN
        RETURN;
    END IF;
    IF org IS NULL OR actor IS NULL OR org !~ '^[a-z0-9_-]{1,64}$'
       OR actor !~ '^[a-z0-9_-]{1,64}$' OR command IS NULL
       OR octet_length(command) > 447 OR body IS NULL OR name IS NULL
    THEN
        result := 'ERR BAD';
        RETURN;
    END IF;

    result := 'ERR BAD';
    IF octet_length(body) <> 0 OR name !~ '^[a-z0-9_-]{1,64}$'
       OR op NOT IN ('CLAIM', 'RENEW', 'DROP', 'LOOKUP')
       OR cardinality(args) <> (CASE op WHEN 'CLAIM' THEN 5 WHEN 'RENEW' THEN 4
                                       WHEN 'DROP' THEN 3 ELSE 2 END)
    THEN
        RETURN;
    END IF;
    IF op IN ('DROP', 'RENEW') AND args[3] !~ '^[0-9a-f]{32}$' THEN
        RETURN;
    END IF;
    IF op IN ('CLAIM', 'RENEW') THEN
        IF args[cardinality(args)] !~ '^[1-9][0-9]{2,6}$' THEN RETURN; END IF;
        ttl := args[cardinality(args)]::integer;
        IF ttl > 3600000 THEN RETURN; END IF;
    END IF;
    IF op = 'CLAIM' THEN
        IF args[3] !~ '^[0-9.]{7,15}$' OR args[4] !~ '^[1-9][0-9]{0,4}$' THEN RETURN; END IF;
        IF args[4]::integer > 65535 OR NOT pg_input_is_valid(args[3], 'inet') THEN RETURN; END IF;
        IF host(args[3]::inet) <> args[3] THEN RETURN; END IF;
    END IF;

    -- Serialize quota decisions and state changes across all frontends.
    -- Subsequent statements take fresh snapshots at READ COMMITTED.
    IF op = 'LOOKUP' THEN
        PERFORM pg_advisory_xact_lock_shared(hashtextextended('directory/' || org, 0));
    ELSE
        PERFORM pg_advisory_xact_lock(hashtextextended('directory/' || org, 0));
    END IF;

    -- Transaction timestamps can precede the tenant lock by several seconds.
    instant := clock_timestamp();
    SELECT * INTO item FROM directory.lease WHERE tenant = org AND key = name;
    live := FOUND AND item.expires > instant;
    -- Only a logged mutation can return directly. Reads and no-ops
    -- need a transactional WAL marker to wait for the same replay barrier.
    <<request>>
    BEGIN
        IF op = 'CLAIM' THEN
            IF live THEN result := 'ERR TAKEN'; EXIT request; END IF;
            DELETE FROM directory.lease WHERE tenant = org AND expires <= instant;
            IF (SELECT count(*) FROM directory.lease WHERE tenant = org) >= capacity THEN
                result := 'ERR FULL';
                EXIT request;
            END IF;
            item.generation := replace(gen_random_uuid()::text, '-', '');
            INSERT INTO directory.lease VALUES (
                org, name, actor, item.generation, args[3]::inet, args[4]::integer, ttl,
                instant + ttl * interval '1 millisecond'
            );
            result := 'OK LEASE ' || item.generation;
            RETURN;
        ELSIF NOT live THEN
            result := 'ERR MISSING';
        ELSIF op = 'LOOKUP' THEN
            result := format('OK AT %s %s %s', host(item.address), item.port,
                             least(item.granted_ms,
                                   ceil(extract(epoch FROM item.expires - instant) * 1000))::integer);
        ELSIF item.principal <> actor OR item.generation <> args[3] THEN
            result := 'ERR STALE';
        ELSIF op = 'RENEW' THEN
            UPDATE directory.lease SET granted_ms = ttl, expires = instant + ttl * interval '1 millisecond'
            WHERE tenant = org AND key = name;
            result := 'OK';
            RETURN;
        ELSE
            DELETE FROM directory.lease WHERE tenant = org AND key = name;
            result := 'OK';
            RETURN;
        END IF;
    END request;
    PERFORM pg_logical_emit_message(true, 'directory', ''::text);
END;
$$;
REVOKE ALL ON FUNCTION directory.apply(text,text,integer,text,bytea) FROM PUBLIC;
GRANT USAGE ON SCHEMA directory TO directory_api;
GRANT EXECUTE ON FUNCTION directory.apply(text,text,integer,text,bytea) TO directory_api;
COMMIT;
