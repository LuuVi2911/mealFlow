CREATE TABLE browse_heartbeat (
    singleton boolean PRIMARY KEY CHECK (singleton),
    source_id uuid NOT NULL DEFAULT gen_random_uuid(),
    written_at timestamptz,
    wal_position pg_lsn,
    timeline integer
);
INSERT INTO browse_heartbeat(singleton) VALUES (true);

-- Expose the receiver state without granting access to replication connection details.
CREATE FUNCTION browse_lag_us(expected uuid) RETURNS bigint LANGUAGE sql VOLATILE
SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT ceil(extract(epoch FROM (clock_timestamp()-h.written_at))*1000000)::bigint
    FROM public.browse_heartbeat h JOIN pg_catalog.pg_stat_wal_receiver r ON r.received_tli=h.timeline
    WHERE h.singleton AND h.source_id=expected AND r.status='streaming'
      AND pg_is_in_recovery() AND NOT pg_is_wal_replay_paused()
      AND pg_last_wal_replay_lsn()>=h.wal_position
$$;
REVOKE ALL ON FUNCTION browse_lag_us(uuid) FROM PUBLIC;
