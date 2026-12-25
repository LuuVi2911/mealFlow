-- name: AdvanceOrderVersion :one
INSERT INTO recipient_order_versions(recipient_id,order_id,last_version) VALUES($1,$2,$3)
ON CONFLICT(recipient_id,order_id) DO UPDATE SET last_version=EXCLUDED.last_version
WHERE recipient_order_versions.last_version<EXCLUDED.last_version RETURNING last_version;

-- name: ReadStreamPages :many
SELECT requested.ordinality::bigint AS ordinal,
       COALESCE(c.last_cursor, 0)::bigint AS high_water,
       COALESCE(c.retention_floor, 0)::bigint AS retention_floor,
       COALESCE(oldest.cursor, 0)::bigint AS oldest,
       COALESCE(page.entries, '[]'::jsonb)::jsonb AS entries
FROM ROWS FROM (unnest(sqlc.arg(recipients)::uuid[]), unnest(sqlc.arg(after_cursors)::bigint[]), unnest(sqlc.arg(fresh)::boolean[]))
    WITH ORDINALITY AS requested(recipient_id, after_cursor, fresh, ordinality)
LEFT JOIN recipient_cursors c ON c.recipient_id = requested.recipient_id
LEFT JOIN LATERAL (
    SELECT n.cursor FROM notifications n
    WHERE n.recipient_id = requested.recipient_id AND n.expired_at IS NULL
    ORDER BY n.cursor LIMIT 1
) oldest ON true
LEFT JOIN LATERAL (
    SELECT jsonb_agg(jsonb_build_object(
        'id', n.id, 'sourceEventId', n.source_event_id, 'orderId', n.order_id,
        'version', n.driver_version, 'type', n.source_type, 'channel', n.channel,
        'streamVisible', n.stream_visible, 'cursor', n.cursor, 'payload', n.payload,
        'createdAt', n.created_at, 'readAt', n.read_at
    ) ORDER BY n.cursor) AS entries
    FROM (
        SELECT * FROM notifications n
        WHERE n.recipient_id = requested.recipient_id AND n.expired_at IS NULL
          AND n.cursor > requested.after_cursor
          AND NOT requested.fresh AND requested.after_cursor >= COALESCE(c.retention_floor, 0)
        ORDER BY n.cursor LIMIT sqlc.arg(page_size)
    ) n
) page ON true
ORDER BY requested.ordinality;

-- name: AdvanceDriverVersion :one
INSERT INTO recipient_driver_versions(recipient_id,last_version) VALUES($1,$2)
ON CONFLICT(recipient_id) DO UPDATE SET last_version=EXCLUDED.last_version
WHERE recipient_driver_versions.last_version<EXCLUDED.last_version RETURNING last_version;
