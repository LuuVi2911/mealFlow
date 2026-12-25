-- Run with psql -X -qAt against the authorized Order primary.
-- The single statement uses one snapshot for both ownership and full history.
SELECT jsonb_build_object(
    'eventId','snapshot:'||o.id||':'||h.version,
    'eventType','order.view-updated','eventVersion',1,'producer','order-service',
    'occurredAt',h.occurred_at,'aggregateId',o.id,'aggregateVersion',h.version,
    'orderId',o.id,'partitionKey',o.id,'correlationId',o.correlation_id,
    'causationId',coalesce(h.cause_event_id,'history:'||h.version),
    'payload',order_view_payload(o,h)
)
FROM orders o JOIN order_history h ON h.order_id=o.id
ORDER BY o.id,h.version;
