CREATE INDEX delivery_recovery_event_idx ON delivery_diagnostics(event_id)
WHERE disposition IN ('PENDING','QUARANTINED');
CREATE INDEX delivery_recovery_offer_idx ON outbox_events(order_id,created_at,event_id)
WHERE aggregate_kind='offer';
