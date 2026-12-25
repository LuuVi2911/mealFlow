CREATE TABLE order_saga (
    order_id uuid NOT NULL REFERENCES orders(id),
    step text NOT NULL CHECK (step IN ('TICKET','PREPARATION','READINESS','DISPATCH','PICKUP','CANCELLATION')),
    request_event_id uuid NOT NULL REFERENCES outbox_events(event_id),
    participant text GENERATED ALWAYS AS (CASE WHEN step IN ('DISPATCH','PICKUP') THEN 'delivery-service' ELSE 'restaurant-service' END) STORED,
    expected_types text[] GENERATED ALWAYS AS (CASE step
        WHEN 'TICKET' THEN ARRAY['restaurant.order-accepted','restaurant.order-rejected']
        WHEN 'PREPARATION' THEN ARRAY['restaurant.preparation-started']
        WHEN 'READINESS' THEN ARRAY['restaurant.food-ready']
        WHEN 'DISPATCH' THEN ARRAY['delivery.driver-assigned','delivery.failed']
        WHEN 'PICKUP' THEN ARRAY['delivery.order-picked-up','delivery.failed']
        WHEN 'CANCELLATION' THEN ARRAY['restaurant.ticket-cancelled']
    END) STORED,
    state text NOT NULL DEFAULT 'WAITING' CHECK (state IN ('WAITING','RESOLVED','ESCALATED')),
    deadline timestamptz,
    next_check_at timestamptz NOT NULL,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 5),
    lease_token uuid,
    lease_until timestamptz,
    resolution_event_id text,
    PRIMARY KEY (order_id,step,request_event_id),
    CHECK ((lease_token IS NULL) = (lease_until IS NULL)),
    CHECK ((state='RESOLVED') = (resolution_event_id IS NOT NULL)),
    CHECK (state='WAITING' OR lease_token IS NULL)
);
CREATE INDEX order_saga_due_idx ON order_saga(next_check_at,order_id,step) WHERE state='WAITING';
CREATE INDEX order_saga_open_idx ON order_saga(order_id,step) WHERE state IN ('WAITING','ESCALATED');

-- Recover outstanding handoffs only from original request identities.
INSERT INTO order_saga(order_id,step,request_event_id,next_check_at)
SELECT o.id, phase.step, e.event_id, clock_timestamp()
FROM orders o
JOIN outbox_events e ON e.aggregate_id=o.id
CROSS JOIN LATERAL (VALUES
    ('TICKET','order.restaurant-requested',o.status='RESTAURANT_PENDING'),
    ('PREPARATION','order.restaurant-requested',o.status='CONFIRMED' AND o.kitchen_status='ACCEPTED'),
    ('READINESS','order.restaurant-requested',o.status='CONFIRMED' AND o.kitchen_status IN ('ACCEPTED','PREPARING')),
    ('DISPATCH','order.delivery-requested',o.delivery_status='WAITING_FOR_DRIVER'),
    ('PICKUP','order.pickup-authorized',o.status='READY_FOR_PICKUP'),
    ('CANCELLATION','order.kitchen-cancellation-requested',o.kitchen_cancellation_pending)
) phase(step,kind,needed)
WHERE phase.needed AND convert_from(e.event_bytes,'UTF8')::jsonb->>'eventType'=phase.kind;
