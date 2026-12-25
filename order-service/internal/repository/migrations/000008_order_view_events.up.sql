CREATE FUNCTION order_view_payload(o orders,h order_history) RETURNS jsonb
LANGUAGE sql STABLE SET search_path=pg_catalog,public,pg_temp SET timezone='UTC' AS $$
 SELECT jsonb_strip_nulls(jsonb_build_object(
    'customerId',o.customer_id,'createdAt',o.created_at,'expiresAt',o.expires_at,
    'status',h.order_status,'kitchenStatus',h.kitchen_status,'deliveryStatus',h.delivery_status,
    'occurredAt',h.occurred_at,'cause',h.cause,'reason',nullif(h.reason,'')
 ));
$$;

CREATE FUNCTION append_order_view_event() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp SET timezone='UTC' AS $$
DECLARE
    view_id uuid := gen_random_uuid();
BEGIN
    INSERT INTO public.outbox_events(event_id,topic,partition_key,aggregate_id,aggregate_version,ordinal,event_bytes)
    SELECT view_id,'mealflow.order.events.v1',o.id::text,o.id,NEW.version,2147483647,
           convert_to(jsonb_build_object(
               'eventId',view_id,'eventType','order.view-updated','eventVersion',1,
               'producer','order-service','occurredAt',NEW.occurred_at,
               'aggregateId',o.id,'aggregateVersion',NEW.version,
               'orderId',o.id,'partitionKey',o.id,'correlationId',o.correlation_id,
               'causationId',coalesce(NEW.cause_event_id,'history:'||NEW.version),
               'payload',public.order_view_payload(o,NEW)
           )::text,'UTF8')
    FROM public.orders o WHERE o.id=NEW.order_id;
    RETURN NEW;
END;
$$;

CREATE TRIGGER order_view_after_history AFTER INSERT ON order_history
FOR EACH ROW WHEN (current_setting('mealflow.publish_order_views',true)='on')
EXECUTE FUNCTION append_order_view_event();
