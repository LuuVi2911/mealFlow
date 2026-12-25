DROP TRIGGER order_view_after_history ON order_history;
DROP FUNCTION append_order_view_event();
DROP FUNCTION order_view_payload(orders,order_history);
