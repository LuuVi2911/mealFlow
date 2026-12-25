DO $$ BEGIN
 IF EXISTS (SELECT FROM order_saga) THEN RAISE EXCEPTION 'retain saga recovery records'; END IF;
END $$;
DROP TABLE order_saga;
