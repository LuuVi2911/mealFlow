ALTER TABLE driver_availability DROP CONSTRAINT availability_offer_status_check;
ALTER TABLE driver_availability DROP CONSTRAINT availability_offer_driver_fk;
UPDATE driver_availability SET status='AVAILABLE', available_since=COALESCE(available_since,updated_at) WHERE status='OFFERED';
ALTER TABLE driver_availability DROP COLUMN current_offer_id;
DROP TABLE delivery_offers;
DROP INDEX deliveries_due_match_idx;
ALTER TABLE deliveries DROP COLUMN next_match_at, DROP COLUMN round_no;
