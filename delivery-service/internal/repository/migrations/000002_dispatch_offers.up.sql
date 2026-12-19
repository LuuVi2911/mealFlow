ALTER TABLE deliveries ADD COLUMN round_no integer NOT NULL DEFAULT 1 CHECK (round_no > 0);
ALTER TABLE deliveries ADD COLUMN next_match_at timestamptz;
UPDATE deliveries SET next_match_at=created_at;
ALTER TABLE deliveries ALTER COLUMN next_match_at SET NOT NULL;
CREATE INDEX deliveries_due_match_idx ON deliveries(next_match_at,id) WHERE status='WAITING_FOR_DRIVER';

CREATE TABLE delivery_offers (
    id uuid PRIMARY KEY,
    delivery_id uuid NOT NULL REFERENCES deliveries(id),
    driver_id uuid NOT NULL REFERENCES drivers(id),
    round_no integer NOT NULL CHECK (round_no > 0),
    status text NOT NULL CHECK (status IN ('PENDING','ACCEPTED','DECLINED','EXPIRED','REVOKED')),
    version bigint NOT NULL CHECK (version > 0),
    reserved_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK (expires_at > reserved_at AND expires_at <= reserved_at + interval '30 seconds'),
    UNIQUE(delivery_id,round_no,driver_id),
    UNIQUE(id,driver_id)
);
CREATE UNIQUE INDEX delivery_offer_pending_driver_idx ON delivery_offers(driver_id) WHERE status='PENDING';
CREATE UNIQUE INDEX delivery_offer_pending_delivery_idx ON delivery_offers(delivery_id) WHERE status='PENDING';
CREATE INDEX delivery_offer_due_idx ON delivery_offers(expires_at,id) WHERE status='PENDING';

ALTER TABLE driver_availability ADD COLUMN current_offer_id uuid;
ALTER TABLE driver_availability ADD CONSTRAINT availability_offer_driver_fk FOREIGN KEY(current_offer_id,driver_id) REFERENCES delivery_offers(id,driver_id);
ALTER TABLE driver_availability ADD CONSTRAINT availability_offer_status_check CHECK ((status='OFFERED') = (current_offer_id IS NOT NULL));
