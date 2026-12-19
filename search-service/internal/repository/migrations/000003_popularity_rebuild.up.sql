CREATE TABLE delivered_orders (
    order_id text PRIMARY KEY CHECK(order_id <> ''),
    event_id text NOT NULL UNIQUE REFERENCES processed_events(event_id),
    fingerprint bytea NOT NULL CHECK(octet_length(fingerprint)=32)
);

CREATE TABLE food_popularity (
    food_id uuid NOT NULL,
    restaurant_id uuid NOT NULL,
    popularity bigint NOT NULL CHECK(popularity > 0),
    PRIMARY KEY(food_id,restaurant_id)
);
INSERT INTO food_popularity(food_id,restaurant_id,popularity)
SELECT id,restaurant_id,popularity FROM food_projections WHERE popularity>0;
