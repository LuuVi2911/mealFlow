DROP TABLE outbox_events;
ALTER TABLE food_items DROP CONSTRAINT food_create_replay_complete, DROP COLUMN create_fingerprint, DROP COLUMN create_response;
