-- Initial synthetic fixture only, before serving traffic in a disposable demo.
UPDATE restaurant_opening_hours
SET opens_at=TIME '00:00', closes_at=TIME '24:00'
WHERE restaurant_id='00000000-0000-4000-8000-000000000301';
