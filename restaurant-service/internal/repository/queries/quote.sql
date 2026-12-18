-- name: GetRestaurantQuote :one
SELECT r.id AS restaurant_id,r.pickup_id,r.zone AS pickup_zone,m.version AS menu_version,
       (SELECT max((local_time.at::date + h.closes_at) AT TIME ZONE r.time_zone)
        FROM restaurant_opening_hours h
        WHERE h.restaurant_id=r.id AND h.weekday=EXTRACT(DOW FROM local_time.at)::smallint
        AND h.opens_at<=local_time.at::time AND local_time.at::time<h.closes_at)::timestamptz AS valid_until,
       COALESCE((SELECT jsonb_agg(jsonb_build_object(
           'foodId',f.id,'name',f.name,'unitPriceMinor',f.unit_price_minor,'currency',f.currency,
           'version',f.version,'options',f.options) ORDER BY f.id)
           FROM food_items f
           WHERE f.restaurant_id=r.id AND f.menu_id=m.id AND f.id=ANY(sqlc.arg(food_ids)::uuid[])
             AND f.available AND NOT f.archived),'[]'::jsonb)::jsonb AS items
FROM restaurants r JOIN menus m ON m.restaurant_id=r.id
CROSS JOIN LATERAL (SELECT sqlc.arg(quoted_at)::timestamptz AT TIME ZONE r.time_zone AS at) local_time
WHERE r.id=sqlc.arg(restaurant_id) AND NOT r.archived;
