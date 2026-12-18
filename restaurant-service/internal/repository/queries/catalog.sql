-- name: GetPublicRestaurant :one
SELECT id, name, description, pickup_id, zone, time_zone, version
FROM restaurants
WHERE id = $1 AND NOT archived;

-- name: ListOwnerRestaurants :many
SELECT id, name, description, pickup_id, zone, time_zone, version
FROM restaurants
WHERE owner_user_id = $1 AND NOT archived AND id > sqlc.arg(cursor_id)
ORDER BY id
LIMIT sqlc.arg(page_size);

-- name: GetPublicMenuPage :one
SELECT m.id AS menu_id, m.restaurant_id, m.version AS menu_version,
       COALESCE(jsonb_agg(jsonb_build_object(
           'foodId', f.id,
           'categoryId', f.category_id,
           'name', f.name,
           'description', f.description,
           'unitPriceMinor', f.unit_price_minor,
           'currency', f.currency,
           'options', f.options,
           'version', f.version
       ) ORDER BY f.id) FILTER (WHERE f.id IS NOT NULL), '[]'::jsonb)::jsonb AS items
FROM menus AS m
JOIN restaurants AS r ON r.id = m.restaurant_id
LEFT JOIN LATERAL (
    SELECT item.id, item.category_id, item.name, item.description,
           item.unit_price_minor, item.currency, item.options, item.version
    FROM food_items AS item
    WHERE item.menu_id = m.id AND item.available AND NOT item.archived AND item.id > sqlc.arg(cursor_id)
    ORDER BY item.id
    LIMIT sqlc.arg(page_size)
) AS f ON true
WHERE m.restaurant_id = $1 AND NOT r.archived
GROUP BY m.id, m.restaurant_id, m.version;
