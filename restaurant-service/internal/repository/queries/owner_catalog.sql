-- name: LockOwnedRestaurant :one
SELECT * FROM restaurants
WHERE id = sqlc.arg(restaurant_id) AND owner_user_id = sqlc.arg(owner_id) AND NOT archived
FOR UPDATE;

-- name: GetOwnerMenuPage :one
SELECT m.id AS menu_id, m.restaurant_id, m.version AS menu_version,
       COALESCE(jsonb_agg(jsonb_build_object(
           'foodId', f.id, 'categoryId', f.category_id, 'name', f.name,
           'description', f.description, 'unitPriceMinor', f.unit_price_minor,
           'currency', f.currency, 'options', f.options, 'version', f.version,
           'available', f.available, 'archived', f.archived
       ) ORDER BY f.id) FILTER (WHERE f.id IS NOT NULL), '[]'::jsonb)::jsonb AS items
FROM menus AS m
JOIN restaurants AS r ON r.id = m.restaurant_id
LEFT JOIN LATERAL (
    SELECT item.* FROM food_items AS item
    WHERE item.menu_id = m.id AND item.id > sqlc.arg(cursor_id)
    ORDER BY item.id LIMIT sqlc.arg(page_size)
) AS f ON true
WHERE m.restaurant_id = sqlc.arg(restaurant_id) AND r.owner_user_id = sqlc.arg(owner_id) AND NOT r.archived
GROUP BY m.id, m.restaurant_id, m.version;

-- name: GetOwnedFood :one
SELECT * FROM food_items WHERE id = sqlc.arg(food_id) AND restaurant_id = sqlc.arg(restaurant_id);

-- name: GetRestaurantMenu :one
SELECT * FROM menus WHERE restaurant_id = $1;

-- name: CategoryExists :one
SELECT EXISTS(SELECT 1 FROM food_categories WHERE id=sqlc.arg(category_id) AND restaurant_id=sqlc.arg(restaurant_id));

-- name: CreateFood :one
INSERT INTO food_items (id,restaurant_id,menu_id,category_id,name,description,unit_price_minor,currency,options,available,create_fingerprint,create_response)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
ON CONFLICT (id) DO NOTHING RETURNING *;

-- name: UpdateFood :one
UPDATE food_items SET category_id=$3,name=$4,description=$5,unit_price_minor=$6,currency=$7,options=$8,available=$9,version=version+1
WHERE id=$1 AND restaurant_id=$2 AND version=$10 AND NOT archived RETURNING *;

-- name: ArchiveFood :one
UPDATE food_items SET available=false,archived=true,version=version+1
WHERE id=$1 AND restaurant_id=$2 AND version=$3 AND NOT archived RETURNING *;

-- name: IncrementMenuVersion :execrows
UPDATE menus SET version=version+1 WHERE restaurant_id=$1;

-- name: UpdateDescription :one
UPDATE restaurants SET description=$3,version=version+1
WHERE id=$1 AND owner_user_id=$2 AND version=$4 AND NOT archived RETURNING *;

-- name: AddCatalogEvent :exec
INSERT INTO outbox_events (event_id,topic,partition_key,aggregate_id,aggregate_kind,aggregate_version,ordinal,event_bytes)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8);
