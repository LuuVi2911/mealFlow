-- name: GetDeliveredOrder :one
SELECT * FROM delivered_orders WHERE order_id=$1;

-- name: InsertDeliveredOrder :exec
INSERT INTO delivered_orders(order_id,event_id,fingerprint) VALUES($1,$2,$3);

-- name: GetPopularity :one
SELECT COALESCE((SELECT popularity FROM food_popularity WHERE food_id=$1 AND restaurant_id=$2),0)::bigint AS popularity;

-- name: SetPopularity :exec
INSERT INTO food_popularity(food_id,restaurant_id,popularity) VALUES($1,$2,$3)
ON CONFLICT(food_id,restaurant_id) DO UPDATE SET popularity=EXCLUDED.popularity;

-- name: SetFoodPopularity :one
UPDATE food_projections SET popularity=sqlc.arg(popularity),document_version=document_version+1,watermark=sqlc.arg(watermark)
WHERE id=sqlc.arg(id) RETURNING *;
