package projection

import (
	"context"
	"encoding/json"
	"errors"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

const Group = "mealflow-order-query-v1"

func (s *Store) Consume(ctx context.Context, record *kgo.Record) error {
	event, route, err := events.Decode(record.Value)
	if err == nil && (route.Topic != record.Topic || event.PartitionKey != string(record.Key)) {
		err = ErrInvalidView
	}
	if err == nil && route.Consumer != "order-query-service" {
		return nil
	}
	if err == nil {
		err = s.Apply(ctx, record.Value)
		if !errors.Is(err, ErrInvalidView) {
			return err
		}
	}
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return err
	}
	defer conn.Release()
	headers, err := json.Marshal(record.Headers)
	if err != nil {
		return err
	}
	value := record.Value
	if value == nil {
		value = []byte{}
	}
	_, err = conn.Exec(ctx, `INSERT INTO order_view_diagnostics(topic,partition,offset_no,event_key,event_bytes,event_headers,broker_timestamp)
		VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, record.Topic, record.Partition, record.Offset, record.Key, value, headers, record.Timestamp)
	return err
}

func (s *Store) Ready(ctx context.Context) error {
	return dbpool.Ready(ctx, s.pool, "SELECT 1 FROM order_views,order_view_history,order_view_receipts,order_view_diagnostics WHERE false")
}
