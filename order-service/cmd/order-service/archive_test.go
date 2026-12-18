package main

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
)

func TestArchiveTimeline(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	t.Setenv("ORDER_DATABASE_URL", database.RuntimeURL)
	archive := application.NewArchive(database.Store)
	raw, err := os.ReadFile("../../../contracts/events/v1/fixtures/payment.authorized.json")
	if err != nil {
		t.Fatal(err)
	}
	envelope, route, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, offset := range []int64{12, 10, 11} {
		record := domain.BrokerRecord{Topic: route.Topic, Partition: 2, Offset: offset, Key: []byte(envelope.PartitionKey), Value: raw}
		if result, err := archive.Append(ctx, record); err != nil || !result.Inserted {
			t.Fatalf("archive fixture: %+v %v", result, err)
		}
	}
	for _, tc := range []struct{ name, id string }{{"order", envelope.OrderID}, {"correlation", envelope.CorrelationID}, {"causation", envelope.CausationID}, {"event", envelope.EventID}} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			if err := inspectArchive(ctx, []string{tc.name, tc.id, "3"}, &output); err != nil {
				t.Fatal(err)
			}
			var rows []domain.ArchiveEntry
			if err := json.Unmarshal(output.Bytes(), &rows); err != nil {
				t.Fatal(err)
			}
			if len(rows) != 3 {
				t.Fatalf("archive query returned %d rows", len(rows))
			}
			for i, row := range rows {
				if row.Record.Offset != int64(10+i) || !row.OccurredAt.Equal(envelope.OccurredAt) || !bytes.Equal(row.Record.Value, raw) || row.CorrelationID != envelope.CorrelationID || row.CausationID != envelope.CausationID {
					t.Fatalf("incorrect timeline row %d: %+v", i, row)
				}
			}
		})
	}
	var output bytes.Buffer
	if err := inspectArchive(ctx, []string{"order", envelope.OrderID, "1001"}, &output); err == nil {
		t.Fatal("timeline query accepted unbounded limit")
	}
}
