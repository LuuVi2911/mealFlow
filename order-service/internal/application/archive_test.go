package application_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestArchiveBytes(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	archive := application.NewArchive(database.Store)
	raw, err := os.ReadFile("../../../contracts/events/v1/fixtures/payment.authorized.json")
	if err != nil {
		t.Fatal(err)
	}
	envelope, route, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	record := domain.BrokerRecord{Topic: route.Topic, Partition: 2, Offset: 10, Key: []byte(envelope.PartitionKey), Value: raw, Headers: []domain.BrokerHeader{{Key: []byte("trace"), Value: []byte{0, 255}}, {Key: []byte("trace"), Value: nil}, {Key: []byte{255, 0}, Value: []byte{}}}, Timestamp: time.Date(2026, 12, 18, 12, 5, 0, 123000000, time.UTC)}
	result, err := archive.Append(ctx, record)
	if err != nil || !result.Inserted || !result.LogicalInserted || result.Conflict {
		t.Fatalf("first observation: %+v %v", result, err)
	}
	result, err = archive.Append(ctx, record)
	if err != nil || result.Inserted || result.LogicalInserted {
		t.Fatalf("coordinate replay: %+v %v", result, err)
	}
	repeated := record
	repeated.Offset++
	result, err = archive.Append(ctx, repeated)
	if err != nil || !result.Inserted || result.LogicalInserted || result.Conflict {
		t.Fatalf("logical replay: %+v %v", result, err)
	}
	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	document["payload"].(map[string]any)["futureNested"] = map[string]any{"array": []any{true, map[string]any{"text": "preserve bytes"}}}
	unknownRaw, err := json.MarshalIndent(document, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	unknown := record
	unknown.Value = unknownRaw
	unknown.Offset = 12
	result, err = archive.Append(ctx, unknown)
	if err != nil || !result.Inserted || result.LogicalInserted || !result.Conflict {
		t.Fatalf("unknown field observation: %+v %v", result, err)
	}
	malformed := domain.BrokerRecord{Topic: record.Topic, Partition: record.Partition, Offset: 13, Key: nil, Value: []byte{0xff, 0x00, 0x03}, Headers: []domain.BrokerHeader{{Key: []byte{0xff}, Value: []byte{0x00}}}, Timestamp: record.Timestamp}
	result, err = archive.Append(ctx, malformed)
	if err != nil || !result.Inserted || result.LogicalInserted {
		t.Fatalf("malformed observation: %+v %v", result, err)
	}
	different := record
	different.Offset = 14
	different.Value = bytes.Replace(raw, []byte(`"amountMinor": 2850`), []byte(`"amountMinor": 2851`), 1)
	if bytes.Equal(different.Value, raw) {
		t.Fatal("fixture did not change")
	}
	if _, _, err := events.Decode(different.Value); err != nil {
		t.Fatal(err)
	}
	result, err = archive.Append(ctx, different)
	if err != nil || !result.Inserted || result.LogicalInserted || !result.Conflict {
		t.Fatalf("inconsistent valid replay: %+v %v", result, err)
	}
	observed, err := archive.ByOrder(ctx, envelope.OrderID, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(observed) != 4 {
		t.Fatalf("order observations %d", len(observed))
	}
	expected := []domain.BrokerRecord{record, repeated, unknown, different}
	for i, entry := range observed {
		source := expected[i]
		if entry.Record.Offset != source.Offset || !bytes.Equal(entry.Record.Key, source.Key) || !bytes.Equal(entry.Record.Value, source.Value) || !reflect.DeepEqual(entry.Record.Headers, source.Headers) || !entry.Record.Timestamp.Equal(source.Timestamp) {
			t.Fatalf("archive bytes or coordinates changed at offset %d", source.Offset)
		}
		if entry.EventID != envelope.EventID || entry.CorrelationID != envelope.CorrelationID || entry.CausationID != envelope.CausationID || !entry.OccurredAt.Equal(envelope.OccurredAt) || entry.RecordedAt.IsZero() {
			t.Fatalf("metadata lost at offset %d", source.Offset)
		}
		if entry.ContractValid != (i != 2) || entry.Conflict != (i >= 2) {
			t.Fatalf("decode/conflict flags at %d: %+v", source.Offset, entry)
		}
	}
	byCorrelation, err := archive.ByCorrelation(ctx, envelope.CorrelationID, 100)
	if err != nil || len(byCorrelation) != 4 {
		t.Fatalf("correlation query: %d %v", len(byCorrelation), err)
	}
	entry, err := archive.ByCoordinate(ctx, malformed.Topic, malformed.Partition, malformed.Offset)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(entry.Record.Value, malformed.Value) || entry.Record.Key != nil || entry.ContractValid || entry.EventID != "" || !reflect.DeepEqual(entry.Record.Headers, malformed.Headers) {
		t.Fatal("malformed raw record was not retained")
	}
	// Unknown JSON including an index-hostile event ID and NUL is retained as raw bytes.
	oversized := record
	oversized.Offset = 15
	oversized.Value = []byte(`{"eventId":"` + strings.Repeat("a", 10000) + `","orderId":"\u0000"}`)
	result, err = archive.Append(ctx, oversized)
	if err != nil || !result.Inserted || result.LogicalInserted {
		t.Fatalf("malformed metadata: %+v %v", result, err)
	}
	var observations, logical, conflicts int
	err = database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM event_archive),(SELECT count(*) FROM archive_logical_events),(SELECT count(*) FROM archive_conflicts)`).Scan(&observations, &logical, &conflicts)
	if err != nil || observations != 6 || logical != 1 || conflicts != 2 {
		t.Fatalf("observation/logical/conflict counts: %d %d %d %v", observations, logical, conflicts, err)
	}
	_, err = database.Runtime.Exec(ctx, "UPDATE event_archive SET event_bytes='x' WHERE topic=$1", record.Topic)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55000" {
		t.Fatalf("archive append-only guard: %v", err)
	}
	_, err = database.Runtime.Exec(ctx, "DELETE FROM event_archive WHERE topic=$1", record.Topic)
	if !errors.As(err, &pgErr) || pgErr.Code != "55000" {
		t.Fatalf("archive deletion guard: %v", err)
	}
	t.Log("six distinct coordinates, one logical event, two conflicting repeated IDs; nested unknown fields, malformed bytes and binary headers retained")
	oversizedEntry, err := archive.ByCoordinate(ctx, oversized.Topic, oversized.Partition, oversized.Offset)
	if err != nil || !bytes.Equal(oversizedEntry.Record.Value, oversized.Value) || oversizedEntry.MetadataValid {
		t.Fatalf("oversized malformed metadata lost or unflagged: %v", err)
	}

	t.Run("invalid observation before canonical valid event", func(t *testing.T) {
		bad := unknown
		bad.Offset = 16
		bad.Value = bytes.ReplaceAll(unknown.Value, []byte(envelope.EventID), []byte("invalid-first"))
		if result, err := archive.Append(ctx, bad); err != nil || !result.Inserted || result.LogicalInserted {
			t.Fatalf("initial invalid archive: %+v %v", result, err)
		}
		good := record
		good.Offset = 17
		good.Value = bytes.ReplaceAll(record.Value, []byte(envelope.EventID), []byte("invalid-first"))
		if result, err := archive.Append(ctx, good); err != nil || !result.LogicalInserted || !result.Conflict {
			t.Fatalf("canonical after invalid observation: %+v %v", result, err)
		}
		entry, err := archive.ByCoordinate(ctx, bad.Topic, bad.Partition, bad.Offset)
		if err != nil || !entry.Conflict || !bytes.Equal(entry.Record.Value, bad.Value) {
			t.Fatalf("prior conflict not retained: %v", err)
		}
	})

	t.Run("concurrent observations share one logical ID", func(t *testing.T) {
		a := record
		a.Offset = 18
		a.Value = bytes.ReplaceAll(record.Value, []byte(envelope.EventID), []byte("concurrent-event"))
		b := a
		b.Offset = 19
		held, err := database.Runtime.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer held.Rollback(ctx)
		if _, err := held.Exec(ctx, "LOCK TABLE archive_logical_events IN ACCESS EXCLUSIVE MODE"); err != nil {
			t.Fatal(err)
		}
		type outcome struct {
			result application.ArchiveResult
			err    error
		}
		results := make(chan outcome, 2)
		for _, observation := range []domain.BrokerRecord{a, b} {
			go func() { result, err := archive.Append(ctx, observation); results <- outcome{result, err} }()
		}
		barrierCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			var waiting int
			if err := database.Runtime.QueryRow(barrierCtx, "SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND (query LIKE '%LockArchiveEvent%' OR query LIKE '%InsertArchiveLogicalEvent%')").Scan(&waiting); err != nil {
				t.Fatal(err)
			}
			if waiting == 2 {
				break
			}
			select {
			case <-barrierCtx.Done():
				t.Fatal("both observations did not wait")
			case <-ticker.C:
			}
		}
		if err := held.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		logicalWinners := 0
		for range 2 {
			select {
			case item := <-results:
				if item.err != nil || !item.result.Inserted || item.result.Conflict {
					t.Fatalf("concurrent observation: %+v %v", item.result, item.err)
				}
				if item.result.LogicalInserted {
					logicalWinners++
				}
			case <-barrierCtx.Done():
				t.Fatal("archive observation did not finish")
			}
		}
		if logicalWinners != 1 {
			t.Fatalf("logical winners %d", logicalWinners)
		}
		t.Log("two independent sessions blocked on archive locks; both raw observations and one logical event committed")
	})
}
