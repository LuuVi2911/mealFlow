package application

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type Archive struct{ store *repository.Store }

func NewArchive(store *repository.Store) *Archive { return &Archive{store: store} }

type ArchiveResult struct {
	Inserted        bool
	LogicalInserted bool
	Conflict        bool
}

// Append records the exact broker bytes first. The logical index points at one
// valid envelope; conflicting repeats are diagnosed without replacing raw bytes.
func (a *Archive) Append(ctx context.Context, record domain.BrokerRecord) (ArchiveResult, error) {
	if record.Topic == "" || record.Partition < 0 || record.Offset < 0 {
		return ArchiveResult{}, errors.New("invalid archive coordinates")
	}
	metadata, err := archiveMetadata(record)
	if err != nil {
		return ArchiveResult{}, err
	}
	var result ArchiveResult
	err = a.store.WithTx(ctx, func(q *db.Queries) error {
		// Serialize repeated extracted IDs across partitions before choosing a
		// canonical observation. The namespace uses PostgreSQL's two-key locks.
		if metadata.EventID.Valid && metadata.EventID.String != "" {
			if err := q.LockArchiveEvent(ctx, metadata.EventID.String); err != nil {
				return err
			}
		}
		count, err := q.InsertArchiveObservation(ctx, metadata)
		if err != nil {
			return fmt.Errorf("insert archive observation: %w", err)
		}
		if count == 0 {
			return nil
		}
		result.Inserted = true
		if !metadata.EventID.Valid || metadata.EventID.String == "" {
			return nil
		}
		id := metadata.EventID.String
		if metadata.ContractValid && utf8.Valid(record.Value) {
			n, err := q.InsertArchiveLogicalEvent(ctx, db.InsertArchiveLogicalEventParams{EventID: id, Topic: record.Topic, Partition: record.Partition, OffsetNo: record.Offset})
			if err != nil {
				return fmt.Errorf("index logical event: %w", err)
			}
			if n == 1 {
				result.LogicalInserted = true
				// A malformed observation of the same ID may have arrived before
				// its first valid envelope. Flag conflicting prior bytes as well.
				count, err := q.InsertPriorArchiveConflicts(ctx, db.InsertPriorArchiveConflictsParams{EventID: id, EventBytes: record.Value, EventKey: record.Key})
				if err != nil {
					return err
				}
				result.Conflict = count > 0
				return nil
			}
		}
		canonical, err := q.GetArchiveLogicalEvent(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var reason string
		switch {
		case canonical.EventID != id:
			reason = "EVENT_ID_HASH_COLLISION"
		case !sameRaw(canonical.EventBytes, record.Value) || !sameRaw(canonical.EventKey, record.Key):
			reason = "INCONSISTENT_EVENT_BYTES"
		default:
			return nil
		}
		if err := q.InsertArchiveConflict(ctx, db.InsertArchiveConflictParams{Topic: record.Topic, Partition: record.Partition, OffsetNo: record.Offset, EventID: id, Reason: reason}); err != nil {
			return err
		}
		result.Conflict = true
		return nil
	})
	if err != nil {
		return ArchiveResult{}, err
	}
	if result.Conflict {
		slog.Warn("archive repeated event ID has inconsistent bytes", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
	}
	return result, nil
}

func sameRaw(left, right []byte) bool {
	return (left == nil) == (right == nil) && bytes.Equal(left, right)
}

// Metadata extraction is best effort. JSON with future fields remains intact
// even if workflow validation fails. PostgreSQL text cannot represent NUL;
// mark metadata invalid and retain every raw byte rather than losing a record.
func archiveMetadata(record domain.BrokerRecord) (db.InsertArchiveObservationParams, error) {
	headers, err := encodeHeaders(record.Headers)
	if err != nil {
		return db.InsertArchiveObservationParams{}, err
	}
	result := db.InsertArchiveObservationParams{Topic: record.Topic, Partition: record.Partition, OffsetNo: record.Offset, EventKey: record.Key, EventBytes: record.Value, EventHeaders: headers, BrokerTimestamp: optionalTimestamp(record.Timestamp), JsonValid: json.Valid(record.Value), MetadataValid: utf8.Valid(record.Value)}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(record.Value, &fields); err != nil || fields == nil {
		result.MetadataValid = false
		return result, nil
	}
	text := func(key string) pgtype.Text {
		value, ok := fields[key]
		if !ok {
			return pgtype.Text{}
		}
		var s *string
		if err := json.Unmarshal(value, &s); err != nil || s == nil || strings.ContainsRune(*s, 0) {
			result.MetadataValid = false
			return pgtype.Text{}
		}
		return pgtype.Text{String: *s, Valid: true}
	}
	integer := func(key string) pgtype.Int8 {
		value, ok := fields[key]
		if !ok {
			return pgtype.Int8{}
		}
		var n *int64
		if err := json.Unmarshal(value, &n); err != nil || n == nil {
			result.MetadataValid = false
			return pgtype.Int8{}
		}
		return pgtype.Int8{Int64: *n, Valid: true}
	}
	result.EventID = text("eventId")
	result.EventType = text("eventType")
	result.EventVersion = integer("eventVersion")
	result.Producer = text("producer")
	result.AggregateID = text("aggregateId")
	result.AggregateVersion = integer("aggregateVersion")
	result.OrderID = text("orderId")
	result.PartitionKey = text("partitionKey")
	result.CorrelationID = text("correlationId")
	result.CausationID = text("causationId")
	if occurred := text("occurredAt"); occurred.Valid {
		at, err := time.Parse(time.RFC3339Nano, occurred.String)
		if err != nil {
			result.MetadataValid = false
		} else if at.Year() < 1 || at.Year() > 9999 {
			result.MetadataValid = false
		} else {
			result.OccurredAt = repository.Timestamp(at.UTC())
		}
	}
	envelope, route, err := events.Decode(record.Value)
	result.ContractValid = err == nil
	result.RouteValid = err == nil && route.Topic == record.Topic && envelope.PartitionKey == string(record.Key)
	return result, nil
}

func (a *Archive) ByCoordinate(ctx context.Context, topic string, partition int32, offset int64) (domain.ArchiveEntry, error) {
	var entry domain.ArchiveEntry
	err := a.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		row, err := q.ArchiveByCoordinate(ctx, db.ArchiveByCoordinateParams{Topic: topic, Partition: partition, OffsetNo: offset})
		if err != nil {
			return err
		}
		entry, err = archiveEntry(row.EventArchive, row.Conflict)
		return err
	})
	return entry, err
}

func (a *Archive) ByOrder(ctx context.Context, id string, limit int32) ([]domain.ArchiveEntry, error) {
	if id == "" || limit < 1 || limit > 1000 {
		return nil, errors.New("invalid archive timeline query")
	}
	result := []domain.ArchiveEntry{}
	err := a.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		rows, err := q.ArchiveByOrder(ctx, db.ArchiveByOrderParams{OrderID: id, PageSize: limit})
		if err != nil {
			return err
		}
		for _, row := range rows {
			entry, err := archiveEntry(row.EventArchive, row.Conflict)
			if err != nil {
				return err
			}
			result = append(result, entry)
		}
		return nil
	})
	return result, err
}

func (a *Archive) ByCorrelation(ctx context.Context, id string, limit int32) ([]domain.ArchiveEntry, error) {
	if id == "" || limit < 1 || limit > 1000 {
		return nil, errors.New("invalid archive timeline query")
	}
	result := []domain.ArchiveEntry{}
	err := a.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		rows, err := q.ArchiveByCorrelation(ctx, db.ArchiveByCorrelationParams{CorrelationID: id, PageSize: limit})
		if err != nil {
			return err
		}
		for _, row := range rows {
			entry, err := archiveEntry(row.EventArchive, row.Conflict)
			if err != nil {
				return err
			}
			result = append(result, entry)
		}
		return nil
	})
	return result, err
}

func (a *Archive) ByCausation(ctx context.Context, id string, limit int32) ([]domain.ArchiveEntry, error) {
	if id == "" || limit < 1 || limit > 1000 {
		return nil, errors.New("invalid archive timeline query")
	}
	result := []domain.ArchiveEntry{}
	err := a.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		rows, err := q.ArchiveByCausation(ctx, db.ArchiveByCausationParams{CausationID: id, PageSize: limit})
		if err != nil {
			return err
		}
		for _, row := range rows {
			entry, err := archiveEntry(row.EventArchive, row.Conflict)
			if err != nil {
				return err
			}
			result = append(result, entry)
		}
		return nil
	})
	return result, err
}

func (a *Archive) ByEventID(ctx context.Context, id string, limit int32) ([]domain.ArchiveEntry, error) {
	if id == "" || limit < 1 || limit > 1000 {
		return nil, errors.New("invalid archive timeline query")
	}
	result := []domain.ArchiveEntry{}
	err := a.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		rows, err := q.ArchiveByEventID(ctx, db.ArchiveByEventIDParams{EventID: id, PageSize: limit})
		if err != nil {
			return err
		}
		for _, row := range rows {
			entry, err := archiveEntry(row.EventArchive, row.Conflict)
			if err != nil {
				return err
			}
			result = append(result, entry)
		}
		return nil
	})
	return result, err
}

func archiveEntry(row db.EventArchive, conflict bool) (domain.ArchiveEntry, error) {
	record := domain.BrokerRecord{Topic: row.Topic, Partition: row.Partition, Offset: row.OffsetNo, Key: row.EventKey, Value: row.EventBytes, Timestamp: row.BrokerTimestamp.Time.UTC()}
	if err := json.Unmarshal(row.EventHeaders, &record.Headers); err != nil {
		return domain.ArchiveEntry{}, fmt.Errorf("decode archived header bytes: %w", err)
	}
	return domain.ArchiveEntry{Record: record, EventID: row.EventID.String, EventType: row.EventType.String, EventVersion: row.EventVersion.Int64, Producer: row.Producer.String, AggregateID: row.AggregateID.String, AggregateVersion: row.AggregateVersion.Int64, OrderID: row.OrderID.String, PartitionKey: row.PartitionKey.String, CorrelationID: row.CorrelationID.String, CausationID: row.CausationID.String, OccurredAt: row.OccurredAt.Time.UTC(), RecordedAt: row.RecordedAt.Time.UTC(), JSONValid: row.JsonValid, ContractValid: row.ContractValid, RouteValid: row.RouteValid, MetadataValid: row.MetadataValid, Conflict: conflict}, nil
}
