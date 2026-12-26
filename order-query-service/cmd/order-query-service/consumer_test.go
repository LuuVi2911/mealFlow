package main

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestCommitDurablePrefixes(t *testing.T) {
	record := func(partition int32, offset int64) *kgo.Record {
		return &kgo.Record{Topic: "orders", Partition: partition, Offset: offset}
	}
	first, failed, later := record(0, 4), record(0, 5), record(0, 6)
	other, last := record(1, 7), record(1, 8)
	fetch := kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "orders", Partitions: []kgo.FetchPartition{
		{Partition: 0, Records: []*kgo.Record{first, failed, later}},
		{Partition: 1, Records: []*kgo.Record{other, last}},
	}}}}}
	failure := errors.New("storage unavailable")
	var commits int
	err := processBatch(t.Context(), fetch, func(_ context.Context, r *kgo.Record) error {
		if r == failed {
			return failure
		}
		if r == later {
			t.Fatal("applied a record past a failure")
		}
		return nil
	}, func(_ context.Context, records ...*kgo.Record) error {
		commits++
		if len(records) != 2 || records[0] != first || records[1] != last {
			t.Fatalf("unexpected durable offsets %v", records)
		}
		return nil
	})
	if !errors.Is(err, failure) || commits != 1 {
		t.Fatalf("batch returned %v with %d commits", err, commits)
	}
}

func TestCommitFailureRequiresRestart(t *testing.T) {
	fetch := kgo.Fetches{{Topics: []kgo.FetchTopic{{Partitions: []kgo.FetchPartition{
		{Records: []*kgo.Record{{Offset: 1}, {Offset: 2}}},
	}}}}}
	failure := errors.New("commit failed")
	err := processBatch(t.Context(), fetch, func(context.Context, *kgo.Record) error {
		return nil
	}, func(_ context.Context, records ...*kgo.Record) error {
		if len(records) != 1 || records[0].Offset != 2 {
			t.Fatal("expected one commit for two durable records")
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("commit error lost: %v", err)
	}
}
