package testutil

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// CommittedOffset reads the actual group coordinator, independent of the
// consumer's in-memory position. -1 denotes no committed offset.
func CommittedOffset(t *testing.T, ctx context.Context, client *kgo.Client, group, topic string, partition int32) int64 {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Groups = []kmsg.OffsetFetchRequestGroup{{Group: group, MemberEpoch: -1, Topics: []kmsg.OffsetFetchRequestGroupTopic{{Topic: topic, Partitions: []int32{partition}}}}}
	response, err := req.RequestWith(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range response.Groups {
		if g.Group != group {
			continue
		}
		if g.ErrorCode != 0 {
			t.Fatalf("offset group error %d", g.ErrorCode)
		}
		for _, entry := range g.Topics {
			if entry.Topic != topic {
				continue
			}
			for _, p := range entry.Partitions {
				if p.Partition == partition {
					if p.ErrorCode != 0 {
						t.Fatalf("offset partition error %d", p.ErrorCode)
					}
					return p.Offset
				}
			}
		}
	}
	t.Fatal("Kafka did not return requested group partition offset")
	return -1
}
