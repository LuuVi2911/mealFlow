package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/twmb/franz-go/pkg/kgo"
)

type RecordHandler func(context.Context, domain.BrokerRecord) error

// Consumer is owned by one polling goroutine. When a batch or offset commit
// fails, close and recreate it with the same group to resume durable offsets.
type Consumer struct {
	client *kgo.Client
	handle RecordHandler
	failed bool
}

func NewConsumer(brokers []string, group string, topics []string, handle RecordHandler) (*Consumer, error) {
	if group == "" || len(topics) == 0 || handle == nil || len(brokers) == 0 {
		return nil, errors.New("invalid Kafka consumer configuration")
	}
	endpoints := make([]string, 0, len(brokers))
	for _, broker := range brokers {
		endpoint := strings.TrimSpace(broker)
		if endpoint == "" {
			return nil, errors.New("empty Kafka broker")
		}
		endpoints = append(endpoints, endpoint)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(endpoints...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topics...), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	if err != nil {
		return nil, err
	}
	return &Consumer{client: client, handle: handle}, nil
}

func (c *Consumer) Close() { c.client.CloseAllowingRebalance() }

// PollOnce advances only the successful prefix of each partition. Failure in
// one partition cannot commit a later offset in that partition; other durable
// prefixes in the same poll may still commit. A failed consumer must restart.
func (c *Consumer) PollOnce(ctx context.Context, maxRecords int) (int, error) {
	if c.failed {
		return 0, errors.New("consumer requires restart from committed offsets")
	}
	if maxRecords < 1 {
		return 0, errors.New("invalid poll batch limit")
	}
	fetches := c.client.PollRecords(ctx, maxRecords)
	defer c.client.AllowRebalance()
	if err := fetches.Err(); err != nil {
		c.failed = true
		return 0, err
	}
	committed := make([]*kgo.Record, 0)
	count := 0
	var batchErr error
	fetches.EachPartition(func(partition kgo.FetchTopicPartition) {
		var last *kgo.Record
		for _, record := range partition.Records {
			work, cancel := context.WithTimeout(ctx, queryTimeout)
			err := c.handle(work, toBrokerRecord(record))
			cancel()
			if err != nil {
				batchErr = errors.Join(batchErr, fmt.Errorf("process %s/%d/%d: %w", record.Topic, record.Partition, record.Offset, err))
				break
			}
			last = record
			count++
		}
		if last != nil {
			committed = append(committed, last)
		}
	})
	if len(committed) > 0 {
		commit, cancel := context.WithTimeout(ctx, queryTimeout)
		err := c.client.CommitRecords(commit, committed...)
		cancel()
		if err != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("commit durable Kafka offsets: %w", err))
		}
	}
	if batchErr != nil {
		c.failed = true
	}
	return count, batchErr
}

func (c *Consumer) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		if _, err := c.PollOnce(ctx, 32); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
	return nil
}

func toBrokerRecord(record *kgo.Record) domain.BrokerRecord {
	headers := make([]domain.BrokerHeader, 0, len(record.Headers))
	for _, header := range record.Headers {
		headers = append(headers, domain.BrokerHeader{Key: []byte(header.Key), Value: header.Value})
	}
	return domain.BrokerRecord{Topic: record.Topic, Partition: record.Partition, Offset: record.Offset, Key: record.Key, Value: record.Value, Headers: headers, Timestamp: record.Timestamp}
}

const WorkflowGroup = "mealflow-order-workflow-v1"

// RunWorkflow restarts from committed partition offsets after recoverable
// broker or storage failures. The inbox commits receipts before acknowledgment.
func RunWorkflow(ctx context.Context, brokers, topics []string, handle RecordHandler) error {
	delay := defaultPollInterval
	for ctx.Err() == nil {
		consumer, err := NewConsumer(brokers, WorkflowGroup, topics, handle)
		if err != nil {
			return err
		}
		for ctx.Err() == nil {
			count, err := consumer.PollOnce(ctx, 32)
			if count > 0 {
				delay = defaultPollInterval
			}
			if err != nil {
				break
			}
		}
		consumer.Close()
		if ctx.Err() != nil {
			return nil
		}
		slog.Warn("workflow consumer retry scheduled", "retryAfter", delay)
		if !wait(ctx, jitter(delay)) {
			return nil
		}
		delay = min(delay*2, maxRetryDelay)
	}
	return nil
}
