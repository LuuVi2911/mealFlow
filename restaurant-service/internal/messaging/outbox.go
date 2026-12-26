package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultPollInterval = 250 * time.Millisecond
	maxRetryDelay       = 5 * time.Second
	queryTimeout        = 3 * time.Second
	sendTimeout         = 5 * time.Second
	backlogAlertAge     = 30 * time.Second
)

func NewKafkaClient(brokers []string) (*kgo.Client, error) {
	endpoints := make([]string, 0, len(brokers))
	for _, broker := range brokers {
		endpoint := strings.TrimSpace(broker)
		if endpoint == "" {
			return nil, errors.New("empty kafka broker address")
		}
		endpoints = append(endpoints, endpoint)
	}
	if len(endpoints) == 0 {
		return nil, errors.New("missing kafka broker addresses")
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(endpoints...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(sendTimeout),
		kgo.MaxBufferedRecords(16),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka publisher client: %w", err)
	}
	return client, nil
}

type Publisher struct {
	store        *repository.Store
	client       *kgo.Client
	pollInterval time.Duration

	// Failpoints used only by the real-adapter acceptance test.
	afterAck  func(context.Context, repository.OutboxRecord) error
	onStandby func()
}

func NewPublisher(store *repository.Store, client *kgo.Client) *Publisher {
	return &Publisher{
		store:        store,
		client:       client,
		pollInterval: defaultPollInterval,
	}
}

type interruptedPublish struct{ cause error }

func (e *interruptedPublish) Error() string {
	return "publisher interrupted after broker acknowledgement"
}
func (e *interruptedPublish) Unwrap() error { return e.cause }

// Run holds at most one dedicated leadership session. Failed broker sends or
// lost database sessions leave committed outbox rows available for replay.
func (p *Publisher) Run(ctx context.Context) error {
	delay := p.pollInterval
	for ctx.Err() == nil {
		progressed, err := p.runSession(ctx)
		if ctx.Err() != nil {
			return nil
		}
		var interruption *interruptedPublish
		if errors.As(err, &interruption) {
			return err
		}
		if progressed {
			delay = p.pollInterval
		}
		if err == nil {
			// A competing leader holds the lock. Limit new sessions without
			// delaying takeover beyond two seconds after the last attempt.
			if !wait(ctx, jitter(delay)) {
				return nil
			}
			delay = min(delay*2, 2*time.Second)
			continue
		}
		// Driver errors can contain network/connection details. Emit a bounded
		// operational class; the query and broker timeout paths remain retryable.
		slog.WarnContext(ctx, "restaurant outbox retry scheduled", "delayMs", delay.Milliseconds())
		if !wait(ctx, jitter(delay)) {
			return nil
		}
		delay = min(delay*2, maxRetryDelay)
	}
	return nil
}

func (p *Publisher) runSession(ctx context.Context) (progressed bool, err error) {
	acquire, cancel := context.WithTimeout(ctx, queryTimeout)
	session, err := p.store.TryOutboxLeadership(acquire)
	cancel()
	if err != nil {
		return false, err
	}
	if session == nil {
		if p.onStandby != nil {
			p.onStandby()
		}
		return false, nil
	}
	defer func() { err = errors.Join(err, session.Close(ctx)) }()
	slog.InfoContext(ctx, "restaurant outbox leadership acquired")
	var lastAlert time.Time
	for ctx.Err() == nil {
		if time.Since(lastAlert) >= backlogAlertAge {
			if err := p.reportBacklog(ctx, session); err != nil {
				return progressed, err
			}
			lastAlert = time.Now()
		}
		read, done := context.WithTimeout(ctx, queryTimeout)
		record, err := session.Next(read)
		done()
		if errors.Is(err, pgx.ErrNoRows) {
			if !wait(ctx, p.pollInterval) {
				return progressed, nil
			}
			continue
		}
		if err != nil {
			return progressed, err
		}
		if err := p.publish(ctx, session, record); err != nil {
			return progressed, err
		}
		progressed = true
	}
	return progressed, nil
}

func (p *Publisher) reportBacklog(ctx context.Context, session *repository.OutboxSession) error {
	read, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	age, err := session.OldestPendingAge(read)
	if err != nil {
		return err
	}
	if age >= backlogAlertAge {
		slog.WarnContext(ctx, "restaurant outbox backlog age exceeded threshold", "oldestPendingSeconds", int64(age.Seconds()))
	}
	return nil
}

func (p *Publisher) publish(ctx context.Context, session *repository.OutboxSession, record repository.OutboxRecord) error {
	produce, cancel := context.WithTimeout(ctx, sendTimeout)
	err := p.client.ProduceSync(produce, &kgo.Record{
		Topic: record.Topic,
		Key:   []byte(record.Key),
		Value: record.Bytes,
	}).FirstErr()
	cancel()
	if err != nil {
		return fmt.Errorf("publish outbox event: %w", err)
	}
	if p.afterAck != nil {
		if err := p.afterAck(ctx, record); err != nil {
			return &interruptedPublish{cause: err}
		}
	}
	// A missing session or unsuccessful marker leaves the original bytes intact.
	mark, done := context.WithTimeout(ctx, queryTimeout)
	defer done()
	if err := session.MarkPublished(mark, record.EventID); err != nil {
		return err
	}
	slog.InfoContext(ctx, "restaurant outbox event published", "eventId", record.EventID)
	return nil
}

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func jitter(delay time.Duration) time.Duration {
	return min(delay/2+time.Duration(rand.Int64N(int64(delay/2)+1)), maxRetryDelay)
}
