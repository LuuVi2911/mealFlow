package messaging

import (
	"context"
	"errors"
	"log/slog"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
)

const ArchiveGroup = "mealflow-order-archive-v1"

// ArchiveConsumer owns an independent group across the domain topics. A
// failed storage write or offset commit restarts from durable group offsets.
type ArchiveConsumer struct {
	brokers []string
	group   string
	archive *application.Archive
}

func NewArchiveConsumer(brokers []string, group string, archive *application.Archive) *ArchiveConsumer {
	return &ArchiveConsumer{brokers: append([]string(nil), brokers...), group: group, archive: archive}
}

func (a *ArchiveConsumer) Run(ctx context.Context) error {
	if a.archive == nil {
		return errors.New("missing archive storage")
	}
	delay := defaultPollInterval
	for ctx.Err() == nil {
		consumer, err := NewConsumer(a.brokers, a.group, events.Topics(), func(ctx context.Context, record domain.BrokerRecord) error {
			_, err := a.archive.Append(ctx, record)
			return err
		})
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
		// The raw data and database error may contain private details. Log only
		// retry state; the durable archive retains diagnostic observations.
		slog.Warn("archive consumer retry scheduled", "retryAfter", delay)
		if !wait(ctx, jitter(delay)) {
			return nil
		}
		delay = min(delay*2, maxRetryDelay)
	}
	return nil
}
