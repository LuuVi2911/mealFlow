package main

import (
	"errors"
	"os"
	"strconv"
	"time"

	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository"
)

func senderFromEnv(store *repository.Store) (*application.SenderWorker, error) {
	policy := application.DefaultSenderPolicy()
	if raw := os.Getenv("NOTIFICATION_SENDER_MAX_ATTEMPTS"); raw != "" {
		count, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || count < 1 {
			return nil, errors.New("invalid NOTIFICATION_SENDER_MAX_ATTEMPTS")
		}
		policy.MaxAttempts = int32(count)
	}
	for _, value := range []struct {
		name   string
		target *time.Duration
	}{{"NOTIFICATION_SENDER_LEASE_DURATION", &policy.LeaseDuration}, {"NOTIFICATION_SENDER_RETRY_DELAY", &policy.RetryDelay}} {
		if raw := os.Getenv(value.name); raw != "" {
			duration, err := time.ParseDuration(raw)
			if err != nil || duration <= 0 {
				return nil, errors.New("invalid " + value.name)
			}
			*value.target = duration
		}
	}
	var fixture *domain.SenderFixture
	if path := os.Getenv("NOTIFICATION_SENDER_FIXTURE_FILE"); path != "" {
		file, err := os.Open(path)
		if err != nil {
			return nil, errors.New("open notification sender fixture")
		}
		fixture, err = domain.ParseSenderFixture(file)
		closeErr := file.Close()
		if err != nil || closeErr != nil {
			return nil, errors.Join(err, closeErr)
		}
	}
	simulator := application.NewSimulator(store, fixture, nil)
	return application.NewSenderWorker(store, simulator, policy, nil)
}
