package main

import (
	"bufio"
	"context"

	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"

	"strings"
	"syscall"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/order-query-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-query-service/internal/projection"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("Order Query stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	dsn := os.Getenv("ORDER_QUERY_DATABASE_URL")
	if len(args) == 4 && args[0] == "resolve" {
		partition, err := strconv.ParseInt(args[1], 10, 32)
		if err != nil {
			return errors.New("invalid diagnostic partition")
		}
		offset, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return errors.New("invalid diagnostic offset")
		}
		dsn := os.Getenv("ORDER_QUERY_MIGRATION_URL")
		if dsn == "" {
			return errors.New("missing Order Query migration URL")
		}
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return errors.New("invalid Order Query migration configuration")
		}
		defer pool.Close()
		return projection.New(pool).ResolveDiagnostic(ctx, os.Stdin, int32(partition), offset, args[3])
	}
	if len(args) == 1 && args[0] == "migrate" {
		dsn = os.Getenv("ORDER_QUERY_MIGRATION_URL")
		if dsn == "" {
			return errors.New("missing Order Query migration URL")
		}
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return errors.New("invalid Order Query migration configuration")
		}
		defer pool.Close()
		return projection.Migrate(ctx, pool)
	}
	importing := len(args) == 1 && args[0] == "import"
	verifying := len(args) == 1 && args[0] == "verify"
	if (len(args) != 0 && !importing && !verifying) || dsn == "" {
		return errors.New("expected configured Order Query server, migrate, import or verify")
	}
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pool, err := dbpool.Open(startup, dsn, "ORDER_QUERY")
	if err != nil {
		return errors.New("cannot open Order Query runtime pool")
	}
	defer pool.Close()
	store := projection.New(pool)
	if err := store.Ready(startup); err != nil {
		return errors.New("Order Query schema unavailable")
	}
	if verifying {
		return store.VerifySnapshot(ctx, os.Stdin)
	}
	if importing {
		input := bufio.NewScanner(os.Stdin)
		input.Buffer(make([]byte, 4096), 1<<20)
		for input.Scan() {
			if err := store.Apply(ctx, input.Bytes()); err != nil {
				return err
			}
		}
		return input.Err()
	}
	key, err := auth.LoadPublicKey(os.Getenv("ORDER_QUERY_JWT_PUBLIC_KEY_FILE"))
	if err != nil {
		return err
	}
	verifier, err := auth.NewVerifier(key, time.Now)
	if err != nil {
		return err
	}
	brokers := strings.Split(os.Getenv("ORDER_QUERY_KAFKA_BROKERS"), ",")
	for _, broker := range brokers {
		if strings.TrimSpace(broker) == "" {
			return errors.New("missing Order Query Kafka broker")
		}
	}
	var boundary projection.Boundary
	if path := os.Getenv("ORDER_QUERY_START_OFFSETS_FILE"); path != "" {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		boundary, err = projection.ReadBoundary(f)
		if err := errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	var freshness *projection.Freshness
	if command := os.Getenv("ORDER_QUERY_COMMAND_URL"); command != "" {
		var standby *pgxpool.Pool
		if dsn := os.Getenv("ORDER_QUERY_STANDBY_DATABASE_URL"); dsn != "" {
			standby, err = dbpool.Open(startup, dsn, "ORDER_QUERY_STANDBY")
			if err != nil {
				return errors.New("cannot open Order Query standby pool")
			}
			defer standby.Close()
		}
		broker, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			return err
		}
		defer broker.Close()
		freshness, err = projection.NewFreshness(store, standby, command, os.Getenv("ORDER_QUERY_SERVICE_TOKEN"), broker, boundary)
		if err != nil {
			return err
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			freshness.Run(ctx)
		}()
		defer func() { stop(); <-done }()
	}
	addr := os.Getenv("ORDER_QUERY_HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8089"
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{Handler: api.NewRouter(store, verifier, freshness), ReadHeaderTimeout: 5 * time.Second}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(listener) }()
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		for ctx.Err() == nil {
			if err := consume(ctx, store, brokers, boundary); err != nil && ctx.Err() == nil {
				slog.Warn("Order Query consumer will retry from committed offsets")
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}()
	defer func() { stop(); <-consumerDone }()
	select {
	case err := <-serverDone:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(err, server.Close())
		}
		return nil
	}
}

func consume(ctx context.Context, store *projection.Store, brokers []string, boundary projection.Boundary) error {
	options := []kgo.Opt{kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(projection.Group),
		kgo.ConsumeTopics(events.OrderTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll()}
	if boundary != nil {
		options = append(options, kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.AdjustFetchOffsetsFn(boundary.Adjust))
	}
	client, err := kgo.NewClient(options...)
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	for ctx.Err() == nil {
		fetch := client.PollRecords(ctx, 32)
		err := processBatch(ctx, fetch, store.Consume, client.CommitRecords)
		client.AllowRebalance()
		if err != nil {
			return err
		}
	}
	return nil
}

// Commit only the last durable record of each partition. A failed partition
// must restart at its first unprocessed offset even if other partitions advance.
func processBatch(ctx context.Context, fetch kgo.Fetches, apply func(context.Context, *kgo.Record) error, commit func(context.Context, ...*kgo.Record) error) error {
	if err := fetch.Err(); err != nil {
		return err
	}
	var durable []*kgo.Record
	var failure error
	fetch.EachPartition(func(partition kgo.FetchTopicPartition) {
		var last *kgo.Record
		for _, record := range partition.Records {
			work, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := apply(work, record)
			cancel()
			if err != nil {
				failure = errors.Join(failure, err)
				break
			}
			last = record
		}
		if last != nil {
			durable = append(durable, last)
		}
	})
	if len(durable) == 0 {
		return failure
	}
	work, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return errors.Join(failure, commit(work, durable...))
}
