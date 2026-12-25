package testutil

import (
	"context"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// KafkaBrokers uses an isolated broker by default so order fixture IDs cannot
// alter the durable projection of a running local demo.
func KafkaBrokers(t *testing.T, ctx context.Context, topics ...string) []string {
	t.Helper()
	if brokers := os.Getenv("MEALFLOW_TEST_KAFKA_BROKERS"); brokers != "" {
		return strings.Split(brokers, ",")
	}
	address := freeAddress(t)
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	broker, err := testcontainers.Run(ctx, "apache/kafka:4.1.1",
		testcontainers.WithExposedPorts("127.0.0.1:"+port+":9092/tcp"),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
			"KAFKA_LISTENERS":                      "BROKER://:29092,CONTROLLER://:29093,HOST://:9092",
			"KAFKA_ADVERTISED_LISTENERS":           "BROKER://127.0.0.1:29092,HOST://" + address,
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":     "BROKER", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":         "1@127.0.0.1:29093",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
			"KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m", "CLUSTER_ID": "MkU3OEVBNTcwNTJENDM2Qk",
		}),
		testcontainers.WithWaitStrategyAndDeadline(90*time.Second, wait.ForExec([]string{"/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "127.0.0.1:29092", "--list"}).WithStartupTimeout(90*time.Second)),
	)
	if broker != nil {
		testcontainers.CleanupContainer(t, broker)
	}
	if err != nil {
		t.Fatalf("start disposable Kafka: %v", err)
	}
	if len(topics) == 0 {
		topics = []string{"mealflow.order.events.v1"}
	}
	for _, topic := range topics {
		code, output, err := broker.Exec(ctx, []string{"/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "127.0.0.1:29092", "--create", "--topic", topic, "--partitions", "3", "--replication-factor", "1"})
		if err != nil || code != 0 {
			if output != nil {
				diagnostic, _ := io.ReadAll(io.LimitReader(output, 4096))
				t.Log(string(diagnostic))
			}
			t.Fatalf("create disposable Kafka topic: exit=%d, err=%v", code, err)
		}
	}
	return []string{address}
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}
