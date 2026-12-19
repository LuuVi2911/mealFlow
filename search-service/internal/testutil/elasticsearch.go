package testutil

import (
	"context"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func Elasticsearch(t *testing.T, ctx context.Context) (testcontainers.Container, string) {
	t.Helper()
	container, err := testcontainers.Run(ctx, "docker.elastic.co/elasticsearch/elasticsearch:8.19.0",
		testcontainers.WithExposedPorts("9200/tcp"),
		testcontainers.WithEnv(map[string]string{
			"discovery.type":         "single-node",
			"xpack.security.enabled": "false",
			"xpack.watcher.enabled":  "false",
			"node.roles":             "master,data,ingest",
			"ES_JAVA_OPTS":           "-Xms512m -Xmx512m -XX:ActiveProcessorCount=2",
		}),
		testcontainers.WithWaitStrategyAndDeadline(240*time.Second, wait.ForHTTP("/_cluster/health?wait_for_status=yellow").WithPort("9200/tcp").WithStartupTimeout(240*time.Second)))
	if container != nil {
		testcontainers.CleanupContainer(t, container)
	}
	if err != nil {
		t.Fatalf("start disposable Elasticsearch: %v", err)
	}
	endpoint, err := container.PortEndpoint(ctx, "9200/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}
	return container, endpoint
}
