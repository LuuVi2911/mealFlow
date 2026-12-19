package testutil

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type UserFixture struct {
	URL             string
	PublicKeyPath   string
	OwnerInvitation string
	OtherInvitation string
}

// StartUser uses only User's public executable and CLI, and an isolated User DB.
// This proves Restaurant's owner IDs agree with the real invitation flow without
// importing the User module's internal packages or querying its tables.
func StartUser(t *testing.T, ctx context.Context) UserFixture {
	t.Helper()
	database := NewDatabase(t, ctx, "mealflow_user")
	binary := buildService(t, ctx, "user-service")
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	fixtureDir := t.TempDir()
	publicPath := filepath.Join(fixtureDir, "public.pem")
	privatePath := filepath.Join(fixtureDir, "private.pem")
	publicDER, err := x509.MarshalPKIXPublicKey(publicKey)
	if err != nil {
		t.Fatal(err)
	}
	privateDER, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(publicPath, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(privatePath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	owner := strings.Repeat("a", 32)
	other := strings.Repeat("b", 32)
	runCLI(t, ctx, binary, "migrate", []string{"USER_MIGRATION_DATABASE_URL=" + database.MigrationURL})
	runCLI(t, ctx, binary, "seed-invitations", []string{
		"USER_DATABASE_URL=" + database.RuntimeURL,
		"USER_OWNER_INVITATION_TOKEN=" + owner,
		"USER_OWNER_2_INVITATION_TOKEN=" + other,
		"USER_DRIVER_A_INVITATION_TOKEN=" + strings.Repeat("c", 32),
		"USER_DRIVER_B_INVITATION_TOKEN=" + strings.Repeat("d", 32),
	})
	address := freeAddress(t)
	startProcess(t, ctx, binary, "serve", address, []string{
		"USER_DATABASE_URL=" + database.RuntimeURL,
		"USER_HTTP_ADDR=" + address,
		"USER_JWT_PRIVATE_KEY_FILE=" + privatePath,
		// Registration must not depend on Kafka. No test messages go into the shared broker.
		"USER_KAFKA_BROKERS=127.0.0.1:1",
	})
	return UserFixture{
		URL: "http://" + address, PublicKeyPath: publicPath,
		OwnerInvitation: owner, OtherInvitation: other,
	}
}

// StartRestaurant runs the migration and seed commands through the service CLI,
// including a second run against the existing fixture.
func StartRestaurant(t *testing.T, ctx context.Context, database *Database, user UserFixture, brokers ...string) string {
	t.Helper()
	binary := buildService(t, ctx, "restaurant-service")
	for range 2 {
		runCLI(t, ctx, binary, "migrate", []string{"RESTAURANT_MIGRATION_DATABASE_URL=" + database.MigrationURL})
		runCLI(t, ctx, binary, "seed-catalog", []string{"RESTAURANT_DATABASE_URL=" + database.RuntimeURL})
	}
	broker := "127.0.0.1:1"
	if len(brokers) > 0 {
		broker = strings.Join(brokers, ",")
	}
	address := freeAddress(t)
	startProcess(t, ctx, binary, "serve", address, []string{
		"RESTAURANT_KAFKA_BROKERS=" + broker,
		"RESTAURANT_DATABASE_URL=" + database.RuntimeURL,
		"RESTAURANT_HTTP_ADDR=" + address,
		"RESTAURANT_JWT_PUBLIC_KEY_FILE=" + user.PublicKeyPath,
		"RESTAURANT_ORDER_SERVICE_TOKEN=synthetic-r03-order-token",
	})
	return "http://" + address
}

func StartGateway(t *testing.T, ctx context.Context, user UserFixture, restaurantURL string) string {
	t.Helper()
	binary := buildService(t, ctx, "api-gateway")
	address := freeAddress(t)
	startProcess(t, ctx, binary, "", address, []string{
		"GATEWAY_HTTP_ADDR=" + address,
		"GATEWAY_JWT_PUBLIC_KEY_FILE=" + user.PublicKeyPath,
		"GATEWAY_USER_URL=" + user.URL,
		"GATEWAY_RESTAURANT_URL=" + restaurantURL,
		// Six register/login requests in the fixture should fit the authentication bucket.
		`GATEWAY_TRAFFIC_CONFIG={"Auth":{"PerMinute":60,"Burst":10},"Commands":{"PerMinute":120,"Burst":50},"ProtectedIP":{"PerMinute":240,"Burst":100},"Other":{"PerMinute":120,"Burst":50}}`,
	})
	return "http://" + address
}

func buildService(t *testing.T, ctx context.Context, service string) string {
	t.Helper()
	// Package tests run from restaurant-service/internal/api. Locate the sibling
	// module from the module root, without relying on an external checkout.
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root := cwd
	for filepath.Base(root) != "restaurant-service" {
		parent := filepath.Dir(root)
		if parent == root {
			t.Fatal("could not find restaurant service module")
		}
		root = parent
	}
	binary := filepath.Join(t.TempDir(), service)
	command := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/"+service)
	command.Dir = filepath.Join(filepath.Dir(root), service)
	command.Env = append(os.Environ(), "GOWORK=off")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build %s fixture: %v\n%s", service, err, output)
	}
	return binary
}

func runCLI(t *testing.T, ctx context.Context, binary, operation string, env []string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, binary, operation)
	cmd.Env = append(serviceEnv(), env...)
	if err := cmd.Run(); err != nil {
		t.Fatalf("fixture %s: %v", operation, err)
	}
}

func serviceEnv() []string {
	// Pass no real service credentials to the disposable test processes.
	env := make([]string, 0)
	for _, value := range os.Environ() {
		if strings.HasPrefix(value, "USER_") || strings.HasPrefix(value, "GATEWAY_") || strings.HasPrefix(value, "RESTAURANT_") {
			continue
		}
		env = append(env, value)
	}
	return env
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

func startProcess(t *testing.T, ctx context.Context, binary, operation, address string, env []string) {
	t.Helper()
	var args []string
	if operation != "" {
		args = []string{operation}
	}
	cmd := exec.Command(binary, args...)
	cmd.Env = append(serviceEnv(), env...)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- cmd.Wait() }()
	t.Cleanup(func() {
		select {
		case err := <-ended:
			t.Errorf("fixture service exited prematurely: %s (%v)", filepath.Base(binary), err)
			return
		default:
		}
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case err := <-ended:
			if err != nil {
				t.Errorf("fixture shutdown failed: %s (%v)", filepath.Base(binary), err)
			}
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			<-ended
			t.Error("fixture service did not drain")
		}
	})
	readyCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	client := &http.Client{Timeout: time.Second}
	for {
		req, err := http.NewRequestWithContext(readyCtx, http.MethodGet, "http://"+address+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(req)
		if err == nil {
			response.Body.Close()
			if response.StatusCode == http.StatusNoContent {
				return
			}
		}
		select {
		case err := <-ended:
			// Return the exit result for the registered cleanup to report.
			ended <- err
			t.Fatalf("fixture exited before readiness: %s", filepath.Base(binary))
		case <-readyCtx.Done():
			t.Fatalf("fixture did not become ready: %s", filepath.Base(binary))
		case <-ticker.C:
		}
	}
}
