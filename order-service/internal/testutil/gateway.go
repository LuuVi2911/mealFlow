package testutil

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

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

// StartGateway uses the normal compiled Gateway and ephemeral signing key.
func StartGateway(t *testing.T, ctx context.Context, upstream string, public ed25519.PublicKey) string {
	t.Helper()
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if filepath.Base(root) == "order-service" {
			if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
				break
			}
		}
		parent := filepath.Dir(root)
		if parent == root {
			t.Fatal("Order module not found")
		}
		root = parent
	}
	directory := t.TempDir()
	binary := filepath.Join(directory, "api-gateway")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/api-gateway")
	build.Dir = filepath.Join(filepath.Dir(root), "api-gateway")
	build.Env = append(os.Environ(), "GOWORK=off")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build Gateway fixture: %v\n%s", err, output)
	}
	key, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(directory, "public.pem")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: key}), 0o600); err != nil {
		t.Fatal(err)
	}
	env := make([]string, 0, len(os.Environ()))
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "GATEWAY_") && !strings.HasPrefix(value, "ORDER_") && !strings.HasPrefix(value, "USER_") {
			env = append(env, value)
		}
	}
	address := freeAddress(t)
	process := exec.Command(binary)
	process.Env = append(env, "GATEWAY_HTTP_ADDR="+address, "GATEWAY_JWT_PUBLIC_KEY_FILE="+keyPath, "GATEWAY_ORDER_URL="+upstream, `GATEWAY_TRAFFIC_CONFIG={"Checkout":{"PerMinute":120,"Burst":50},"Commands":{"PerMinute":120,"Burst":50},"ProtectedIP":{"PerMinute":240,"Burst":100},"Other":{"PerMinute":120,"Burst":50}}`)
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- process.Wait() }()
	t.Cleanup(func() {
		select {
		case err := <-ended:
			t.Errorf("Gateway exited prematurely: %v", err)
			return
		default:
		}
		_ = process.Process.Signal(os.Interrupt)
		select {
		case err := <-ended:
			if err != nil {
				t.Errorf("Gateway shutdown: %v", err)
			}
		case <-time.After(15 * time.Second):
			_ = process.Process.Kill()
			<-ended
			t.Error("Gateway did not shut down")
		}
	})
	ready, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	client := &http.Client{Timeout: time.Second}
	base := "http://" + address
	for {
		req, err := http.NewRequestWithContext(ready, http.MethodGet, base+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(req)
		if err == nil {
			response.Body.Close()
			if response.StatusCode == 204 {
				return base
			}
		}
		select {
		case err := <-ended:
			ended <- err
			t.Fatal("Gateway exited before readiness")
		case <-ready.Done():
			t.Fatal("Gateway did not become ready")
		case <-ticker.C:
		}
	}
}
