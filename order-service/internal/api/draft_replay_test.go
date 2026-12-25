package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	"github.com/LuuVi2911/mealFlow/order-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
)

func TestDraftCreationReplay(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	now := time.Now().UTC().Truncate(time.Microsecond)
	var clock atomic.Int64
	clock.Store(now.UnixMicro())
	drafts := application.NewDrafts(database.Store, func(context.Context, *db.Queries) (time.Time, error) {
		return time.UnixMicro(clock.Load()).UTC(), nil
	})
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	other, err := tokens.Issue(uuid.NewString(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(api.NewRouter(drafts, verifier, database.Store.Ready, nil))
	defer server.Close()
	gateway := testutil.StartGateway(t, ctx, server.URL, tokens.PublicKey)
	body, err := os.ReadFile("testdata/create-draft-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	key := uuid.NewString()
	send := func(token string, data []byte, want int, keys ...string) []byte {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, gateway+"/orders", bytes.NewReader(data))
		if err != nil {
			t.Error(err)
			return nil
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		for _, k := range keys {
			req.Header.Add("Idempotency-Key", k)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Error(err)
			return nil
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != want {
			t.Errorf("draft status %d want %d, error %v", resp.StatusCode, want, err)
		}
		return raw
	}
	start := make(chan struct{})
	results := make(chan []byte, 2)
	for range 2 {
		go func() {
			<-start
			results <- send(tokens.Valid, body, 201, key)
		}()
	}
	close(start)
	first, second := <-results, <-results
	if !bytes.Equal(first, second) {
		t.Fatal("concurrent creation returned different responses")
	}
	var saved domain.DraftView
	if err := json.Unmarshal(first, &saved); err != nil || saved.OrderID == uuid.Nil || !saved.ExpiresAt.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("invalid draft response: %v", err)
	}
	id := saved.OrderID.String()
	for _, tc := range []struct {
		path, token string
		want        int
	}{
		{"/orders?minVersion=1", tokens.Valid, 400},
		{"/orders?orderId=" + id + "&minVersion=1", tokens.Valid, 200},
		{"/orders?orderId=" + id + "&minVersion=2", tokens.Valid, 503},
		{"/orders?orderId=" + id + "&minVersion=2", other, 404},
		{"/orders/" + id + "/history?orderId=" + id + "&minVersion=2", tokens.Valid, 503},
	} {
		request(t, gateway, "GET", tc.path, tc.token, nil, tc.want, nil)
	}
	now = now.Add(5 * time.Minute)
	if !bytes.Equal(first, send(tokens.Valid, bytes.ReplaceAll(body, []byte(`,"optionIds":[]`), nil), 201, key)) {
		t.Fatal("normalized replay changed the original response")
	}
	send(tokens.Valid, []byte("{}"), 409, key)
	send(tokens.Valid, body, 400, key, key)
	send(tokens.Valid, body, 400, "bad key")
	send("invalid", body, 401, key)
	if bytes.Equal(first, send(other, body, 201, key)) {
		t.Fatal("another customer received the original draft")
	}
	send(tokens.Valid, body, 201)
	var ok bool
	err = database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM orders)=3
		AND (SELECT count(*) FROM order_history)=3
		AND (SELECT count(*) FROM command_results)=2
		AND (SELECT count(*) FROM outbox_events WHERE aggregate_id=$1)=1
		AND NOT EXISTS (SELECT FROM payment_reconciliations)
		AND EXISTS (SELECT FROM command_results WHERE order_id=$1 AND response_status=201 AND response_bytes=$2)`,
		saved.OrderID, bytes.TrimSpace(first)).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("unexpected durable effects: %v", err)
	}
}
