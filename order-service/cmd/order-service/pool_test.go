package main

import (
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
)

func TestOrderPoolBudget(t *testing.T) {
	database := testutil.NewDatabase(t, t.Context())
	for _, test := range []struct {
		name  string
		peak  string
		valid bool
	}{
		{"overlapping restart", "2", true},
		{"seven processes exceed budget", "7", false},
		{"zero processes", "0", false},
		{"invalid configuration", "invalid", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("ORDER_PEAK_PROCESSES", test.peak)
			config, err := orderPoolConfig(t.Context(), database.RuntimeURL+"&pool_max_conns=8")
			if (err == nil) != test.valid {
				t.Fatalf("valid=%t err=%v", test.valid, err)
			}
			if err == nil && (config.MaxConns != 8 || config.MinConns != 0 ||
				config.MaxConnIdleTime != 5*time.Minute || config.MaxConnLifetime != 30*time.Minute ||
				config.ConnConfig.RuntimeParams["statement_timeout"] == "" ||
				config.ConnConfig.RuntimeParams["lock_timeout"] == "" ||
				config.MaxConnLifetimeJitter <= 0) {
				t.Fatal("unexpected pool settings")
			}
		})
	}
}
