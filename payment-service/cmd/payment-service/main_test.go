package main

import "testing"

func TestModuleSmoke(t *testing.T) {
	if serviceName != "payment-service" {
		t.Fatalf("unexpected service name: %q", serviceName)
	}
}
