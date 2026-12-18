package main

import "testing"

func TestModuleSmoke(t *testing.T) {
	if serviceName != "restaurant-service" {
		t.Fatalf("unexpected service name: %q", serviceName)
	}
}
