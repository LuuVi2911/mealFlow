package main

import "testing"

func TestModuleSmoke(t *testing.T) {
	if serviceName != "search-service" {
		t.Fatalf("unexpected service name: %q", serviceName)
	}
}
