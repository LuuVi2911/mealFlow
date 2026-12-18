package main

import "testing"

func TestModuleSmoke(t *testing.T) {
	if serviceName != "user-service" {
		t.Fatalf("unexpected service name: %q", serviceName)
	}
}
