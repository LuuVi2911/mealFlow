package main

import "testing"

func TestModuleSmoke(t *testing.T) {
	if serviceName != "api-gateway" {
		t.Fatalf("unexpected service name: %q", serviceName)
	}
}
