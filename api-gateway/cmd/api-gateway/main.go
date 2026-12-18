package main

import "log/slog"

const serviceName = "api-gateway"

func main() {
	slog.Info("service module scaffold", "service", serviceName)
}
