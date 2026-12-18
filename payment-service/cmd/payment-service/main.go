package main

import "log/slog"

const serviceName = "payment-service"

func main() {
	slog.Info("service module scaffold", "service", serviceName)
}
