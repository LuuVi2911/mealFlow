package main

import "log/slog"

const serviceName = "order-service"

func main() {
	slog.Info("service module scaffold", "service", serviceName)
}
