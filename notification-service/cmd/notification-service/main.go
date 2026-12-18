package main

import "log/slog"

const serviceName = "notification-service"

func main() {
	slog.Info("service module scaffold", "service", serviceName)
}
