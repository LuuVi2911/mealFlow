package main

import "log/slog"

const serviceName = "delivery-service"

func main() {
	slog.Info("service module scaffold", "service", serviceName)
}
