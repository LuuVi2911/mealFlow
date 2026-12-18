package main

import "log/slog"

const serviceName = "restaurant-service"

func main() {
	slog.Info("service module scaffold", "service", serviceName)
}
