package main

import "log/slog"

const serviceName = "search-service"

func main() {
	slog.Info("service module scaffold", "service", serviceName)
}
