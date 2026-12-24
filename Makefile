GO_VERSION := 1.27.5
SQLC_VERSION := v1.30.0
MIGRATE_VERSION := v4.19.0
MODULES := contracts dbpool api-gateway user-service order-service payment-service restaurant-service delivery-service notification-service search-service

.PHONY: format check-format test vet build check tools

format:
	@set -e; for module in $(MODULES); do (cd "$$module" && go fmt ./...); done

check-format:
	@set -e; for module in $(MODULES); do \
		files=$$(gofmt -l "$$module"); \
		if [ -n "$$files" ]; then printf '%s\n' "$$files"; exit 1; fi; \
	done

test:
	@set -e; for module in $(MODULES); do (cd "$$module" && GOWORK=off go test -count=1 ./...); done

vet:
	@set -e; for module in $(MODULES); do (cd "$$module" && GOWORK=off go vet ./...); done

build:
	@set -e; for module in $(MODULES); do (cd "$$module" && GOWORK=off go build -o /dev/null ./...); done

check: check-format test vet build

tools:
	go install github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION)
	go install -tags postgres github.com/golang-migrate/migrate/v4/cmd/migrate@$(MIGRATE_VERSION)
