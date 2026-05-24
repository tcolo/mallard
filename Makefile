BIN_DIR := bin
COORDINATOR := $(BIN_DIR)/ha-coordinator
GATEWAY     := $(BIN_DIR)/quack-gateway
ROUTER      := $(BIN_DIR)/query-router

GOFLAGS := -trimpath -ldflags="-s -w"

.PHONY: all build coordinator gateway router test vet lint clean run-coordinator run-gateway run-router

all: build

build: coordinator gateway router

coordinator:
	@mkdir -p $(BIN_DIR)
	go build $(GOFLAGS) -o $(COORDINATOR) ./cmd/ha-coordinator

gateway:
	@mkdir -p $(BIN_DIR)
	go build $(GOFLAGS) -o $(GATEWAY) ./cmd/quack-gateway

router:
	@mkdir -p $(BIN_DIR)
	go build $(GOFLAGS) -o $(ROUTER) ./cmd/query-router

test:
	go test -race -count=1 ./...

vet:
	go vet ./...

lint:
	golangci-lint run ./...

clean:
	rm -rf $(BIN_DIR)

# ── quick-start targets (for local development) ──────────────────────────────

# Start the HA coordinator watching two local DuckDB Quack servers.
run-coordinator: coordinator
	$(COORDINATOR) \
		-primary localhost:9999 \
		-standby localhost:9998 \
		-listen :8080 \
		-interval 2s \
		-fail-threshold 3 \
		-auto-promote=true

# Start the gateway routing through the coordinator.
run-gateway: gateway
	$(GATEWAY) \
		-listen :9990 \
		-coordinator http://localhost:8080 \
		-token my-secret-token \
		-read-balance round-robin

# Start the OLAP query router across two readers.
run-router: router
	$(ROUTER) \
		-listen :9991 \
		-readers localhost:9992,localhost:9993 \
		-partition-col date \
		-token my-secret-token
