VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X github.com/leogzz0/hook-quake/internal/cli.Version=$(VERSION)

.PHONY: build test race lint fmt clean

build:
	go build -ldflags "$(LDFLAGS)" -o bin/hook-quake .

test:
	go test ./...

race:
	go test -race ./...

lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)
	@command -v golangci-lint >/dev/null && golangci-lint run || echo "golangci-lint not installed, skipped"

fmt:
	gofmt -w .

clean:
	rm -rf bin
