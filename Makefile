.PHONY: build check test itest proof measure openapi

VERSION ?= 0.0.0

build:
	go build ./...
	go build -ldflags "-X github.com/iRavenIO/odin/pkg/version.Release=$(VERSION)" -o bin/vor ./cmd/vor
	go build -o bin/vor-verify ./cmd/vor-verify
	go build -o bin/vor-send ./cmd/vor-send

check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "not formatted:"; echo "$$out"; exit 1; fi
	go vet ./...
	go vet -tags=integration,proof,measure ./...
	staticcheck ./...
	staticcheck -tags=integration,proof,measure ./...

test:
	go test ./...

itest:
	go test -v -timeout 30m -tags=integration ./...

# The whole way of a log with the real programs, against the development stack.
proof:
	scripts/proof.sh

# What a signature, a batch and 100,000 records cost, into docs/measurements.md. It is run by hand.
measure:
	scripts/measure/measure.sh

openapi:
	go test -run OpenAPI ./...
