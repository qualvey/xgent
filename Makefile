.PHONY: all fmt lint vet test test-race build clean

GOWORK ?= off
export GOWORK

all: fmt vet test-race build

fmt:
	gofmt -s -w .

lint: vet

vet:
	go vet ./...

test:
	go test -v ./...

test-race:
	go test -race -v ./...

build:
	mkdir -p bin
	go build -o bin/xray-agent ./cmd/agent

clean:
	rm -rf bin/
