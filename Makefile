VERSION := $(shell tr -d '\n' < VERSION)
LDFLAGS := -ldflags "-X main.version=$(VERSION)"
BIN := bin/mqtt-logger

.PHONY: all build test clean dist

all: build

build:
	mkdir -p bin
	go build $(LDFLAGS) -trimpath -o $(BIN) ./cmd/mqtt-logger

test:
	go test ./...

clean:
	rm -rf bin dist

# Multi-OS release binaries including linux/arm GOARM=5.
dist:
	mkdir -p dist
	GOOS=darwin  GOARCH=amd64 go build $(LDFLAGS) -trimpath -o dist/mqtt-logger-darwin-amd64 ./cmd/mqtt-logger
	GOOS=darwin  GOARCH=arm64 go build $(LDFLAGS) -trimpath -o dist/mqtt-logger-darwin-arm64 ./cmd/mqtt-logger
	GOOS=linux   GOARCH=amd64 go build $(LDFLAGS) -trimpath -o dist/mqtt-logger-linux-amd64 ./cmd/mqtt-logger
	GOOS=linux   GOARCH=arm64 go build $(LDFLAGS) -trimpath -o dist/mqtt-logger-linux-arm64 ./cmd/mqtt-logger
	GOOS=linux   GOARCH=arm GOARM=5 go build $(LDFLAGS) -trimpath -o dist/mqtt-logger-linux-armv5 ./cmd/mqtt-logger
	GOOS=windows GOARCH=amd64 go build $(LDFLAGS) -trimpath -o dist/mqtt-logger-windows-amd64.exe ./cmd/mqtt-logger
	GOOS=windows GOARCH=arm64 go build $(LDFLAGS) -trimpath -o dist/mqtt-logger-windows-arm64.exe ./cmd/mqtt-logger
	ls -la dist/
