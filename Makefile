BINARY := node-metrics-exporter
PKG := ./cmd/exporter
GO_BUILD := GOCACHE=/tmp/go-build go build -buildvcs=false

.PHONY: build build-linux test clean

build:
	mkdir -p bin
	$(GO_BUILD) -o bin/$(BINARY) $(PKG)

build-linux:
	mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO_BUILD) -o bin/$(BINARY)-linux-amd64 $(PKG)

test:
	GOCACHE=/tmp/go-build go test -buildvcs=false ./...

clean:
	rm -rf bin
