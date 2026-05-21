GO_BUILD := GOCACHE=/tmp/go-build go build -buildvcs=false

.PHONY: build build-linux test clean

build:
	mkdir -p bin
	$(GO_BUILD) -o bin/node-metrics-exporter ./cmd/node-exporter
	$(GO_BUILD) -o bin/cluster-metrics-exporter ./cmd/cluster-exporter

build-linux:
	mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO_BUILD) -o bin/node-metrics-exporter-linux-amd64 ./cmd/node-exporter
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO_BUILD) -o bin/cluster-metrics-exporter-linux-amd64 ./cmd/cluster-exporter

test:
	GOCACHE=/tmp/go-build go test -buildvcs=false ./...

clean:
	rm -rf bin
