BINARIES := chmura chmura-server chmura-agent chmura-dev
VERSION  ?= 0.0.0-dev
LDFLAGS  := -X github.com/daropotter/chmura/internal/version.Version=$(VERSION)
BUF      := go run github.com/bufbuild/buf/cmd/buf@v1.65.0

.PHONY: test vet build proto clean $(BINARIES)

test:
	go test ./...

vet:
	go vet ./...

build: $(BINARIES)

$(BINARIES):
	go build -ldflags "$(LDFLAGS)" -o bin/$@ ./cmd/$@

# Lint the gRPC contracts and regenerate their Go code.
proto:
	$(BUF) lint
	$(BUF) generate

clean:
	rm -rf bin/
