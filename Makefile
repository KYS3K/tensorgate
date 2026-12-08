# Run `make` with no target to list the targets.
# Tools (staticcheck, govulncheck) are pinned in go.mod's tool block and run with `go tool`,
# so nothing has to be installed besides Go and make.

BINARY := bin/tensorgate
PKG    := ./cmd/tensorgate

.DEFAULT_GOAL := help

.PHONY: help run build bench-build proto proto-check test cover fmt fmt-check vet lint vuln tidy check clean

help: ## list targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

# run starts the built binary instead of `go run`, so Ctrl+C/SIGTERM reach the server itself
# and graceful shutdown exits cleanly instead of through the go run wrapper
run: build ## build and run the gateway (API on :8080, metrics on :9090)
	./$(BINARY)

build: ## build the binary into bin/
	go build -trimpath -o $(BINARY) $(PKG)

# static linux/amd64 binaries for the bench VMs; symbols are kept (no -s -w) so perf can resolve them
bench-build: ## build linux/amd64 tensorgate + loadgen + mockupstream into bin/ for the bench VMs
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o bin/tensorgate-linux $(PKG)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o bin/loadgen-linux ./cmd/loadgen
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o bin/mockupstream-linux ./cmd/mockupstream

# the generated *.pb.go files are committed, so building needs no protoc; only changing a .proto does.
# protoc-gen-go is pinned in go.mod's tool block, so it matches the protobuf runtime we link
proto: ## regenerate Go code from api/**/*.proto (needs protoc)
	protoc --plugin=protoc-gen-go=$$(go tool -n protoc-gen-go) --plugin=protoc-gen-go-grpc=$$(go tool -n protoc-gen-go-grpc) \
		--go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative \
		$$(find api -name '*.proto')

# the header line naming the protoc version is not compared: protoc is not pinned, the plugins are
PROTOC_VERSION_LINE := ^//.*[[:space:]]protoc[[:space:]]+v[0-9]

# generates into a temp dir and compares, so it works whatever the git state is
proto-check: ## fail if the committed *.pb.go is not what the .proto files generate (needs protoc)
	@tmp=$$(mktemp -d); trap 'rm -rf $$tmp' EXIT; \
	protoc --plugin=protoc-gen-go=$$(go tool -n protoc-gen-go) --plugin=protoc-gen-go-grpc=$$(go tool -n protoc-gen-go-grpc) \
		--go_out=$$tmp --go_opt=paths=source_relative --go-grpc_out=$$tmp --go-grpc_opt=paths=source_relative \
		$$(find api -name '*.proto') && \
	cd $$tmp && for f in $$(find . -name '*.pb.go'); do \
		grep -Ev '$(PROTOC_VERSION_LINE)' $$f > $$f.got; \
		grep -Ev '$(PROTOC_VERSION_LINE)' $(CURDIR)/$$f > $$f.want 2>/dev/null && cmp -s $$f.got $$f.want \
			|| { echo "stale: $$f, run make proto"; exit 1; }; \
	done

test: ## run all tests with the race detector
	go test -race ./...

cover: ## run tests and print coverage per function
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

fmt: ## format all Go files
	go fmt ./...

fmt-check: ## fail if any file isn't gofmt'ed
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "not formatted:"; echo "$$out"; exit 1; fi

vet: ## run go vet
	go vet ./...

lint: ## run staticcheck
	go tool staticcheck ./...

vuln: ## check dependencies and stdlib for known vulnerabilities
	go tool govulncheck ./...

tidy: ## sync go.mod and go.sum with the imports
	go mod tidy

check: fmt-check vet lint test ## everything CI should run before merging

clean: ## remove build and coverage output
	rm -rf bin coverage.out
