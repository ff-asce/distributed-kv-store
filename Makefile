.PHONY: all proto build clean test run-local docker-build docker-up docker-down

# Build everything
all: proto build

# Generate protobuf code
proto:
	@echo "Generating protobuf code..."
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	       proto/raft.proto

# Build binaries
build:
	@echo "Building binaries..."
	@mkdir -p bin
	go build -o bin/node cmd/node/main.go
	go build -o bin/cli cmd/cli/main.go
	@echo "Build complete: bin/node, bin/cli"

# Clean build artifacts
clean:
	@echo "Cleaning..."
	rm -rf bin/
	rm -rf data/
	rm -f proto/*.pb.go

# Run tests
test:
	go test -v ./...

# Run 3-node cluster locally (requires 3 terminals)
run-node1:
	./bin/node -id=1 -http=:8001 -rpc=:9001 -peers=localhost:9002,localhost:9003

run-node2:
	./bin/node -id=2 -http=:8002 -rpc=:9002 -peers=localhost:9001,localhost:9003

run-node3:
	./bin/node -id=3 -http=:8003 -rpc=:9003 -peers=localhost:9001,localhost:9002

# Docker commands
docker-build:
	docker-compose build

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down -v

docker-logs:
	docker-compose logs -f

# Quick test commands
test-set:
	./bin/cli set foo bar

test-get:
	./bin/cli get foo

test-status:
	./bin/cli status

# Made with Bob
