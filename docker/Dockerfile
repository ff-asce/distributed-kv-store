# Build stage
FROM golang:1.21-alpine AS builder

WORKDIR /build

# Install protoc and dependencies
RUN apk add --no-cache git protobuf-dev

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Generate protobuf code
RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@latest && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest && \
    protoc --go_out=. --go_opt=paths=source_relative \
           --go-grpc_out=. --go-grpc_opt=paths=source_relative \
           proto/raft.proto

# Build node binary
RUN CGO_ENABLED=0 GOOS=linux go build -o /node cmd/node/main.go

# Build CLI binary
RUN CGO_ENABLED=0 GOOS=linux go build -o /cli cmd/cli/main.go

# Runtime stage
FROM alpine:latest

RUN apk --no-cache add ca-certificates

WORKDIR /app

# Copy binaries from builder
COPY --from=builder /node /app/node
COPY --from=builder /cli /app/cli

# Create data directory
RUN mkdir -p /app/data

EXPOSE 8080 9001

ENTRYPOINT ["/app/node"]

# Made with Bob
