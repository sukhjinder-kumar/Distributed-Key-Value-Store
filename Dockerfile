# ==========================================
# STAGE 1: Build the Go Application and compile Protobufs
# ==========================================
FROM golang:1.21-bullseye AS builder

# Install the protobuf compiler (protoc)
RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

# Install protobuf generator plugins for Go and gRPC
RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.33.0
RUN go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.3.0

# Add the Go bin directory to the system PATH so protoc can find the plugins
ENV PATH="$PATH:/go/bin"

WORKDIR /app

# Copy dependency files first for efficient caching
COPY go.mod ./
# Note: go.sum will be created if not present since we are using standard dependencies
RUN go mod download

# Copy the entire workspace source code into the builder
COPY . .

# Generate the protobuf Go files directly into the project folder
RUN mkdir -p pb && \
    protoc --go_out=. --go-grpc_out=. proto/raft.proto

# Compile statically-linked Go binaries for Linux
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o server-bin main.go
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o client-bin client/client.go

# ==========================================
# STAGE 2: Lightweight Runtime Environment
# ==========================================
FROM alpine:3.19

RUN apk --no-cache add ca-certificates libc6-compat

WORKDIR /app

# Copy compiled binaries from the builder stage
COPY --from=builder /app/server-bin ./server
COPY --from=builder /app/client-bin ./client

# Create directories for persistent Raft logs
RUN mkdir -p /data

# Expose standard port for the server gRPC service
EXPOSE 50051

# Default execution starts the server
ENTRYPOINT ["./server"]
