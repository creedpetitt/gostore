# gostore

A concurrent in-memory key-value cache server written in Go, leveraging gRPC and Protocol Buffers.

## Features

- Sharded in-memory storage for concurrent reads and writes
- Per-key TTL expiration with background cleanup
- Optional Write-Ahead Log for disk persistence and crash recovery
- Single binary for both the server and CLI client

## Build and Install

Requires Go 1.21+.

```bash
# Install to your GOPATH/bin
go install ./cmd/gostore

# Or build locally
go build -o gostore ./cmd/gostore
```

## Usage

### Start the Server

```bash
# In-memory only
gostore serve

# With disk persistence and custom limits
gostore serve -wal ./data -shards 64 -max-keys 1000
```

### CLI Commands

By default, the client connects to `localhost:50051`. You can override this with `-addr` or the `GOSTORE_ADDR` environment variable.

```bash
# Set a key (optional TTL, e.g., 30s, 5m)
gostore set user:1 "alice"
gostore set session:abc "token123" 30s

# Get a key
gostore get user:1

# Delete a key
gostore del user:1

# View server stats
gostore stats

# Connect to a remote server
gostore -addr 10.0.0.5:50051 get user:1
```

### Docker

```bash
docker build -t gostore .
docker run --rm -p 50051:50051 --name gostore gostore -shards=64 -max-keys=1000
```

## Server Flags

| Flag | Default | Description |
| --- | --- | --- |
| `-addr` | `:50051` | gRPC listen address |
| `-shards` | `32` | Number of lock shards |
| `-max-keys` | `0` | Max keys per shard (`0` = unlimited) |
| `-sweep-interval` | `1s` | Interval for cleaning up expired keys (`0` = disabled) |
| `-wal` | `""` | Directory for the Write-Ahead Log (empty disables persistence) |