.PHONY: proto test run docker

PROTO_FILES := $(shell find proto -name '*.proto')

proto:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		$(PROTO_FILES)

test:
	go test -race -v ./...

run:
	go run ./cmd/gostore serve

docker: 
	docker run --rm -p 50051:50051 --name gostore gostore -shards=64 -max-keys=100000