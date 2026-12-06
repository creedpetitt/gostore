FROM golang:1.26-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/gostore ./cmd/gostore

FROM alpine:3.21

COPY --from=builder /out/gostore /usr/local/bin/gostore

EXPOSE 50051

ENTRYPOINT ["/usr/local/bin/gostore", "serve"]