FROM golang:1.24-alpine3.23 AS builder
WORKDIR /build/
COPY go.mod go.sum ./
RUN go mod download
COPY common ./common
COPY monitor ./monitor
RUN CGO_ENABLED=0 GOOS=linux go build -o bin/monitor ./monitor

# alpine y no busybox: hace falta el cli de docker para relanzar los nodos (docker start)
FROM alpine:3.23
RUN apk add --no-cache docker-cli
COPY --from=builder /build/bin/monitor /monitor
ENTRYPOINT ["./monitor"]
