# Build the coordinator binary, then ship it on a small runtime image.
# Cluster flags come from docker-compose.yml (or the docker run
# command); with no flags the binary serves the single-node journal.
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/relay-coordinator ./cmd/relay-coordinator

FROM alpine:3.20
RUN adduser -D -H relay && mkdir -p /data && chown relay:relay /data
COPY --from=build /out/relay-coordinator /usr/local/bin/relay-coordinator
USER relay
VOLUME ["/data"]
# 50051 is the relay.v1 gRPC API, 7000 is Raft (cluster-internal,
# never published by compose), 9090 serves Prometheus /metrics.
EXPOSE 50051 7000 9090
ENTRYPOINT ["/usr/local/bin/relay-coordinator"]
