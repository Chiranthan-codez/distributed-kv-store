FROM golang:1.25 AS builder
WORKDIR /src
COPY go.mod ./
COPY . .
# Requires proto/*.pb.go to already be generated (see README: one-time
# protoc step) before this image can build — protoc itself isn't run here
# since it needs network access this build environment may not have.
RUN go build -o /out/node ./cmd/node

FROM debian:bookworm-slim
COPY --from=builder /out/node /usr/local/bin/node
ENTRYPOINT ["/usr/local/bin/node"]
