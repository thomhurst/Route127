# The Go programs of docs/connecting.md. The context is tests/interop. See ../README.md.
FROM golang:1.26-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe
WORKDIR /src
# The same modules as in the scenarios.
COPY go/go-1.11.0.mod go.mod
COPY go/go-1.11.0.sum go.sum
RUN go mod download
COPY connecting/go ./
RUN go vet ./... && CGO_ENABLED=0 go build -o /programs/ ./messages ./websockets ./administration
USER nobody
ENTRYPOINT ["sh", "-c", "exec timeout 120 \"/programs/$0\""]
