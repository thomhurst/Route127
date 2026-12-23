# The administration client of the Go SDK over TLS. The context is tests/interop. See ../README.md.
FROM golang:1.26-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe
WORKDIR /src
COPY tls/go/go.mod tls/go/go.sum ./
RUN go mod download
COPY tls/go/main.go ./
RUN CGO_ENABLED=0 go build -o /admin .
ENV SSL_CERT_FILE=/tls/certificate.pem
USER nobody
CMD ["timeout", "120", "/admin"]
