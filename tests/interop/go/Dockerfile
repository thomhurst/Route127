# The Go scenarios with one version of azservicebus. See ../README.md.
FROM golang:1.26-bookworm@sha256:d82c8c8dab5c865232fec0667bc1d1e7796800739ec1cac0c9ba88dd744adeb0 AS build
ARG SDK_VERSION
# The latest release can need a newer Go than this image has. The pinned versions do not.
ENV CGO_ENABLED=0 GOTOOLCHAIN=auto
WORKDIR /interop
COPY go-${SDK_VERSION}.mod go.mod
COPY go-${SDK_VERSION}.sum go.sum
RUN go mod download
COPY *_test.go ./
# run.sh --latest sets this to a new value each time, so that Docker does not reuse an older release.
ARG LATEST
RUN test -z "$LATEST" || { go get github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus@latest && go mod tidy; }
RUN go vet . && go test -c -o /interop.test \
  -ldflags "-X route127/interop.sdkVersion=$(go list -m -f '{{.Version}}' github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus)" .

FROM scratch
ARG SDK_VERSION
COPY --from=build /interop.test /interop.test
# The latest release uses the entities of the pinned version.
ENV ENTITY_VERSION=${SDK_VERSION}
USER 65534
CMD ["/interop.test", "-test.v", "-test.timeout=5m"]
