# Build from the repository root: docker build -f docker/Dockerfile -t route127-azure:local .
# docker/build.sh does the same, and also fills the label for the .NET version.
# Dependabot updates the digests of both base images.
FROM mcr.microsoft.com/dotnet/sdk:11.0-resolute-aot@sha256:547160aa4fcc8db1102b1e06d5765411a8b17ebc889db25da513428ad74b3bb7 AS build
WORKDIR /source

# Only the files that decide the restore, so Docker reuses this layer until one of them changes.
COPY global.json nuget.config Directory.Build.props Directory.Packages.props ./
COPY src/Directory.Build.props src/
COPY src/Route127.Amqp/*.csproj src/Route127.Amqp/
COPY src/Route127.Amqp.Server/*.csproj src/Route127.Amqp.Server/
COPY src/Route127.Azure/*.csproj src/Route127.Azure/
COPY src/Route127.Azure.Admin/*.csproj src/Route127.Azure.Admin/
COPY src/Route127.Azure.Broker/*.csproj src/Route127.Azure.Broker/
COPY src/Route127.Azure.Filters/*.csproj src/Route127.Azure.Filters/
COPY src/Route127.Azure.Protocol/*.csproj src/Route127.Azure.Protocol/
COPY src/Route127.Azure.Server/*.csproj src/Route127.Azure.Server/
RUN dotnet restore src/Route127.Azure.Server

COPY .editorconfig ./
COPY src/ src/
# Extra MSBuild properties, for experiments such as bench/collector.sh. They do not change the label route127.gc-mode.
ARG SERVER_PUBLISH_PROPERTIES
# Only a release sets these. The server logs them when it starts.
ARG SERVER_VERSION
ARG SERVER_REVISION
RUN dotnet publish src/Route127.Azure.Server -c Release --no-restore -o /publish \
  ${SERVER_VERSION:+-p:Version=$SERVER_VERSION} ${SERVER_REVISION:+-p:SourceRevisionId=$SERVER_REVISION} $SERVER_PUBLISH_PROPERTIES
# Keeps the label route127.gc-mode below true.
RUN test "$(dotnet msbuild src/Route127.Azure.Server -p:Configuration=Release -getProperty:ServerGarbageCollection)" = true \
  && test "$(dotnet msbuild src/Route127.Azure.Server -p:Configuration=Release -getProperty:ConcurrentGarbageCollection)" != false \
  || { echo "The garbage collector settings changed. Update the label route127.gc-mode in docker/Dockerfile." >&2; exit 1; }
# Keeps the label route127.dotnet-version below true. DOTNET_VERSION is a variable of the SDK image.
ARG SERVER_DOTNET_VERSION
RUN test -z "$SERVER_DOTNET_VERSION" || test "$SERVER_DOTNET_VERSION" = "$DOTNET_VERSION" \
  || { echo "SERVER_DOTNET_VERSION is $SERVER_DOTNET_VERSION, but the SDK image has .NET $DOTNET_VERSION." >&2; exit 1; }

# The default file of Microsoft's emulator, unchanged. User 1654 must be able to read it, whatever the modes in the checkout are.
COPY docker/Config.json /config/ServiceBus_Emulator/ConfigFiles/
COPY LICENSE THIRD-PARTY-NOTICES.md /config/licenses/
RUN chmod -R u=rwX,go=rX /config
# Docker gives a new volume the owner of the directory in the image, so the log files need it here.
RUN mkdir /logs

# The packages that the server was compiled from, which a scanner cannot see in a Native AOT executable. For the SBOM of a release.
FROM scratch AS packages
COPY --from=build /source/src/Route127.Azure.Server/obj/project.assets.json /

# The base image runs as the non-root user 1654.
FROM mcr.microsoft.com/dotnet/runtime-deps:11.0-resolute-chiseled@sha256:35afbb04b2c3bef1648e794eec329de7124c1bc492fcfd3e600dbd704e5e8f90
WORKDIR /app
COPY --from=build /publish/route127-azure ./
COPY --from=build /config /
COPY --from=build --chown=1654:1654 /logs /home/app/EmulatorLogs

# Limits glibc to one memory pool. Saves 19 to 31 MB when idle on arm64, and has no effect on amd64. See docs/performance.md.
ENV GLIBC_TUNABLES=glibc.malloc.arena_max=1

# Facts for the result files of bench/, which cannot be read from a Native AOT executable.
ARG SERVER_DOTNET_VERSION
LABEL route127.dotnet-version="$SERVER_DOTNET_VERSION" route127.gc-mode="server, concurrent"

# docker/build.sh fills the empty ones for a release.
ARG SERVER_VERSION
ARG SERVER_REVISION
ARG IMAGE_CREATED
ARG IMAGE_BASE_NAME
ARG IMAGE_BASE_DIGEST
LABEL org.opencontainers.image.title="Route127.Azure" \
  org.opencontainers.image.description="Lightweight, in-memory Azure Service Bus emulator for development and testing" \
  org.opencontainers.image.source="https://github.com/thomhurst/Route127" \
  org.opencontainers.image.licenses="MIT" \
  org.opencontainers.image.version="$SERVER_VERSION" \
  org.opencontainers.image.revision="$SERVER_REVISION" \
  org.opencontainers.image.created="$IMAGE_CREATED" \
  org.opencontainers.image.base.name="$IMAGE_BASE_NAME" \
  org.opencontainers.image.base.digest="$IMAGE_BASE_DIGEST"

# Not the port for TLS, which is off by default. Some tools wait until every exposed port accepts connections.
EXPOSE 5672 5300
HEALTHCHECK --interval=30s --timeout=3s --start-period=30s --start-interval=500ms CMD ["/app/route127-azure", "healthcheck"]
ENTRYPOINT ["/app/route127-azure"]
