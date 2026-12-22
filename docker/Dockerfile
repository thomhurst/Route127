# Build from the repository root: docker build -f docker/Dockerfile -t route127-azure:local .
FROM mcr.microsoft.com/dotnet/sdk:11.0-resolute-aot AS build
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
RUN dotnet publish src/Route127.Azure.Server -c Release --no-restore -o /publish

# The base image runs as the non-root user 1654.
FROM mcr.microsoft.com/dotnet/runtime-deps:11.0-resolute-chiseled
WORKDIR /app
COPY --from=build /publish/route127-azure ./

# Limits glibc to one memory pool. docker/measure.sh shows the effect on idle memory.
ENV GLIBC_TUNABLES=glibc.malloc.arena_max=1

EXPOSE 5672 5300
HEALTHCHECK --interval=30s --timeout=3s --start-period=30s --start-interval=500ms CMD ["/app/route127-azure", "healthcheck"]
ENTRYPOINT ["/app/route127-azure"]
