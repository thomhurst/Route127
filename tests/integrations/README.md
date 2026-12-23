# Integrations

Checks that tools which start Microsoft's emulator also work with Route127.Azure when only the image name changes. Each recipe is a file that a check runs, so you can copy it.

| Directory | Tool | Without SQL Server | With SQL Server |
|---|---|---|---|
| `compose` | Docker Compose | [`without-sql-server.yml`](compose/without-sql-server.yml), and [`route127.yml`](compose/route127.yml) for Microsoft's templates | |
| `sample-clients` | The .NET, Python, JavaScript, Go and Java clients in Microsoft's Compose template | `test.sh` | |
| `testcontainers-dotnet` | Testcontainers for .NET 4.17.0 | [`WithoutSqlServerTests.cs`](testcontainers-dotnet/WithoutSqlServerTests.cs) | [`ServiceBusModuleTests.cs`](testcontainers-dotnet/ServiceBusModuleTests.cs) |
| `testcontainers-java` | Testcontainers for Java 2.0.5 | [`WithoutSqlServerTest.java`](testcontainers-java/src/test/java/route127/WithoutSqlServerTest.java) | [`ServiceBusModuleTest.java`](testcontainers-java/src/test/java/route127/ServiceBusModuleTest.java) |
| `testcontainers-go` | Testcontainers for Go 0.45.0 | [`without_sql_server_test.go`](testcontainers-go/without_sql_server_test.go) | [`service_bus_module_test.go`](testcontainers-go/service_bus_module_test.go) |
| `testcontainers-node` | Testcontainers for Node.js 12.2.3 | [`generic-container.test.js`](testcontainers-node/generic-container.test.js), and [`service-bus-module.test.js`](testcontainers-node/service-bus-module.test.js) with a container that does nothing | |
| `testcontainers-python` | Testcontainers for Python 4.15.0, which has no Service Bus module | [`test_generic_container.py`](testcontainers-python/test_generic_container.py) | |
| `aspire` | Aspire 17.0.2 | | [`AppHost/Program.cs`](aspire/AppHost/Program.cs) |
| `route127-testcontainers` | Our package `Route127.Azure.Testcontainers` | [`PackageTests.cs`](route127-testcontainers/PackageTests.cs) | |
| `route127-aspire` | Our package `Route127.Azure.Aspire.Hosting` | [`AppHost/Program.cs`](route127-aspire/AppHost/Program.cs) | |

Route127.Azure never connects to SQL Server. The recipes that start it are for people who want to change nothing but the image name.

## Run

You need Docker, the .NET SDK, and the language of the tool. Build the image, then name a directory:

```bash
docker build -f docker/Dockerfile -t route127-azure:local .
tests/integrations/run.sh compose
```

A second argument names another image. `compose` uses the host ports 5672 and 5300. The others use free ports, so they can run at the same time.

Each check starts the server through the tool, sends, receives and completes a message, creates and deletes a queue with the .NET administration client (`check`), and stops the server. It fails when the server ignores the signal to stop, ends with another exit code than 0, or leaves its container behind. It also prints how long the start and the stop took, but does not limit the stop, because that time depends on how busy the machine is.

A start that hangs ends after 4 or 5 minutes, instead of the default of each library. The limits are in the `checks` files and in `test.sh`, so that the recipes stay short. In a copy of a Go recipe, leave out `withStartLimit()`, or copy it from [`checks_test.go`](testcontainers-go/checks_test.go). The libraries also wait for Docker to publish the ports, for a fixed time that no option changes: 15 seconds in .NET, 5 in Java and 30 in Node.js.

### SQL Server

The .NET, Java, Go and Aspire integrations start Microsoft's SQL Server image and accept [its licence](https://go.microsoft.com/fwlink/?linkid=857698) for you. Without permission, their checks only compile these recipes. If you accept the licence yourself, run them with:

```bash
tests/integrations/run.sh --accept-sql-server-licence testcontainers-dotnet
```

The image exists only for amd64.

## CI

- `.github/workflows/integrations.yml` runs everything that needs no SQL Server on pull requests that change the server, the image or this directory.
- `.github/workflows/integrations-sql-server.yml` runs the .NET, Java, Go and Aspire checks with SQL Server, on amd64. It runs on fewer pull requests, because that image is large: those that change the host, the configuration loader, the image, these checks or the package versions. The repository owner accepted the licence for CI in [#45](https://github.com/thomhurst/Route127/issues/45). To run it for a branch, use `gh workflow run integrations-sql-server.yml --ref <branch>`.
- `.github/workflows/maven-cache.yml` saves the Maven downloads of `testcontainers-java` and `sample-clients` on `main`, because Maven Central limits the requests of hosted runners. Both workflows give them to the checks in `ROUTE127_MAVEN_REPOSITORY`. Without them, Maven downloads everything.

Nothing here downloads Microsoft's Service Bus emulator or uses secrets.

## Known problems

- The Go client in the template needs a newer Go than the template's image has. [`sample-clients/override.yml`](sample-clients/override.yml) changes the image.

## Change the packages

Versions are exact. The .NET ones are in `Directory.Packages.props`, except that of `Aspire.AppHost.Sdk`, which must match the other Aspire packages. Aspire has no lock file, because its packages depend on the operating system. Maven has none at all.

| Tool | Update the lock file |
|---|---|
| .NET | `dotnet restore tests/integrations/testcontainers-dotnet --force-evaluate` |
| Go | `go mod tidy` |
| Node.js | `npm install --package-lock-only` |
| Python | The command for `pip-compile` in [the interop README](../interop/README.md#change-the-python-packages), with `requirements.in` and `requirements.txt` of this tool |
