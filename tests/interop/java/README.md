# Java SDK suite

Builds the data-plane integration tests that Microsoft wrote for the [Java Service Bus SDK](https://github.com/Azure/azure-sdk-for-java/tree/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus) and runs them against an emulator. You need only Docker. The upstream source is downloaded during the image build and is not in this repository.

## Build

From the repository root:

```bash
docker build -t route127-java-suite tests/interop/java
```

## Run

1. Create the entities that the suite expects. The file has 70 queues, 35 topics and 70 subscriptions.

   ```bash
   tests/interop/java/generate-config.sh > Config.json
   ```

2. Start a new server container with that file, on a Docker network that the suite can join. Use a new container for each full run, because the tests share entities and leave messages behind.

3. Run the suite. Replace `<network>` and `<host>`.

   ```bash
   docker run --rm --network <network> -v "$PWD/results:/results" route127-java-suite \
     "Endpoint=sb://<host>:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
   ```

`SAS_KEY_VALUE` is literal text, not a secret. The runner refuses a connection string that does not contain `UseDevelopmentEmulator=true` exactly once, and it refuses `LIVE` mode, so it cannot reach a real namespace.

To run part of the suite, add class names or `Class#method` names after the connection string.

The JUnit XML and the Java log are written to `/results`. The exit code is the suite's own. The runner also fails when:

- a selected class or method ran no test
- a full run ran fewer tests than `minimum-tests.txt`
- the XML or the log could not be written to `/results`

Skipped tests do not count as run. The minimum is 256, which is every case that can run. The eight classes report 261 cases, and upstream has disabled 5 of them. `test.sh` checks that the minimum matches the suite.

## Smoke test

[`smoke`](smoke) is a small program of our own, apart from the suite. It sends, peeks, receives, completes, abandons and dead-letters messages, and renews a lock, with the published Java SDK, and checks what arrives. CI runs it against each image:

```bash
tests/interop/java/smoke/run.sh route127-azure:local
```

Maven Central limits how many requests a hosted runner can make. `maven-cache.yml` therefore saves the downloads of Maven on `main`, once for both architectures, and CI gives them to the build in `ROUTE127_MAVEN_REPOSITORY`. Without them, the image builds from Maven Central. CI does the same for the image of the suite, the Java client of [`tls`](../tls) and the Java checks of [the integrations](../../integrations/README.md#ci). [`maven-cache/action.yml`](../../../.github/actions/maven-cache/action.yml) lists the files that decide each cache.

## Overlay

`no-recording-proxy.patch` is the only change to the upstream source. `IntegrationTestBase` extends `TestProxyTestBase`, which starts an HTTP recording proxy in `RECORD` mode. The data-plane tests never use it. The patch changes the superclass to `TestBase` and changes the matching import. The image build fails when the patch does not apply.

`settings.xml` makes Maven use Maven Central instead of the Azure Artifacts feed in the upstream build.

## Environment variables

The runner starts Maven with an empty environment and sets only what the suite needs. Variables from your shell, CI or Docker configuration have no effect, except `AZURE_TEST_MODE`.

| Variable | In the suite | In the runner |
|---|---|---|
| `AZURE_TEST_MODE` | `RECORD` runs the tests with a connection string. `PLAYBACK`, the upstream default, skips them all. `LIVE` signs in to a real namespace | `RECORD` unless you set `PLAYBACK`, which the tests of the runner use. Any other value is refused |
| `AZURE_SERVICEBUS_NAMESPACE_CONNECTION_STRING` | The server to test | The first argument |
| `AZURE_SERVICEBUS_FULLY_QUALIFIED_DOMAIN_NAME` | Used when there is no connection string | Removed |
| `AZURE_SERVICEBUS_QUEUE_NAME` and the similar names for other entities | Change the entity names | Removed, so that the names match `generate-config.sh` |
| `CI`, `TF_BUILD` | Make the recording proxy wait for a process that somebody else started | Removed |
| `HTTP_PROXY` and similar | Can send the connection through a proxy | Removed |

`RECORD` does not record AMQP traffic.

## Exclusions

`exclusions.txt` lists tests that must not run, each with a reason and a link. The file explains the format and the accepted reasons. An excluded test no longer counts towards `minimum-tests.txt`, so lower the minimum by its number of cases in the same change.

## Test the tooling

```bash
tests/interop/java/test.sh
```

This needs the image, Bash and `jq`, and takes about three minutes. `.github/workflows/interop-java.yml` runs it on pull requests that change this directory.

## Raise the pinned commit

1. Change `UPSTREAM_COMMIT` in `Dockerfile`, and the commit in the header of the patch and in the links in this file.
2. Compare `sdk/servicebus/test-resources.bicep` with `generate-config.sh`, and the test classes with the list in `run-suite.sh`.
3. Build the image. If the patch does not apply, make the same change to the new source and replace the patch.
4. Run `test.sh`, then a full run. Give the test counts before and after in the pull request, and change `minimum-tests.txt` if they differ.
