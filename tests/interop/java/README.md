# Java SDK suite

Builds the data-plane integration tests that Microsoft wrote for the [Java Service Bus SDK](https://github.com/Azure/azure-sdk-for-java/tree/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus) and runs them against an emulator. You need only Docker. The upstream source is downloaded during the image build and is not in this repository.

## Run

From the repository root:

```bash
tests/interop/java/route127.sh
```

This builds the image of the suite and the image of the server, starts a new server with the entities that the suite expects, runs the suite, and exits with its exit code. A full run takes about 20 minutes, because the tests run one after another and many wait in real time. The JUnit XML, the log of the Java client and the log of the server, `server.log`, are written to `results/java-suite`.

| Option | Meaning |
|---|---|
| `--image <image>` | Test this server image instead of building one |
| `--suite-image <image>` | Use this suite image instead of building one |
| `--results <directory>` | Write the results here |

Every run uses a new server, because the tests share entities and leave messages behind. `.github/workflows/interop-java.yml` runs the suite every night, on demand, and on pull requests that change this directory. It opens an issue when a nightly run fails.

To run part of the suite, add class names or `Class#method` names:

```bash
tests/interop/java/route127.sh --image route127-azure:local ServiceBusMixClientIntegrationTest
```

The runner in the image also fails when:

- a selected class or method ran no test
- a full run ran fewer tests than `minimum-tests.txt`
- the XML or the log could not be written to `/results`

Skipped tests do not count as run. The minimum is 256, which is every case that can run. The eight classes report 261 cases, and upstream has disabled 5 of them. `test.sh` checks that the minimum matches the suite.

### Against another server

1. Build the suite: `docker build -t route127-java-suite tests/interop/java`.
2. Create the entities that the suite expects. The file has 70 queues, 35 topics and 70 subscriptions.

   ```bash
   tests/interop/java/generate-config.sh > Config.json
   ```

3. Start a new server container with that file, on a Docker network that the suite can join.
4. Run the suite. Replace `<network>` and `<host>`.

   ```bash
   docker run --rm --network <network> -v "$PWD/results:/results" route127-java-suite \
     "Endpoint=sb://<host>:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
   ```

`SAS_KEY_VALUE` is literal text, not a secret. The runner refuses a connection string that does not contain `UseDevelopmentEmulator=true` exactly once, and it refuses `LIVE` mode, so it cannot reach a real namespace.

## Smoke test

[`smoke`](smoke) is a small program of our own, apart from the suite. It runs with two published releases of the Java SDK: 7.17.8, the first that supports the emulator, and 7.19.2. It checks:

- sending, also in a batch, peeking, receiving, completing, abandoning, dead-lettering and renewing a lock
- a named session, and the next available session
- scheduling, cancelling and deferring
- a transaction across two queues, committed and rolled back
- the error for a queue that does not exist
- a round trip over WebSockets

Over WebSockets the Java client always uses TLS, also with `UseDevelopmentEmulator=true`. That step therefore connects to the TLS port of Route127. With the flag, the client accepts any certificate.

CI runs the smoke test against each image, on every pull request:

```bash
tests/interop/java/smoke/run.sh route127-azure:local
```

### Large messages

The same script then runs `LargeMessages` with both releases, against a server with [`ROUTE127_TIER=Premium`](../../../docs/configuration.md#premium-tier). It sends and receives messages of 100 MB with peek-lock and with receive-and-delete, and receives one while small messages arrive on another link of the same connection. It compares all content.

The messages have 100,000,000 bytes, which is below the limit of 102,400 KB. The SDK reserves 1 KB for each 64 KB of the limit. For a message in that part, `sendMessage` succeeds [without sending anything](https://github.com/Azure/azure-sdk-for-java/blob/azure-messaging-servicebus_7.17.8/sdk/servicebus/azure-messaging-servicebus/src/main/java/com/azure/messaging/servicebus/ServiceBusMessageBatch.java#L42). The debug log of the SDK then says `Cannot send an EventBatch that is empty.`

Maven Central limits how many requests a hosted runner can make. `maven-cache.yml` therefore saves the downloads of Maven on `main`, once for both architectures, and CI gives them to the build in `ROUTE127_MAVEN_REPOSITORY`. Without them, the image builds from Maven Central. CI does the same for the image of the suite, the Java client of [`tls`](../tls) and the Java checks of [the integrations](../../integrations/README.md#ci). [`maven-cache/action.yml`](../../../.github/actions/maven-cache/action.yml) lists the files that decide each cache.

## Overlay

Two patches are the only changes to the upstream source. The image build fails when one does not apply.

`no-recording-proxy.patch` is for all tests. `IntegrationTestBase` extends `TestProxyTestBase`, which starts an HTTP recording proxy in `RECORD` mode. The data-plane tests never use it. The patch changes the superclass to `TestBase` and changes the matching import.

`no-blocking-receive.patch` fixes one test, `receiveMessagesLargeProcessingTime`. It takes two messages at once and blocks the receiver with the first for longer than the lock of the second, which the client then renews too late. The test also [fails with Azure](https://github.com/Azure/azure-sdk-for-java/pull/51743), and the patch is [the fix that Microsoft proposed](https://github.com/Azure/azure-sdk-for-java/pull/51733). Remove it when the pinned commit has that fix.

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

This needs the image of the suite, Bash and `jq`, and takes about three minutes. `.github/workflows/interop-java.yml` runs it on pull requests that change this directory.

## Raise the pinned commit

1. Change `UPSTREAM_COMMIT` in `Dockerfile`, and the commit in the headers of the patches and in the links in this file.
2. Compare `sdk/servicebus/test-resources.bicep` with `generate-config.sh`, and the test classes with the list in `run-suite.sh`.
3. Build the image. If a patch does not apply, make the same change to the new source and replace the patch, unless upstream has the change.
4. Run `test.sh`, then a full run with `route127.sh`. Give the test counts before and after in the pull request, and change `minimum-tests.txt` if they differ.
