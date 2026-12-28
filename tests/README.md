# Conformance tests

`Route127.Azure.Conformance` runs the official .NET SDK, `Azure.Messaging.ServiceBus`, against the Route127 container. `Route127.Azure.Conformance.InProcess` runs the same tests against a server in the process of the tests, which it starts as a user of the NuGet package would. A conformance test describes behaviour that a client can see. Its expected result comes from the source of an SDK, an existing SDK test or documentation.

The other projects in this directory are unit tests. They need no Docker and run with `dotnet test --solution Route127.slnx`. The conformance project is not in the solution, because it needs Docker and an image. The in-process project is not in it either, because CI runs it in jobs of its own. `Route127.Azure.PackageConsumer` is also left out: it installs the NuGet package instead of referencing the source, so run it with its `test.sh`, which creates the package first.

A unit test that hangs fails after 5 minutes, and the run then ends by itself. The limit is in [`Shared/HangLimit.cs`](Shared/HangLimit.cs) for every test project in the solution, and in [`HangLimitTests.cs`](Route127.Azure.PackageConsumer/HangLimitTests.cs) for the tests of the NuGet packages. The conformance tests have the same limit, in [`Harness/HangingTest.cs`](Route127.Azure.Conformance/Harness/HangingTest.cs). A test that needs longer can have its own with `[Timeout]`. Do not give a test a shorter one, because a busy machine can make any test many times slower. For a wait inside a test, use `TestWait.Limit` from [`Shared/TestWait.cs`](Shared/TestWait.cs). It ends shortly before the test times out, so the failure shows which wait hung. When a test timed out, fix it first: its thread continues until the run ends, and can make other tests fail.

`Route127.Documentation.Checks`, which checks the links between the Markdown files, is in the solution too, but sets the same limit itself.

## Run the suite

From the repository root:

```shell
docker build -f docker/Dockerfile -t route127-azure:local .
dotnet run --project tests/Route127.Azure.Conformance -c Release
```

Build the image again after each change to the server. The tests do not do it for you.

To run some of the tests, add a filter:

```shell
dotnet run --project tests/Route127.Azure.Conformance -c Release -- --treenode-filter '/*/*/Route127SessionTests/*'
```

| Variable | Meaning | Default |
|---|---|---|
| `ROUTE127_TEST_IMAGE` | Image to start. Docker must already have it | `route127-azure:local` |

One test waits more than four minutes for the server to drop a silent client. It is `[Explicit]`, so it runs only when a filter names it, as [`conformance-nightly.yml`](../.github/workflows/conformance-nightly.yml) does every night:

```shell
dotnet run --project tests/Route127.Azure.Conformance -c Release -- --treenode-filter '/*/*/NetworkFaultTests/Silent_client_loses_its_connection'
```

A missing image fails every test at once, with a message that says what to do. Nothing here uses Azure, credentials or Microsoft's emulator.

Testcontainers removes the containers after the run. If the run is killed, its resource reaper, a container named `testcontainers-ryuk-…`, removes them a few seconds later.

## Run the suite without Docker

```shell
dotnet run --project tests/Route127.Azure.Conformance.InProcess -c Release -f net11.0
dotnet run --project tests/Route127.Azure.Conformance.InProcess -c Release -f net10.0
```

This needs no image and always tests the current source. The filter of the previous section works here too.

The project compiles the files of `Route127.Azure.Conformance`. Only [`ServerUnderTest`](Route127.Azure.Conformance.InProcess/ServerUnderTest.cs), which starts the server for `Route127Session`, is different. The tests with the category `Container` are left out. A test must expect the same from both servers, so do not check which one is running.

The server is faster without a container. A test that fails only here often depends on the speed of the server.

## Write a test

```csharp
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class QueueTests(Route127Session broker)
{
    [Test]
    public async Task Completed_message_is_removed(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope["queue"]);
        // send, receive, complete, assert
    }
}
```

- Get connection strings, clients and entities only from `Route127Session` and `EntityScope`. Tests of the management API can also create entities themselves. The same tests also run without a container.
- `scope["queue"]` translates the local name of a queue or topic to its name in the broker. Subscriptions and rules keep their local names.
- A test that lists all the queues or topics must not run while others create and delete them. Its class has `[NotInParallel(Route127Session.Exclusive)]` and `[ClassDataSource<Route127Session>(Shared = SharedType.Keyed, Key = Route127Session.Exclusive)]`, which gives those classes a second broker. A list of the subscriptions of your own topic, or of their rules, does not need this.
- A test that needs a container of its own, for example for `Config.json`, a restart, a memory limit or environment variables, uses `Route127Container.StartAsync` and has `[Category("Container")]`. No other test uses `Route127Container`. Put it in `Configuration/`, or add its file to the `ContainerFile` items of `Route127.Azure.Conformance.InProcess.csproj`. Otherwise that project does not compile.
- Tests run in parallel and share one broker. Do not change an entity outside your scope, and do not assert on all the entities of the namespace without filtering by the names in your scope.
- Wait with `Eventually.AssertAsync`, or with `Eventually.CompletesAsync` for a task, never with a fixed delay. Do not pass a deadline: the default only ends a test that hangs, and the failure then names the wait. In the handler of a processor, use the waits of `RecoveryExtensions`, which end before the test stops waiting for its handlers. Do not assert an exact expiry time: that belongs in a unit test with a fake clock.
- `RawProtocolTests` sends raw frames instead of using the SDK, for what the SDK cannot do, such as a wrong protocol header. It uses the client of [Route127.Amqp.ProtocolTests](Route127.Amqp.ProtocolTests/README.md). Test details of the protocol there, without a container.
- A client without the retries of an SDK, such as a raw socket or `HttpClient` on the AMQP port, connects through [`FirstBytes`](Route127.Azure.Conformance/Harness/FirstBytes.cs). The server closes a connection whose first bytes take more than 10 seconds, which a pause of the machine can cause.
- A test that receives several messages with peek-lock and depends on their order sets `PrefetchCount` on its receiver, to at least the number of deliveries that it expects. Use at least one more when the test then checks, without settling them first, that nothing else arrives: otherwise the client has no credit left and cannot see an extra message. Without `PrefetchCount`, the client can give a message back between two receive calls and get it again after the others. `ReceiveManyAsync` explains why. Session receivers and receive-and-delete keep the order without it.
- Cancel a receive call with receive-and-delete only when no message can be on its way. The client can lose a message that arrives at the moment of the cancellation, and the server no longer has it. `CancelingDoesNotLoseMessages` explains why.
- Tests use TCP. `TransportTests` repeats the most used operations over WebSockets, with `CreateClientFor(route)`. Add an operation there only when the transport can make a difference.
- By default, a client has a 15 second try timeout and 3 retries. Pass other options to `CreateClient` when the test expects a timeout or a retriable error.
- Do not measure how long a call takes to show that a cancellation or an answer ended it. Use [`HangingTest`](Route127.Azure.Conformance/Harness/HangingTest.cs): its client waits much longer than the test may take, so the test fails when nothing ends the call.
- A closed client does not show that the server has read the close, so its receivers can still get a message. Before a test sends one for another receiver, it waits with [`ClientConnections`](Route127.Azure.Conformance/Harness/ClientConnections.cs), as `TransportTests` does.
- Follow [Reliable tests](../AGENTS.md#reliable-tests): the result must not depend on the speed or load of the machine.
- Do not expect the .NET SDK to throw when the server refuses a message on an open link. The SDK can [report it as sent](../docs/compatibility.md#limitations-of-the-sdks). Check the state of the server, or send raw frames, as `SenderTests` does. Refused links, management requests and settlements are not affected.
- Do not expect it to throw when the server refuses a commit either. Check the state of the server.
- Start transactions of the .NET SDK with [`SdkTransaction.RunAsync`](Route127.Azure.Conformance/Messaging/SdkTransaction.cs), not with a `TransactionScope` of your own. The SDK can [fail to start a transaction](../docs/compatibility.md#limitations-of-the-sdks), and then this runs the test's transaction again.
- Do not add other retries to a test. A test that fails once shows a defect in the server or in the test.

When a test fails, its output includes the debug log of the server from the time of the test. Tests that ran at the same time also wrote to that log. The output also says when the clocks of Docker and the tests differ by more than two seconds, because tests of lock renewal then fail in a confusing way. Restart Docker to correct it.

The message `is the AMQP port of the server, but it did not answer with an AMQP header` means that the tests reached something else on the port that Docker chose, usually another application that listens on `127.0.0.1`. The message shows the port and the answer. Run the tests again to get other ports.

## Break the network

`broker.CreateProxiedClient()` gives a test a client with a [`FaultProxy`](Route127.Azure.Conformance/Harness/FaultProxy.cs) of its own between it and the broker. Never break the connection of a shared client.

```csharp
await using var proxied = broker.CreateProxiedClient();
await using var receiver = proxied.Client.CreateReceiver(scope["queue"]);
var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

proxied.Proxy.Reset();
// assert that the client recovers

await proxied.AssertServerHoldsNoConnectionAsync(ct);
```

- The proxy can also close connections cleanly, delay them, stop forwarding, cut them inside a frame, and refuse new ones. An operation applies to the connections that are open at that moment.
- End each fault test with `AssertServerHoldsNoConnectionAsync`. It reads the debug log of the server, and recognises the connections of the client by their idle timeout.
- `proxied.WaitForReconnectAsync` shows that the client has connected again. The client may not have noticed a reset yet when the next line of the test runs.
- A new connection does not show that a receiver has given up its old link. Before a test settles a message that it received before a reset, it waits for [`ReceiveLinkClosed`](Route127.Azure.Conformance/Recovery/ReceiveLinkClosed.cs).
- Do not use reflection to break a connection inside the SDK, as its own live tests do.
- Assertions in a handler of a processor do not fail the test by themselves. Use [`ProcessorErrors`](Route127.Azure.Conformance/Recovery/ProcessorErrors.cs), which reports them.
- A test that calls `Route127Container.RestartAsync` starts its container with `CanRestart`, so that the server keeps its ports. Without it, Docker can give them to the container of another test.

## Add a topology

A topology is a group of entities that a test asks for, such as a queue, or a topic with two filtered subscriptions. `CreateAsync` creates it through the management API, and disposing the scope deletes it. If none in [`Topologies.cs`](Route127.Azure.Conformance/Topologies.cs) fits, add a public static property there, or a private one in the test class if no other class needs it:

```csharp
/// <summary>A queue that forwards to another queue.</summary>
public static Topology ForwardingQueue { get; } = new()
{
    Queues = [new("source") { ForwardTo = "target" }, new("target")],
};
```

- Entities refer to each other by local name.
- Queues are created after the queues and topics that they forward to, so they cannot forward to each other in a circle.
- Options that you leave out have the defaults of `ServiceBusAdministrationClient`.

## Definition of done for a feature

1. The behaviours in the issue have conformance tests here.
2. Each test has a comment with a permalink to the SDK source, SDK test or documentation that supports its expected result. Adapted code also has the header and entry that [THIRD-PARTY-NOTICES.md](../THIRD-PARTY-NOTICES.md) describes.
3. If no source settles the behaviour, the test asserts the provisional behaviour from the issue, has `[Category("Unconfirmed")]`, and has a row in [docs/compatibility.md](../docs/compatibility.md).
4. The tests pass against the container image, not against `dotnet run`, and against the in-process server on both frameworks.
5. New performatives and management operations also have raw protocol tests in [Route127.Amqp.ProtocolTests](Route127.Amqp.ProtocolTests/README.md).

A test is merged together with the feature that makes it pass, so there are no attributes for missing features or known failures.
