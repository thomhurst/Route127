# Conformance tests

`Route127.Azure.Conformance` runs the official .NET SDK, `Azure.Messaging.ServiceBus`, against the Route127 container. A conformance test describes behaviour that a client can see. Its expected result comes from the source of an SDK, an existing SDK test or documentation.

The other projects in this directory are unit tests. They need no Docker and run with `dotnet test --solution Route127.slnx`. The conformance project is not in the solution, because it needs Docker and an image.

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
| `ROUTE127_TEST_PROVISIONER` | How tests get their entities. Only `Config` works until [#36](https://github.com/thomhurst/Route127/issues/36) adds `Admin` | `Config` |

A missing image or a wrong value fails every test at once, with a message that says what to do. Nothing here uses Azure, credentials or Microsoft's emulator.

Testcontainers removes the containers after the run. If the run is killed, its resource reaper, a container named `testcontainers-ryuk-…`, removes them a few seconds later.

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

- Get connection strings, clients and entities only from `Route127Session` and `EntityScope`. Tests of the management API also create their own entities, and have `[NotInParallel("Administration")]`. The same tests will also run without a container ([#39](https://github.com/thomhurst/Route127/issues/39)).
- `scope["queue"]` translates the local name of a queue or topic to its name in the broker. Subscriptions and rules keep their local names.
- A test that needs a container of its own, for example for a restart, a memory limit or environment variables, uses `Route127Container.StartAsync` and has `[Category("Container")]`. No other test uses `Route127Container`.
- Tests run in parallel and share one broker. Do not change an entity outside your scope, and do not assert on all the entities of the namespace without filtering by the names in your scope.
- Wait with `Eventually.AssertAsync`, never with a fixed delay. Do not assert an exact expiry time: that belongs in a unit test with a fake clock.
- Tests use TCP. `TransportTests` repeats the most used operations over WebSockets, with `CreateClientFor(route)`. Add an operation there only when the transport can make a difference.
- By default, a client has a 15 second try timeout and 3 retries. Pass other options to `CreateClient` when the test expects a timeout or a retriable error.
- Do not add retries to a test. A test that fails once shows a defect in the server or in the test.

When a test fails, its output includes the container log from the time of the test. Tests that ran at the same time also wrote to that log.

## Add a topology

A topology is a group of entities that a test asks for, such as a queue, or a topic with two filtered subscriptions. If none in [`Topologies.cs`](Route127.Azure.Conformance/Topologies.cs) fits, add a public static property there:

```csharp
/// <summary>A queue that forwards to another queue.</summary>
public static Topology ForwardingQueue { get; } = new()
{
    Queues = [new("source") { ForwardTo = "target" }, new("target")],
};
```

- Entities refer to each other by local name.
- The server reads `Config.json` only when it starts, so the shared container starts with a pool of copies of each topology, 32 by default. Each call to `CreateAsync` uses one, including each case of a data-driven test, and none is used twice. If a run needs more, set `Copies`.
- Options that you leave out have the defaults of the management API. Those of `Config.json` differ: for example, `MaxDeliveryCount` is 10 here and 3 there.
- `Config.json` cannot express some options, such as `AutoDeleteOnIdle` and `Status`. Using one throws an exception, and the test has to wait for [#36](https://github.com/thomhurst/Route127/issues/36).

## Definition of done for a feature

1. The behaviours in the issue have conformance tests here.
2. Each test has a comment with a permalink to the SDK source, SDK test or documentation that supports its expected result. Adapted code also has the header and entry that [THIRD-PARTY-NOTICES.md](../THIRD-PARTY-NOTICES.md) describes.
3. If no source settles the behaviour, the test asserts the provisional behaviour from the issue, has `[Category("Unconfirmed")]`, and has a row in [docs/compatibility.md](../docs/compatibility.md).
4. The tests pass against the container image, not against `dotnet run`.
5. New performatives and management operations also have raw protocol tests in [Route127.Amqp.ProtocolTests](Route127.Amqp.ProtocolTests/README.md).

A test is merged together with the feature that makes it pass, so there are no attributes for missing features or known failures.
