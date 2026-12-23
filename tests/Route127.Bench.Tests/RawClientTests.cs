using Microsoft.Extensions.Time.Testing;
using Route127.Azure;
using Route127.Bench.Load;
using Route127.Bench.Load.Raw;
using Route127.Tests.Shared;

namespace Route127.Bench.Tests;

/// <summary>Runs the raw client against the real server: over TCP, and in this process without sockets.</summary>
public class RawClientTests
{
    private const string Queue = "bench-queue";

    private const string Config = """
        { "UserConfig": { "Namespaces": [ { "Name": "sbemulatorns", "Queues": [ { "Name": "bench-queue" }, { "Name": "bench-held-queue" } ] } ] } }
        """;

    [Test]
    [MatrixDataSource]
    public async Task Runs_the_preset_without_losing_a_message(
        [Matrix("send-single", "receive-and-delete", "peek-lock-complete")] string preset,
        [Matrix(256, 1_024, 65_536, 204_800)] int size,
        [Matrix("throughput", "latency")] string mode,
        [Matrix(true, false)] bool inProcess)
    {
        await using var server = inProcess ? null : await StartServerAsync();
        ILoadTarget target = server is null ? new InProcessTarget(Queue) : new RawTarget("127.0.0.1", server.AmqpPort);

        var outcome = await RunAsync(target, LoadRunTests.CreateOptions(preset) with
        {
            Mode = Enum.Parse<LoadMode>(mode, ignoreCase: true),
            MessageBytes = size,
            Messages = 200,
            Rate = 2_000,
        });

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(LoadRunTests.ValueOf(outcome, "messages")).IsGreaterThanOrEqualTo(200);
    }

    [Test]
    [Arguments(1, 1)]
    [Arguments(8, 64)]
    public async Task Works_with_other_numbers_of_clients_and_messages_in_flight(int clients, int inFlight)
    {
        var outcome = await RunAsync(new InProcessTarget(Queue), LoadRunTests.CreateOptions("peek-lock-complete") with
        {
            Clients = clients,
            InFlight = inFlight,
            Messages = 5_000,
        });

        await Assert.That(outcome.Failure).IsNull();
    }

    [Test]
    [Arguments(LoadMode.Throughput)]
    [Arguments(LoadMode.Latency)]
    public async Task Measures_while_the_server_holds_other_messages(object mode)
    {
        await using var server = await StartServerAsync();

        var outcome = await RunAsync(new RawTarget("127.0.0.1", server.AmqpPort), LoadRunTests.CreateOptions("peek-lock-complete") with
        {
            Mode = (LoadMode)mode,
            Messages = 200,
            Rate = 2_000,
            Held = 100,
        });

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(LoadRunTests.ValueOf(outcome, "messages")).IsGreaterThanOrEqualTo(200);
    }

    [Test]
    public async Task A_connection_refuses_a_second_queue_through_the_task()
    {
        await using var connection = await new InProcessTarget(Queue).ConnectAsync(CancellationToken.None);
        LoadMessage[] message = [new(new byte[1], null)];
        await connection.SendAsync(Queue, message, CancellationToken.None);

        // An exception from the call itself, instead of from the task, would end the test here.
        var refused = connection.SendAsync("another-queue", message, CancellationToken.None);

        await Assert.That(() => refused).Throws<NotSupportedException>().WithMessageContaining(Queue);
        await connection.SendAsync(Queue, message, CancellationToken.None);
    }

    [Test]
    public async Task A_message_that_another_receiver_takes_is_reported_as_lost()
    {
        var target = new InProcessTarget(Queue);
        await using var thief = await StartOtherReceiverAsync(target, (_, _) => { });

        var outcome = await RunAsync(target, LoadRunTests.CreateOptions("receive-and-delete") with
        {
            Messages = 500,
            DrainLimit = TimeSpan.FromMilliseconds(500),
        });

        await Assert.That(outcome.Failure!).Contains("accepted messages were lost");
    }

    [Test]
    public async Task A_message_that_arrives_twice_is_reported()
    {
        var target = new InProcessTarget(Queue);
        var isFirst = true;

        // Puts every message back, and the first one twice.
        await using var repeater = await StartOtherReceiverAsync(target, (connection, body) =>
        {
            LoadMessage[] copy = [new(body.ToArray(), null)];
            _ = connection.SendAsync(Queue, copy, CancellationToken.None);
            if (isFirst)
            {
                isFirst = false;
                _ = connection.SendAsync(Queue, copy, CancellationToken.None);
            }
        });

        // The quiet period passes only after the run has received the copy.
        var counting = new CountingTarget(target);
        var options = LoadRunTests.CreateOptions("receive-and-delete") with
        {
            Messages = 500,
            DrainLimit = FakeClockRun.FarLimit,
            QuietPeriod = FakeClockRun.FarLimit,
        };
        var outcome = await FakeClockRun.RunAsync(counting, options, new FakeTimeProvider(), load =>
            load.IsDraining && counting.Received == counting.Sent + 1 ? FakeClockRun.LargeStep : FakeClockRun.SmallStep);

        await Assert.That(outcome.Failure).IsEqualTo("1 messages were received more than once");
    }

    [Test]
    public async Task Works_with_a_long_queue_name_that_is_not_ASCII()
    {
        // The broker counts characters. Each of these needs three bytes in UTF-8.
        var queue = new string('\u4e2d', 200);

        var outcome = await RunAsync(new InProcessTarget(queue), LoadRunTests.CreateOptions("peek-lock-complete") with
        {
            Entity = queue,
            Messages = 10,
        });

        await Assert.That(outcome.Failure).IsNull();
    }

    [Test]
    public async Task Names_the_queue_that_the_server_does_not_have()
    {
        await using var server = await StartServerAsync();

        await Assert.That(() => RunAsync(
                new RawTarget("127.0.0.1", server.AmqpPort),
                LoadRunTests.CreateOptions("send-single") with { Entity = "another-queue", Messages = 1 }))
            .Throws<UnsupportedTargetException>()
            .WithMessageContaining("amqp:not-found");
    }

    [Test]
    public async Task A_message_that_the_server_rejects_fails_the_run()
    {
        // The limit of the queue is 256 KB.
        var outcome = await RunAsync(new InProcessTarget(Queue), LoadRunTests.CreateOptions("send-single") with
        {
            MessageBytes = 300 * 1_024,
            Messages = 1,
        });

        await Assert.That(outcome.Failure!).StartsWith("An operation failed: RawAmqpException");
    }

    [Test]
    public async Task A_server_that_stops_fails_the_run()
    {
        await using var server = await StartServerAsync();
        var target = new RawTarget("127.0.0.1", server.AmqpPort);
        await using var connection = await target.ConnectAsync(CancellationToken.None);
        var receiving = connection.ReceiveAsync(
            new ReceiveRequest(Queue, null, ReceiveStyle.PeekLock, 1), _ => { }, CancellationToken.None);

        await server.StopAsync(TimeSpan.FromSeconds(10));

        await Assert.That(() => receiving.WaitAsync(TestWait.Limit)).Throws<RawAmqpException>();
    }

    [Test]
    public async Task A_port_that_nothing_listens_on_is_an_error()
    {
        using var refusing = new RefusingPort();
        var target = new RawTarget("127.0.0.1", refusing.Port);

        await Assert.That(() => target.ConnectAsync(CancellationToken.None)).Throws<IOException>();
    }

    [Test]
    public async Task Works_against_a_server_with_another_AMQP_library()
    {
        // The library behind the fake accepts frames of only 64 KB, so the client has to split these messages.
        using var server = SampleServer.FakeServiceBus.StartOnFreePort();
        var target = RawTarget.FromConnectionString(
            $"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=bench;SharedAccessKey=bench;UseDevelopmentEmulator=true");

        var outcome = await RunAsync(target, LoadRunTests.CreateOptions("peek-lock-complete") with { MessageBytes = 204_800, Messages = 200 });

        await Assert.That(outcome.Failure).IsNull();
    }

    /// <summary>
    /// Starts a receiver that competes with those of a run. It returns when the receiver has had a message and waits for
    /// the next one. Its turn is then before that of every receiver of the run, so it gets at least one message.
    /// </summary>
    private static async Task<ILoadConnection> StartOtherReceiverAsync(
        InProcessTarget target, Action<ILoadConnection, ReadOnlyMemory<byte>> onReceived)
    {
        var connection = await target.ConnectAsync(CancellationToken.None);
        var isReceiving = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // Ends with an error when the connection is disposed. With a concurrency of 2, credit is left after the first message.
        _ = connection.ReceiveAsync(
            new ReceiveRequest(Queue, null, ReceiveStyle.ReceiveAndDelete, 2),
            body =>
            {
                if (!isReceiving.TrySetResult())
                {
                    onReceived(connection, body);
                }
            },
            CancellationToken.None).ContinueWith(static task => _ = task.Exception, TaskScheduler.Default);
        await connection.SendAsync(Queue, [new LoadMessage(new byte[1], null)], CancellationToken.None);
        await isReceiving.Task.WaitAsync(TestWait.Limit);
        return connection;
    }

    private static Task<EmulatorServer> StartServerAsync() => EmulatorServer.StartAsync(new EmulatorServerOptions
    {
        ConfigJson = Config,
        // The raw client does not retry, so a connection that the server closes on a busy machine would end the test.
        ProtocolDetectionLimit = TimeSpan.FromMinutes(5),
    });

    private static Task<LoadOutcome> RunAsync(ILoadTarget target, LoadOptions options) =>
        new LoadRun(target, options, TimeProvider.System, OpenLoop.WaitPreciselyAsync, () => null).RunAsync(CancellationToken.None);

    /// <summary>Counts what a run sends and receives through another target.</summary>
    private sealed class CountingTarget(ILoadTarget inner) : ILoadTarget
    {
        private int _sent;
        private int _received;

        public int Sent => Volatile.Read(ref _sent);

        /// <summary>How many messages the run has processed, with the duplicates.</summary>
        public int Received => Volatile.Read(ref _received);

        public string ClientType => inner.ClientType;

        public bool ContainsServer => inner.ContainsServer;

        public async Task<ILoadConnection> ConnectAsync(CancellationToken cancellationToken) =>
            new Connection(this, await inner.ConnectAsync(cancellationToken));

        public bool IsUnsupported(Exception exception) => inner.IsUnsupported(exception);

        private sealed class Connection(CountingTarget target, ILoadConnection inner) : ILoadConnection
        {
            public Task SendAsync(string entity, IReadOnlyList<LoadMessage> messages, CancellationToken cancellationToken)
            {
                Interlocked.Add(ref target._sent, messages.Count);
                return inner.SendAsync(entity, messages, cancellationToken);
            }

            public Task ReceiveAsync(ReceiveRequest request, Action<ReadOnlyMemory<byte>> onReceived, CancellationToken cancellationToken) =>
                inner.ReceiveAsync(
                    request,
                    body =>
                    {
                        onReceived(body);
                        Interlocked.Increment(ref target._received);
                    },
                    cancellationToken);

            public ValueTask DisposeAsync() => inner.DisposeAsync();
        }
    }
}
