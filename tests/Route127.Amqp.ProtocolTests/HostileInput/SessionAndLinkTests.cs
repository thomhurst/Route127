namespace Route127.Amqp.ProtocolTests.HostileInput;

/// <summary>Clients that open as much as they can, or end things in the wrong order.</summary>
public class SessionAndLinkTests
{
    [Test]
    [NotInParallel]
    public async Task Every_channel_can_have_a_session_with_little_memory()
    {
        var session = await HostileSession.StartAsync();
        var open = await session.Client.OpenAsync();
        var count = open.ChannelMax + 1;
        var frames = Enumerable.Range(0, count).SelectMany(channel => Frames.Begin((ushort)channel)).ToArray();
        var before = GC.GetTotalMemory(forceFullCollection: true);

        var sending = session.Client.SendRawAsync(frames);
        for (var channel = 0; channel < count; channel++)
        {
            await Assert.That((await session.Client.ExpectAsync<Begin>()).RemoteChannel).IsEqualTo((ushort)channel);
        }

        await sending;
        var perSession = (GC.GetTotalMemory(forceFullCollection: true) - before) / count;
        await Assert.That(perSession).IsLessThan(4_096);
        await session.EndAsync();
    }

    // No source shows which error Azure sends.
    [Test]
    [Category("Unconfirmed")]
    public async Task Closes_the_connection_for_the_highest_channel()
    {
        var session = await HostileSession.StartAsync();
        await session.Client.OpenAsync();

        await session.Client.SendAsync(Frames.Begin(channel: ushort.MaxValue));

        await session.Client.ExpectCloseAsync("amqp:connection:framing-error");
        await session.EndAsync();
    }

    [Test]
    [NotInParallel]
    [Category("Unconfirmed")]
    public async Task Refuses_the_highest_handle_without_reserving_memory_for_it()
    {
        var session = await HostileSession.StartAsync();
        await session.Client.BeginAsync();
        var before = GC.GetTotalAllocatedBytes(precise: true);

        await session.Client.SendAsync(Frames.AttachSender(uint.MaxValue));

        await session.Client.ExpectCloseAsync("amqp:connection:framing-error");
        await Assert.That(GC.GetTotalAllocatedBytes(precise: true) - before).IsLessThan(1_000_000);
        await session.EndAsync();
    }

    [Test]
    public async Task Answers_10_000_attaches_that_do_not_wait()
    {
        // One session has room for 5,000 handles.
        var session = await HostileSession.StartAsync();
        await session.Client.BeginAsync();
        await session.Client.SendAsync(Frames.Begin(1));
        await session.Client.ExpectAsync<Begin>();
        var frames = Enumerable.Range(0, 10_000).SelectMany(i => Frames.AttachSender((uint)(i % 5_000), channel: (ushort)(i / 5_000))).ToArray();

        var sending = session.Client.SendRawAsync(frames);
        var answered = new HashSet<(ushort, uint)>();
        while (answered.Count < 10_000)
        {
            var attach = await session.Client.SkipToAsync<Attach>();
            answered.Add((attach.Channel, attach.Handle));
        }

        await sending;
        await session.EndAsync();
    }

    public static IEnumerable<Func<(string Name, byte[][] Frames, string[] Answers)>> WrongOrders() =>
    [
        () => ("close twice", [Frames.Close(), Frames.Close()], ["Close"]),
        () => ("end after close", [Frames.Close(), Frames.End()], ["Close"]),
        () => ("detach after close", [Frames.Close(), Frames.Detach(0)], ["Close"]),
        () => ("close with an open link", [Frames.Close()], ["Close"]),
        () => ("end with an open link", [Frames.End(), Frames.Close()], ["End", "Close"]),
        () => ("end twice", [Frames.End(), Frames.End()], ["End", "Close amqp:connection:framing-error"]),
        // The .NET SDK can do this, and Microsoft's AMQP library ignores it:
        // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/AmqpConnection.cs#L589-L601
        () => ("detach after end", [Frames.End(), Frames.Detach(0), Frames.Close()], ["End", "Close"]),
        () => ("detach twice", [Frames.Detach(0), Frames.Detach(0), Frames.Close()], ["Detach", "Close"]),
        () => ("transfer after detach", [Frames.Detach(0), Frames.Transfer(0, 0, "t", []), Frames.Close()],
            ["Detach", "End amqp:session:unattached-handle", "Close"]),
        () => ("open twice", [Frames.Open()], ["Close amqp:illegal-state"]),
        () => ("begin twice", [Frames.Begin()], ["Close amqp:connection:framing-error"]),
    ];

    // CloseConnectionWithDetachTest in
    // https://github.com/Azure/amqpnetlite/blob/ce7890743859d5d6a414ef83fe3979014ccb7737/test/Common/ProtocolTests.cs#L604
    // is similar. The conditions are provisional.
    [Test]
    [MethodDataSource(nameof(WrongOrders))]
    [Category("Unconfirmed")]
    public async Task Ends_cleanly_when_things_end_in_the_wrong_order(string name, byte[][] frames, string[] answers)
    {
        var session = await HostileSession.StartAsync();
        await session.Client.BeginAsync();
        await session.Client.AttachSenderAsync();

        await session.Client.SendAsync(frames);

        foreach (var expected in answers)
        {
            var (kind, condition) = expected.Split(' ') is [var first, var second] ? (first, second) : (expected, null);
            var error = kind switch
            {
                "Close" => (await session.Client.ExpectAsync<Close>()).Error,
                "End" => (await session.Client.ExpectAsync<End>()).Error,
                _ => (await session.Client.ExpectAsync<Detach>()).Error,
            };
            await Assert.That(error?.Condition).IsEqualTo(condition);
        }

        await session.EndAsync();
    }

    [Test]
    [Category("Unconfirmed")]
    public async Task Ends_cleanly_when_a_client_closes_before_it_opens()
    {
        var session = await HostileSession.StartAsync();

        await session.Client.SendAsync(Frames.AmqpHeader, Frames.Close());

        await session.Client.ExpectBytesAsync(Frames.AmqpHeader);
        await session.Client.ExpectAsync<Open>();
        await session.Client.ExpectCloseAsync("amqp:illegal-state");
        await session.EndAsync();
    }
}
