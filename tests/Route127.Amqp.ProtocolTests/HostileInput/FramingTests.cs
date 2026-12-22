namespace Route127.Amqp.ProtocolTests.HostileInput;

/// <summary>Bytes that are not AMQP, broken frames, and handshakes that stop or trickle.</summary>
public class FramingTests
{
    // Same idea as SaslInvalidProtocolHeaderTest in
    // https://github.com/Azure/amqpnetlite/blob/ce7890743859d5d6a414ef83fe3979014ccb7737/test/Common/ProtocolTests.cs#L1591
    [Test]
    public async Task Closes_the_transport_for_an_HTTP_request()
    {
        var session = await HostileSession.StartAsync();

        await session.Client.SendRawAsync("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"u8.ToArray());

        await session.Client.ExpectBytesAsync(Frames.SaslHeader);
        await session.Client.ExpectClosedTransportAsync();
        await session.Hostile.WaitForEndAsync();
        await session.ExpectHealthyAsync();
    }

    [Test]
    public async Task Closes_the_transport_for_random_bytes()
    {
        var session = await HostileSession.StartAsync();
        var random = new Random(127);

        for (var i = 0; i < 200; i++)
        {
            var bytes = new byte[random.Next(8, 2_000)];
            random.NextBytes(bytes);
            bytes[0] = (byte)(i % 2 == 0 ? 'A' : bytes[0] | 0x80);
            var connection = session.Connect();

            await connection.Client.SendRawAsync(bytes);

            await connection.Client.ExpectBytesAsync(Frames.SaslHeader);
            await connection.Client.ExpectClosedTransportAsync();
            await connection.WaitForEndAsync();
        }

        await session.ExpectHealthyAsync();
    }

    // The limit is provisional: see IdleTimeoutTests.
    [Test]
    [Category("Unconfirmed")]
    public async Task Closes_a_connection_that_sends_only_a_header_at_the_idle_limit()
    {
        var session = await HostileSession.StartAsync();
        await session.Client.SendHeaderAsync();
        await session.Client.ExpectBytesAsync(Frames.AmqpHeader);

        // The healthy connection says something in between.
        session.Server.Clock.Advance(TimeSpan.FromSeconds(200));
        await session.ExpectHealthyAsync();
        session.Server.Clock.Advance(TimeSpan.FromSeconds(39));
        await Assert.That(session.Hostile.Completion.IsCompleted).IsFalse();
        session.Server.Clock.Advance(TimeSpan.FromSeconds(1));

        await session.Client.ExpectAsync<Open>();
        await session.Client.ExpectCloseAsync("amqp:connection:forced");

        // The client does not answer that either.
        session.Server.Clock.Advance(TimeSpan.FromSeconds(1));
        await session.Hostile.WaitForEndAsync();
        await session.ExpectHealthyAsync();
    }

    public static IEnumerable<Func<(string Name, byte[] Frame)>> BrokenFrames() =>
    [
        // Only the header is sent. The answer proves that the server does not wait for the rest and reserves nothing for it.
        () => ("size 0", Frames.Raw([], size: 0)),
        () => ("size 7", Frames.Raw([], size: 7)),
        () => ("size 0xFFFFFFFF", Frames.Raw([], size: uint.MaxValue)),
        () => ("size 0x80000000", Frames.Raw([], size: 0x8000_0000)),
        () => ("data offset 0", Frames.Raw([0, 0, 0, 0], dataOffset: 0)),
        () => ("data offset 1", Frames.Raw([0, 0, 0, 0], dataOffset: 1)),
        () => ("data offset beyond the frame", Frames.Raw([0, 0, 0, 0], dataOffset: 4)),
        () => ("data offset 255", Frames.Raw([0, 0, 0, 0], dataOffset: 255)),
    ];

    // ConnectionMaxFrameSizeNegativeTest in
    // https://github.com/Azure/amqpnetlite/blob/ce7890743859d5d6a414ef83fe3979014ccb7737/test/Common/ProtocolTests.cs#L104
    // is similar. No source shows which error Azure sends.
    [Test]
    [MethodDataSource(nameof(BrokenFrames))]
    [Category("Unconfirmed")]
    public async Task Closes_the_connection_for_a_broken_frame(string name, byte[] frame)
    {
        var session = await HostileSession.StartAsync();
        await session.Client.OpenAsync();

        await session.Client.SendAsync(frame);

        await session.Client.ExpectCloseAsync("amqp:connection:framing-error");
        await session.EndAsync();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Ends_cleanly_when_a_handshake_is_cut_at_any_byte(bool withSasl)
    {
        var session = await HostileSession.StartAsync();
        var handshake = Handshake(withSasl);

        for (var length = 0; length < handshake.Length; length++)
        {
            var connection = session.Connect();
            await connection.Client.SendRawAsync(handshake.AsMemory(0, length));
            connection.Client.Disconnect();
            await connection.WaitForEndAsync();
        }

        await session.ExpectHealthyAsync();
        await Assert.That(session.Server.Node.Texts).DoesNotContain("hostile");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Accepts_a_handshake_one_byte_at_a_time(bool withSasl)
    {
        var session = await HostileSession.StartAsync();

        foreach (var value in Handshake(withSasl))
        {
            await session.Client.SendRawAsync(new[] { value });
        }

        if (withSasl)
        {
            await session.Client.ExpectBytesAsync(Frames.SaslHeader);
            await session.Client.ExpectAsync<Mechanisms>();
            await session.Client.ExpectAsync<Outcome>();
        }

        await session.Client.ExpectBytesAsync(Frames.AmqpHeader);
        await session.Client.ExpectAsync<Open>();
        await session.Client.ExpectAsync<Begin>();
        await session.Client.ExpectAsync<Attach>();
        await session.Client.ExpectAsync<Flow>();
        await Assert.That((await session.Client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await Assert.That(session.Server.Node.Texts).IsEqualTo("hostile");
        await session.EndAsync();
    }

    [Test]
    [NotInParallel]
    public async Task A_million_empty_frames_change_nothing()
    {
        var session = await HostileSession.StartAsync();
        await session.Client.BeginAsync();
        var frames = new byte[8 * 10_000];
        for (var i = 0; i < frames.Length; i += 8)
        {
            Frames.Empty.CopyTo(frames, i);
        }

        await session.Client.SendRawAsync(frames);
        await session.Client.ExpectNothingElseAsync();
        var before = GC.GetTotalMemory(forceFullCollection: true);
        for (var i = 1; i < 100; i++)
        {
            await session.Client.SendRawAsync(frames);
        }

        await session.Client.ExpectNothingElseAsync();
        await Assert.That(GC.GetTotalMemory(forceFullCollection: true) - before).IsLessThan(1_000_000);
        await session.EndAsync();
    }

    private static byte[] Handshake(bool withSasl) =>
    [
        .. withSasl ? [.. Frames.SaslHeader, .. Frames.SaslInit("PLAIN", "\0user\0key")] : Array.Empty<byte>(),
        .. Frames.AmqpHeader,
        .. Frames.Open(),
        .. Frames.Begin(),
        .. Frames.AttachSender(0),
        .. Frames.Transfer(0, 0, "t", Frames.Message("hostile")),
    ];
}
