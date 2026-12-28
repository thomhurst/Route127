using System.Net;
using System.Net.Sockets;
using Route127.Amqp.ProtocolTests;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

/// <summary>The clients that connect again, against a listener of the test and with a clock that only the test moves.</summary>
public sealed class FirstBytesTests
{
    [Test]
    public async Task Connects_again_when_the_server_closes_a_late_connection(CancellationToken ct)
    {
        using var listener = Listen();
        var clock = new ManualClock();
        var connecting = FirstBytes.ConnectAsync(listener.LocalEndpoint, Frames.AmqpHeader, ct, clock);

        for (var i = 0; i < 3; i++)
        {
            using var late = await listener.AcceptSocketAsync(ct);
            clock.Advance(FirstBytes.CertainlyInTime);
        }

        using var server = await listener.AcceptSocketAsync(ct);
        await server.SendAsync(Frames.AmqpHeader, ct);
        using var transport = await connecting;

        // The answer is still there for the test.
        await transport.CreateClient().ExpectBytesAsync(Frames.AmqpHeader);
    }

    [Test]
    public async Task Reports_a_server_that_closes_a_connection_in_time(CancellationToken ct)
    {
        using var listener = Listen();
        var clock = new ManualClock();
        var connecting = FirstBytes.ConnectAsync(listener.LocalEndpoint, Frames.AmqpHeader, ct, clock);

        using (await listener.AcceptSocketAsync(ct))
        {
            clock.Advance(FirstBytes.CertainlyInTime - TimeSpan.FromTicks(1));
        }

        await Assert.That(async () => await connecting).Throws<ProtocolException>()
            .WithMessage("The server closed the connection before it answered the first bytes.");
        await Assert.That(listener.Pending()).IsFalse();
    }

    [Test]
    public async Task Does_not_connect_again_after_an_answer(CancellationToken ct)
    {
        using var listener = Listen();
        var clock = new ManualClock();
        var connecting = FirstBytes.ConnectAsync(listener.LocalEndpoint, Frames.AmqpHeader, ct, clock);

        using (var server = await listener.AcceptSocketAsync(ct))
        {
            clock.Advance(FirstBytes.CertainlyInTime * 2);
            await server.SendAsync(Frames.AmqpHeader, ct);
            // Reads what the client sent, because closing the socket would otherwise reset the connection and lose the answer.
            var request = new byte[Frames.AmqpHeader.Length];
            await using var stream = new NetworkStream(server);
            await stream.ReadExactlyAsync(request, ct);
        }

        using var transport = await connecting;
        var client = transport.CreateClient();
        await client.ExpectBytesAsync(Frames.AmqpHeader);
        await client.ExpectClosedTransportAsync();
        await Assert.That(listener.Pending()).IsFalse();
    }

    [Test]
    public async Task Tells_the_caller_about_each_late_connection(CancellationToken ct)
    {
        var clock = new ManualClock();
        var attempts = 0;
        var late = 0;

        var closed = await FirstBytes.RetryLateAsync(
            () =>
            {
                // The first two are late.
                clock.Advance(++attempts < 3 ? FirstBytes.CertainlyInTime : TimeSpan.Zero);
                return Task.FromResult(true);
            },
            closed => closed,
            ct,
            () => late++,
            clock);

        await Assert.That((closed, attempts, late)).IsEqualTo((true, 3, 2));
    }

    private static TcpListener Listen()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return listener;
    }
}
