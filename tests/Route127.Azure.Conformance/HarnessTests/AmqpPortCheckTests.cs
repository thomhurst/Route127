using System.Net;
using System.Net.Sockets;
using Route127.Azure.Conformance.Harness;
using Route127.Tests.Shared;

namespace Route127.Azure.Conformance.HarnessTests;

/// <summary>The check against a listener of the test, which does not depend on how the system or Docker shares ports.</summary>
public sealed class AmqpPortCheckTests
{
    private static readonly TimeSpan ShortLimit = TimeSpan.FromMilliseconds(200);

    [Test]
    public async Task A_port_that_answers_in_AMQP_passes(CancellationToken ct)
    {
        using var listener = Listen(out var endPoint);
        var check = AmqpPortCheck.RequireAsync(endPoint, TestWait.Limit, ct);
        using var server = await listener.AcceptSocketAsync(ct);

        // In two parts, because TCP does not keep the bytes of an answer together.
        server.NoDelay = true;
        await server.SendAsync("AM"u8.ToArray(), ct);
        await server.SendAsync("QP\x03\x01\x00\x00"u8.ToArray(), ct);

        await check;
    }

    [Test]
    public async Task A_port_that_answers_in_HTTP_fails_with_the_answer(CancellationToken ct)
    {
        using var listener = Listen(out var endPoint);
        var check = AmqpPortCheck.RequireAsync(endPoint, TestWait.Limit, ct);
        using var server = await listener.AcceptSocketAsync(ct);

        await server.SendAsync("HTTP/1.1 400 Bad Request\r\n"u8.ToArray(), ct);

        await Assert.That(async () => await check).Throws<AmqpPortException>()
            .WithMessageContaining($"127.0.0.1:{endPoint.Port} is the AMQP port of the server")
            .And.WithMessageContaining("Received: \"HTTP");
    }

    [Test]
    public async Task A_port_that_stays_silent_fails_after_the_limit(CancellationToken ct)
    {
        // The system accepts the connection for the listener, and nothing ever answers it.
        using var listener = Listen(out var endPoint);

        await Assert.That(async () => await AmqpPortCheck.RequireAsync(endPoint, ShortLimit, ct)).Throws<AmqpPortException>()
            .WithMessageContaining($"127.0.0.1:{endPoint.Port} is the AMQP port of the server")
            .And.WithMessageContaining("Received: nothing (no complete answer within 0.2 seconds)");
    }

    [Test]
    public async Task A_port_that_closes_the_connection_fails(CancellationToken ct)
    {
        using var listener = Listen(out var endPoint);
        var check = AmqpPortCheck.RequireAsync(endPoint, TestWait.Limit, ct);
        (await listener.AcceptSocketAsync(ct)).Dispose();

        await Assert.That(async () => await check).Throws<AmqpPortException>().WithMessageContaining("Received: nothing");
    }

    [Test]
    public async Task A_port_that_closes_a_late_connection_is_checked_again(CancellationToken ct)
    {
        using var listener = Listen(out var endPoint);
        var clock = new ManualClock();
        var check = AmqpPortCheck.RequireAsync(endPoint, TestWait.Limit, ct, clock);
        using (await listener.AcceptSocketAsync(ct))
        {
            clock.Advance(FirstBytes.CertainlyInTime);
        }

        using var server = await listener.AcceptSocketAsync(ct);
        await server.SendAsync("AMQP\x03\x01\x00\x00"u8.ToArray(), ct);

        await check;
    }

    [Test]
    public async Task Cancelling_the_test_is_not_reported_as_a_wrong_port(CancellationToken ct)
    {
        using var listener = Listen(out var endPoint);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var check = AmqpPortCheck.RequireAsync(endPoint, TestWait.Limit, stop.Token);
        using var server = await listener.AcceptSocketAsync(ct);

        await stop.CancelAsync();

        await Assert.That(async () => await check).Throws<OperationCanceledException>();
    }

    private static TcpListener Listen(out DnsEndPoint endPoint)
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        endPoint = new DnsEndPoint("127.0.0.1", ((IPEndPoint)listener.LocalEndpoint).Port);
        return listener;
    }
}
