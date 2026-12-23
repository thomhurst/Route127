using System.IO.Pipelines;
using Microsoft.Extensions.Time.Testing;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.ProtocolTests;

/// <summary>The client must fail with a clear message when the server is broken, instead of waiting for ever.</summary>
public class ProtocolClientTests
{
    // Otherwise the limit of the test ends it first, without the frames that arrived before.
    [Test]
    public async Task The_limit_is_shorter_than_that_of_a_test() =>
        await Assert.That(ProtocolClient.Limit.TotalMilliseconds).IsLessThan(HangLimitAttribute.Milliseconds);

    [Test]
    public async Task Fails_when_the_server_never_answers()
    {
        var clock = new FakeTimeProvider();
        var client = new ProtocolClient(new DuplexPipePair().Client, clock);
        await client.SendAsync(Frames.AmqpHeader, Frames.Open());

        var waiting = client.ExpectAsync<Open>();
        clock.Advance(ProtocolClient.Limit);

        await Assert.That(async () => await waiting).ThrowsExactly<ProtocolException>()
            .WithMessage("Waited 60 seconds for Open. Received before: no frames.");
    }

    [Test]
    public async Task Fails_when_the_server_never_reads()
    {
        var clock = new FakeTimeProvider();
        var client = new ProtocolClient(new DuplexPipePair(new PipeOptions(pauseWriterThreshold: 10, resumeWriterThreshold: 5)).Client, clock);

        var sending = client.SendRawAsync(new byte[100]);
        clock.Advance(ProtocolClient.Limit);

        await Assert.That(async () => await sending).ThrowsExactly<ProtocolException>()
            .WithMessage("Waited 60 seconds for the server to read what the client sends. Received before: no frames.");
    }

    [Test]
    public async Task Fails_when_the_server_drops_the_connection()
    {
        var pair = new DuplexPipePair();
        var client = new ProtocolClient(pair.Client);
        await pair.Server.Output.WriteAsync(Frames.Open());
        await client.ExpectAsync<Open>();

        await pair.Server.Output.CompleteAsync();

        await Assert.That(async () => await client.ExpectAsync<Begin>()).ThrowsExactly<ProtocolException>()
            .WithMessage("Expected Begin but the server closed the transport. Received before: Open.");
    }

    [Test]
    public async Task Fails_when_another_frame_arrives()
    {
        var pair = new DuplexPipePair();
        var client = new ProtocolClient(pair.Client);
        await pair.Server.Output.WriteAsync(Frames.Close());

        await Assert.That(async () => await client.ExpectAsync<Begin>()).ThrowsExactly<ProtocolException>()
            .WithMessage("Expected Begin but received Close (no error). Received before: Close (no error).");
    }

    [Test]
    public async Task Fails_when_more_arrives_than_expected()
    {
        var pair = new DuplexPipePair();
        var client = new ProtocolClient(pair.Client);
        await pair.Server.Output.WriteAsync(Frames.Empty);

        await Assert.That(async () => await client.ExpectClosedTransportAsync()).ThrowsExactly<ProtocolException>()
            .WithMessage("Expected a closed transport but 8 more bytes arrived. Received before: no frames.");
    }

    // The server writes control frames before the transfers that wait, so the answer to an echo can overtake a transfer.
    [Test]
    public async Task Fails_when_a_transfer_arrives_behind_the_answer_to_an_echo()
    {
        var pair = new DuplexPipePair();
        var client = new ProtocolClient(pair.Client);
        await pair.Server.Output.WriteAsync(Frames.SessionFlow());
        await pair.Server.Output.WriteAsync(Frames.Transfer(0, 0, "t", Frames.Message("extra")));
        await pair.Server.Output.WriteAsync(Frames.SessionFlow());

        await Assert.That(async () => await client.ExpectNothingElseAsync()).ThrowsExactly<ProtocolException>()
            .WithMessage("Expected Flow but received Transfer. Received before: Flow, Transfer.");
    }
}
