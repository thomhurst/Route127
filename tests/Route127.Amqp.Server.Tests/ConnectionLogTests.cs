using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp.Server.Tests.Links;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests;

/// <summary>The levels and the content of the log events of connections and links.</summary>
public class ConnectionLogTests
{
    private readonly RecordingLogger _logger = new();

    [Test]
    public async Task Protocol_error_is_a_warning()
    {
        var connection = await TestConnection.OpenAsync(logger: _logger);

        await connection.SendAsync(Frames.End());
        await connection.ExpectCloseAsync("amqp:connection:framing-error");

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Single())
            .StartsWith("Connection c1 closed because of a protocol error, with amqp:connection:framing-error: The channel has no session.");
    }

    [Test]
    public async Task Unknown_protocol_header_is_a_warning()
    {
        var connection = new TestConnection(logger: _logger);

        await connection.SendAsync([.. "AMQP\x09\x09\x09\x09"u8]);
        await connection.Received.ReadToEndAsync();

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Single())
            .StartsWith("Connection c1 closed because of a protocol error before AMQP started: The protocol header is not supported.");
    }

    // The two kinds of protocol error share the limit, which is for all connections of a server together.
    [Test]
    public async Task Warnings_about_protocol_errors_are_limited_and_debug_has_the_others()
    {
        var clock = new FakeTimeProvider();
        var host = new AmqpConnectionHost(
            new AmqpServerIdentity("Test", "1.2.3"), new FakeMemoryBudget(), clock, _logger, TestConnection.RefuseLinks);

        await FailAsync(Frames.AmqpHeader, Frames.Open(), Frames.End());
        for (var i = 0; i < 11; i++)
        {
            await FailAsync([.. "AMQP\x09\x09\x09\x09"u8]);
        }

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(10);
        await Assert.That(_logger.GetTexts(LogLevel.Debug).Count(text => text.Contains("closed before AMQP started: The protocol header", StringComparison.Ordinal)))
            .IsEqualTo(2);

        clock.Advance(TimeSpan.FromMinutes(1));
        await FailAsync([.. "AMQP\x09\x09\x09\x09"u8]);

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(11);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)[10]).Contains("at most 10 a minute: 2.");

        async Task FailAsync(params byte[][] sent)
        {
            var pair = new DuplexPipePair();
            var completion = host.RunAsync(pair.Server, new ConnectionInfo("c1", null, IsTls: false, IsWebSocket: false), CancellationToken.None);
            foreach (var bytes in sent)
            {
                await pair.Client.Output.WriteAsync(bytes);
            }

            await pair.Client.Output.CompleteAsync();
            await completion.WaitAsync(TestWait.Limit);
        }
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Shutdown_is_not_a_warning(bool isOpen)
    {
        var connection = isOpen ? await TestConnection.OpenAsync(logger: _logger) : new TestConnection(logger: _logger);

        await connection.ShutDownAsync();
        await Eventually.IsTrueAsync(() => _logger.GetTexts(LogLevel.Debug).Any(text => text.Contains("The server is shutting down.", StringComparison.Ordinal)));

        await Assert.That(_logger.GetTexts(LogLevel.Warning)).IsEmpty();
    }

    [Test]
    public async Task Link_is_logged_with_its_address_and_the_role_of_the_client()
    {
        var server = await new LinkServer().BeginAsync(logger: _logger);
        await server.SendAsync(Frames.Attach(0, name: "secret-session", address: "a\nb"));
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await server.Received.ReadAsync(AmqpDescriptor.Flow);
        await server.OpenReceiverAsync(1);

        await server.SendAsync(Frames.Detach(0));
        await server.Received.ReadAsync(AmqpDescriptor.Detach);

        var texts = _logger.GetTexts(LogLevel.Debug).Where(text => text.Contains(": link ", StringComparison.Ordinal)).ToArray();
        await Assert.That(texts.Length).IsEqualTo(3);
        await Assert.That(texts[0]).StartsWith(@"Connection c1, session 0: link 0 attached to a\u000Ab as sender.");
        await Assert.That(texts[1]).StartsWith("Connection c1, session 0: link 1 attached to q as receiver.");
        await Assert.That(texts[2]).StartsWith(@"Connection c1, session 0: link 0 to a\u000Ab as sender detached by the client.");
        await Assert.That(_logger.Entries.Any(entry => entry.Text.Contains("secret-session", StringComparison.Ordinal))).IsFalse();
    }

    [Test]
    public async Task Password_and_query_of_an_address_are_not_logged()
    {
        var server = await new LinkServer
        {
            // Like the real resolver, whose text repeats the path of the address.
            Answer = (context, _) => new(new LinkAttachResult { Refusal = new AmqpErrorInfo("amqp:not-found", $"No '{context.Address}'.") }),
        }.BeginAsync(logger: _logger);

        await server.SendAsync(Frames.Attach(0, address: "amqp://user:secret@localhost/q?sig=secret"));
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await server.Received.ReadAsync(AmqpDescriptor.Detach);

        await Assert.That(_logger.GetTexts(LogLevel.Debug).Single(text => text.Contains(": link ", StringComparison.Ordinal)))
            .StartsWith("Connection c1, session 0: link 0 to amqp://localhost/q as sender refused with amqp:not-found: (not logged");
        await Assert.That(_logger.Entries.Any(entry => entry.Text.Contains("secret", StringComparison.Ordinal))).IsFalse();
    }

    [Test]
    public async Task Trace_names_each_frame_and_delivery_without_the_content()
    {
        var server = await new LinkServer().BeginAsync(logger: _logger);
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 10));

        feed.Add("secret-content");
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);

        await Eventually.IsTrueAsync(() => _logger.GetTexts(LogLevel.Trace).Any(text => text.Contains("sent delivery", StringComparison.Ordinal)));
        var texts = _logger.GetTexts(LogLevel.Trace);
        var frames = texts.Where(text => text.Contains("received a frame", StringComparison.Ordinal))
            .Select(text => text[(text.IndexOf("bytes: ", StringComparison.Ordinal) + 7)..text.IndexOf(". [", StringComparison.Ordinal)]);
        await Assert.That(string.Join(' ', frames)).IsEqualTo("open begin attach flow");
        await Assert.That(texts.Single(text => text.Contains("sent delivery", StringComparison.Ordinal)))
            .StartsWith("Connection c1, session 0: sent delivery 0 of 14 bytes on link 0.");
        await Assert.That(_logger.Entries.Any(entry => entry.Text.Contains("secret", StringComparison.Ordinal))).IsFalse();
    }
}
