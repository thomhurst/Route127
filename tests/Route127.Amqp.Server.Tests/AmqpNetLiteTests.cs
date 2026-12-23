using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using Amqp;
using Amqp.Framing;
using Amqp.Sasl;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Amqp.Server.Tests.Links;
using Route127.Testing;

namespace Route127.Amqp.Server.Tests;

/// <summary>Connects an independent AMQP client over a socket.</summary>
public class AmqpNetLiteTests
{
    [Test]
    [Arguments("ANONYMOUS")]
    [Arguments("PLAIN")]
    public async Task Connects_begins_a_session_and_closes(string mechanism)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var server = ServeOneAsync(listener, FakeLinkEndpointResolver.Refusing(new AmqpErrorInfo("amqp:not-found", "No links.")));
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var factory = new ConnectionFactory();
        if (mechanism == "ANONYMOUS")
        {
            factory.SASL.Profile = SaslProfile.Anonymous;
        }

        var address = mechanism == "PLAIN"
            ? new Address("127.0.0.1", port, "RootManageSharedAccessKey", "any key", "/", "amqp")
            : new Address("127.0.0.1", port, null, null, "/", "amqp");

        var connection = await factory.CreateAsync(address).WaitAsync(TimeSpan.FromSeconds(30));
        var session = new Session(connection);
        var sender = new SenderLink(session, "sender", "queue");
        AmqpException? refusal = null;
        try
        {
            await sender.SendAsync(new Message("m"), TimeSpan.FromSeconds(30));
        }
        catch (AmqpException exception)
        {
            refusal = exception;
        }

        await session.CloseAsync();
        await connection.CloseAsync();
        await server.WaitAsync(TimeSpan.FromSeconds(30));

        await Assert.That(connection.Error).IsNull();
        await Assert.That(session.Error).IsNull();

        await Assert.That(refusal?.Error.Condition.ToString()).IsEqualTo("amqp:not-found");
    }

    [Test]
    [Arguments(1)]
    [Arguments(1000)]
    [Arguments(1024 * 1024)]
    public async Task Sends_and_receives_messages(int size)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var resolver = new LinkServer { MaxMessageSize = 2 * 1024 * 1024 };
        var server = ServeOneAsync(listener, resolver);
        var address = new Address("127.0.0.1", ((IPEndPoint)listener.LocalEndpoint).Port, null, null, "/", "amqp");
        var body = Enumerable.Range(0, size).Select(i => (byte)(i * 7)).ToArray();
        var timeout = TimeSpan.FromSeconds(30);

        var connection = await new ConnectionFactory().CreateAsync(address).WaitAsync(timeout);
        var session = new Session(connection);
        var sender = new SenderLink(session, "sender", "queue");
        for (var i = 0; i < 3; i++)
        {
            await sender.SendAsync(new Message { BodySection = new Data { Binary = body } }, timeout);
        }

        // The same bytes go back to the client.
        var inbox = resolver.Inboxes.Single();
        var receiver = new ReceiverLink(session, "receiver", "queue");
        receiver.SetCredit(10);
        await Eventually.IsTrueAsync(() => resolver.Feeds.Count == 1);
        foreach (var message in inbox.Messages)
        {
            resolver.Feeds.Single().Add($"{message.DeliveryId}", message.Payload);
        }

        for (var i = 0; i < 3; i++)
        {
            var message = await receiver.ReceiveAsync(timeout);
            await Assert.That(((Data)message.BodySection).Binary.AsSpan().SequenceEqual(body)).IsTrue();
            receiver.Accept(message);
        }

        await receiver.CloseAsync();
        await sender.CloseAsync();
        await connection.CloseAsync();
        await server.WaitAsync(timeout);
        await Assert.That(resolver.Feeds.Single().Dispositions.Count(item => item.Outcome.Kind == OutcomeKind.Accepted)).IsEqualTo(3);
        await Assert.That((inbox.DetachedCalls, resolver.Feeds.Single().DetachedCalls)).IsEqualTo((1, 1));
    }

    private static async Task ServeOneAsync(TcpListener listener, ILinkEndpointResolver resolver)
    {
        using var client = await listener.AcceptTcpClientAsync();
        var stream = client.GetStream();
        var host = new AmqpConnectionHost(new AmqpServerIdentity("Test", "1"), resolver, new FakeMemoryBudget(), TimeProvider.System, NullLogger<AmqpConnectionHost>.Instance);
        await host.RunAsync(
            new Transport(PipeReader.Create(stream), PipeWriter.Create(stream)),
            new ConnectionInfo("c1", client.Client.RemoteEndPoint?.ToString(), IsTls: false, IsWebSocket: false),
            CancellationToken.None);
    }

    private sealed record Transport(PipeReader Input, PipeWriter Output) : IDuplexPipe;
}
