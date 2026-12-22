using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using Amqp;
using Amqp.Sasl;
using Microsoft.Extensions.Logging.Abstractions;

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
        var server = ServeOneAsync(listener);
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

        // There are no links yet, so the client gets the refusal that the engine sends.
        await Assert.That(refusal?.Error.Condition.ToString()).IsEqualTo("amqp:not-implemented");
    }

    private static async Task ServeOneAsync(TcpListener listener)
    {
        using var client = await listener.AcceptTcpClientAsync();
        var stream = client.GetStream();
        var host = new AmqpConnectionHost(new AmqpServerIdentity("Test", "1"), TimeProvider.System, NullLogger<AmqpConnectionHost>.Instance);
        await host.RunAsync(
            new Transport(PipeReader.Create(stream), PipeWriter.Create(stream)),
            new ConnectionInfo("c1", client.Client.RemoteEndPoint?.ToString(), IsTls: false, IsWebSocket: false),
            CancellationToken.None);
    }

    private sealed record Transport(PipeReader Input, PipeWriter Output) : IDuplexPipe;
}
