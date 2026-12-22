using System.Net;
using System.Net.Sockets;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.ProtocolTests.Smoke;

namespace Route127.Azure.Tests;

/// <summary>The size limit of the server. The SDKs check the size themselves, so this sends raw frames.</summary>
public class MessageSizeTests
{
    private const int Limit = 262_144;
    private const uint BatchFormat = 0x80013700;

    private const string ConfigJson = """
        { "UserConfig": { "Namespaces": [{ "Name": "sbemulatorns", "Queues": [{ "Name": "queue", "Properties": {} }] }] } }
        """;

    [Test]
    [Arguments(0u)]
    [Arguments(BatchFormat)]
    public async Task A_message_or_batch_can_have_262144_bytes_but_not_one_more(uint format)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = ConfigJson });
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await socket.ConnectAsync(IPAddress.Loopback, server.AmqpPort);
        using var transport = new TcpTransport(socket);
        var client = new ProtocolClient(transport);
        await client.BeginAsync();
        var (attach, _) = await client.AttachSenderAsync();

        await SendAsync(client, 0, CreatePayload(Limit, format), format);
        var accepted = await client.ExpectAsync<Disposition>();
        await SendAsync(client, 1, CreatePayload(Limit + 1, format), format);
        var refused = await client.ExpectAsync<Disposition>();

        await Assert.That(attach.MaxMessageSize).IsEqualTo((ulong)Limit);
        await Assert.That((accepted.First, accepted.State)).IsEqualTo((0u, AmqpDescriptor.Accepted));
        await Assert.That((refused.First, refused.Error?.Condition)).IsEqualTo((1u, "amqp:link:message-size-exceeded"));
        server.Broker.TryGetEntity("queue", out var queue);
        await Assert.That(queue!.Peek(0, sessionId: null, new Broker.OutgoingDelivery[2]).Value).IsEqualTo(1);
    }

    /// <summary>Creates a message, or a batch with one message, of exactly this size.</summary>
    private static byte[] CreatePayload(int size, uint format) => format == BatchFormat
        ? Frames.Message(Frames.Message(new byte[size - 16]))
        : Frames.Message(new byte[size - 8]);

    /// <summary>Sends a delivery in frames that fit the limit of the server.</summary>
    private static async Task SendAsync(ProtocolClient client, uint id, byte[] payload, uint format)
    {
        var half = payload.Length / 2;
        await client.SendAsync(
            Frames.Transfer(0, id, $"{id}", payload.AsSpan(0, half), more: true, messageFormat: format),
            Frames.Transfer(0, null, null, payload.AsSpan(half)));
    }
}
