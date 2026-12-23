using System.Buffers;
using System.Net;
using System.Text;
using Azure.Messaging.ServiceBus;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.ProtocolTests.Smoke;

namespace Route127.Azure.Tests;

/// <summary>One client makes the server keep as much as it can. The others must still be able to send.</summary>
/// <remarks>The client sends raw frames, because no SDK behaves like this. The others use the .NET SDK without retries.</remarks>
public class ConnectionMemoryTests
{
    private const int Megabyte = 1024 * 1024;
    private const int MessageSize = 200 * 1024;
    private const uint RequestHandle = 0;
    private const uint FirstReplyHandle = 1;

    private const string ConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [{ "Name": "sbemulatorns", "Queues": [{ "Name": "queue", "Properties": {} }, { "Name": "others", "Properties": {} }] }]
          }
        }
        """;

    // 77 MB is 40% of what .NET gives the server in a container of 256 MB.
    [Test]
    [Arguments(8)]
    [Arguments(77)]
    public async Task Others_can_send_while_a_client_does_not_take_its_responses(int budgetMegabytes, CancellationToken cancellationToken)
    {
        await using var server = await StartAsync(budgetMegabytes, cancellationToken);
        await SendAsync(server, "queue", count: 5, cancellationToken);
        using var transport = await ConnectAsync(server, cancellationToken);
        var client = transport.CreateClient();
        await client.BeginAsync();
        await client.AttachSenderAsync(attach: Frames.AttachSender(RequestHandle, address: "queue/$management"));

        // No link gets credit. Each response has all five messages, about 1 MB.
        var id = 0u;
        foreach (var replyHandle in new[] { FirstReplyHandle, FirstReplyHandle + 1, FirstReplyHandle + 2 })
        {
            await AttachReplyLinkAsync(client, replyHandle);
            Disposition answer;
            do
            {
                await client.SendAsync(PeekRequest(id++, replyHandle));
                answer = await client.SkipToAsync<Disposition>();
            }
            while (answer.Error is null);

            await Assert.That(answer.Error.Condition).IsEqualTo("com.microsoft:server-busy");
        }

        await AssertOthersCanSendAsync(server, budgetMegabytes, cancellationToken);
    }

    [Test]
    public async Task Others_can_send_while_a_client_does_not_settle(CancellationToken cancellationToken)
    {
        const int BudgetMegabytes = 8;
        const int Requests = 65_000;
        const int Batch = 50;
        await using var server = await StartAsync(BudgetMegabytes, cancellationToken);
        using var transport = await ConnectAsync(server, cancellationToken);
        var client = transport.CreateClient();
        await client.BeginAsync(begin: Frames.Begin(incomingWindow: 100_000));
        await client.AttachSenderAsync(attach: Frames.AttachSender(RequestHandle, address: "queue/$management"));
        await AttachReplyLinkAsync(client, FirstReplyHandle);
        await client.SendAsync(Frames.LinkFlow(FirstReplyHandle, credit: 100_000, incomingWindow: 100_000));

        // The queue is empty, so the responses are small. Later requests are refused, because too many responses wait.
        var isRefused = false;
        for (var id = 0u; id < Requests && !isRefused; id += Batch)
        {
            await client.SendAsync([.. Enumerable.Range(0, Batch).Select(i => PeekRequest(id + (uint)i, FirstReplyHandle))]);
            for (var answered = 0u; answered < Batch;)
            {
                var answer = await client.SkipToAsync<Disposition>();
                answered += answer.Last - answer.First + 1;
                isRefused |= answer.Error is not null;
            }
        }

        await AssertOthersCanSendAsync(server, BudgetMegabytes, cancellationToken);
    }

    [Test]
    public async Task Others_can_send_while_a_client_does_not_complete_its_messages(CancellationToken cancellationToken)
    {
        const int BudgetMegabytes = 8;
        await using var server = await StartAsync(BudgetMegabytes, cancellationToken);
        using var transport = await ConnectAsync(server, cancellationToken);
        var client = transport.CreateClient();
        await client.BeginAsync();
        var part = new byte[60 * 1024];
        for (var handle = 0u; handle < 50; handle++)
        {
            await client.AttachSenderAsync(handle);
            await client.SendAsync(
                Frames.Transfer(handle, handle, "t", part, more: true), Frames.Transfer(handle, null, null, part, more: true),
                Frames.Transfer(handle, null, null, part, more: true));
        }

        await client.ExpectNothingElseAsync();

        await AssertOthersCanSendAsync(server, BudgetMegabytes, cancellationToken);
    }

    private static Task<EmulatorServer> StartAsync(int budgetMegabytes, CancellationToken cancellationToken) => EmulatorServer.StartAsync(
        new EmulatorServerOptions { ConfigJson = ConfigJson, MemoryBudgetInBytes = (long)budgetMegabytes * Megabyte }, cancellationToken);

    private static Task<TcpTransport> ConnectAsync(EmulatorServer server, CancellationToken cancellationToken) =>
        TcpTransport.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.AmqpPort), cancellationToken);

    /// <summary>Sends messages for a quarter of the budget. None may be refused.</summary>
    private static async Task AssertOthersCanSendAsync(EmulatorServer server, int budgetMegabytes, CancellationToken cancellationToken)
    {
        var memory = ((Broker.Broker)server.Broker).Memory;
        await SendAsync(server, "others", budgetMegabytes * Megabyte / 4 / MessageSize, cancellationToken);
        await Assert.That(memory.RefusalCount).IsEqualTo(0);
        await Assert.That(memory.UsedInBytes).IsLessThan(memory.LimitInBytes);
    }

    private static async Task SendAsync(EmulatorServer server, string queue, int count, CancellationToken cancellationToken)
    {
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://localhost:{server.AmqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0 } });
        await using var sender = client.CreateSender(queue);
        for (var i = 0; i < count; i++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage(new byte[MessageSize]), cancellationToken);
        }
    }

    private static async Task AttachReplyLinkAsync(ProtocolClient client, uint handle)
    {
        await client.SendAsync(Frames.AttachReceiver(
            handle, senderSettleMode: AmqpSenderSettleMode.Unsettled, target: Frames.Target($"reply-{handle}"), address: "queue/$management"));
        await client.SkipToAsync<Attach>();
    }

    private static byte[] PeekRequest(uint deliveryId, uint replyHandle)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        new AmqpMessageProperties { ReplyTo = Encoding.UTF8.GetBytes($"reply-{replyHandle}").AsSpan() }.WriteTo(ref writer);
        writer.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
        var properties = writer.BeginMap();
        writer.WriteString("operation");
        writer.WriteString("com.microsoft:peek-message");
        writer.EndMap(properties, 1);
        writer.WriteDescriptor(AmqpDescriptor.AmqpValue);
        var body = writer.BeginMap();
        writer.WriteString("from-sequence-number");
        writer.WriteInt64(0);
        writer.WriteString("message-count");
        writer.WriteInt32(250);
        writer.EndMap(body, 2);
        writer.Flush();
        writer.Dispose();

        return Frames.Transfer(RequestHandle, deliveryId, "t", output.WrittenSpan, settled: false);
    }
}
