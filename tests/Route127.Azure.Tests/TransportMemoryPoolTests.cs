using Azure.Messaging.ServiceBus;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.DependencyInjection;

namespace Route127.Azure.Tests;

public class TransportMemoryPoolTests
{
    private const string ConfigJson = """
        { "UserConfig": { "Namespaces": [{ "Name": "sbemulatorns", "Queues": [{ "Name": "queue", "Properties": {} }] }] } }
        """;

    [Test]
    [Arguments(-1)]
    [Arguments(0)]
    [Arguments(4096)]
    [Arguments(TransportMemoryPool.BlockSize)]
    public async Task Every_buffer_has_the_full_size(int minBufferSize)
    {
        using var pool = new TransportMemoryPool();

        using var buffer = pool.Rent(minBufferSize);

        await Assert.That(buffer.Memory.Length).IsEqualTo(TransportMemoryPool.BlockSize);
    }

    [Test]
    public async Task A_larger_buffer_is_refused()
    {
        using var pool = new TransportMemoryPool();

        await Assert.That(() => pool.Rent(pool.MaxBufferSize + 1)).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task A_returned_buffer_is_used_again_and_never_twice_at_a_time()
    {
        using var pool = new TransportMemoryPool();
        var first = pool.Rent();
        first.Dispose();

        using var second = pool.Rent();
        using var third = pool.Rent();

        await Assert.That(second).IsSameReferenceAs(first);
        await Assert.That(third).IsNotSameReferenceAs(first);
        await Assert.That(pool.UnusedCount).IsEqualTo(0);
    }

    [Test]
    public async Task Only_a_limited_number_of_unused_buffers_is_kept()
    {
        using var pool = new TransportMemoryPool();
        var buffers = Enumerable.Range(0, TransportMemoryPool.MaxUnused + 5).Select(_ => pool.Rent()).ToArray();

        foreach (var buffer in buffers)
        {
            buffer.Dispose();
        }

        await Assert.That(pool.UnusedCount).IsEqualTo(TransportMemoryPool.MaxUnused);
    }

    [Test]
    public async Task Kestrel_uses_the_pool_for_its_connections(CancellationToken cancellationToken)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = ConfigJson }, cancellationToken);
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://localhost:{server.AmqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
        await using var sender = client.CreateSender("queue");
        await using var receiver = client.CreateReceiver("queue");

        // More than one buffer in each direction.
        var body = new byte[5 * TransportMemoryPool.BlockSize];
        Random.Shared.NextBytes(body);
        await sender.SendMessageAsync(new ServiceBusMessage(body), cancellationToken);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken);
        await Assert.That(message.Body.ToArray().AsSpan().SequenceEqual(body)).IsTrue();

        // The server returns a buffer after it has used it, which can be later than the answer to the client.
        var factory = (TransportMemoryPoolFactory)server.Services.GetRequiredService<IMemoryPoolFactory<byte>>();
        while (factory.Pools.All(pool => pool.UnusedCount == 0))
        {
            await Task.Delay(10, cancellationToken);
        }
    }
}
