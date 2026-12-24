using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using Route127.Amqp;
using Route127.Bench.Load.Raw;
using Route127.Tests.Shared;

namespace Route127.Bench.Tests;

/// <summary>
/// The other end of a raw connection in memory. It accepts the connection, and a test then decides each frame that it sends,
/// also those that a correct server never sends.
/// </summary>
internal sealed class ScriptedAmqpServer : IAsyncDisposable
{
    private readonly Pipe _toServer = new(new PipeOptions(pauseWriterThreshold: 0, useSynchronizationContext: false));
    private readonly Pipe _toClient = new(new PipeOptions(pauseWriterThreshold: 0, useSynchronizationContext: false));
    private readonly FrameOutput _output;

    private ScriptedAmqpServer() => _output = new FrameOutput(_toClient.Writer, static _ => { });

    /// <summary>Opens a connection and an AMQP session with a new server.</summary>
    public static async Task<(ScriptedAmqpServer Server, RawConnection Connection)> ConnectAsync()
    {
        // The client reads these answers one by one, so they can all be there before it asks.
        var server = new ScriptedAmqpServer();
        server._output.AppendBytes("AMQP\x03\x01\x00\x00"u8);
        server._output.AppendSasl(new SaslMechanisms());
        server._output.AppendSasl(new SaslOutcome());
        server._output.AppendBytes("AMQP\x00\x01\x00\x00"u8);
        server._output.Append(new AmqpOpen { ContainerId = "scripted"u8 });
        server._output.Append(new AmqpBegin { RemoteChannel = 0, IncomingWindow = 1_000, OutgoingWindow = 1_000 });

        var client = new End(server._toClient.Reader, server._toServer.Writer);
        var connection = await RawConnection.OpenAsync(
            new RawTransport(client, static () => ValueTask.CompletedTask), "scripted", CancellationToken.None);
        return (server, connection);
    }

    /// <summary>Answers the attach of the client's receiving link.</summary>
    public void AttachSender(uint initialDeliveryCount) => _output.Append(new AmqpAttach
    {
        Name = System.Text.Encoding.UTF8.GetBytes(RawReceiver.LinkName),
        Handle = 0,
        InitialDeliveryCount = initialDeliveryCount,
    });

    /// <summary>Sends messages that the client gets in one read, so it cannot give credit between them.</summary>
    public void SendTogether(int count, bool settled)
    {
        // Nothing is written while the lock is held, and everything after it goes out in one write.
        lock (_output.Lock)
        {
            for (var id = 0u; id < count; id++)
            {
                // A data section with one byte.
                _output.Append(
                    new AmqpTransfer { Handle = 0, DeliveryId = id, DeliveryTag = "tag"u8, Settled = settled },
                    [0x00, 0x53, 0x75, 0xa0, 0x01, 0x2a]);
            }
        }
    }

    /// <summary>Skips the other frames of the client until its next flow.</summary>
    public async Task<(uint? DeliveryCount, uint? LinkCredit)> ReadFlowAsync()
    {
        while (true)
        {
            var header = await ReadAsync(FrameOutput.FrameHeaderSize);
            if (header.AsSpan().StartsWith("AMQP"u8))
            {
                continue;
            }

            var body = await ReadAsync(BinaryPrimitives.ReadInt32BigEndian(header) - header.Length);
            if (body.Length > 0 && AmqpDescriptor.Peek(body).Code == AmqpDescriptor.Flow)
            {
                var flow = AmqpFlow.Decode(body);
                return (flow.DeliveryCount, flow.LinkCredit);
            }
        }
    }

    /// <summary>Ends the transport, so that the client does not wait for the answer to its close frame.</summary>
    public async ValueTask DisposeAsync()
    {
        await _output.WaitUntilWrittenAsync();
        await _toClient.Writer.CompleteAsync();
    }

    private async Task<byte[]> ReadAsync(int count)
    {
        // The limit only ends a test that hangs.
        using var limit = new CancellationTokenSource(TestWait.Limit);
        var result = await _toServer.Reader.ReadAtLeastAsync(count, limit.Token);
        var bytes = result.Buffer.Slice(0, count);
        var copy = bytes.ToArray();
        _toServer.Reader.AdvanceTo(bytes.End);
        return copy;
    }

    private sealed class End(PipeReader input, PipeWriter output) : IDuplexPipe
    {
        public PipeReader Input { get; } = input;

        public PipeWriter Output { get; } = output;
    }
}
