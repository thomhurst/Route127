using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using Route127.Tests.Shared;

namespace Route127.Amqp.ProtocolTests;

/// <summary>The server did not do what the test expected.</summary>
public sealed class ProtocolException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>A client that sends and receives raw frames on any transport.</summary>
/// <remarks>
/// Every wait has the limit of <see cref="TestWait.Limit"/>, so that a server that hangs makes the test fail. The message of a failure
/// has the frames that arrived before.
/// </remarks>
/// <param name="transport">The bytes from and to the server.</param>
/// <param name="clock">Measures the limit. Only the tests of this class use another one than the system clock.</param>
internal sealed class ProtocolClient(IDuplexPipe transport, TimeProvider? clock = null)
{
    private const int FrameHeaderSize = 8;
    private const int MaxHistory = 20;

    private readonly TimeProvider _clock = clock ?? TimeProvider.System;
    private readonly Queue<string> _history = new();

    /// <summary>Sends bytes in one write.</summary>
    public Task SendRawAsync(ReadOnlyMemory<byte> bytes) =>
        WaitAsync(transport.Output.WriteAsync(bytes).AsTask(), "the server to read what the client sends");

    /// <summary>Sends frames, or anything else, in one write.</summary>
    public Task SendAsync(params byte[][] parts) => SendRawAsync(parts.Length == 1 ? parts[0] : Join(parts));

    public Task SendHeaderAsync() => SendRawAsync(Frames.AmqpHeader);

    public Task SendOpenAsync() => SendRawAsync(Frames.Open());

    /// <summary>Opens AMQP without SASL.</summary>
    public async Task<Open> OpenAsync(byte[]? open = null)
    {
        await SendAsync(Frames.AmqpHeader, open ?? Frames.Open());
        return await ExpectOpenAsync();
    }

    /// <summary>Opens AMQP without SASL, and a session on channel 0.</summary>
    public async Task<Begin> BeginAsync(byte[]? open = null, byte[]? begin = null)
    {
        await OpenAsync(open);
        return await BeginSessionAsync(begin);
    }

    /// <summary>Like <see cref="BeginAsync"/>, for a connection on which the AMQP header and the open frame are already sent.</summary>
    public async Task<Begin> BeginAfterOpenAsync()
    {
        await ExpectOpenAsync();
        return await BeginSessionAsync();
    }

    /// <summary>Attaches a link on which the client sends, and reads the reply and the first credit.</summary>
    public async Task<(Attach Attach, Flow Flow)> AttachSenderAsync(uint handle = 0, byte[]? attach = null)
    {
        await SendAsync(attach ?? Frames.AttachSender(handle));
        return (await ExpectAsync<Attach>(), await ExpectAsync<Flow>());
    }

    /// <summary>Attaches a link on which the client receives, and reads the reply.</summary>
    public async Task<Attach> AttachReceiverAsync(uint handle = 0, byte[]? attach = null)
    {
        await SendAsync(attach ?? Frames.AttachReceiver(handle));
        return await ExpectAsync<Attach>();
    }

    /// <summary>Reads the next frame, which must be of this type. Empty frames are skipped.</summary>
    public async Task<T> ExpectAsync<T>()
        where T : IServerFrame<T>
    {
        RawFrame frame;
        do
        {
            frame = await ReadFrameAsync(typeof(T).Name);
        }
        while (frame.Code == 0);

        return frame.Code == T.Code ? T.Decode(frame) : throw Fail($"Expected {typeof(T).Name} but received {frame.Describe()}.");
    }

    /// <summary>Reads frames up to the first of this type. For frames whose order is not fixed.</summary>
    public async Task<T> SkipToAsync<T>()
        where T : IServerFrame<T>
    {
        while (true)
        {
            var frame = await ReadFrameAsync(typeof(T).Name);
            if (frame.Code == T.Code)
            {
                return T.Decode(frame);
            }
        }
    }

    /// <summary>Reads the next frame, whatever it is.</summary>
    public Task<RawFrame> ReadAnyAsync() => ReadFrameAsync("a frame");

    public async Task ExpectEmptyFrameAsync()
    {
        var frame = await ReadFrameAsync("an empty frame");
        if (frame.Code != 0)
        {
            throw Fail($"Expected an empty frame but received {frame.Describe()}.");
        }
    }

    public async Task ExpectBytesAsync(byte[] expected)
    {
        var bytes = await ReadBytesAsync(expected.Length, "a protocol header");
        if (!bytes.AsSpan().SequenceEqual(expected))
        {
            throw Fail($"Expected the bytes {Convert.ToHexString(expected)} but received {Convert.ToHexString(bytes)}.");
        }
    }

    /// <summary>Expects a close frame with this error.</summary>
    public async Task<Close> ExpectCloseAsync(string condition)
    {
        var close = await ExpectAsync<Close>();
        return close.Error?.Condition == condition
            ? close
            : throw Fail($"Expected Close with {condition} but received Close ({close.Error?.ToString() ?? "no error"}).");
    }

    /// <summary>
    /// Checks that the server has answered everything before this, that nothing else has arrived, and that the session still works.
    /// </summary>
    /// <remarks>
    /// One echo is not enough. The server writes control frames before the transfers that wait, so the first answer can overtake
    /// them. But it takes that answer and the next waiting transfers in one step, so a transfer that was overtaken arrives before
    /// the second answer.
    /// </remarks>
    public async Task ExpectNothingElseAsync(ushort channel = 0)
    {
        for (var i = 0; i < 2; i++)
        {
            await SendAsync(Frames.SessionFlow(echo: true, channel: channel));
            var flow = await ExpectAsync<Flow>();
            if (flow.Handle is not null || flow.Channel != channel)
            {
                throw Fail($"Expected the flow of the session but received {flow}.");
            }
        }
    }

    /// <summary>Expects that the server sends nothing more and closes the transport.</summary>
    public async Task ExpectClosedTransportAsync()
    {
        var result = await WaitAsync(transport.Input.ReadAtLeastAsync(1).AsTask(), "the server to close the transport");
        if (result.Buffer.Length > 0)
        {
            var length = result.Buffer.Length;
            transport.Input.AdvanceTo(result.Buffer.Start);
            throw Fail($"Expected a closed transport but {length} more bytes arrived.");
        }
    }

    /// <summary>Closes AMQP in the regular way.</summary>
    public async Task CloseAsync()
    {
        await SendAsync(Frames.Close());
        var close = await ExpectAsync<Close>();
        if (close.Error is not null)
        {
            throw Fail($"Expected Close without an error but received {close.Error}.");
        }

        await ExpectClosedTransportAsync();
    }

    /// <summary>Closes the client's side of the transport.</summary>
    public void Disconnect() => transport.Output.Complete();

    private async Task<Open> ExpectOpenAsync()
    {
        await ExpectBytesAsync(Frames.AmqpHeader);
        return await ExpectAsync<Open>();
    }

    private async Task<Begin> BeginSessionAsync(byte[]? begin = null)
    {
        await SendAsync(begin ?? Frames.Begin());
        return await ExpectAsync<Begin>();
    }

    private static byte[] Join(byte[][] parts)
    {
        var bytes = new byte[parts.Sum(part => part.Length)];
        var position = 0;
        foreach (var part in parts)
        {
            part.CopyTo(bytes, position);
            position += part.Length;
        }

        return bytes;
    }

    private async Task<RawFrame> ReadFrameAsync(string expected)
    {
        var header = await ReadBytesAsync(FrameHeaderSize, expected);
        var size = BinaryPrimitives.ReadUInt32BigEndian(header);
        if (size is < FrameHeaderSize or > 1024 * 1024 || header[4] != 2 || header[5] > 1)
        {
            throw Fail($"Expected {expected} but received an invalid frame header: {Convert.ToHexString(header)}.");
        }

        var body = size == FrameHeaderSize ? [] : await ReadBytesAsync((int)size - FrameHeaderSize, expected);
        var frame = new RawFrame(header[5], BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(6)), body);
        if (_history.Count == MaxHistory)
        {
            _history.Dequeue();
        }

        _history.Enqueue(frame.Describe());
        return frame;
    }

    private async Task<byte[]> ReadBytesAsync(int count, string expected)
    {
        ReadResult result;
        try
        {
            result = await WaitAsync(transport.Input.ReadAtLeastAsync(count).AsTask(), expected);
        }
        catch (IOException exception)
        {
            throw Fail($"Expected {expected} but the transport failed.", exception);
        }

        if (result.Buffer.Length < count)
        {
            throw Fail($"Expected {expected} but the server closed the transport.");
        }

        var bytes = result.Buffer.Slice(0, count).ToArray();
        transport.Input.AdvanceTo(result.Buffer.GetPosition(count));
        return bytes;
    }

    private async Task<T> WaitAsync<T>(Task<T> task, string expected)
    {
        var limit = TestWait.Limit;
        try
        {
            return await task.WaitAsync(limit, _clock);
        }
        catch (TimeoutException exception)
        {
            throw Fail($"Waited {limit.TotalSeconds:F0} seconds for {expected}.", exception);
        }
    }

    private ProtocolException Fail(string problem, Exception? inner = null) =>
        new($"{problem} Received before: {(_history.Count == 0 ? "no frames" : string.Join(", ", _history))}.", inner);
}
