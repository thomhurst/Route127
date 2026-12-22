using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Pipelines;
using Route127.Testing;

namespace Route127.Amqp.ProtocolTests.Fuzzing;

/// <summary>Runs a whole connection with the bytes of a client. Only the survival of the engine counts, not its answers.</summary>
internal sealed class ConnectionTarget
{
    private const int HeaderSize = 8;

    // Continues on the same thread where the pipe allows it. The engine still uses others, so the order of its work can vary.
    private static readonly PipeOptions Inline =
        new(readerScheduler: PipeScheduler.Inline, writerScheduler: PipeScheduler.Inline, useSynchronizationContext: false);

    /// <summary>
    /// How long an input can wait for messages before it gives them an outcome. Mutations can ask for messages that never come.
    /// </summary>
    public TimeSpan TransferLimit { get; init; } = TimeSpan.FromMilliseconds(1);

    /// <summary>The number of links that the inputs have opened.</summary>
    public int Links { get; private set; }

    /// <summary>The number of messages that the inputs have sent.</summary>
    public int Messages { get; private set; }

    /// <summary>The number of outcomes that the inputs have given to messages that they received.</summary>
    public int Outcomes { get; private set; }

    /// <exception cref="Exception">The engine failed, or did not end in time.</exception>
    public void Run(byte[] conversation)
    {
        var node = new TestNode();
        node.Put("first", "second", "third");
        var server = new ProtocolServer(node);
        var transport = new DuplexPipePair(Inline);

        var completion = server.RunAsync(transport.Server);
        var answers = new Answers();
        var received = answers.ReadAsync(transport.Client.Input);
        var sent = SendAsync(transport.Client.Output, conversation, answers);
        Task.WhenAll(sent, received, completion).WaitAsync(ProtocolClient.Limit).GetAwaiter().GetResult();

        if (server.InternalErrors.FirstOrDefault() is { } error)
        {
            throw new InvalidOperationException($"The engine caught an exception of its own: {error}");
        }

        Links += node.AttachCount;
        Messages += node.Messages.Count;
        Outcomes += node.Outcomes.Count;
    }

    /// <summary>Sends everything and closes the client's side of the transport.</summary>
    private async Task SendAsync(PipeWriter output, byte[] conversation, Answers answers)
    {
        // Half of the inputs arrive in pieces that do not match the frames. The length decides, so that an input always arrives
        // in the same way.
        var size = conversation.Length % 2 == 0 ? int.MaxValue : 1 + (conversation.Length % 1021);
        var start = Stopwatch.GetTimestamp();
        var begun = new Dictionary<ushort, int>();
        var position = 0;
        var end = 0;
        foreach (var part in ConversationMutator.Split(conversation))
        {
            if (GetLastDelivery(part) is { } last)
            {
                // A client gives an outcome only after it has the message. The engine ignores one that comes too early.
                await SendToAsync(end).ConfigureAwait(false);
                var sessions = begun.GetValueOrDefault(last.Channel);
                while (!answers.HasDelivery(last.Channel, sessions, last.Delivery)
                    && Stopwatch.GetElapsedTime(start) < TransferLimit)
                {
                    await Task.Yield();
                }
            }
            else if (IsPerformative(part, AmqpDescriptor.Begin))
            {
                var channel = ReadChannel(part);
                begun[channel] = begun.GetValueOrDefault(channel) + 1;
            }

            end += part.Length;
        }

        await SendToAsync(end).ConfigureAwait(false);
        await output.CompleteAsync().ConfigureAwait(false);

        async Task SendToAsync(int limit)
        {
            while (position < limit)
            {
                var piece = conversation.AsMemory(position, Math.Min(size, limit - position));
                await output.WriteAsync(piece).ConfigureAwait(false);
                position += piece.Length;
            }
        }
    }

    /// <summary>Returns the last delivery that a frame gives an outcome, with its channel, or null for any other frame.</summary>
    private static (ushort Channel, uint Delivery)? GetLastDelivery(byte[] part)
    {
        if (!IsPerformative(part, AmqpDescriptor.Disposition))
        {
            return null;
        }

        try
        {
            var decoded = AmqpDisposition.Decode(part.AsSpan(HeaderSize));
            return decoded.IsReceiver ? (ReadChannel(part), decoded.Last ?? decoded.First) : null;
        }
        catch (AmqpDecodeException)
        {
            return null;
        }
    }

    /// <summary>Whether a frame has this performative. Knows only the short form of the descriptor, which every SDK uses.</summary>
    private static bool IsPerformative(ReadOnlySpan<byte> frame, ulong code) =>
        frame.Length > HeaderSize && frame[HeaderSize..].StartsWith([(byte)0x00, (byte)0x53, (byte)code]);

    private static ushort ReadChannel(ReadOnlySpan<byte> frame) => BinaryPrimitives.ReadUInt16BigEndian(frame[6..]);

    /// <summary>Reads what the server sends, and counts the messages in it.</summary>
    private sealed class Answers
    {
        // The engine answers on the channel of the client. A new session on the same channel counts its deliveries from zero.
        private readonly ConcurrentDictionary<ushort, (int Sessions, int Transfers)> _channels = new();

        /// <summary>Whether the newest session of the client on a channel has received a delivery.</summary>
        /// <param name="channel">The channel.</param>
        /// <param name="sessions">The number of sessions that the client has begun on it.</param>
        /// <param name="delivery">The id of the delivery.</param>
        public bool HasDelivery(ushort channel, int sessions, uint delivery) =>
            _channels.TryGetValue(channel, out var state) && state.Sessions == sessions && state.Transfers > delivery;

        public async Task ReadAsync(PipeReader input)
        {
            while (true)
            {
                var result = await input.ReadAsync().ConfigureAwait(false);
                var rest = result.Buffer;
                while (TryReadPart(ref rest))
                {
                }

                input.AdvanceTo(rest.Start, rest.End);
                if (result.IsCompleted)
                {
                    break;
                }
            }

            await input.CompleteAsync().ConfigureAwait(false);
        }

        /// <summary>Removes one protocol header or frame. Each message here fits into one frame.</summary>
        private bool TryReadPart(ref ReadOnlySequence<byte> buffer)
        {
            var reader = new SequenceReader<byte>(buffer);
            if (reader.IsNext("AMQP"u8))
            {
                if (buffer.Length < HeaderSize)
                {
                    return false;
                }

                buffer = buffer.Slice(HeaderSize);
                return true;
            }

            if (!reader.TryReadBigEndian(out int size) || size < HeaderSize || buffer.Length < size)
            {
                return false;
            }

            reader.Advance(2);
            reader.TryReadBigEndian(out short channel);
            if (reader.IsNext([0x00, 0x53, (byte)AmqpDescriptor.Begin]))
            {
                _channels.AddOrUpdate((ushort)channel, (1, 0), static (_, state) => (state.Sessions + 1, 0));
            }
            else if (reader.IsNext([0x00, 0x53, (byte)AmqpDescriptor.Transfer]))
            {
                _channels.AddOrUpdate((ushort)channel, (0, 1), static (_, state) => (state.Sessions, state.Transfers + 1));
            }

            buffer = buffer.Slice(size);
            return true;
        }
    }
}
