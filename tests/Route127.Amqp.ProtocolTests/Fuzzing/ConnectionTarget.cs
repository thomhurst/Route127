using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.Pipelines;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.ProtocolTests.Fuzzing;

/// <summary>Runs a whole connection with the bytes of a client. Only the survival of the engine counts, not its answers.</summary>
internal sealed class ConnectionTarget
{
    private const int HeaderSize = 8;

    // Continues on the same thread where the pipe allows it. The engine still uses others, so the order of its work can vary.
    private static readonly PipeOptions Inline =
        new(readerScheduler: PipeScheduler.Inline, writerScheduler: PipeScheduler.Inline, useSynchronizationContext: false);

    // How long before the end of the fuzz run the target gives up. It must be first, because it then stops the engine.
    private static readonly TimeSpan StopMargin = TimeSpan.FromSeconds(10);

    // A mutation can repeat an outcome thousands of times for a message that waits in the engine for ever.
    private const int MaxExpiredWaits = 3;

    /// <summary>
    /// How long an outcome can wait for its message. It normally waits only until the message arrives, or until the engine has
    /// nothing more to send. This limit is for a message that the engine holds back, such as for a full session window.
    /// </summary>
    public TimeSpan TransferLimit { get; init; } = TimeSpan.FromMilliseconds(100);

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

        var answers = new Answers(node);
        using var stop = new CancellationTokenSource();
        var completion = server.RunAsync(new ObservedTransport(transport.Server, answers), stop.Token);
        var received = answers.ReadAsync(transport.Client.Input);
        var sent = SendAsync(transport.Client.Output, conversation, answers);
        var limit = TestWait.GetLimitBefore(StopMargin);
        try
        {
            Task.WhenAll(sent, received, completion).WaitAsync(limit).GetAwaiter().GetResult();
        }
        catch (TimeoutException exception)
        {
            // Otherwise the engine could go on, and its work would count for the inputs of later tests.
            stop.Cancel();
            throw new TimeoutException($"The connection did not end within {limit.TotalSeconds:F1} seconds.", exception);
        }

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
        var expiredWaits = 0;
        var begun = new Dictionary<ushort, int>();
        var position = 0;
        var end = 0;
        foreach (var part in ConversationMutator.Split(conversation))
        {
            if (GetLastDelivery(part) is { } last)
            {
                // A client gives an outcome only after it has the message. The engine ignores one that comes too early.
                await SendToAsync(end).ConfigureAwait(false);
                if (expiredWaits < MaxExpiredWaits
                    && !await answers.WaitForDeliveryAsync(last.Channel, begun.GetValueOrDefault(last.Channel), last.Delivery, position, TransferLimit)
                        .ConfigureAwait(false))
                {
                    expiredWaits++;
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

    /// <summary>Reads what the server sends, and knows when an outcome does not have to wait for its message any longer.</summary>
    private sealed class Answers(TestNode node)
    {
        private readonly Lock _lock = new();

        // The engine answers on the channel of the client. A new session on the same channel counts its deliveries from zero.
        private readonly Dictionary<ushort, (int Sessions, int Transfers)> _channels = [];
        private TaskCompletionSource? _changed;
        private long _examined;
        private int _transfers;
        private bool _isEnded;

        /// <summary>Waits until the newest session of the client on a channel has received a delivery, or cannot receive it.</summary>
        /// <param name="channel">The channel.</param>
        /// <param name="sessions">The number of sessions that the client has begun on it.</param>
        /// <param name="delivery">The id of the delivery.</param>
        /// <param name="sent">The number of bytes that the client has sent.</param>
        /// <param name="limit">How long to wait.</param>
        /// <returns>False when the time was over first.</returns>
        public async Task<bool> WaitForDeliveryAsync(ushort channel, int sessions, uint delivery, long sent, TimeSpan limit)
        {
            var start = Stopwatch.GetTimestamp();
            while (true)
            {
                Task changed;
                lock (_lock)
                {
                    var hasDelivery = _channels.TryGetValue(channel, out var state) && state.Sessions == sessions && state.Transfers > delivery;

                    // The engine handles a frame completely before it goes on, so after the last one it has sent all it will.
                    if (hasDelivery || _isEnded || (_examined == sent && _transfers == node.Sent))
                    {
                        return true;
                    }

                    _changed ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    changed = _changed.Task;
                }

                var rest = limit - Stopwatch.GetElapsedTime(start);
                if (rest <= TimeSpan.Zero)
                {
                    return false;
                }

                try
                {
                    await changed.WaitAsync(rest).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    return false;
                }
            }
        }

        /// <summary>Tells how many bytes of the client the engine has handled.</summary>
        public void OnExamined(long examined)
        {
            lock (_lock)
            {
                _examined = examined;
                NotifyChanged();
            }
        }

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
            OnEnded();
        }

        private void OnEnded()
        {
            lock (_lock)
            {
                _isEnded = true;
                NotifyChanged();
            }
        }

        /// <summary>Wakes the outcome that waits. Called under the lock.</summary>
        private void NotifyChanged()
        {
            _changed?.SetResult();
            _changed = null;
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
            var isBegin = reader.IsNext([0x00, 0x53, (byte)AmqpDescriptor.Begin]);
            if (isBegin || reader.IsNext([0x00, 0x53, (byte)AmqpDescriptor.Transfer]))
            {
                lock (_lock)
                {
                    var state = _channels.GetValueOrDefault((ushort)channel);
                    _channels[(ushort)channel] = isBegin ? (state.Sessions + 1, 0) : (state.Sessions, state.Transfers + 1);
                    _transfers += isBegin ? 0 : 1;
                    NotifyChanged();
                }
            }
            else if (reader.IsNext([0x00, 0x53, (byte)AmqpDescriptor.Close]))
            {
                // The engine has dropped the messages that still waited.
                OnEnded();
            }

            buffer = buffer.Slice(size);
            return true;
        }
    }

    /// <summary>The engine's end of the transport. Tells how much the engine has handled of what the client sent.</summary>
    private sealed class ObservedTransport(IDuplexPipe transport, Answers answers) : PipeReader, IDuplexPipe
    {
        private ReadOnlySequence<byte> _buffer;
        private long _consumed;

        public PipeReader Input => this;

        public PipeWriter Output => transport.Output;

        public override async ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
        {
            var result = await transport.Input.ReadAsync(cancellationToken).ConfigureAwait(false);
            _buffer = result.Buffer;
            return result;
        }

        public override bool TryRead(out ReadResult result)
        {
            var hasResult = transport.Input.TryRead(out result);
            _buffer = result.Buffer;
            return hasResult;
        }

        public override void AdvanceTo(SequencePosition consumed) => AdvanceTo(consumed, consumed);

        public override void AdvanceTo(SequencePosition consumed, SequencePosition examined)
        {
            // The positions are invalid after the call to the pipe.
            var total = _consumed + _buffer.Slice(0, examined).Length;
            _consumed += _buffer.Slice(0, consumed).Length;
            _buffer = default;
            transport.Input.AdvanceTo(consumed, examined);
            answers.OnExamined(total);
        }

        public override void CancelPendingRead() => transport.Input.CancelPendingRead();

        public override void Complete(Exception? exception = null) => transport.Input.Complete(exception);
    }
}
