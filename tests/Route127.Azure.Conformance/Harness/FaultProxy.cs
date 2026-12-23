using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// Forwards TCP connections from a free local port to a server, and breaks them when a test asks for it. It forwards bytes
/// and knows nothing about AMQP, apart from the length prefix of a frame, which <see cref="CutMidFrame"/> needs. Every
/// operation on connections applies to those that are open at that moment, and not to later ones.
/// </summary>
public sealed class FaultProxy : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly ConcurrentDictionary<Connection, Task> _connections = [];
    private readonly Task _accept;
    private volatile DnsEndPoint _target;
    private volatile bool _isRefusing;
    private int _acceptedConnections;
    private int _refusedConnections;

    public FaultProxy(DnsEndPoint target)
    {
        _target = target;
        _listener.Start();
        EndPoint = new DnsEndPoint(IPAddress.Loopback.ToString(), ((IPEndPoint)_listener.LocalEndpoint).Port);
        _accept = AcceptAsync();
    }

    /// <summary>Where clients connect.</summary>
    public DnsEndPoint EndPoint { get; }

    /// <summary>Where new connections go. A server can have another port after a restart.</summary>
    public DnsEndPoint Target
    {
        get => _target;
        set => _target = value;
    }

    /// <summary>
    /// The number of connections since the start that reached the server. A test waits for it to grow, to know that the client
    /// has reconnected.
    /// </summary>
    public int AcceptedConnections => Volatile.Read(ref _acceptedConnections);

    /// <summary>The number of connections that <see cref="RefuseNew"/> has reset.</summary>
    public int RefusedConnections => Volatile.Read(ref _refusedConnections);

    /// <summary>Closes both sides with a TCP reset.</summary>
    public void Reset() => ForEach(connection => connection.Reset());

    /// <summary>Closes both sides cleanly. Bytes that arrive after that are dropped.</summary>
    public void Close() => ForEach(connection => connection.Close());

    /// <summary>Stops forwarding in both directions, but keeps the connections open.</summary>
    public void BlackHole() => ForEach(connection => connection.Pause());

    /// <summary>Ends <see cref="BlackHole"/>. What arrived in between is forwarded now.</summary>
    public void Resume() => ForEach(connection => connection.Resume());

    /// <summary>Holds each chunk for this time before it is forwarded.</summary>
    public void Delay(TimeSpan duration) => ForEach(connection => connection.ChunkDelay = duration);

    /// <summary>
    /// Forwards only a part of the next frame from the server, and then resets the connection. The task ends when that has
    /// happened to every connection, or when they ended in another way.
    /// </summary>
    public Task CutMidFrame() => Task.WhenAll(_connections.Keys.Select(connection => connection.CutMidFrame()));

    /// <summary>
    /// Resets new connections at once. The port stays open, because another process could take it otherwise.
    /// </summary>
    public void RefuseNew() => _isRefusing = true;

    /// <summary>Ends <see cref="RefuseNew"/>.</summary>
    public void AcceptNew() => _isRefusing = false;

    public async ValueTask DisposeAsync()
    {
        if (_stop.IsCancellationRequested)
        {
            return;
        }

        await _stop.CancelAsync();
        await _accept;
        // After the accept loop, so that no connection is added behind this.
        Reset();
        await Task.WhenAll(_connections.Values);
        _listener.Dispose();
        _stop.Dispose();
    }

    private void ForEach(Action<Connection> action)
    {
        foreach (var connection in _connections.Keys)
        {
            action(connection);
        }
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var client = await _listener.AcceptSocketAsync(_stop.Token);
                if (_isRefusing)
                {
                    // First, so that a client that sees the reset also sees the count.
                    Interlocked.Increment(ref _refusedConnections);
                    client.Close(timeout: 0);
                    continue;
                }

                var connection = new Connection(client);
                var isAdded = new TaskCompletionSource();
                _connections[connection] = RunAsync(connection, isAdded.Task);
                isAdded.SetResult();
            }
        }
        catch (OperationCanceledException)
        {
            // The proxy is disposed.
        }
    }

    private async Task RunAsync(Connection connection, Task isAdded)
    {
        // Otherwise a connection that ends at once would be removed before it is added.
        await isAdded.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        await connection.RunAsync(_target, () => Interlocked.Increment(ref _acceptedConnections), _stop.Token);
        _connections.TryRemove(connection, out _);
    }

    private sealed class Connection(Socket client)
    {
        private readonly Socket _server = new(SocketType.Stream, ProtocolType.Tcp);
        private readonly TaskCompletionSource _isCut = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Lock _lock = new();
        // Has no timer and no linked token, so it needs no disposal.
        private readonly CancellationTokenSource _reset = new();
        private TaskCompletionSource? _pause;
        private long _chunkDelayTicks;
        private volatile bool _isCutRequested;
        private volatile bool _isClosing;

        public TimeSpan ChunkDelay
        {
            get => new(Volatile.Read(ref _chunkDelayTicks));
            set => Volatile.Write(ref _chunkDelayTicks, value.Ticks);
        }

        public async Task RunAsync(DnsEndPoint target, Action onConnected, CancellationToken stop)
        {
            try
            {
                using (stop.UnsafeRegister(static reset => ((CancellationTokenSource)reset!).Cancel(), _reset))
                {
                    await _server.ConnectAsync(target, _reset.Token);
                    client.NoDelay = _server.NoDelay = true;
                    onConnected();
                    await Task.WhenAll(CopyAsync(client, _server, frames: null), CopyAsync(_server, client, new FrameCutter()));
                }
            }
            catch (Exception exception) when (exception is SocketException or OperationCanceledException)
            {
                // One side is gone, so the other one must not stay.
                Reset();
            }
            finally
            {
                CloseSockets();
                _isCut.TrySetResult();
            }
        }

        /// <summary>
        /// Stops the copy loops. <see cref="RunAsync"/> resets the connection when both have ended. Closing a socket while a
        /// call on it runs is not a reliable reset, because .NET then disconnects it first, which can end the stream cleanly:
        /// https://github.com/dotnet/runtime/blob/main/src/libraries/System.Net.Sockets/src/System/Net/Sockets/SafeSocketHandle.Unix.cs
        /// </summary>
        public void Reset() => _reset.Cancel();

        public void Close()
        {
            _isClosing = true;
            Resume();
            // Each side sees the end of the stream. The copy loops go on until both have closed too, because closing a socket
            // that has unread bytes would reset it.
            ShutDown(client);
            ShutDown(_server);
        }

        public void Pause()
        {
            lock (_lock)
            {
                _pause ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        public void Resume()
        {
            lock (_lock)
            {
                _pause?.SetResult();
                _pause = null;
            }
        }

        public Task CutMidFrame()
        {
            _isCutRequested = true;
            return _isCut.Task;
        }

        private void CloseSockets()
        {
            if (_reset.IsCancellationRequested)
            {
                // Without a time to linger, closing a socket resets the connection.
                client.Close(timeout: 0);
                _server.Close(timeout: 0);
            }
            else
            {
                client.Close();
                _server.Close();
            }
        }

        private async Task CopyAsync(Socket from, Socket to, FrameCutter? frames)
        {
            try
            {
                var buffer = new byte[16 * 1024];
                int count;
                while ((count = await from.ReceiveAsync(buffer, _reset.Token)) > 0)
                {
                    if (ChunkDelay is { Ticks: > 0 } delay)
                    {
                        await Task.Delay(delay, _reset.Token);
                    }

                    await WaitWhilePausedAsync();
                    if (_isClosing)
                    {
                        continue;
                    }

                    var isCut = false;
                    if (frames is not null)
                    {
                        (count, isCut) = frames.Read(buffer.AsSpan(0, count), _isCutRequested);
                    }

                    await SendAsync(to, buffer.AsMemory(0, count));
                    if (isCut)
                    {
                        Reset();
                        return;
                    }
                }

                await WaitWhilePausedAsync();
                ShutDown(to);
            }
            catch
            {
                // Ends the other direction, which would otherwise wait for its side.
                Reset();
                throw;
            }
        }

        private async Task SendAsync(Socket to, ReadOnlyMemory<byte> bytes)
        {
            try
            {
                while (bytes.Length > 0)
                {
                    bytes = bytes[await to.SendAsync(bytes, _reset.Token)..];
                }
            }
            catch (SocketException) when (_isClosing)
            {
                // Close() ended this side while the bytes were on their way.
            }
        }

        private Task WaitWhilePausedAsync()
        {
            lock (_lock)
            {
                return _pause?.Task.WaitAsync(_reset.Token) ?? Task.CompletedTask;
            }
        }

        private static void ShutDown(Socket socket)
        {
            try
            {
                socket.Shutdown(SocketShutdown.Send);
            }
            catch (Exception exception) when (exception is SocketException or ObjectDisposedException)
            {
                // The connection has ended already.
            }
        }
    }

    /// <summary>
    /// Follows where the frames in a stream begin, to end the stream inside one. A frame starts with its size in four bytes,
    /// which count too. Protocol headers have eight bytes and start with "AMQP" instead:
    /// https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#section-framing
    /// </summary>
    private sealed class FrameCutter
    {
        private const int PrefixSize = 4;
        private const int ProtocolHeaderSize = 8;

        private readonly byte[] _prefix = new byte[PrefixSize];
        private int _prefixCount;
        private long _left;
        private bool _isCutting;

        /// <summary>
        /// Returns how many of these bytes to forward, and whether the stream ends there. That is in the middle of the first
        /// frame that begins after <paramref name="cut"/> is set.
        /// </summary>
        public (int Count, bool IsCut) Read(ReadOnlySpan<byte> bytes, bool cut)
        {
            var position = 0;
            while (position < bytes.Length)
            {
                if (_left > 0)
                {
                    var step = (int)Math.Min(_left, bytes.Length - position);
                    position += step;
                    _left -= step;
                }
                else
                {
                    if (_prefixCount == 0)
                    {
                        _isCutting = cut;
                    }

                    _prefix[_prefixCount++] = bytes[position++];
                    if (_prefixCount < PrefixSize)
                    {
                        continue;
                    }

                    _prefixCount = 0;
                    var size = _prefix.AsSpan().SequenceEqual("AMQP"u8) ? ProtocolHeaderSize : BinaryPrimitives.ReadUInt32BigEndian(_prefix);
                    _left = Math.Max(0, (_isCutting ? size / 2 : size) - PrefixSize);
                }

                if (_isCutting && _left == 0)
                {
                    return (position, true);
                }
            }

            return (bytes.Length, false);
        }
    }
}
