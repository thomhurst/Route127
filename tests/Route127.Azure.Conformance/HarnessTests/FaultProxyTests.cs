using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

/// <summary>The proxy in front of a server that sends back what it receives.</summary>
public sealed class FaultProxyTests
{
    [Test]
    public async Task It_forwards_bytes_in_both_directions(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);
        var bytes = new byte[1_000_000];
        Random.Shared.NextBytes(bytes);

        // A stream writes everything, while a socket can send only a part.
        await using var stream = new NetworkStream(test.Client, ownsSocket: false);
        var send = stream.WriteAsync(bytes, ct);
        var received = await ReceiveAsync(test.Client, bytes.Length, ct);
        await send;

        await Assert.That(received.AsSpan().SequenceEqual(bytes)).IsTrue();
        await Assert.That(test.Proxy.AcceptedConnections).IsEqualTo(1);
    }

    [Test]
    public async Task It_forwards_the_end_of_a_stream(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);

        test.Client.Shutdown(SocketShutdown.Send);

        // The server closes its side when the client has closed.
        await Assert.That(await test.Client.ReceiveAsync(new byte[1], ct)).IsEqualTo(0);
        await Eventually.CompletesAsync(test.ServerEnd, ct);
        await Assert.That(await test.ServerEnd).IsEqualTo(SocketError.Success);
    }

    [Test]
    public async Task Reset_resets_both_sides(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);

        test.Proxy.Reset();

        await AssertResetAsync(test.Client, ct);
        await Eventually.CompletesAsync(test.ServerEnd, ct);
        await Assert.That(await test.ServerEnd).IsEqualTo(SocketError.ConnectionReset);
    }

    [Test]
    public async Task Close_ends_both_streams_without_a_reset(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);

        test.Proxy.Close();

        await Assert.That(await test.Client.ReceiveAsync(new byte[1], ct)).IsEqualTo(0);
        await Eventually.CompletesAsync(test.ServerEnd, ct);
        await Assert.That(await test.ServerEnd).IsEqualTo(SocketError.Success);
    }

    [Test]
    public async Task BlackHole_holds_the_bytes_until_Resume(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);

        test.Proxy.BlackHole();
        await test.Client.SendAsync(new byte[] { 1, 2, 3 }, ct);
        var received = ReceiveAsync(test.Client, 3, ct);

        // A second connection is not affected. Its answer shows that there was time for the first one.
        using var other = await test.ConnectAsync(ct);
        await other.SendAsync(new byte[] { 4 }, ct);
        await Assert.That(await ReceiveAsync(other, 1, ct)).IsEquivalentTo(new byte[] { 4 });
        await Assert.That(received.IsCompleted).IsFalse();
        await Assert.That(test.ServerEnd.IsCompleted).IsFalse();

        test.Proxy.Resume();
        await Assert.That(await received).IsEquivalentTo(new byte[] { 1, 2, 3 });
    }

    [Test]
    public async Task Reset_works_in_a_black_hole(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);
        test.Proxy.BlackHole();
        await test.Client.SendAsync(new byte[] { 1 }, ct);

        test.Proxy.Reset();

        await AssertResetAsync(test.Client, ct);
    }

    [Test]
    public async Task Delay_holds_each_chunk(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);
        var delay = TimeSpan.FromMilliseconds(200);
        test.Proxy.Delay(delay);
        var watch = Stopwatch.StartNew();

        await test.Client.SendAsync(new byte[] { 1 }, ct);
        await ReceiveAsync(test.Client, 1, ct);

        // Once in each direction. A timer can be a little early.
        await Assert.That(watch.Elapsed).IsGreaterThan(2 * delay - TimeSpan.FromMilliseconds(50));
    }

    [Test]
    [Arguments(1)]
    [Arguments(3)]
    [Arguments(1_000)]
    public async Task CutMidFrame_forwards_a_part_of_the_next_frame(int chunkSize, CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);
        byte[] before = [.. "AMQP"u8, 0, 1, 0, 0, .. Frame(20), .. Frame(8)];
        await test.Client.SendAsync(before, ct);
        await Assert.That(await ReceiveAsync(test.Client, before.Length, ct)).IsEquivalentTo(before);

        var cut = test.Proxy.CutMidFrame();
        byte[] next = [.. Frame(100), .. Frame(100)];
        var isReset = false;
        for (var i = 0; i < next.Length && !cut.IsCompleted; i += chunkSize)
        {
            try
            {
                await test.Client.SendAsync(next.AsMemory(i, Math.Min(chunkSize, next.Length - i)), ct);
            }
            catch (SocketException exception)
            {
                // The cut came before all bytes were sent.
                isReset = exception.SocketErrorCode == SocketError.ConnectionReset;
                break;
            }
        }

        await Eventually.CompletesAsync(cut, ct);
        // A reset can discard bytes that the client has not read, so it gets at most half of the frame.
        await Assert.That(await CountUntilResetAsync(test.Client, ct, isReset)).IsLessThanOrEqualTo(50);
        await Eventually.CompletesAsync(test.ServerEnd, ct);
        await Assert.That(await test.ServerEnd).IsEqualTo(SocketError.ConnectionReset);
    }

    [Test]
    public async Task CutMidFrame_waits_for_the_end_of_the_current_frame(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);
        var current = Frame(100);
        await test.Client.SendAsync(current.AsMemory(0, 60), ct);
        await ReceiveAsync(test.Client, 60, ct);

        var cut = test.Proxy.CutMidFrame();
        await test.Client.SendAsync(current.AsMemory(60), ct);

        await Assert.That(await ReceiveAsync(test.Client, 40, ct)).IsEquivalentTo(current[60..]);
        await Assert.That(cut.IsCompleted).IsFalse();
        await test.Client.SendAsync(Frame(100), ct);
        await Eventually.CompletesAsync(cut, ct);
    }

    [Test]
    public async Task RefuseNew_affects_only_new_connections(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);

        test.Proxy.RefuseNew();
        await AssertNewConnectionIsResetAsync(test, ct);

        await test.Client.SendAsync(new byte[] { 1 }, ct);
        await ReceiveAsync(test.Client, 1, ct);
        await Assert.That((test.Proxy.AcceptedConnections, test.Proxy.RefusedConnections)).IsEqualTo((1, 1));

        test.Proxy.AcceptNew();
        using var accepted = await test.ConnectAsync(ct);
        await accepted.SendAsync(new byte[] { 2 }, ct);
        await ReceiveAsync(accepted, 1, ct);
        await Assert.That(test.Proxy.AcceptedConnections).IsEqualTo(2);
    }

    [Test]
    public async Task It_resets_a_client_when_the_server_is_gone_and_does_not_count_it(CancellationToken ct)
    {
        await using var test = await ProxyTest.StartAsync(ct);
        using var unused = new TcpListener(IPAddress.Loopback, 0);
        unused.Start();
        var gone = new DnsEndPoint("127.0.0.1", ((IPEndPoint)unused.LocalEndpoint).Port);
        unused.Stop();

        test.Proxy.Target = gone;

        await AssertNewConnectionIsResetAsync(test, ct);
        await Assert.That(test.Proxy.AcceptedConnections).IsEqualTo(1);
    }

    private static byte[] Frame(int size)
    {
        var frame = new byte[size];
        frame.AsSpan().Fill(7);
        BinaryPrimitives.WriteInt32BigEndian(frame, size);
        return frame;
    }

    private static async Task<byte[]> ReceiveAsync(Socket socket, int count, CancellationToken ct)
    {
        var bytes = new byte[count];
        await using var stream = new NetworkStream(socket, ownsSocket: false);
        await stream.ReadExactlyAsync(bytes, ct);
        return bytes;
    }

    private static async Task AssertResetAsync(Socket socket, CancellationToken ct) =>
        await Assert.That(await CountUntilResetAsync(socket, ct)).IsEqualTo(0);

    private static async Task AssertNewConnectionIsResetAsync(ProxyTest test, CancellationToken ct)
    {
        try
        {
            using var client = await test.ConnectAsync(ct);
            await AssertResetAsync(client, ct);
        }
        catch (SocketException exception) when (exception.SocketErrorCode == SocketError.ConnectionReset)
        {
            // The reset came before the client had finished connecting.
        }
    }

    /// <summary>
    /// Linux reports a reset only once. When a send has reported it, set <paramref name="isReset"/>, because the stream then
    /// ends without an error.
    /// </summary>
    private static async Task<int> CountUntilResetAsync(Socket socket, CancellationToken ct, bool isReset = false)
    {
        var total = 0;
        var buffer = new byte[1_000];
        try
        {
            while (true)
            {
                var receive = socket.ReceiveAsync(buffer, ct).AsTask();
                while (await Task.WhenAny(receive, Task.Delay(TimeSpan.FromSeconds(1), ct)) != receive)
                {
                    // macOS sometimes misses a reset, and reports it only when the client sends again. A clean close would
                    // have ended the receive already, so this cannot turn one into a reset.
                    ct.ThrowIfCancellationRequested();
                    await socket.SendAsync(new byte[1], ct);
                }

                var count = await receive;
                if (count == 0)
                {
                    break;
                }

                total += count;
            }
        }
        catch (SocketException exception) when (exception.SocketErrorCode == SocketError.ConnectionReset)
        {
            return total;
        }

        return isReset ? total : throw new InvalidOperationException("The connection was closed without a reset.");
    }

    /// <summary>An echo server, the proxy in front of it, and one client.</summary>
    private sealed class ProxyTest : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly TaskCompletionSource<SocketError> _serverEnd = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private ProxyTest()
        {
            _listener.Start();
            Proxy = new FaultProxy(new DnsEndPoint("127.0.0.1", ((IPEndPoint)_listener.LocalEndpoint).Port));
        }

        public FaultProxy Proxy { get; }

        public Socket Client { get; private set; } = null!;

        /// <summary>How the first connection ended for the server.</summary>
        public Task<SocketError> ServerEnd => _serverEnd.Task;

        public static async Task<ProxyTest> StartAsync(CancellationToken ct)
        {
            var test = new ProxyTest();
            _ = test.EchoAsync();
            test.Client = await test.ConnectAsync(ct);
            // So that the proxy knows the connection when the test calls it.
            await Eventually.AssertAsync(
                _ => Task.FromResult(test.Proxy.AcceptedConnections), count => count == 1, ct);
            return test;
        }

        public async Task<Socket> ConnectAsync(CancellationToken ct)
        {
            var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            await socket.ConnectAsync(Proxy.EndPoint, ct);
            return socket;
        }

        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            await Proxy.DisposeAsync();
            _listener.Dispose();
        }

        private async Task EchoAsync()
        {
            try
            {
                while (true)
                {
                    _ = EchoAsync(await _listener.AcceptSocketAsync());
                }
            }
            catch (Exception exception) when (exception is SocketException or ObjectDisposedException)
            {
                // The test has ended.
            }
        }

        private async Task EchoAsync(Socket socket)
        {
            using (socket)
            {
                var buffer = new byte[1_000];
                try
                {
                    while (await socket.ReceiveAsync(buffer) is > 0 and var count)
                    {
                        for (var sent = 0; sent < count;)
                        {
                            sent += await socket.SendAsync(buffer.AsMemory(sent, count - sent));
                        }
                    }

                    _serverEnd.TrySetResult(SocketError.Success);
                }
                catch (SocketException exception)
                {
                    // Sending to a connection that was reset reports a broken pipe.
                    _serverEnd.TrySetResult(exception.SocketErrorCode == SocketError.Shutdown ? SocketError.ConnectionReset : exception.SocketErrorCode);
                }
            }
        }
    }
}
