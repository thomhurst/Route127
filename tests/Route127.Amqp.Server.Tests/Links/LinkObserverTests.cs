using System.Collections.Concurrent;
using Route127.Testing;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>What the engine tells the observer of a link, and the links that it counts.</summary>
public class LinkObserverTests
{
    [Test]
    public async Task Reports_deliveries_before_the_client_has_them()
    {
        var observer = new Observer();
        var server = await new LinkServer { Observer = observer }.BeginAsync(open: Frames.Open(maxFrameSize: 512));
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 100, incomingWindow: 100));
        await Eventually.IsTrueAsync(() => feed.Flows.Count == 1);

        // The first one has several frames.
        feed.Add("large", new byte[1000]);
        feed.Add("a", "b", "c");

        for (var received = 1; received <= 4; received++)
        {
            while ((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().More)
            {
            }

            await Assert.That(observer.Delivered).IsGreaterThanOrEqualTo(received);
        }

        await Assert.That(observer.Delivered).IsEqualTo(4);
        await Assert.That(observer.DeliveredCalls).IsLessThanOrEqualTo(4);
    }

    [Test]
    public async Task Counts_the_messages_that_a_transfer_says_it_has()
    {
        var observer = new Observer();
        var server = await new LinkServer { Observer = observer }.BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 100));
        await Eventually.IsTrueAsync(() => feed.Flows.Count == 1);

        await Assert.That(feed.Link.TrySend(new LinkTransfer { DeliveryTag = "a"u8, MessageCount = 0 })).IsTrue();
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Assert.That(observer.DeliveredCalls).IsEqualTo(0);

        await Assert.That(feed.Link.TrySend(new LinkTransfer { DeliveryTag = "b"u8, MessageCount = 3 })).IsTrue();
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Assert.That(observer.Delivered).IsEqualTo(3);
    }

    [Test]
    public async Task Does_not_count_deliveries_when_the_observer_does_not_want_them()
    {
        var observer = new Observer { CountsDeliveries = false };
        var server = await new LinkServer { Observer = observer }.BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 100));

        feed.Add("a");

        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Assert.That(observer.DeliveredCalls).IsEqualTo(0);
    }

    [Test]
    public async Task Reports_a_message_that_is_too_large()
    {
        var observer = new Observer();
        var server = await new LinkServer { Observer = observer, MaxMessageSize = 10 }.BeginAsync();
        await server.OpenSenderAsync(0);

        await server.SendAsync(Frames.Transfer(0, 0, "a", new byte[11]));

        await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That(observer.Refusals.Single()).IsEqualTo(MessageRefusal.TooLarge);
    }

    [Test]
    public async Task Counts_open_links_by_direction()
    {
        var server = await new LinkServer().BeginAsync();
        await server.OpenSenderAsync(0);
        await server.OpenReceiverAsync(1);
        await server.OpenReceiverAsync(2);
        await Assert.That(GetLinks(server)).IsEqualTo((1, 2));

        await server.SendAsync(Frames.Detach(1));
        await server.Received.ReadAsync(AmqpDescriptor.Detach);
        await Assert.That(GetLinks(server)).IsEqualTo((1, 1));

        await server.SendAsync(Frames.End());
        await server.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(GetLinks(server)).IsEqualTo((0, 0));
    }

    [Test]
    public async Task Counts_open_sessions()
    {
        var server = await new LinkServer().BeginAsync();
        var host = server.Connection.Host;
        await server.SendAsync(Frames.Begin(1), Frames.Begin(2));
        await server.Received.ReadAsync(AmqpDescriptor.Begin);
        await server.Received.ReadAsync(AmqpDescriptor.Begin);
        await Assert.That(host.SessionCount).IsEqualTo(3);

        await server.SendAsync(Frames.End());
        await server.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(host.SessionCount).IsEqualTo(2);

        // Without an end or a close.
        server.Connection.Disconnect();
        await server.Connection.WaitForCompletionAsync();
        await Assert.That(host.SessionCount).IsEqualTo(0);
    }

    [Test]
    public async Task Does_not_count_a_refused_link()
    {
        var server = await new LinkServer
        {
            Answer = (_, _) => new(new LinkAttachResult { Refusal = new AmqpErrorInfo("amqp:not-found", null) }),
        }.BeginAsync();

        await server.SendAsync(Frames.Attach(0));
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await server.Received.ReadAsync(AmqpDescriptor.Detach);

        await Assert.That(GetLinks(server)).IsEqualTo((0, 0));
    }

    private static (int Incoming, int Outgoing) GetLinks(LinkServer server) => (
        server.Connection.Host.GetLinkCount(LinkDirection.Incoming), server.Connection.Host.GetLinkCount(LinkDirection.Outgoing));

    private sealed class Observer : ILinkObserver
    {
        private int _delivered;
        private int _deliveredCalls;

        public bool CountsDeliveries { get; init; } = true;

        public int Delivered => Volatile.Read(ref _delivered);

        public int DeliveredCalls => Volatile.Read(ref _deliveredCalls);

        public ConcurrentQueue<MessageRefusal> Refusals { get; } = new();

        public void OnDelivered(int count)
        {
            Interlocked.Add(ref _delivered, count);
            Interlocked.Increment(ref _deliveredCalls);
        }

        public void OnRefused(MessageRefusal reason) => Refusals.Enqueue(reason);
    }
}
