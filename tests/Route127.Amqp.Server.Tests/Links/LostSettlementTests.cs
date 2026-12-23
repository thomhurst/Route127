using Route127.Amqp.Server.Links;
using Route127.Testing;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>Outcomes in a transaction for deliveries whose link has ended. The resolver must learn of each, and of no others.</summary>
public class LostSettlementTests
{
    // A transactional-state with the id AB and the outcome accepted.
    private static readonly byte[] InTransaction = Convert.FromHexString("005334C00802A001AB00532445");
    private static readonly byte[] Accepted = Convert.FromHexString("00532445");

    [Test]
    [Arguments(0u, 0u, true)]
    [Arguments(1u, 1u, true)]
    [Arguments(0u, 1u, true)]
    [Arguments(1u, uint.MaxValue, true)]
    [Arguments(2u, 2u, false)]
    [Arguments(2u, 1_000_000u, false)]
    public async Task Tells_of_an_outcome_for_a_delivery_of_a_detached_link(uint first, uint last, bool isLost)
    {
        var server = await new LinkServer().BeginAsync();
        var closing = await OpenAsync(server, 0, "a", "b");
        var staying = await OpenAsync(server, 1, "c");
        await DetachAsync(server, 0);

        await server.SendAsync(Frames.Disposition(first, last, InTransaction));
        if (last >= 2)
        {
            await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        }

        await server.ExpectNothingElseAsync();

        await Assert.That(string.Join(' ', server.LostSettlements)).IsEqualTo(isLost ? "AB" : "");
        await Assert.That(closing.Dispositions.Count).IsEqualTo(0);
        await Assert.That(staying.Dispositions.Count).IsEqualTo(last >= 2 ? 1 : 0);
    }

    [Test]
    public async Task Ignores_an_outcome_without_a_transaction_and_one_of_a_sender()
    {
        var server = await new LinkServer().BeginAsync();
        await OpenAsync(server, 0, "a");
        await DetachAsync(server, 0);

        await server.SendAsync(
            Frames.Disposition(0, null, Accepted),
            Frames.Encode(new AmqpDisposition { IsReceiver = false, First = 0, State = InTransaction }));
        await server.ExpectNothingElseAsync();

        await Assert.That(server.LostSettlements.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Ignores_a_delivery_that_was_settled_before_the_link_ended()
    {
        var server = await new LinkServer().BeginAsync();
        await OpenAsync(server, 0, "a", "b");
        await server.SendAsync(Frames.Disposition(0, null, InTransaction));
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await DetachAsync(server, 0);

        await server.SendAsync(Frames.Disposition(0, null, InTransaction));
        await server.ExpectNothingElseAsync();

        await Assert.That(server.LostSettlements.Count).IsEqualTo(0);
    }

    // The first outcome of the range makes the endpoint end its link. The second one then finds a link that is closed, but that the
    // read loop has not released yet.
    [Test]
    public async Task Tells_of_an_outcome_for_a_link_that_is_ending()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await OpenAsync(server, 0, "a", "b");
        feed.Disposing = () => feed.Link.Detach(error: null);

        await server.SendAsync(Frames.Disposition(0, 1, InTransaction));
        await server.Received.ReadAsync(AmqpDescriptor.Detach);
        await server.ExpectNothingElseAsync();

        await Assert.That(feed.Dispositions.Count).IsEqualTo(1);
        await Assert.That(string.Join(' ', server.LostSettlements)).IsEqualTo("AB");
    }

    [Test]
    public async Task Tells_of_an_outcome_that_the_endpoint_failed_to_handle()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await OpenAsync(server, 0, "a");
        feed.Disposing = () => throw new InvalidOperationException("Expected by the test.");

        await server.SendAsync(Frames.Disposition(0, null, InTransaction));
        await server.Received.ReadAsync(AmqpDescriptor.Detach);

        await Assert.That(string.Join(' ', server.LostSettlements)).IsEqualTo("AB");
    }

    // The outbox still sends what the link accepted before it closed.
    [Test]
    public async Task Tells_of_an_outcome_for_a_delivery_that_started_after_its_link_had_closed()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 1));
        await server.ExpectNothingElseAsync();
        lock (server.Sessions.Single().Outbox.Lock)
        {
            // The writer needs the lock to start the delivery.
            feed.Add("a");
            feed.Link.Detach(error: null);
        }

        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await server.Received.ReadAsync(AmqpDescriptor.Detach);
        await server.SendAsync(Frames.Disposition(0, null, InTransaction));
        await server.ExpectNothingElseAsync();

        await Assert.That(string.Join(' ', server.LostSettlements)).IsEqualTo("AB");
    }

    [Test]
    public async Task Tells_of_an_outcome_after_the_server_has_ended_the_session()
    {
        var server = await new LinkServer().BeginAsync();
        await OpenAsync(server, 0, "a");

        // The handle 9 is not attached. The third disposition is not valid, and is ignored like every frame after the end.
        await server.SendAsync(
            Frames.Detach(9),
            Frames.Disposition(0, null, Accepted),
            Frames.Disposition(5, null, InTransaction),
            Frames.Disposition(0, null, [0x00]),
            Frames.Disposition(0, null, InTransaction),
            Frames.End(),
            Frames.Begin());
        await server.Received.ReadAsync(AmqpDescriptor.End);
        await server.Received.ReadAsync(AmqpDescriptor.Begin);

        await Assert.That(string.Join(' ', server.LostSettlements)).IsEqualTo("AB");
    }

    [Test]
    public async Task Finds_lost_deliveries_when_the_ids_wrap_around()
    {
        var server = await new LinkServer().BeginAsync();
        await server.OpenReceiverAsync(0);
        var tracker = server.Sessions.Single().Window.Unsettled;
        lock (server.Sessions.Single().Outbox.Lock)
        {
            tracker.NoteLost(1);
            tracker.NoteLost(uint.MaxValue);
        }

        await Assert.That(tracker.IsAnyLost(uint.MaxValue, 0)).IsTrue();
        await Assert.That(tracker.IsAnyLost(1, 0)).IsTrue();
        await Assert.That(tracker.IsAnyLost(uint.MaxValue - 5, 5)).IsTrue();
        await Assert.That(tracker.IsAnyLost(uint.MaxValue - 5, 4)).IsFalse();
        await Assert.That(tracker.IsAnyLost(2, 100)).IsFalse();
        await Assert.That(tracker.IsAnyLost(2, uint.MaxValue)).IsTrue();
    }

    private static async Task<Feed> OpenAsync(LinkServer server, uint handle, params string[] texts)
    {
        var feed = await server.OpenReceiverAsync(handle);
        feed.Add(texts);
        await server.SendAsync(Frames.Credit(handle, (uint)texts.Length));
        foreach (var _ in texts)
        {
            await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        }

        return feed;
    }

    private static async Task DetachAsync(LinkServer server, uint handle)
    {
        await server.SendAsync(Frames.Detach(handle));
        await server.Received.ReadAsync(AmqpDescriptor.Detach);
    }
}
