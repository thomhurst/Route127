using Route127.Testing;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>Links on which the client receives: transfers, credit and drain.</summary>
/// <remarks>
/// In the comments, Qpid is https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/link/FlowTest.java
/// , AMQPNetLite is https://github.com/Azure/amqpnetlite/blob/ce7890743859d5d6a414ef83fe3979014ccb7737/test/Common/ProtocolTests.cs
/// and Azure AMQP is https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/test/TestCases/AmqpLinkTests.cs
/// </remarks>
public class OutgoingLinkTests
{
    [Test]
    public async Task Sends_nothing_without_credit_and_never_more_than_it()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(2);
        feed.Add("a", "b", "c");
        await server.ExpectNothingElseAsync();

        await server.SendAsync(Frames.Credit(2, 2));

        var first = (await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer();
        var second = (await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer();
        await server.ExpectNothingElseAsync();
        await Assert.That((first.Handle, first.DeliveryId, first.Tag, first.MessageFormat, first.Settled, first.More)).IsEqualTo((2u, 0u, "a", 0u, false, false));
        await Assert.That((second.DeliveryId, second.Tag)).IsEqualTo((1u, "b"));

        // The client has not counted the second delivery yet, so only one credit is new.
        await server.SendAsync(Frames.Credit(2, 2, deliveryCount: 1));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Tag).IsEqualTo("c");
        await Assert.That(feed.Flows[^1]).IsEqualTo(new RecordedFlow(1, false));
    }

    [Test]
    public async Task Sends_settled_when_the_client_asks_for_it()
    {
        var server = await new LinkServer().BeginAsync();
        await server.SendAsync(
            Frames.Encode(new AmqpAttach { Name = "n"u8, IsReceiver = true, SenderSettleMode = AmqpSenderSettleMode.Settled }),
            Frames.Credit(0, 5));
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await server.ExpectNothingElseAsync();
        var feed = server.Feeds.Single();

        feed.Add("a");

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Settled).IsTrue();
        await server.SendAsync(Frames.Disposition(0, null, AmqpAccepted.Encoded.ToArray()));
        await server.ExpectNothingElseAsync();
        await Assert.That(feed.Dispositions.Count).IsEqualTo(0);
    }

    // Python takes an id on a later frame for a new delivery:
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/receiver.py#L130-L138
    [Test]
    public async Task Splits_a_delivery_and_continues_when_the_window_opens()
    {
        var server = await new LinkServer().BeginAsync(open: Frames.Open(maxFrameSize: 512));
        var feed = await server.OpenReceiverAsync(0);
        var payload = Enumerable.Range(0, 1000).Select(i => (byte)i).ToArray();
        await server.SendAsync(Frames.Credit(0, 5, incomingWindow: 1));

        feed.Add("t", payload);
        var frames = new List<TransferFields> { (await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer() };
        await server.SendAsync(Frames.Credit(0, 5, nextIncomingId: 2, incomingWindow: 10));
        while (frames[^1].More)
        {
            var frame = await server.Received.ReadAsync(AmqpDescriptor.Transfer);
            await Assert.That(frame.Size).IsLessThanOrEqualTo(512);
            frames.Add(frame.Transfer());
        }

        await Assert.That((frames[0].DeliveryId, frames[0].Tag, frames[0].MessageFormat)).IsEqualTo((0u, "t", 0u));
        await Assert.That(frames.Skip(1).All(frame => frame is { DeliveryId: null, Tag: null, MessageFormat: null, Settled: false })).IsTrue();
        await Assert.That(frames.SelectMany(frame => frame.Payload).SequenceEqual(payload)).IsTrue();
    }

    [Test]
    public async Task Ids_have_no_gaps_across_the_links_of_a_session()
    {
        var server = await new LinkServer().BeginAsync();
        var feeds = new[] { await server.OpenReceiverAsync(0), await server.OpenReceiverAsync(1) };
        await server.SendAsync(Frames.Credit(0, 100), Frames.Credit(1, 100));

        await Eventually.IsTrueAsync(() => feeds.All(feed => feed.Flows.Count == 1));
        await Task.WhenAll(feeds.Select(feed => Task.Run(() => feed.Add([.. Enumerable.Range(0, 100).Select(i => $"{i}")]))));

        for (var id = 0u; id < 200; id++)
        {
            await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().DeliveryId).IsEqualTo(id);
        }
    }

    // Same scenario as linkEchoFlow in Qpid#L114.
    [Test]
    public async Task Answers_an_echo_request_with_the_state_of_the_link()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(3);
        feed.Add("a");

        await server.SendAsync(Frames.Credit(3, 5, echo: true));

        // The answer can pass the transfer. It is right for its own position in both cases.
        var frames = new[] { await server.Received.ReadAsync(), await server.Received.ReadAsync() };
        var flow = frames.Single(frame => frame.Code == AmqpDescriptor.Flow);
        var sent = frames[0] == flow ? 0u : 1u;
        await Assert.That((flow.Flow().Handle, flow.Flow().DeliveryCount, flow.Flow().LinkCredit, flow.Flow().Drain, flow.Flow().Echo))
            .IsEqualTo((3u, sent, 5 - sent, false, false));
        await Assert.That(AmqpFlow.Decode(flow.Body).Properties.Length).IsEqualTo(0);
    }

    // Same scenario as stoppingALink in Qpid#L460, and ReceiverLinkCreditReduceTest in AMQPNetLite#L2099.
    [Test]
    public async Task A_client_can_take_its_credit_back()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);

        await server.SendAsync(Frames.Credit(0, 10), Frames.Credit(0, 0, echo: true));
        var flow = (await server.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
        feed.Add("a");

        await server.ExpectNothingElseAsync();
        await Assert.That((flow.DeliveryCount, flow.LinkCredit)).IsEqualTo((0u, 0u));
        await Assert.That(feed.Flows[^1].Credit).IsEqualTo(0u);
    }

    // Same scenario as FlowDeliveryCountTest in AMQPNetLite#L270.
    [Test]
    public async Task A_missing_delivery_count_means_the_initial_one()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        feed.Add("a", "b", "c", "d");

        await server.SendAsync(Frames.Credit(0, 1, deliveryCount: null));
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await server.SendAsync(Frames.Credit(0, 3, deliveryCount: null));

        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await server.ExpectNothingElseAsync();
    }

    // Same scenario as AmqpLinkCreditMaxValueTest in Azure AMQP#L1036, and AmqpSequenceNumberWrapAroundTest in #L501: a drain with
    // the largest credit moves the delivery count to the end of its range.
    [Test]
    public async Task Works_with_the_largest_credit_and_when_the_count_wraps_around()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, uint.MaxValue));
        await server.ExpectNothingElseAsync();
        feed.Add("a");
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Assert.That(feed.Flows[0].Credit).IsEqualTo(uint.MaxValue);

        await server.SendAsync(Frames.Credit(0, uint.MaxValue - 3, deliveryCount: 1, drain: true));
        var drained = (await server.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
        await Assert.That((drained.DeliveryCount, drained.LinkCredit)).IsEqualTo((uint.MaxValue - 2, 0u));
        feed.Add("b", "c", "d", "e", "f");
        await server.SendAsync(Frames.Credit(0, 5, deliveryCount: uint.MaxValue - 2));
        for (var i = 0; i < 5; i++)
        {
            await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        }

        // The count is now 2, after passing zero.
        feed.Add("g", "h");
        await server.SendAsync(Frames.Credit(0, 1, deliveryCount: 2));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Tag).IsEqualTo("g");
        await server.ExpectNothingElseAsync();
    }

    // Same scenario as drainEmptyQueue in Qpid#L182, and AmqpLinkDrainTest in Azure AMQP#L679.
    [Test]
    [Arguments(7u)]
    [Arguments(0u)]
    public async Task Answers_a_drain_request_also_without_messages_or_credit(uint credit)
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(1);

        await server.SendAsync(Frames.Credit(1, credit, drain: true));

        var flow = (await server.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
        await Assert.That((flow.Handle, flow.DeliveryCount, flow.LinkCredit, flow.Drain, flow.Echo)).IsEqualTo((1u, credit, 0u, true, false));
        await Assert.That(feed.Flows.Single()).IsEqualTo(new RecordedFlow(credit, true));

        // The credit is gone.
        feed.Add("a");
        await server.ExpectNothingElseAsync();
    }

    // Same scenario as drain in Qpid#L548, with a delivery that waits for the session window.
    [Test]
    public async Task A_drain_answer_follows_the_deliveries_before_it()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);

        // The large one needs three frames. It comes last, because the window could be used up before a delivery behind it is
        // accepted.
        feed.Add("small", [1]);
        feed.Add("large", new byte[150_000]);

        await server.SendAsync(Frames.Credit(0, 10, drain: true, incomingWindow: 2));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Tag).IsEqualTo("small");
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Tag).IsEqualTo("large");
        await server.SendAsync(Frames.Flow(nextIncomingId: 3, incomingWindow: 100));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().More).IsTrue();
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().More).IsFalse();
        var flow = (await server.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
        await Assert.That((flow.DeliveryCount, flow.LinkCredit, flow.Drain)).IsEqualTo((10u, 0u, true));
    }

    [Test]
    public async Task New_credit_directly_after_a_drain_works()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);

        // Both in one write. The second flow already counts what the drain gives up, as after the answer.
        await server.SendAsync(Frames.Credit(0, 5, drain: true), Frames.Credit(0, 2, deliveryCount: 5));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Flow)).Flow().DeliveryCount).IsEqualTo(5u);
        feed.Add("a", "b", "c");

        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await server.ExpectNothingElseAsync();
        await Assert.That(string.Join(' ', feed.Flows.Select(item => $"{item.Credit} {item.Drain}"))).IsEqualTo("5 True 2 False");
    }

    [Test]
    public async Task Tells_the_endpoint_when_a_refused_delivery_can_be_sent()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 10, incomingWindow: 0), Frames.Flow(echo: true, incomingWindow: 0));
        await server.Received.ReadAsync(AmqpDescriptor.Flow);
        feed.Add("a");

        await server.SendAsync(Frames.Flow(incomingWindow: 10));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Tag).IsEqualTo("a");
        await Assert.That(feed.WritableCalls).IsEqualTo(1);
    }

    [Test]
    public async Task Detaches_a_client_that_sends_on_a_link_on_which_it_receives()
    {
        var server = await new LinkServer().BeginAsync();
        await server.OpenReceiverAsync(0);

        await server.SendAsync(Frames.Transfer(0));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:not-allowed");
    }
}
