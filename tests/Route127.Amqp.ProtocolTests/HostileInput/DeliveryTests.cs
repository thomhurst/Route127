using Route127.Tests.Shared.Fuzzing;

namespace Route127.Amqp.ProtocolTests.HostileInput;

/// <summary>Clients that misuse credit, dispositions and long deliveries, or do not read.</summary>
public class DeliveryTests
{
    // The time of one disposition depends on the machine, so this is 100 of them within 5 seconds of processor time. Code that
    // visits every id needs minutes for them. The engine works on other threads, so this counts the whole process.
    [Test]
    [NotInParallel]
    public async Task The_largest_disposition_range_costs_nothing()
    {
        var node = new TestNode();
        node.Put("a", "b", "c");
        var session = await HostileSession.StartAsync(node);
        await session.Client.BeginAsync();
        await session.Client.AttachReceiverAsync();
        await session.Client.SendAsync(Frames.LinkFlow(0, credit: 3));
        for (var i = 0; i < 3; i++)
        {
            await session.Client.ExpectAsync<Transfer>();
        }

        var start = ProcessorTime.OfProcess;
        await session.Client.SendAsync(
            [.. Enumerable.Repeat(Frames.Disposition(0, uint.MaxValue, AmqpAccepted.Encoded, settled: true), 100)]);

        await session.Client.ExpectNothingElseAsync();
        await Assert.That(ProcessorTime.OfProcess - start).IsLessThan(TimeSpan.FromSeconds(5));
        await Assert.That(string.Join(' ', node.Outcomes.Select(outcome => outcome.DeliveryId))).IsEqualTo("0 1 2");
        await session.EndAsync();
    }

    [Test]
    [NotInParallel]
    public async Task The_largest_credit_reserves_no_memory()
    {
        var node = new TestNode();
        node.Put("a");
        var session = await HostileSession.StartAsync(node);
        await session.Client.BeginAsync();
        await session.Client.AttachReceiverAsync();
        var before = GC.GetTotalAllocatedBytes(precise: true);

        await session.Client.SendAsync(Frames.LinkFlow(0, credit: uint.MaxValue, incomingWindow: uint.MaxValue, echo: true));

        await session.Client.SkipToAsync<Transfer>();
        await session.Client.SendAsync(Frames.SessionFlow(echo: true, incomingWindow: uint.MaxValue));
        await session.Client.SkipToAsync<Flow>();
        await Assert.That(GC.GetTotalAllocatedBytes(precise: true) - before).IsLessThan(1_000_000);
        await session.EndAsync();
    }

    // TestReceiveInvalidMultiFrameMessage in https://github.com/Azure/go-amqp/blob/99c560aeb8f6de0796d00a32490ee551bee22dfd/receiver_test.go#L1005
    // and MessageSizeLimitIncludesAllPendingTransfers in
    // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/test/Test.Microsoft.Amqp/TestCases/ReceivingAmqpLinkBufferTests.cs#L174
    // are similar. The outcome is provisional.
    [Test]
    [NotInParallel]
    [Category("Unconfirmed")]
    public async Task Discards_a_delivery_that_does_not_end()
    {
        var session = await HostileSession.StartAsync();
        await session.Client.BeginAsync();
        await session.Client.AttachSenderAsync();
        var frame = Frames.Transfer(0, 0, "t", new byte[200_000], more: true);
        var before = GC.GetTotalMemory(forceFullCollection: true);

        // 20 MB, for a link that accepts messages of 1 MB.
        for (var i = 0; i < 100; i++)
        {
            await session.Client.SendRawAsync(frame);
        }

        await session.Client.ExpectNothingElseAsync();
        await Assert.That(GC.GetTotalMemory(forceFullCollection: true) - before).IsLessThan(6_000_000);
        await session.ExpectHealthyAsync();

        await session.Client.SendAsync(Frames.Transfer(0, 0, "t", []), Frames.Transfer(0, 1, "u", Frames.Message("next")));
        await Assert.That((await session.Client.ExpectAsync<Disposition>()).Error?.Condition).IsEqualTo("amqp:link:message-size-exceeded");
        await Assert.That((await session.Client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await session.EndAsync();
    }

    // Together they stay below the limit of the connection for partial messages, which PartialMessageMemoryTests covers.
    [Test]
    [NotInParallel]
    public async Task A_hundred_links_can_each_have_a_partial_delivery()
    {
        var session = await HostileSession.StartAsync();
        await session.Client.BeginAsync();
        for (var handle = 0u; handle < 100; handle++)
        {
            await session.Client.AttachSenderAsync(handle);
        }

        var message = Frames.Message(new byte[20_000]);
        var before = GC.GetTotalMemory(forceFullCollection: true);
        for (var handle = 0u; handle < 100; handle++)
        {
            await session.Client.SendAsync(Frames.Transfer(handle, handle, "t", message.AsSpan(0, 10_000), more: true));
        }

        await session.Client.ExpectNothingElseAsync();
        await Assert.That(GC.GetTotalMemory(forceFullCollection: true) - before).IsLessThan(10_000_000);
        await session.ExpectHealthyAsync();

        await session.Client.SendAsync(
            [.. Enumerable.Range(0, 100).Select(handle => Frames.Transfer((uint)handle, null, null, message.AsSpan(10_000)))]);
        for (var next = 0u; next < 100;)
        {
            var disposition = await session.Client.ExpectAsync<Disposition>();
            await Assert.That((disposition.First, disposition.State)).IsEqualTo((next, AmqpDescriptor.Accepted));
            next = disposition.Last + 1;
        }

        await session.EndAsync();
    }

    // The outbox holds 256 KB or 1,000 deliveries. The transport and the writer hold some more. Both limits are far below what is there.
    [Test]
    [Arguments(1_000, 5_000, 600)]
    [Arguments(1, 20_000, 5_000)]
    public async Task Stops_sending_to_a_client_that_does_not_read(int size, int count, int limit)
    {
        var node = new TestNode();
        for (var i = 0; i < count; i++)
        {
            node.Put(Frames.Message(new byte[size]));
        }

        var session = await HostileSession.StartAsync(node);
        await session.Client.BeginAsync();
        await session.Client.AttachReceiverAsync();
        await node.WaitForAttachesAsync(2);

        // The server handles the frames in order. When it has seen the second link, it has sent all that it wants to send.
        await session.Client.SendAsync(
            Frames.LinkFlow(0, credit: uint.MaxValue, incomingWindow: uint.MaxValue), Frames.AttachReceiver(1));
        await node.WaitForAttachesAsync(1);

        await Assert.That(node.Sent).IsBetween(1, limit);
        await session.ExpectHealthyAsync();
        await Assert.That(node.Sent).IsLessThan(limit);

        // Nothing is lost when the client reads after all.
        for (var received = 0; received < count; received++)
        {
            await Assert.That((await session.Client.SkipToAsync<Transfer>()).DeliveryId).IsEqualTo((uint)received);
            await Assert.That(node.Sent - received).IsLessThan(limit);
        }

        await session.EndAsync();
    }
}
