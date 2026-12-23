using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>What clients say about the messages that they receive, and our replies.</summary>
public class DispositionTests
{
    private const string Accepted = "00532445";
    private const string Released = "00532645";

    private static readonly byte[] AcceptedState = Convert.FromHexString(Accepted);

    [Test]
    public async Task An_unsettled_disposition_gets_exactly_one_settled_reply()
    {
        var (server, feed) = await SendAsync("a", "b");

        await server.SendAsync(Frames.Disposition(1, null, AcceptedState));

        var reply = (await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition();
        await Assert.That(reply).IsEqualTo(new DispositionFields(false, 1, 1, true, Accepted));
        await Assert.That((feed.Dispositions.Single().DeliveryId, Encoding.ASCII.GetString(feed.Dispositions.Single().DeliveryTag))).IsEqualTo((1u, "b"));

        // The delivery is settled now, for both sides.
        feed.Link.Settle(1, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        await server.SendAsync(Frames.Disposition(1, null, AcceptedState));
        await server.ExpectNothingElseAsync();
        await Assert.That(feed.Dispositions.Count).IsEqualTo(1);
    }

    // With its network trace on, the Python SDK fails when a field is left out.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/session.py#L350
    [Test]
    public async Task A_disposition_has_all_its_fields()
    {
        var (server, _) = await SendAsync("a");

        await server.SendAsync(Frames.Disposition(0, null, AcceptedState));

        var frame = await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        // A list of 10 bytes with 6 fields: role, first, last, settled, state and batchable.
        await Assert.That(Convert.ToHexString(frame.Body)).IsEqualTo($"005315C00A0642434341{Accepted}42");
    }

    [Test]
    public async Task An_outcome_reaches_the_endpoint_once_while_it_has_not_settled()
    {
        var (server, feed) = await SendAsync("a", "b", "c");
        feed.SettlesAtOnce = false;

        // A repeated disposition, one that overlaps, a different outcome and a range that is larger than the tracker.
        await server.SendAsync(
            Frames.Disposition(0, 1, AcceptedState),
            Frames.Disposition(0, 1, AcceptedState),
            Frames.Disposition(1, 2, AcceptedState),
            Frames.Disposition(0, null, Convert.FromHexString(Released)),
            Frames.Disposition(0, uint.MaxValue, AcceptedState));
        await server.ExpectNothingElseAsync();
        await Assert.That(string.Join(' ', feed.Dispositions.Select(item => $"{item.DeliveryId}:{item.Outcome.Kind}"))).IsEqualTo("0:Accepted 1:Accepted 2:Accepted");

        // The endpoint can still settle, and the client gets its reply.
        feed.Link.Settle(0, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        var reply = (await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition();
        await Assert.That(reply).IsEqualTo(new DispositionFields(false, 0, 0, true, Accepted));
    }

    [Test]
    public async Task A_client_can_settle_after_its_outcome_without_a_second_call()
    {
        var (server, feed) = await SendAsync("a");
        feed.SettlesAtOnce = false;

        await server.SendAsync(Frames.Disposition(0, null, AcceptedState), Frames.Disposition(0, null, AcceptedState, settled: true));
        await server.ExpectNothingElseAsync();
        await Assert.That(feed.Dispositions.Count).IsEqualTo(1);

        // The client has forgotten the delivery, so it gets no reply.
        feed.Link.Settle(0, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        await server.ExpectNothingElseAsync();
    }

    // Python up to 7.14.3 settles first and expects no reply.
    [Test]
    public async Task A_settled_disposition_reaches_the_endpoint_and_gets_no_reply()
    {
        var (server, feed) = await SendAsync("a", "b");

        await server.SendAsync(Frames.Disposition(0, null, AcceptedState, settled: true), Frames.Disposition(1, null, state: null, settled: true));

        await server.ExpectNothingElseAsync();
        await Assert.That(string.Join(' ', feed.Dispositions.Select(item => $"{item.DeliveryId}:{item.Outcome.Kind}"))).IsEqualTo("0:Accepted 1:None");
    }

    [Test]
    public async Task A_disposition_without_an_outcome_changes_nothing()
    {
        var (server, feed) = await SendAsync("a");

        // No state, and the state received(0, 0).
        await server.SendAsync(Frames.Disposition(0, null, null), Frames.Disposition(0, null, [0x00, 0x53, 0x23, 0xc0, 0x03, 0x02, 0x43, 0x44]));
        await server.ExpectNothingElseAsync();
        await Assert.That(feed.Dispositions.Count).IsEqualTo(0);

        await server.SendAsync(Frames.Disposition(0, null, AcceptedState));
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);
    }

    [Test]
    public async Task The_largest_range_settles_only_what_is_tracked_and_in_order()
    {
        var (server, feed) = await SendAsync([.. Enumerable.Range(0, 50).Select(i => $"{i}")]);
        await server.SendAsync(Frames.Disposition(10, null, AcceptedState, settled: true));

        // A loop over the ids of these ranges would take hours, and the wait for the answer would fail.
        await server.SendAsync([.. Enumerable.Repeat(Frames.Disposition(0, uint.MaxValue, AcceptedState, settled: true), 100)]);

        await server.ExpectNothingElseAsync();
        await Assert.That(feed.Dispositions.Select(item => item.DeliveryId).SequenceEqual([10u, .. Enumerable.Range(0, 50).Where(i => i != 10).Select(i => (uint)i)])).IsTrue();
    }

    [Test]
    [Arguments(0u, 1u)]
    [Arguments(0u, 100u)]
    public async Task A_range_reaches_the_endpoints_of_all_links(uint first, uint last)
    {
        var server = await new LinkServer().BeginAsync();
        var feeds = new[] { await server.OpenReceiverAsync(0), await server.OpenReceiverAsync(1) };
        for (var handle = 0u; handle < 2; handle++)
        {
            await server.SendAsync(Frames.Credit(handle, 5));
            feeds[handle].Add($"{handle}");
            await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        }

        await server.SendAsync(Frames.Disposition(first, last, Convert.FromHexString(Released)), Frames.Flow(echo: true));

        await server.ReadUntilFlowAsync();
        await Assert.That(string.Join(' ', feeds.Select(feed => $"{feed.Dispositions.Single().DeliveryId}:{feed.Dispositions.Single().Outcome.Kind}")))
            .IsEqualTo("0:Released 1:Released");
    }

    public static IEnumerable<Func<(string State, RecordedOutcome Outcome)>> Outcomes() =>
    [
        () => ("0053244500", null!),
        () => ("00532445", new(OutcomeKind.Accepted, false, null, [], [])),

        // rejected(error("a:b", "text", {"k": 1}))
        () => ("005325C01A0100531DC01403A303613A62A10474657874C10602A3016B5401", new(OutcomeKind.Rejected, false, new AmqpErrorInfo("a:b", "text"), [0xc1, 0x06, 0x02, 0xa3, 0x01, 0x6b, 0x54, 0x01], [])),
        () => ("00532545", new(OutcomeKind.Rejected, false, null, [], [])),

        // modified(null, true, {"k": 1})
        () => ("005327C00B034041C10602A3016B5401", new(OutcomeKind.Modified, true, null, [0xc1, 0x06, 0x02, 0xa3, 0x01, 0x6b, 0x54, 0x01], [])),

        // transactional-state(0x07, accepted), and without an outcome
        () => ("005334C00802A0010700532445", new(OutcomeKind.Accepted, false, null, [], [7])),
        () => ("005334C00401A00107", new(OutcomeKind.None, false, null, [], [7])),
    ];

    [Test]
    [MethodDataSource(nameof(Outcomes))]
    public async Task Decodes_and_encodes_every_outcome(string state, RecordedOutcome? outcome)
    {
        var (server, feed) = await SendAsync("a");
        feed.SettlesAtOnce = false;

        await server.SendAsync(Frames.Disposition(0, null, Convert.FromHexString(state)));
        if (outcome is null)
        {
            await server.Connection.ExpectCloseAsync("amqp:decode-error");
            return;
        }

        await server.ExpectNothingElseAsync();
        var received = feed.Dispositions.Single().Outcome;
        await Assert.That(Describe(received)).IsEqualTo(Describe(outcome));

        feed.Link.Settle(0, new DeliveryOutcome
        {
            Kind = received.Kind,
            Error = received.Error,
            UndeliverableHere = received.UndeliverableHere,
            EncodedInfo = received.EncodedInfo,
            TransactionId = received.TransactionId,
        });
        var reply = await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await server.ExpectNothingElseAsync();
        await Assert.That(reply.Disposition().Settled).IsTrue();

        // The bytes can differ, but not the meaning. Send them back to compare.
        var (again, second) = await SendAsync("a");
        second.SettlesAtOnce = false;
        await again.SendAsync(Frames.Disposition(0, null, Convert.FromHexString(reply.Disposition().State)));
        await again.ExpectNothingElseAsync();
        await Assert.That(Describe(second.Dispositions.Single().Outcome)).IsEqualTo(Describe(outcome));

        static string Describe(RecordedOutcome value) =>
            $"{value.Kind} {value.UndeliverableHere} {value.Error} {Convert.ToHexString(value.EncodedInfo)} {Convert.ToHexString(value.TransactionId)}";
    }

    [Test]
    public async Task Sends_a_declared_outcome_and_shortens_an_error_that_does_not_fit()
    {
        var server = await new LinkServer { AcceptsAtOnce = false }.BeginAsync(open: Frames.Open(maxFrameSize: 512));
        var inbox = await server.OpenSenderAsync(0);
        await server.SendAsync(Frames.Transfer(0, 0, "a", [1]), Frames.Transfer(0, 1, "b", [1]));
        await Eventually.IsTrueAsync(() => inbox.Messages.Count == 2);

        inbox.Link.Settle(0, new DeliveryOutcome { Kind = OutcomeKind.Declared, TransactionId = [1, 2] });
        inbox.Link.Settle(1, new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = new AmqpErrorInfo("a:b", new string('d', 1000)) });

        var declared = await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        var rejected = await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That(Convert.ToHexString(AmqpDeclared.Decode(AmqpDisposition.Decode(declared.Body).State).TransactionId)).IsEqualTo("0102");
        await Assert.That(DescribeError(rejected.Body)).IsEqualTo(("a:b", false));

        static (string Condition, bool HasDescription) DescribeError(byte[] body)
        {
            var error = AmqpError.Decode(AmqpRejected.Decode(AmqpDisposition.Decode(body).State).Error);
            return (Encoding.ASCII.GetString(error.Condition), error.Description.HasValue);
        }
    }

    [Test]
    public async Task Does_nothing_for_a_link_that_has_ended()
    {
        var (server, feed) = await SendAsync("a", "b");
        feed.SettlesAtOnce = false;
        await server.SendAsync(Frames.Disposition(0, null, AcceptedState), Frames.Detach(0));
        await server.Received.ReadAsync(AmqpDescriptor.Detach);

        feed.Link.Settle(0, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        await server.SendAsync(Frames.Disposition(0, 10, AcceptedState));

        await server.ExpectNothingElseAsync();
        await Assert.That(feed.Dispositions.Count).IsEqualTo(1);
    }

    [Test]
    public async Task A_client_can_settle_its_own_message_first()
    {
        var server = await new LinkServer { AcceptsAtOnce = false }.BeginAsync();
        var inbox = await server.OpenSenderAsync(0);

        await server.SendAsync(Frames.Transfer(0, 0, "a", [1]), Frames.Transfer(0, 1, "b", [1]), Frames.Disposition(0, null, null, settled: true, isReceiver: false));
        await server.ExpectNothingElseAsync();
        inbox.Link.Settle(0, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        inbox.Link.Settle(1, new DeliveryOutcome { Kind = OutcomeKind.Accepted });

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition().First).IsEqualTo(1u);
        await server.ExpectNothingElseAsync();
    }

    // The same rule as Microsoft's library:
    // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/AmqpSession.cs#L1021-L1028
    [Test]
    public async Task Merges_only_waiting_replies_that_are_equal_and_contiguous()
    {
        // The writer is not running, so everything waits.
        var pipe = new System.IO.Pipelines.Pipe();
        var outbox = new ConnectionOutbox(TimeProvider.System, new FakeMemoryBudget(), () => { }, NullLogger.Instance, "c1");
        var session = new SessionWindow(channel: 0, nextIncomingId: 0, remoteIncomingWindow: 10, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())));
        var other = new SessionWindow(channel: 1, nextIncomingId: 0, remoteIncomingWindow: 10, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())));
        Settle(session, false, 1, OutcomeKind.Accepted);
        Settle(session, false, 2, OutcomeKind.Accepted);
        Settle(session, false, 3, OutcomeKind.Accepted);
        Settle(session, false, 5, OutcomeKind.Accepted);
        Settle(session, true, 6, OutcomeKind.Accepted);
        Settle(other, true, 7, OutcomeKind.Accepted);
        Settle(session, true, 8, OutcomeKind.Released);
        Settle(session, true, 9, OutcomeKind.Released);
        Settle(session, true, 10, OutcomeKind.Modified);
        Settle(session, true, 11, OutcomeKind.Modified);
        Settle(session, true, uint.MaxValue, OutcomeKind.Accepted);
        Settle(session, true, 0, OutcomeKind.Accepted);
        outbox.SendFlow(session, link: null);
        Settle(session, true, 1, OutcomeKind.Accepted);
        outbox.SendDisposition(session, true, 2, new DeliveryOutcome { Kind = OutcomeKind.Accepted, TransactionId = [1] });
        Settle(session, true, 3, OutcomeKind.Accepted);

        var writer = outbox.RunWriterAsync(pipe.Writer);
        var received = new FrameStream(pipe.Reader);
        var frames = new List<string>();
        for (var i = 0; i < 13; i++)
        {
            var frame = await received.ReadAsync();
            frames.Add(frame.Code == AmqpDescriptor.Flow ? "flow" : $"{frame.Channel}/{frame.Disposition().First}-{frame.Disposition().Last}");
        }

        // The writer has taken 3, so 4 starts a new frame.
        Settle(session, true, 4, OutcomeKind.Accepted);
        frames.Add($"{(await received.ReadAsync(AmqpDescriptor.Disposition)).Disposition().First}");
        outbox.Complete();
        await writer.WaitAsync(TestWait.Limit);

        await Assert.That(string.Join(' ', frames)).IsEqualTo(
            "0/1-3 0/5-5 0/6-6 1/7-7 0/8-9 0/10-10 0/11-11 0/4294967295-4294967295 0/0-0 flow 0/1-1 0/2-2 0/3-3 4");

        void Settle(SessionWindow window, bool isReceiver, uint id, OutcomeKind kind) =>
            outbox.SendDisposition(window, isReceiver, id, new DeliveryOutcome { Kind = kind });
    }

    // A client that gets "accepted" for its declare has no transaction id. A comment on this issue suspects that other servers do that:
    // https://github.com/Azure/azure-amqp/issues/262
    [Test]
    public async Task A_declare_between_two_accepted_messages_gets_its_own_declared_reply()
    {
        // The writer is not running, so all replies wait and could be merged.
        var pipe = new System.IO.Pipelines.Pipe();
        var outbox = new ConnectionOutbox(TimeProvider.System, new FakeMemoryBudget(), () => { }, NullLogger.Instance, "c1");
        var session = new SessionWindow(channel: 0, nextIncomingId: 0, remoteIncomingWindow: 10, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())));
        outbox.SendDisposition(session, true, 1, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        outbox.SendDisposition(session, true, 2, new DeliveryOutcome { Kind = OutcomeKind.Declared, TransactionId = [7] });
        outbox.SendDisposition(session, true, 3, new DeliveryOutcome { Kind = OutcomeKind.Accepted });

        var writer = outbox.RunWriterAsync(pipe.Writer);
        var received = new FrameStream(pipe.Reader);
        var first = (await received.ReadAsync(AmqpDescriptor.Disposition)).Disposition();
        var declared = await received.ReadAsync(AmqpDescriptor.Disposition);
        var last = (await received.ReadAsync(AmqpDescriptor.Disposition)).Disposition();
        outbox.Complete();
        await writer.WaitAsync(TestWait.Limit);

        await Assert.That(first).IsEqualTo(new DispositionFields(true, 1, 1, true, Accepted));
        await Assert.That((declared.Disposition().First, declared.Disposition().Last, declared.Disposition().Settled)).IsEqualTo((2u, 2u, true));
        await Assert.That(Convert.ToHexString(AmqpDeclared.Decode(AmqpDisposition.Decode(declared.Body).State).TransactionId)).IsEqualTo("07");
        await Assert.That(last).IsEqualTo(new DispositionFields(true, 3, 3, true, Accepted));
    }

    // Opens a link and receives a message for each text.
    private static async Task<(LinkServer Server, Feed Feed)> SendAsync(params string[] texts)
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 1000));
        feed.Add(texts);
        foreach (var _ in texts)
        {
            await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        }

        return (server, feed);
    }
}
