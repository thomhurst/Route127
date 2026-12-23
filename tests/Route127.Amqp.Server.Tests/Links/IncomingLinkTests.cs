using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.Logging;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>Links on which the client sends: reassembly, limits, credit and our answers.</summary>
/// <remarks>
/// In the comments, Qpid is https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0
/// and Go is https://github.com/Azure/go-amqp/blob/99c560aeb8f6de0796d00a32490ee551bee22dfd
/// </remarks>
public class IncomingLinkTests
{
    private const string Accepted = "00532445";
    private const string Released = "00532645";

    // Same scenario as transferUnsettled in Qpid/messaging/TransferTest.java#L203.
    [Test]
    public async Task Passes_a_message_and_answers_with_a_settled_outcome()
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(3);

        // An empty tag is valid: .NET uses it for requests.
        await server.SendAsync(Frames.Transfer(3, 9, "", "hello"u8.ToArray(), format: 0x80013700));

        var answer = (await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition();
        await Assert.That(answer).IsEqualTo(new DispositionFields(true, 9, 9, true, Accepted));
        var message = inbox.Messages.Single();
        await Assert.That((message.DeliveryId, message.MessageFormat, message.Settled, message.DeliveryTag.Length, message.TransactionId.Length))
            .IsEqualTo((9u, 0x80013700u, false, 0, 0));
        await Assert.That(inbox.Texts).IsEqualTo("hello");
    }

    // Python senders ask for this mode and ignore every answer that is not settled:
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/sender.py#L120-L122
    [Test]
    public async Task Settles_at_once_also_when_the_client_wants_to_settle_second()
    {
        var server = await new LinkServer { Credit = 0 }.BeginAsync();
        await server.SendAsync(
            Frames.Encode(new AmqpAttach { Name = "n"u8, ReceiverSettleMode = AmqpReceiverSettleMode.Second, InitialDeliveryCount = 0 }),
            Frames.Transfer(0, 0, "t", [1]));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Attach)).Attach().ReceiverSettleMode).IsEqualTo((byte)1);
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition().Settled).IsTrue();
    }

    // Same scenario as multiTransferMessage and multiTransferMessageOmittingOptionalTagAndID in Qpid/messaging/MultiTransferTest.java#L68
    // and #L161.
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Joins_the_frames_of_a_delivery(bool repeatsFields)
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(0);

        await server.SendAsync(
            Frames.Transfer(0, 5, "t", "ab"u8.ToArray(), more: true, format: 7),
            Frames.Transfer(0, repeatsFields ? 5u : null, repeatsFields ? "t" : null, "cd"u8.ToArray(), more: true, format: repeatsFields ? 7u : null),
            Frames.Transfer(0, null, null, []));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition().First).IsEqualTo(5u);
        await Assert.That((inbox.Texts, inbox.Messages[0].MessageFormat, Encoding.ASCII.GetString(inbox.Messages[0].DeliveryTag))).IsEqualTo(("abcd", 7u, "t"));
    }

    // Same scenario as multiTransferInterleaved in Qpid/messaging/MultiTransferTest.java#L262.
    [Test]
    public async Task Keeps_interleaved_deliveries_of_two_links_apart()
    {
        var server = await new LinkServer().BeginAsync();
        var first = await server.OpenSenderAsync(0);
        var second = await server.OpenSenderAsync(1);

        await server.SendAsync(
            Frames.Transfer(0, 0, "a", "a1"u8.ToArray(), more: true),
            Frames.Transfer(1, 1, "b", "b1"u8.ToArray(), more: true),
            Frames.Transfer(0, 0, "a", "a2"u8.ToArray()),
            Frames.Transfer(1, 1, "b", "b2"u8.ToArray()),
            Frames.Flow(echo: true));

        await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That(await server.ReadUntilFlowAsync()).DoesNotContain(AmqpDescriptor.Detach);
        await Assert.That((first.Texts, second.Texts)).IsEqualTo(("a1a2", "b1b2"));
    }

    public static IEnumerable<Func<(string Name, byte[] Second)>> IllegalFrames() =>
    [
        // Same scenario as illegallyInterleavedMultiTransferOnSingleLink in Qpid/messaging/MultiTransferTest.java#L367.
        () => ("another id", Frames.Transfer(0, 1, "b", [2], more: true)),
        () => ("another tag", Frames.Transfer(0, 0, "b", [2])),
        () => ("another format", Frames.Transfer(0, 0, "a", [2], format: 1)),
    ];

    [Test]
    [MethodDataSource(nameof(IllegalFrames))]
    public async Task Detaches_when_a_delivery_starts_before_the_last_one_is_complete(string name, byte[] second)
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(0);

        await server.SendAsync(Frames.Transfer(0, 0, "a", [1], more: true), second, Frames.Transfer(0, 0, "a", [3]));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:not-allowed").Because(name);
        await server.ExpectNothingElseAsync();
        await Assert.That((inbox.Messages.Count, inbox.DetachedCalls)).IsEqualTo((0, 1));
    }

    public static IEnumerable<Func<(string Name, byte[] Frame)>> IncompleteFirstFrames() =>
    [
        // Same scenario as transferDeliveryIdUnspecified in Qpid/messaging/TransferTest.java#L138.
        () => ("no id", Frames.Transfer(0, null, "t", [1])),
        () => ("no tag", Frames.Transfer(0, 0, null, [1])),
        () => ("long tag", Frames.Transfer(0, 0, new string('t', 33), [1])),
    ];

    [Test]
    [MethodDataSource(nameof(IncompleteFirstFrames))]
    public async Task Detaches_for_a_first_frame_without_a_valid_id_and_tag(string name, byte[] frame)
    {
        var server = await new LinkServer().BeginAsync();
        await server.OpenSenderAsync(0);

        await server.SendAsync(frame);

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:invalid-field").Because(name);
    }

    // Same scenario as abortMultiTransferMessage in Qpid/messaging/MultiTransferTest.java#L220, and
    // TestSenderSendAbortsPartialDelivery in Go/sender_test.go#L1906.
    [Test]
    public async Task Forgets_an_aborted_delivery_without_an_answer()
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(0);

        await server.SendAsync(
            Frames.Transfer(0, 0, "a", [1], more: true),
            Frames.Transfer(0, 0, "a", [2], aborted: true),
            Frames.Transfer(0, 1, "b", "next"u8.ToArray()));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition().First).IsEqualTo(1u);
        await Assert.That(inbox.Texts).IsEqualTo("next");
    }

    // Same scenario as presettledPipelined in Qpid/messaging/TransferTest.java#L392.
    [Test]
    public async Task Does_not_answer_settled_deliveries()
    {
        var server = await new LinkServer { Credit = 1000 }.BeginAsync();
        var inbox = await server.OpenSenderAsync(0);

        // The endpoint settles them too, which must have no effect. The settled flag can be on any frame.
        await server.SendAsync([
            .. Enumerable.Range(0, 100).Select(i => Frames.Transfer(0, (uint)i, "t", [1], settled: true)),
            Frames.Transfer(0, 100, "t", [1], more: true, settled: true),
            Frames.Transfer(0, null, null, [1])]);

        await server.ExpectNothingElseAsync();
        await Assert.That(inbox.Messages.Count(message => message.Settled)).IsEqualTo(101);
    }

    [Test]
    public async Task Passes_the_id_of_a_transaction()
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(0);
        byte[] state = [0x00, 0x53, 0x34, 0xc0, 0x04, 0x01, 0xa0, 0x01, 0x05];

        await server.SendAsync(Frames.Transfer(0, 0, "a", [1], state: state), Frames.Transfer(0, 1, "b", [1], more: true, state: state), Frames.Transfer(0, null, null, [2]));
        await Eventually.IsTrueAsync(() => inbox.Messages.Count == 2);

        await Assert.That(inbox.Messages.All(message => message.TransactionId is [5])).IsTrue();
    }

    [Test]
    public async Task Closes_the_connection_for_an_empty_transaction_id()
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(0);

        await server.SendAsync(Frames.Transfer(0, 0, "a", [1], state: [0x00, 0x53, 0x34, 0xc0, 0x03, 0x01, 0xa0, 0x00]));

        await server.Connection.ExpectCloseAsync("amqp:decode-error");
        await Assert.That(inbox.Messages.Count).IsEqualTo(0);
    }

    // The scenario of exceedMaxMessageSizeLimit in Qpid/messaging/TransferTest.java#L960. We keep the link: see docs/compatibility.md.
    [Test]
    public async Task Rejects_a_message_that_is_too_large_and_keeps_the_link()
    {
        var logger = new ListLogger(LogLevel.Warning);
        var server = await new LinkServer { MaxMessageSize = 10 }.BeginAsync(logger: logger);
        var inbox = await server.OpenSenderAsync(0);

        await server.SendAsync(
            Frames.Transfer(0, 0, "a", new byte[11]),
            Frames.Transfer(0, 1, "b", new byte[6], more: true),
            Frames.Transfer(0, null, null, new byte[6], more: true),
            Frames.Transfer(0, null, null, new byte[1]),
            Frames.Transfer(0, 2, "c", new byte[11], settled: true),
            Frames.Transfer(0, 3, "d", new byte[10]));

        for (var id = 0u; id < 2; id++)
        {
            var frame = await server.Received.ReadAsync(AmqpDescriptor.Disposition);
            await Assert.That((frame.Disposition().First, DescribeRejection(frame.Body))).IsEqualTo((id, "amqp:link:message-size-exceeded"));
        }

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition()).IsEqualTo(new DispositionFields(true, 3, 3, true, Accepted));
        await Assert.That(inbox.Messages.Single().Payload.Length).IsEqualTo(10);
        await Assert.That(logger.Texts.Count(text => text.Contains("delivery 2", StringComparison.Ordinal))).IsEqualTo(1);
    }

    [Test]
    public async Task Warnings_about_messages_that_are_too_large_are_limited()
    {
        var logger = new ListLogger(LogLevel.Warning);
        var server = await new LinkServer { MaxMessageSize = 10 }.BeginAsync(logger: logger);
        await server.OpenSenderAsync(0);

        for (var id = 0u; id < 12; id++)
        {
            await server.SendAsync(Frames.Transfer(0, id, "a", new byte[11]));
            await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        }

        await Assert.That(logger.Texts.Count(text => text.Contains("was refused. It is too large.", StringComparison.Ordinal))).IsEqualTo(10);
    }

    [Test]
    public async Task Releases_what_arrives_before_the_reply()
    {
        var waiting = new TaskCompletionSource<LinkAttachResult>();
        var server = await new LinkServer { Answer = (_, _) => new(waiting.Task) }.BeginAsync();

        await server.SendAsync(Frames.Attach(0), Frames.Transfer(0, 0, "a", [1]), Frames.Transfer(0, 1, "b", [1], more: true));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition()).IsEqualTo(new DispositionFields(true, 0, 0, true, Released));
        waiting.SetResult(server.Accept(server.Attaches[0]));
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await server.Received.ReadAsync(AmqpDescriptor.Flow);
        await server.SendAsync(Frames.Transfer(0, null, null, [1]));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition()).IsEqualTo(new DispositionFields(true, 1, 1, true, Released));
        await Assert.That(server.Inboxes.Single().Messages.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments(0u)]
    [Arguments(uint.MaxValue - 3)]
    public async Task Restores_the_credit_when_half_of_it_is_used(uint initialCount)
    {
        var server = await new LinkServer { Credit = 10 }.BeginAsync();
        await server.SendAsync(Frames.Encode(new AmqpAttach { Name = "n"u8, Handle = 2, InitialDeliveryCount = initialCount }));
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        var first = (await server.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();

        await server.SendAsync([.. Enumerable.Range(0, 4).Select(i => Frames.Transfer(2, (uint)i, "t", [1], settled: true))]);
        await server.ExpectNothingElseAsync();
        await server.SendAsync(Frames.Transfer(2, 4, "t", [1], settled: true));
        var second = await server.Received.ReadAsync(AmqpDescriptor.Flow);

        await Assert.That((first.Handle, first.DeliveryCount, first.LinkCredit, first.Drain)).IsEqualTo((2u, initialCount, 10u, false));
        await Assert.That((second.Flow().Handle, second.Flow().DeliveryCount, second.Flow().LinkCredit)).IsEqualTo((2u, unchecked(initialCount + 5), 10u));
        await Assert.That(AmqpFlow.Decode(second.Body).Properties.Length).IsEqualTo(0);
    }

    [Test]
    public async Task Answers_an_echo_request_and_takes_over_the_count_of_the_client()
    {
        var server = await new LinkServer { Credit = 10 }.BeginAsync();
        await server.OpenSenderAsync(0);

        await server.SendAsync(Frames.Credit(0, null, deliveryCount: 3, echo: true));

        var flow = (await server.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
        await Assert.That((flow.Handle, flow.DeliveryCount, flow.LinkCredit, flow.Echo)).IsEqualTo((0u, 3u, 10u, false));
    }

    // The Python SDK starts with 10,000 credits of its own:
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/sender.py#L143-L148
    [Test]
    public async Task Accepts_more_messages_than_the_credit()
    {
        var server = await new LinkServer { Credit = 100 }.BeginAsync();
        var inbox = await server.OpenSenderAsync(0);

        // One write, so the client cannot have seen new credit.
        var sending = server.SendAsync([.. Enumerable.Range(0, 10_000).Select(i => Frames.Transfer(0, (uint)i, "t", [1], settled: true)), Frames.Detach(0)]);
        while (true)
        {
            var frame = await server.Received.ReadAsync();
            if (frame.Code == AmqpDescriptor.Detach)
            {
                await Assert.That(frame.Condition).IsNull();
                break;
            }

            await Assert.That(frame.Flow().LinkCredit).IsEqualTo(100u);
        }

        await sending;
        await Assert.That(inbox.Messages.Count).IsEqualTo(10_000);
    }

    [Test]
    public async Task Detaches_a_link_that_leaves_too_many_deliveries_without_an_outcome()
    {
        var server = await new LinkServer { AcceptsAtOnce = false, Credit = 0 }.BeginAsync();
        await server.OpenSenderAsync(0);

        // The session renews its window on the way.
        await server.SendAsync([.. Enumerable.Range(0, 65_537).Select(i => Frames.Transfer(0, (uint)i, "", []))]);
        ReceivedFrame frame;
        do
        {
            frame = await server.Received.ReadAsync();
        }
        while (frame.Code == AmqpDescriptor.Flow);

        await Assert.That((frame.Code, frame.Condition)).IsEqualTo((AmqpDescriptor.Detach, "amqp:resource-limit-exceeded"));
    }

    // An endpoint does this when its entity is gone. A client that saw only the detach would not know what became of its message.
    [Test]
    public async Task Sends_the_outcomes_before_the_detach_of_an_endpoint_that_rejects_and_detaches()
    {
        var server = await new LinkServer { AcceptsAtOnce = false }.BeginAsync();
        var inbox = await server.OpenSenderAsync(0);
        var error = new AmqpErrorInfo("amqp:not-found", "gone");
        inbox.Received = () =>
        {
            var id = inbox.Messages[^1].DeliveryId;
            if (id < 2)
            {
                inbox.Link.Settle(id, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
                return;
            }

            inbox.Link.Settle(id, new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = error });
            inbox.Link.Detach(error);
        };

        await server.SendAsync([.. Enumerable.Range(0, 4).Select(id => Frames.Transfer(0, (uint)id, "t", [1]))]);

        // The accepted outcomes can share a frame.
        var last = -1L;
        ReceivedFrame frame;
        while ((frame = await server.Received.ReadAsync()).Code == AmqpDescriptor.Disposition)
        {
            var disposition = frame.Disposition();
            await Assert.That((long)disposition.First).IsEqualTo(last + 1);
            last = disposition.Last ?? disposition.First;
            await Assert.That(disposition.State == Accepted).IsEqualTo(last < 2);
            if (last == 2)
            {
                await Assert.That(DescribeRejection(frame.Body)).IsEqualTo("amqp:not-found");
            }
        }

        await Assert.That((last, frame.Code, frame.Condition)).IsEqualTo((2L, AmqpDescriptor.Detach, "amqp:not-found"));

        // What was already on its way is dropped.
        await Assert.That(inbox.Messages.Count).IsEqualTo(3);
    }

    private static string DescribeRejection(byte[] body) =>
        Encoding.ASCII.GetString(AmqpError.Decode(AmqpRejected.Decode(AmqpDisposition.Decode(body).State).Error).Condition);
}
