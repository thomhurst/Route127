using System.Buffers;
using System.Text;
using Microsoft.Extensions.Logging;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>How links open, are refused and end.</summary>
/// <remarks>
/// In the comments, Qpid is https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0
/// , AMQPNetLite is https://github.com/Azure/amqpnetlite/blob/ce7890743859d5d6a414ef83fe3979014ccb7737/test/Common
/// and Go is https://github.com/Azure/go-amqp/blob/99c560aeb8f6de0796d00a32490ee551bee22dfd
/// </remarks>
public class AttachTests
{
    private const string NullSource = "005328C00C0B4040404040404040404040";
    private const string NullTarget = "005329C0080740404040404040";

    private delegate void Write(ref AmqpWriter writer);

    /// <param name="Name">The SDK and the kind of link.</param>
    /// <param name="IsReceiver">Whether the client receives.</param>
    /// <param name="SenderMode">The sender settle mode, or null when absent.</param>
    /// <param name="ReceiverMode">The receiver settle mode, or null when absent.</param>
    /// <param name="Source">The encoded source.</param>
    /// <param name="Target">The encoded target.</param>
    public sealed record SdkAttach(string Name, bool IsReceiver, byte? SenderMode, byte? ReceiverMode, byte[] Source, byte[] Target)
    {
        public override string ToString() => Name;
    }

    // Built from the SDK sources, because no capture of their traffic is available. The lists end where each encoder stops.
    public static IEnumerable<Func<SdkAttach>> SdkAttaches() =>
    [
        // A plain filter value: https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpConnectionScope.cs#L695-L724
        () => new(".NET session receiver", true, 0, null, Terminus(AmqpDescriptor.Source, "/q", FilterFields), Terminus(AmqpDescriptor.Target, "client", null)),
        () => new(".NET sender", false, 0, null, Terminus(AmqpDescriptor.Source, "client", null), Terminus(AmqpDescriptor.Target, "/q", null)),
        () => new("Java receiver", true, 0, 1, Terminus(AmqpDescriptor.Source, "q", null), Terminus(AmqpDescriptor.Target, "client", null)),

        // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/client.py#L206-L207
        () => new("Python sender", false, 2, 1, Terminus(AmqpDescriptor.Source, "client", null), Terminus(AmqpDescriptor.Target, "amqps://host/q", null)),

        // A response link without a target.
        () => new("JavaScript $cbs response link", true, null, null, Terminus(AmqpDescriptor.Source, "$cbs", null), []),

        // A described filter value: https://github.com/Azure/azure-sdk-for-go/blob/main/sdk/messaging/azservicebus/session_receiver.go
        () => new("Go session receiver", true, 0, 1, Terminus(AmqpDescriptor.Source, "q", DescribedFilterFields), Terminus(AmqpDescriptor.Target, "", null)),
    ];

    // Same scenario as successfulAttachAsSender and successfulAttachAsReceiver in Qpid/transport/link/AttachTest.java#L84 and #L109.
    [Test]
    [MethodDataSource(nameof(SdkAttaches))]
    public async Task Repeats_what_the_client_sent(SdkAttach sdk)
    {
        var server = await new LinkServer
        {
            Answer = (context, _) => new(context.Direction == LinkDirection.Outgoing
                ? new LinkAttachResult { Outgoing = new RecordingOutgoingLink(), EncodedFilter = context.EncodedFilter }
                : new LinkAttachResult { Incoming = new RecordingIncomingLink(), MaxMessageSize = 262_144 }),
        }.BeginAsync();

        await server.SendAsync(EncodeAttach(sdk));

        var reply = (await server.Received.ReadAsync(AmqpDescriptor.Attach)).Attach();
        await Assert.That(reply).IsEqualTo(new AttachFields(
            "the link",
            7,
            !sdk.IsReceiver,
            sdk.SenderMode ?? 2,
            sdk.ReceiverMode ?? 0,
            Convert.ToHexString(sdk.Source),
            sdk.Target.Length == 0 ? NullTarget : Convert.ToHexString(sdk.Target),
            "",
            false,
            sdk.IsReceiver ? 0u : null,
            sdk.IsReceiver ? null : 262_144ul,
            ""));
        await server.ExpectNothingElseAsync();
    }

    [Test]
    public async Task Gives_the_resolver_everything_from_the_attach()
    {
        var server = await new LinkServer().BeginAsync();
        var properties = Encode((ref AmqpWriter writer) => WriteMap(ref writer, "timeout", 60_000));

        await server.SendAsync(
            Frames.Encode(new AmqpAttach
            {
                Name = "session link"u8,
                Handle = 1,
                IsReceiver = true,
                SenderSettleMode = AmqpSenderSettleMode.Settled,
                ReceiverSettleMode = AmqpReceiverSettleMode.Second,
                Source = Terminus(AmqpDescriptor.Source, "q", FilterFields),
                Target = Terminus(AmqpDescriptor.Target, "client", null),
                Properties = properties,
            }),
            Frames.Attach(2, address: "target"));
        await server.ExpectAttachesAsync(2);

        var receiver = server.Attaches[0];
        await Assert.That((receiver.Name, receiver.Direction, receiver.Address, receiver.PeerAddress, receiver.IsCoordinator))
            .IsEqualTo(("session link", LinkDirection.Outgoing, "q", "client", false));
        await Assert.That((receiver.SenderSettleMode, receiver.ReceiverSettleMode)).IsEqualTo((SenderSettleMode.Settled, ReceiverSettleMode.Second));
        await Assert.That(Convert.ToHexString(receiver.EncodedProperties.Span)).IsEqualTo(Convert.ToHexString(properties));
        await Assert.That(Convert.ToHexString(receiver.EncodedFilter.Span))
            .IsEqualTo(Convert.ToHexString(Encode((ref AmqpWriter writer) => WriteMap(ref writer, "com.microsoft:session-filter", "s1"))));
        var sender = server.Attaches[1];
        await Assert.That((sender.Direction, sender.Address, sender.PeerAddress)).IsEqualTo((LinkDirection.Incoming, "target", null));
        await Assert.That(sender.SessionKey).IsSameReferenceAs(receiver.SessionKey);
        await Assert.That(sender.Connection.ConnectionId).IsEqualTo("c1");
    }

    // Zero means no limit: part 2, section 2.7.3 of the specification.
    [Test]
    [Arguments(null, null)]
    [Arguments(0ul, null)]
    [Arguments(1ul, 1ul)]
    [Arguments(ulong.MaxValue, ulong.MaxValue)]
    public async Task Gives_the_resolver_the_maximum_message_size_of_the_client(ulong? sent, ulong? expected)
    {
        var server = await new LinkServer().BeginAsync();

        await server.SendAsync(Frames.Encode(new AmqpAttach
        {
            Name = "link"u8,
            Handle = 1,
            IsReceiver = true,
            Source = Terminus(AmqpDescriptor.Source, "q", null),
            Target = Terminus(AmqpDescriptor.Target, "client", null),
            MaxMessageSize = sent,
        }));
        await server.ExpectAttachesAsync(1);

        await Assert.That(server.Attaches.Single().MaxMessageSize).IsEqualTo(expected);
    }

    [Test]
    public async Task Returns_the_filter_and_properties_of_the_resolver()
    {
        var filter = Encode((ref AmqpWriter writer) => WriteMap(ref writer, "com.microsoft:session-filter", "chosen"));
        var properties = Encode((ref AmqpWriter writer) => WriteMap(ref writer, "com.microsoft:locked-until-utc", 5));
        var server = await new LinkServer
        {
            Answer = (_, _) => new(new LinkAttachResult { Outgoing = new RecordingOutgoingLink(), EncodedFilter = filter, EncodedProperties = properties }),
        }.BeginAsync();

        await server.SendAsync(Frames.Encode(new AmqpAttach
        {
            Name = "n"u8, IsReceiver = true, Source = Terminus(AmqpDescriptor.Source, "q", FilterFields),
        }));

        var frame = await server.Received.ReadAsync(AmqpDescriptor.Attach);
        var source = DescribeSource(frame.Body);
        await Assert.That(source).IsEqualTo(("q", Convert.ToHexString(filter)));
        await Assert.That(frame.Attach().Properties).IsEqualTo(Convert.ToHexString(properties));
    }

    // Python detaches when a terminus is null or an empty list.
    [Test]
    public async Task Answers_an_empty_terminus_with_a_list_of_nulls()
    {
        var server = await new LinkServer { Credit = 0 }.BeginAsync();

        await server.SendAsync(
            Frames.Encode(new AmqpAttach { Name = "a"u8, Handle = 0, Source = [0x00, 0x53, 0x28, 0x45], Target = [0x00, 0x53, 0x29, 0x45], InitialDeliveryCount = 0 }),
            Frames.Encode(new AmqpAttach { Name = "b"u8, Handle = 1, Target = [0x00, 0x53, 0x30, 0x45], InitialDeliveryCount = 0 }));

        var first = (await server.Received.ReadAsync(AmqpDescriptor.Attach)).Attach();
        var coordinator = (await server.Received.ReadAsync(AmqpDescriptor.Attach)).Attach();
        await Assert.That((first.Source, first.Target)).IsEqualTo((NullSource, NullTarget));
        await Assert.That((coordinator.Source, coordinator.Target)).IsEqualTo((NullSource, "005330C0020140"));
        await Assert.That((server.Attaches[1].IsCoordinator, server.Attaches[1].Address)).IsEqualTo((true, null));
    }

    // The exchange is in https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-protocol-guide
    // Same scenario as TestSenderAttachError in Go/sender_test.go#L330. go-amqp 1.4.0 needs null on both sides.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Refuses_with_two_null_termini_and_a_closing_detach(bool isReceiver)
    {
        var server = await new LinkServer
        {
            Answer = (_, _) => new(new LinkAttachResult { Refusal = new AmqpErrorInfo("amqp:not-found", "gone") }),
        }.BeginAsync();
        var attach = Frames.Encode(new AmqpAttach
        {
            Name = "n"u8,
            Handle = 4,
            IsReceiver = isReceiver,
            Source = Terminus(AmqpDescriptor.Source, "s", null),
            Target = Terminus(AmqpDescriptor.Target, "t", null),
            InitialDeliveryCount = isReceiver ? null : 0,
        });

        await server.SendAsync(attach);

        var reply = (await server.Received.ReadAsync(AmqpDescriptor.Attach)).Attach();
        var detach = await server.Received.ReadAsync(AmqpDescriptor.Detach);
        await Assert.That((reply.Handle, reply.Source.Length > 0, reply.Target.Length > 0)).IsEqualTo((4u, false, false));
        await Assert.That((detach.Condition, detach.Description, AmqpDetach.Decode(detach.Body).Closed)).IsEqualTo(("amqp:not-found", "gone", true));

        // Until the client detaches, its frames are ignored. A second detach is ignored too.
        await server.SendAsync(Frames.Flow(handle: 4), Frames.Transfer(4), Frames.Detach(4), Frames.Detach(4), attach);
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await server.Received.ReadAsync(AmqpDescriptor.Detach);
        await server.ExpectNothingElseAsync();
    }

    public static IEnumerable<Func<(string Name, Func<ValueTask<LinkAttachResult>> Answer)>> BrokenAnswers() =>
    [
        () => ("throws", () => throw new InvalidOperationException("test")),
        () => ("fails", () => ValueTask.FromException<LinkAttachResult>(new InvalidOperationException("test"))),
        () => ("null", () => new((LinkAttachResult)null!)),
        () => ("no endpoint", () => new(new LinkAttachResult())),
        () => ("wrong direction", () => new(new LinkAttachResult { Incoming = new RecordingIncomingLink(), MaxMessageSize = 1 })),
    ];

    [Test]
    [MethodDataSource(nameof(BrokenAnswers))]
    public async Task Refuses_the_link_when_the_resolver_is_broken(string name, Func<ValueTask<LinkAttachResult>> answer)
    {
        var server = await new LinkServer { Answer = (_, _) => answer() }.BeginAsync();

        await server.SendAsync(Frames.Attach(0, isReceiver: true));

        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:internal-error").Because(name);
        await server.ExpectNothingElseAsync();
    }

    [Test]
    [Arguments(0ul)]
    [Arguments(2_147_483_648ul)]
    public async Task Refuses_a_maximum_message_size_that_Java_cannot_read(ulong size)
    {
        var endpoint = new RecordingIncomingLink();
        var server = await new LinkServer { Answer = (_, _) => new(new LinkAttachResult { Incoming = endpoint, MaxMessageSize = size }) }.BeginAsync();

        await server.SendAsync(Frames.Attach(0));

        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:internal-error");
        await Assert.That(endpoint.DetachedCalls).IsEqualTo(1);
    }

    [Test]
    public async Task A_waiting_attach_blocks_nothing_and_starts_in_order()
    {
        var waiting = new TaskCompletionSource<LinkAttachResult>();
        LinkServer? server = null;
        server = await new LinkServer
        {
            Answer = (context, _) => context.Name == "waits" ? new(waiting.Task) : new(server!.Accept(context)),
        }.BeginAsync();
        await server.SendAsync(Frames.Attach(0, isReceiver: true, name: "waits"), Frames.Credit(0, 5));

        var other = await server.OpenSenderAsync(1);
        await server.SendAsync(Frames.Transfer(1, 0, "t", "m"u8.ToArray()));
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That(other.Texts).IsEqualTo("m");
        await Assert.That(string.Join(' ', server.Attaches.Select(attach => attach.Name))).IsEqualTo("waits sender-1");

        // The credit from before the reply counts.
        var result = server.Accept(server.Attaches[0]);
        server.Feeds.Single().Add("a");
        waiting.SetResult(result);
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Attach)).Attach().Name).IsEqualTo("waits");
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Tag).IsEqualTo("a");
        await Assert.That(server.Feeds.Single().Flows.Single()).IsEqualTo(new RecordedFlow(5, false));
    }

    [Test]
    [Arguments("detach")]
    [Arguments("end")]
    [Arguments("close")]
    [Arguments("disconnect")]
    [Arguments("steal")]
    public async Task A_link_that_ends_while_it_waits_cancels_the_resolver_and_releases_a_late_endpoint(string how)
    {
        var waiting = new TaskCompletionSource<LinkAttachResult>();
        var cancelled = new TaskCompletionSource();
        var late = new RecordingOutgoingLink();
        LinkServer? server = null;
        server = await new LinkServer
        {
            Answer = (context, ct) =>
            {
                if (server!.Attaches.Length > 1)
                {
                    return new(server.Accept(context));
                }

                ct.Register(cancelled.SetResult);
                return new(waiting.Task);
            },
        }.BeginAsync();
        await server.SendAsync(Frames.Attach(0, isReceiver: true));

        switch (how)
        {
            case "detach":
                await server.SendAsync(Frames.Detach(0));
                await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Attach)).Attach().Source).IsEqualTo("");
                await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsNull();
                break;
            case "end":
                await server.SendAsync(Frames.End());
                await server.Received.ReadAsync(AmqpDescriptor.End);
                break;
            case "close":
                await server.SendAsync(Frames.Close());
                await server.Received.ReadAsync(AmqpDescriptor.Close);
                break;
            case "disconnect":
                server.Connection.Disconnect();
                break;
            case "steal":
                await server.SendAsync(Frames.Attach(1, isReceiver: true));
                await server.Received.ReadAsync(AmqpDescriptor.Attach);
                await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:link:stolen");
                await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Attach)).Attach().Handle).IsEqualTo(1u);
                break;
        }

        await cancelled.Task.WaitAsync(TestWait.Limit);
        if (how is "close" or "disconnect")
        {
            // The connection is not finished before the endpoint is released.
            await Assert.That(server.Connection.Completion.IsCompleted).IsFalse();
        }

        waiting.SetResult(new LinkAttachResult { Outgoing = late });
        await Eventually.IsTrueAsync(() => late.DetachedCalls == 1);
        if (how is "close" or "disconnect")
        {
            await server.Connection.WaitForCompletionAsync();
        }
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Limits_the_attaches_that_wait_after_their_links_have_ended(bool endsSession)
    {
        // The limit is 10,000. The resolver ignores that the links have ended.
        var first = new TaskCompletionSource<LinkAttachResult>();
        var others = new TaskCompletionSource<LinkAttachResult>();
        var late = new RecordingOutgoingLink();
        var isFirst = true;
        var server = await new LinkServer
        {
            Answer = (_, _) =>
            {
                var answer = isFirst ? first : others;
                isFirst = false;
                return new(answer.Task);
            },
        }.BeginAsync();
        for (var round = 0; round < 2; round++)
        {
            var attaches = Enumerable.Range(0, 5000).Select(i => Frames.Attach((uint)i, isReceiver: true, name: $"link-{i}"));
            var sending = endsSession
                ? server.SendAsync([.. attaches, Frames.End(), Frames.Begin()])
                : server.SendAsync([.. attaches.SelectMany((attach, i) => new[] { attach, Frames.Detach((uint)i) }), Frames.End(), Frames.Begin()]);
            while ((await server.Received.ReadAsync()).Code != AmqpDescriptor.Begin)
            {
            }

            await sending;
        }

        await Assert.That(server.Attaches.Length).IsEqualTo(10_000);
        await ExpectRefusalAsync();
        await Assert.That(server.Attaches.Length).IsEqualTo(10_000);

        // One answer makes room for one attach, but not for two.
        first.SetResult(new LinkAttachResult { Outgoing = late });
        await Eventually.IsTrueAsync(() => late.DetachedCalls == 1);
        await server.SendAsync(Frames.Attach(1, isReceiver: true, name: "fits"));
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Attaches.Length).IsEqualTo(10_001);
        await ExpectRefusalAsync();

        await server.SendAsync(Frames.Close());
        await server.Received.ReadAsync(AmqpDescriptor.Close);
        others.SetResult(new LinkAttachResult { Refusal = new AmqpErrorInfo("amqp:not-found", null) });
        await server.Connection.WaitForCompletionAsync();

        async Task ExpectRefusalAsync()
        {
            await server.SendAsync(Frames.Attach(0, isReceiver: true, name: "too many"));
            await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.End)).Condition).IsEqualTo("amqp:resource-limit-exceeded");
            await server.SendAsync(Frames.End(), Frames.Begin());
            await server.Received.ReadAsync(AmqpDescriptor.Begin);
        }
    }

    [Test]
    public async Task An_endpoint_can_end_the_link_before_the_reply()
    {
        LinkServer? server = null;
        server = await new LinkServer
        {
            Answer = (context, _) =>
            {
                context.Link.Detach(new AmqpErrorInfo("amqp:not-allowed", null));
                return new(server!.Accept(context));
            },
        }.BeginAsync();

        await server.SendAsync(Frames.Attach(0));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Attach)).Attach().Target).IsEqualTo("");
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:not-allowed");
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Inboxes.Single().DetachedCalls).IsEqualTo(1);
    }

    // Same scenario as DuplicateLinkNameDifferentRoleSameSessionTest in AMQPNetLite/ContainerHostTests.cs#L940.
    [Test]
    public async Task The_same_name_with_both_roles_makes_two_links()
    {
        var server = await new LinkServer().BeginAsync();

        var inbox = await server.OpenSenderAsync(0, "$cbs");
        var feed = await server.OpenReceiverAsync(1, "$cbs");
        await server.ExpectNothingElseAsync();

        await Assert.That((inbox.DetachedCalls, feed.DetachedCalls)).IsEqualTo((0, 0));
    }

    [Test]
    public async Task A_new_link_with_the_same_name_and_role_takes_over()
    {
        var server = await new LinkServer().BeginAsync();
        var first = await server.OpenReceiverAsync(0, "name");

        await server.SendAsync(Frames.Attach(1, isReceiver: true, name: "name"));

        var detach = await server.Received.ReadAsync(AmqpDescriptor.Detach);
        await Assert.That((AmqpDetach.Decode(detach.Body).Handle, detach.Condition)).IsEqualTo((0u, "amqp:link:stolen"));
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await Assert.That(first.DetachedCalls).IsEqualTo(1);

        // The detach of the old link must not end the new one.
        await server.SendAsync(Frames.Detach(0), Frames.Credit(1, 1));
        server.Feeds.Last().Add("a");
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Handle).IsEqualTo(1u);
        await Assert.That(server.Feeds.Last().DetachedCalls).IsEqualTo(0);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Answers_a_detach_with_a_closing_one(bool closed)
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(0);

        await server.SendAsync(Frames.Encode(new AmqpDetach { Handle = 0, Closed = closed }));

        var detach = await server.Received.ReadAsync(AmqpDescriptor.Detach);
        var callsAtDetach = inbox.DetachedCalls;
        await Assert.That((AmqpDetach.Decode(detach.Body).Closed, detach.Condition)).IsEqualTo((true, null));

        // The endpoint had already let go, so the client can use at once what the link held.
        await Assert.That(callsAtDetach).IsEqualTo(1);
        inbox.Link.Detach(null);
        inbox.Link.GrantCredit(5);
        await server.ExpectNothingElseAsync();
        await Assert.That(inbox.DetachedCalls).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Releases_the_endpoints_before_it_answers_an_end_or_a_close(bool isClose)
    {
        var server = await new LinkServer().BeginAsync(begin: Frames.Begin(incomingWindow: 1));
        var inbox = await server.OpenSenderAsync(0);
        var feed = await server.OpenReceiverAsync(1);
        await server.SendAsync(Frames.Credit(1, 10, incomingWindow: 1));
        await Eventually.IsTrueAsync(() => feed.Flows.Count == 1);

        // The rest of the delivery waits for the window.
        feed.Add("a", new byte[100_000]);
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        var reading = server.Received.ReadAsync();

        // Stays true when the client has the answer before the callback is done.
        var isEarly = true;
        bool? isAccepted = null;
        feed.Detached = () =>
        {
            // The session has ended for the link, although the client does not have the answer yet.
            isAccepted = feed.Link.TrySend(new LinkTransfer { DeliveryTag = "b"u8, Settled = true });
            feed.Link.CompleteDrain();
            feed.Link.Settle(0, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
            feed.Link.Detach(null);
            isEarly = reading.Wait(TestConnection.EarlyFrameLimit);
        };

        await server.SendAsync(isClose ? Frames.Close() : Frames.End());

        // The answer is the next frame, so nothing else was sent.
        var answer = await reading;
        var calls = (inbox.DetachedCalls, feed.DetachedCalls);
        await Assert.That(answer.Code).IsEqualTo(isClose ? AmqpDescriptor.Close : AmqpDescriptor.End);
        await Assert.That(answer.Condition).IsNull();
        await Assert.That(isEarly).IsFalse();
        await Assert.That(calls).IsEqualTo((1, 1));
        await Assert.That(isAccepted).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Releases_the_endpoint_before_it_ends_the_session_for_a_reply_that_is_too_large(bool answersLater)
    {
        LinkServer? server = null;
        Task<ReceivedFrame>? reading = null;
        var isEarly = true;
        server = await new LinkServer
        {
            Answer = async (context, _) =>
            {
                if (answersLater)
                {
                    await Task.Yield();
                }

                var result = server!.Accept(context);
                server.Feeds.Single().Detached = () => isEarly = reading!.Wait(TestConnection.EarlyFrameLimit);
                return result;
            },
        }.BeginAsync(open: Frames.Open(maxFrameSize: 512));
        reading = server.Received.ReadAsync(AmqpDescriptor.End);

        // The reply repeats the name.
        await server.SendAsync(Frames.Attach(0, isReceiver: true, name: new string('n', 600)));

        await Assert.That((await reading).Condition).IsEqualTo("amqp:frame-size-too-small");
        await Assert.That(isEarly).IsFalse();
        await Assert.That(server.Feeds.Single().DetachedCalls).IsEqualTo(1);
    }

    [Test]
    public async Task Sends_the_last_transfers_before_its_own_detach()
    {
        var server = await new LinkServer().BeginAsync(begin: Frames.Begin(incomingWindow: 1));
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 10, incomingWindow: 2));
        await Eventually.IsTrueAsync(() => feed.Flows.Count == 1);
        feed.Add("a", new byte[100_000]);

        feed.Link.Detach(new AmqpErrorInfo("amqp:link:detach-forced", "bye"));
        var isAccepted = feed.Link.TrySend(new LinkTransfer { DeliveryTag = "b"u8 });

        await Assert.That(isAccepted).IsFalse();
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().More).IsTrue();
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().More).IsFalse();
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:link:detach-forced");
        await Eventually.IsTrueAsync(() => feed.DetachedCalls == 1);
        await server.SendAsync(Frames.Detach(0));
        await server.ExpectNothingElseAsync();
        await Assert.That(feed.DetachedCalls).IsEqualTo(1);
    }

    [Test]
    [Arguments(null, false)]
    [Arguments("bus.example", true)]
    [Arguments(255, true)]
    [Arguments(256, false)]
    public async Task Passes_on_the_host_name_of_the_client_unless_it_is_too_long(object? nameOrLength, bool isKept)
    {
        var name = nameOrLength is int length ? new string('h', length) : (string?)nameOrLength;
        var server = await new LinkServer().BeginAsync(open: Frames.Open(hostname: name));

        await server.OpenReceiverAsync(0);

        await Assert.That(server.Attaches.Single().HostName).IsEqualTo(isKept ? name : null);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Logs_the_error_with_which_an_endpoint_ends_its_link(bool hasError)
    {
        var logger = new ListLogger(LogLevel.Debug);
        var server = await new LinkServer().BeginAsync(logger: logger);
        var feed = await server.OpenReceiverAsync(0);

        feed.Link.Detach(hasError ? new AmqpErrorInfo("amqp:not-found", "gone TrackingId:1") : null);

        await server.Received.ReadAsync(AmqpDescriptor.Detach);
        await Eventually.IsTrueAsync(() => feed.DetachedCalls == 1);
        await Assert.That(logger.Texts.Count(text => text.Contains("detached with amqp:not-found: gone TrackingId:1", StringComparison.Ordinal)))
            .IsEqualTo(hasError ? 1 : 0);
        await Assert.That(logger.Texts.Count(text => text.Contains("detached with", StringComparison.Ordinal))).IsEqualTo(hasError ? 1 : 0);
    }

    [Test]
    public async Task Detaches_once_when_both_sides_detach_while_the_window_is_closed()
    {
        var server = await new LinkServer().BeginAsync(begin: Frames.Begin(incomingWindow: 1));
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 10, incomingWindow: 1));
        feed.Add("a", new byte[100_000]);
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);

        // Our detach waits behind the rest of the delivery.
        feed.Link.Detach(new AmqpErrorInfo("amqp:internal-error", null));
        await server.SendAsync(Frames.Detach(0));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:internal-error");
        await server.ExpectNothingElseAsync();
        await Assert.That(feed.DetachedCalls).IsEqualTo(1);
    }

    [Test]
    public async Task An_endpoint_that_throws_loses_only_its_link()
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(0);
        var feed = await server.OpenReceiverAsync(1);
        inbox.Received = () => throw new InvalidOperationException("test");
        feed.Flowing = () => throw new InvalidOperationException("test");

        await server.SendAsync(Frames.Transfer(0, 0, "t", [1]), Frames.Transfer(0, 1, "u", [1]));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:internal-error");
        await server.SendAsync(Frames.Credit(1, 1));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("amqp:internal-error");

        await server.ExpectNothingElseAsync();
        await Assert.That((inbox.DetachedCalls, inbox.Messages.Count, feed.DetachedCalls)).IsEqualTo((1, 1, 1));
    }

    // Microsoft's emulator dropped an idle receiver: https://github.com/Azure/azure-service-bus-emulator-installer/issues/142
    [Test]
    public async Task Keeps_a_link_without_traffic_for_an_hour()
    {
        var server = await new LinkServer().BeginAsync(open: Frames.Open(idleTimeOut: 60_000));
        var feed = await server.OpenReceiverAsync(0);

        // Each round, the server has to send a heartbeat, and the client answers with one.
        for (var elapsed = TimeSpan.Zero; elapsed < TimeSpan.FromHours(1); elapsed += TimeSpan.FromSeconds(30))
        {
            server.Connection.Clock.Advance(TimeSpan.FromSeconds(30));
            await Assert.That((await server.Received.ReadAsync()).Code).IsEqualTo(0ul);
            await server.SendAsync(Frames.Heartbeat, Frames.Flow(echo: true));
            await server.Received.ReadAsync(AmqpDescriptor.Flow);
        }

        await server.SendAsync(Frames.Credit(0, 1));
        feed.Add("a");
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Tag).IsEqualTo("a");
        await Assert.That(feed.DetachedCalls).IsEqualTo(0);
    }

    private static byte[] EncodeAttach(SdkAttach sdk)
    {
        var body = Encode((ref AmqpWriter writer) =>
        {
            writer.WriteDescriptor(AmqpDescriptor.Attach);
            var list = writer.BeginList();
            writer.WriteString("the link");
            writer.WriteUInt32(7);
            writer.WriteBoolean(sdk.IsReceiver);
            WriteMode(ref writer, sdk.SenderMode);
            WriteMode(ref writer, sdk.ReceiverMode);
            WriteOrNull(ref writer, sdk.Source);
            WriteOrNull(ref writer, sdk.Target);
            writer.WriteNull();
            writer.WriteNull();
            writer.WriteUInt32(0);
            writer.EndList(list, 10);
        });
        return Frames.Raw(body);

        static void WriteMode(ref AmqpWriter writer, byte? mode)
        {
            if (mode is { } value)
            {
                writer.WriteUByte(value);
            }
            else
            {
                writer.WriteNull();
            }
        }

        static void WriteOrNull(ref AmqpWriter writer, byte[] encoded)
        {
            if (encoded.Length > 0)
            {
                writer.WriteEncoded(encoded);
            }
            else
            {
                writer.WriteNull();
            }
        }
    }

    // A source or target that stops after its last field with a value, unlike what our own encoder writes.
    private static byte[] Terminus(ulong descriptor, string address, Write? furtherFields) => Encode((ref AmqpWriter writer) =>
    {
        writer.WriteDescriptor(descriptor);
        var list = writer.BeginList();
        writer.WriteString(address);
        furtherFields?.Invoke(ref writer);
        writer.EndList(list, furtherFields is null ? 1 : 8);
    });

    private static void FilterFields(ref AmqpWriter writer)
    {
        WriteNulls(ref writer, 6);
        WriteMap(ref writer, "com.microsoft:session-filter", "s1");
    }

    private static void DescribedFilterFields(ref AmqpWriter writer)
    {
        WriteNulls(ref writer, 6);
        var map = writer.BeginMap();
        writer.WriteSymbol("com.microsoft:session-filter"u8);
        writer.WriteDescriptor(0x0000_0137_0000_000C);
        writer.WriteString("s1");
        writer.EndMap(map, 1);
    }

    private static void WriteNulls(ref AmqpWriter writer, int count)
    {
        for (var i = 0; i < count; i++)
        {
            writer.WriteNull();
        }
    }

    private static void WriteMap(ref AmqpWriter writer, string key, object value)
    {
        var map = writer.BeginMap();
        writer.WriteSymbol(key.AsSpan());
        if (value is string text)
        {
            writer.WriteString(text);
        }
        else
        {
            writer.WriteInt32((int)value);
        }

        writer.EndMap(map, 1);
    }

    private static byte[] Encode(Write write)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        write(ref writer);
        writer.Flush();
        writer.Dispose();
        return output.WrittenSpan.ToArray();
    }

    private static (string Address, string Filter) DescribeSource(byte[] body)
    {
        var source = AmqpSource.Decode(AmqpAttach.Decode(body).Source);
        return (Encoding.UTF8.GetString(source.Address.Value), Convert.ToHexString(source.Filter));
    }
}
