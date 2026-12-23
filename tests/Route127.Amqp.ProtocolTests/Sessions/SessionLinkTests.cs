using System.Text;
using Route127.Amqp.ProtocolTests.Management;
using static Route127.Amqp.ProtocolTests.Management.ManagementHarness;

namespace Route127.Amqp.ProtocolTests.Sessions;

/// <summary>
/// Raw attach frames of receivers that ask for a session, through the engine, the protocol layer and the real broker. The SDKs
/// disagree on the form of the filter and check the reply, so requests and replies are literal bytes.
/// </summary>
public class SessionLinkTests
{
    // Handles of the links. ManagementHarness uses 0 to 3.
    private const uint First = 10;
    private const uint Second = 11;

    // The symbols com.microsoft:session-filter, com.microsoft:timeout and com.microsoft:locked-until-utc.
    private const string FilterKey = "a3 1c 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 73 65 73 73 69 6f 6e 2d 66 69 6c 74 65 72";
    private const string TimeoutKey = "a3 15 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 74 69 6d 65 6f 75 74";
    private const string LockedUntilKey =
        "a3 1e 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 6c 6f 63 6b 65 64 2d 75 6e 74 69 6c 2d 75 74 63";

    // The descriptor of Go, 0x137000000C as a ulong, and the same filter described by its symbol.
    private const string GoDescriptor = "00 80 00 00 00 13 70 00 00 0c";
    private const string SymbolDescriptor = "00 " + FilterKey;

    // The strings "s-1", "S-1" and "other".
    private const string Session = "a1 03 73 2d 31";
    private const string UpperCaseSession = "a1 03 53 2d 31";
    private const string OtherSession = "a1 05 6f 74 68 65 72";
    private const string Null = "40";

    // Filters with their keys: com.microsoft:session-filter, apache.org:selector-filter:string with the value "FALSE", and
    // com.microsoft:non-exclusive-session-filter with a session and no lock token.
    private const string SessionFilter = FilterKey + " " + Session;
    private const string SelectorFilter =
        "a3 21 61 70 61 63 68 65 2e 6f 72 67 3a 73 65 6c 65 63 74 6f 72 2d 66 69 6c 74 65 72 3a 73 74 72 69 6e 67 " +
        "00 80 00 00 46 8c 00 00 00 04 a1 05 46 41 4c 53 45";
    private const string NonExclusiveFilter =
        "a3 2a 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 6e 6f 6e 2d 65 78 63 6c 75 " +
        "73 69 76 65 2d 73 65 73 73 69 6f 6e 2d 66 69 6c 74 65 72 " +
        "00 80 00 00 00 13 70 00 00 0e c0 07 02 " + Session + " " + Null;

    private const string GetState = "com.microsoft:get-session-state";
    private const string SetState = "com.microsoft:set-session-state";
    private const string Renew = "com.microsoft:renew-session-lock";

    private readonly ManagementHarness _harness = new();

    // JavaScript and Go compare the id in the reply with the one that they asked for.
    [Test]
    [Arguments(Session, Session)]
    [Arguments(UpperCaseSession, UpperCaseSession)]
    [Arguments("a1 00", "a1 00")]
    [Arguments(Null, Session)]
    [Arguments(GoDescriptor + Session, GoDescriptor + Session)]
    [Arguments(GoDescriptor + Null, GoDescriptor + Session)]
    [Arguments(SymbolDescriptor + Session, SymbolDescriptor + Session)]
    [Arguments(SymbolDescriptor + Null, SymbolDescriptor + Session)]
    public async Task Reply_has_the_session_in_the_form_of_the_client(string sent, string expected)
    {
        var client = await _harness.ConnectAsync();
        await client.SendMessagesAsync("sessions", Message("s-1"));

        var reply = await AttachAsync(client, First, sent);

        await Assert.That(reply.Address).IsEqualTo("sessions");
        await Assert.That(reply.Filter).IsEqualTo(Map(FilterKey, expected));
        await Assert.That(reply.Target).IsEqualTo(Normalize(Convert.ToHexString(Frames.Target("client"))));
        await Assert.That(reply.SenderSettleMode).IsEqualTo(AmqpSenderSettleMode.Unsettled);
        await Assert.That(reply.ReceiverSettleMode).IsEqualTo(AmqpReceiverSettleMode.Second);
        await client.CloseAsync();
    }

    [Test]
    [Arguments(Session)]
    [Arguments(Null)]
    public async Task Reply_has_the_end_of_the_lock_as_a_long_with_ticks(string filter)
    {
        // The lock takes one minute, so it ends at 2026-01-01 00:00:00 UTC, which is 639028224000000000 or 0x08de48c8b4f80000.
        _harness.BrokerClock.SetUtcNow(new DateTimeOffset(2025, 12, 31, 23, 59, 0, TimeSpan.Zero));
        var client = await _harness.ConnectAsync();
        await client.SendMessagesAsync("sessions", Message("s-1"));

        var reply = await AttachAsync(client, First, filter);

        await Assert.That(reply.Properties).IsEqualTo(Map(LockedUntilKey, $"81 {639028224000000000:x16}"));
        await client.CloseAsync();
    }

    // The attach has the end in ticks, and the renewal in whole milliseconds.
    [Test]
    [Arguments(1, 0)]
    [Arguments(1, 9_998)]
    [Arguments(9_999, 0)]
    public async Task Renewal_in_the_same_millisecond_does_not_move_the_reported_end_back(long ticksAtAccept, long ticksToRenewal)
    {
        // The clock starts at 0x019000000000 milliseconds, and the lock takes 60,000.
        const long End = 0x0190_0000_EA60;
        _harness.BrokerClock.Advance(TimeSpan.FromTicks(ticksAtAccept));
        var client = await _harness.ConnectAsync();
        var reply = await AttachAsync(client, First, Session, name: "link");
        await client.AttachAsync("sessions/$management");

        _harness.BrokerClock.Advance(TimeSpan.FromTicks(ticksToRenewal));
        var renewed = ReadBody(await client.SendAsync(Renew, StateBody(Session), linkName: "link"));

        var endTicks = DateTime.UnixEpoch.Ticks + (End * TimeSpan.TicksPerMillisecond);
        await Assert.That(reply.Properties).IsEqualTo(Map(LockedUntilKey, $"81 {endTicks:x16}"));
        await Assert.That(renewed).IsEqualTo(Body("a1 0a 65 78 70 69 72 61 74 69 6f 6e", $"83 {End:x16}"));
        await client.CloseAsync();
    }

    [Test]
    [Arguments("a3 03 73 2d 31")]
    [Arguments("a0 03 73 2d 31")]
    [Arguments("52 05")]
    [Arguments("45")]
    [Arguments("00 53 05 " + Session)]
    [Arguments(GoDescriptor + "52 05")]
    [Arguments("00 40 " + Session)]
    public async Task Filter_of_another_type_is_refused(string filter)
    {
        var client = await _harness.ConnectAsync();

        await client.Protocol.SendAsync(AttachFrame(First, filter));

        await ExpectRefusalAsync(client, "com.microsoft:argument-error");
        await client.CloseAsync();
    }

    // A comment in the .NET SDK says that the service does not ignore an unknown filter, but refuses the attach. It is about the
    // non-exclusive filter, sent alone. Nothing confirms the other cases.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpConnectionScope.cs#L709-L711
    [Test]
    [Arguments("orders", SelectorFilter, null)]
    [Arguments("sessions", SelectorFilter, null)]
    [Arguments("sessions", NonExclusiveFilter, null)]
    [Arguments("sessions", SessionFilter, SelectorFilter)]
    [Arguments("sessions", SelectorFilter, SessionFilter)]
    public async Task Unknown_filter_is_refused_alone_and_beside_a_session_filter(string address, string first, string? second)
    {
        var client = await _harness.ConnectAsync();
        var filters = second is null ? Container("c1", 2, first) : Container("c1", 4, first, second);

        await client.Protocol.SendAsync(AttachFrameWithFilters(First, filters, address));

        var text = await ExpectRefusalAsync(client, "amqp:not-allowed");
        await Assert.That(text).StartsWith($"The link 'session-{First}' contains invalid filter type.");

        // The refusal neither locks the session nor ends the connection.
        await Assert.That((await AttachAsync(client, Second, Session)).Filter).IsEqualTo(Map(FilterKey, Session));
        await client.CloseAsync();
    }

    [Test]
    public async Task Locked_session_is_refused()
    {
        var client = await _harness.ConnectAsync();
        await AttachAsync(client, First, Session);

        await client.Protocol.SendAsync(AttachFrame(Second, Session));

        var text = await ExpectRefusalAsync(client, "com.microsoft:session-cannot-be-locked");
        await Assert.That(text).StartsWith("The requested session 's-1' cannot be accepted. It may be locked by another receiver.");
        await client.CloseAsync();
    }

    [Test]
    [Arguments("orders")]
    [Arguments("sessions/$DeadLetterQueue")]
    public async Task Session_receiver_on_an_entity_without_sessions_is_refused(string address)
    {
        var client = await _harness.ConnectAsync();

        await client.Protocol.SendAsync(AttachFrame(First, Session, address: address));

        await ExpectRefusalAsync(client, "amqp:not-allowed");
        await client.CloseAsync();
    }

    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/session_receiver_test.go#L214-L245
    [Test]
    public async Task Receiver_without_a_session_is_refused_with_the_text_that_the_Go_test_expects()
    {
        var client = await _harness.ConnectAsync();

        await client.Protocol.SendAsync(AttachFrame(First, filter: null));

        var text = await ExpectRefusalAsync(client, "amqp:not-allowed");
        await Assert.That(text).Contains(
            "It is not possible for an entity that requires sessions to create a non-sessionful message receiver.");
        await client.CloseAsync();
    }

    [Test]
    public async Task Message_without_a_session_is_rejected_and_an_empty_session_is_accepted()
    {
        var client = await _harness.ConnectAsync();

        var answers = await client.SendMessagesAsync("sessions", Frames.Message("body"), Message(""));

        await Assert.That((answers[0].State, answers[0].Error?.Condition)).IsEqualTo((AmqpDescriptor.Rejected, "amqp:not-allowed"));
        await Assert.That(answers[1].State).IsEqualTo(AmqpDescriptor.Accepted);
        await client.CloseAsync();
    }

    // The Python test waits longer than 65 seconds after it asked for 70.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_sessions.py#L1549
    [Test]
    [Arguments(null, 65_000)]
    [Arguments(Null, 65_000)]
    [Arguments("70 00 01 11 70", 70_000)]
    [Arguments("80 00 00 00 00 00 01 11 70", 70_000)]
    [Arguments("71 00 01 11 70", 70_000)]
    [Arguments("81 00 00 00 00 00 01 11 70", 70_000)]
    [Arguments("60 03 e8", 1_000)]
    [Arguments("52 64", 100)]
    [Arguments("55 64", 100)]
    public async Task Wait_for_a_session_ends_after_the_time_of_the_client(string? timeout, int milliseconds)
    {
        var client = await _harness.ConnectAsync();
        await client.Protocol.SendAsync(AttachFrame(First, Null, timeout: timeout));
        await client.Protocol.ExpectNothingElseAsync();

        _harness.ConnectionClock.Advance(TimeSpan.FromMilliseconds(milliseconds - 1));
        await client.Protocol.ExpectNothingElseAsync();
        _harness.ConnectionClock.Advance(TimeSpan.FromMilliseconds(1));

        await ExpectRefusalAsync(client, "com.microsoft:timeout");
        await client.CloseAsync();
    }

    [Test]
    [Arguments("70 ff ff ff ff")]
    [Arguments("81 7f ff ff ff ff ff ff ff")]
    public async Task Very_long_wait_is_accepted(string timeout)
    {
        var client = await _harness.ConnectAsync();
        await client.Protocol.SendAsync(AttachFrame(First, Null, timeout: timeout));
        await client.Protocol.ExpectNothingElseAsync();

        _harness.ConnectionClock.Advance(TimeSpan.FromDays(1));
        await client.Protocol.ExpectNothingElseAsync();

        await client.CloseAsync();
    }

    [Test]
    [Arguments("54 ff")]
    [Arguments("81 80 00 00 00 00 00 00 00")]
    [Arguments("a1 01 35")]
    public async Task Invalid_time_is_refused(string timeout)
    {
        var client = await _harness.ConnectAsync();

        await client.Protocol.SendAsync(AttachFrame(First, Null, timeout: timeout));

        await ExpectRefusalAsync(client, "com.microsoft:argument-error");
        await client.CloseAsync();
    }

    [Test]
    public async Task Other_links_work_while_an_attach_waits_and_a_message_ends_the_wait()
    {
        var client = await _harness.ConnectAsync();
        await client.Protocol.SendAsync(AttachFrame(First, Null));
        await client.EnqueueAsync([1]);
        await client.ReceiveAsync();

        // Another connection sends, so that its frames do not hide the reply.
        var other = await _harness.ConnectAsync();
        await other.SendMessagesAsync("sessions", Message("s-1"));

        var reply = await client.Protocol.SkipToAsync<SessionAttach>();
        await Assert.That(reply.Filter).IsEqualTo(Map(FilterKey, Session));
        await other.CloseAsync();
        await client.CloseAsync();
    }

    [Test]
    [Arguments("detach")]
    [Arguments("end")]
    [Arguments("close")]
    [Arguments("disconnect")]
    public async Task Link_that_ends_while_it_waits_gets_no_session(string end)
    {
        var client = await _harness.ConnectAsync();
        await client.Protocol.SendAsync(AttachFrame(First, Null));
        await client.Protocol.ExpectNothingElseAsync();

        switch (end)
        {
            case "detach":
                await client.Protocol.SendAsync(Frames.Detach(First));
                await client.Protocol.SkipToAsync<Detach>();
                break;
            case "end":
                await client.Protocol.SendAsync(Frames.End());
                await client.Protocol.SkipToAsync<End>();
                break;
            case "close":
                await client.CloseAsync();
                break;
            default:
                client.Protocol.Disconnect();
                await client.WaitForEndAsync();
                break;
        }

        // The other client can lock the session only if the first one has not got it.
        var other = await _harness.ConnectAsync();
        await other.SendMessagesAsync("sessions", Message("s-1"));
        var reply = await AttachAsync(other, First, Null);
        await Assert.That(reply.Filter).IsEqualTo(Map(FilterKey, Session));
        await Assert.That((await ReceiveAsync(other, First)).DeliveryCount).IsEqualTo(0u);
        await other.CloseAsync();
    }

    [Test]
    public async Task Lost_lock_detaches_the_link_without_a_request()
    {
        var client = await _harness.ConnectAsync();
        await AttachAsync(client, First, Session);

        _harness.BrokerClock.Advance(TimeSpan.FromMinutes(1));

        var detach = await client.Protocol.ExpectAsync<Detach>();
        await Assert.That((detach.Handle, detach.Closed, detach.Error?.Condition)).IsEqualTo((First, true, "com.microsoft:session-lock-lost"));
        await client.CloseAsync();
    }

    // Clients accept a session again as soon as they have the answer to the detach.
    [Test]
    [Arguments("detach")]
    [Arguments("end")]
    [Arguments("close")]
    public async Task Session_is_free_when_the_client_has_the_answer(string end)
    {
        var client = await _harness.ConnectAsync();
        var other = await _harness.ConnectAsync();
        await client.SendMessagesAsync("sessions", Message("s-1"));
        for (var round = 0; round < 20; round++)
        {
            await AttachAsync(client, First, Session);
            await ReceiveAsync(client, First);
            if (end == "detach")
            {
                await client.Protocol.SendAsync(Frames.Detach(First));
                await client.Protocol.SkipToAsync<Detach>();
            }
            else if (end == "end")
            {
                await client.Protocol.SendAsync(Frames.End());
                await client.Protocol.SkipToAsync<End>();
                await client.Protocol.SendAsync(Frames.Begin(incomingWindow: 100_000));
                await client.Protocol.SkipToAsync<Begin>();
            }
            else
            {
                await client.CloseAsync();
                client = await _harness.ConnectAsync();
            }

            await AttachAsync(other, First, Session);
            await other.Protocol.SendAsync(Frames.Detach(First));
            await other.Protocol.SkipToAsync<Detach>();
        }

        await client.CloseAsync();
        await other.CloseAsync();
    }

    // Java uses the session id as the name of the link.
    [Test]
    public async Task Link_with_the_same_name_takes_over_the_session()
    {
        var client = await _harness.ConnectAsync();
        await AttachAsync(client, First, Session, name: "s-1");

        await client.Protocol.SendAsync(AttachFrame(Second, Session, name: "s-1"));

        await Assert.That((await client.Protocol.ExpectAsync<Detach>()).Error?.Condition).IsEqualTo("amqp:link:stolen");
        await Assert.That((await client.Protocol.ExpectAsync<SessionAttach>()).Filter).IsEqualTo(Map(FilterKey, Session));
        await client.CloseAsync();
    }

    // After a batch that is not full, .NET drains the link of a session and waits for the answer.
    [Test]
    public async Task Drain_delivers_what_is_there_and_is_answered()
    {
        var client = await _harness.ConnectAsync();
        await client.SendMessagesAsync("sessions", Message("s-1"), Message("other"), Message("s-1"));
        await AttachAsync(client, First, Session);

        await client.Protocol.SendAsync(Frames.LinkFlow(First, credit: 10, drain: true, incomingWindow: 100_000));

        await client.Protocol.ExpectAsync<Transfer>();
        await client.Protocol.ExpectAsync<Transfer>();
        var flow = await client.Protocol.ExpectAsync<Flow>();
        await Assert.That((flow.Handle, flow.DeliveryCount, flow.LinkCredit, flow.Drain)).IsEqualTo((First, 10u, 0u, true));
        await client.CloseAsync();
    }

    [Test]
    public async Task Requests_that_name_the_link_change_its_session()
    {
        var client = await _harness.ConnectAsync();
        await AttachAsync(client, First, Session, name: "link");
        await client.AttachAsync("sessions/$management");

        // {"expiration": now + 1 minute}. The time is 0x019000000000 + 30,000 + 60,000 milliseconds.
        _harness.BrokerClock.Advance(TimeSpan.FromSeconds(30));
        await Assert.That(ReadBody(await client.SendAsync(Renew, StateBody(Session), linkName: "link")))
            .IsEqualTo(Body("a1 0a 65 78 70 69 72 61 74 69 6f 6e", "83 00 00 01 90 00 01 5f 90"));

        // The empty string of JavaScript arrives as two quotation marks.
        await client.SendAsync(SetState, StateBody(Session, "a0 02 22 22"), linkName: "link");
        await Assert.That(await ReadStateAsync(client, "link")).IsEqualTo(StateReply("a0 02 22 22"));
        await client.SendAsync(SetState, StateBody(Session, "a0 00"), linkName: "link");
        await Assert.That(await ReadStateAsync(client, "link")).IsEqualTo(StateReply("a0 00"));
        await client.SendAsync(SetState, StateBody(Session, Null), linkName: "link");
        await Assert.That(await ReadStateAsync(client, "link")).IsEqualTo(StateReply(Null));
        await client.CloseAsync();
    }

    [Test]
    [Arguments(Renew)]
    [Arguments(GetState)]
    [Arguments(SetState)]
    public async Task Receiver_that_lost_its_session_cannot_change_that_of_the_next_one(string operation)
    {
        var first = await _harness.ConnectAsync();
        await AttachAsync(first, First, Session, name: "link");
        await first.AttachAsync("sessions/$management");
        _harness.BrokerClock.Advance(TimeSpan.FromMinutes(1));
        await first.Protocol.SkipToAsync<Detach>();
        var second = await _harness.ConnectAsync();
        await AttachAsync(second, First, Session, name: "link");
        await second.AttachAsync("sessions/$management");
        await second.SendAsync(SetState, StateBody(Session, "a0 01 05"), linkName: "link");

        // Status 410 with the condition that tells .NET it is the session, and not a message.
        var refusal = Convert.ToHexString(await first.SendAsync(operation, StateBody(Session, "a0 01 09"), linkName: "link"));

        await Assert.That(refusal).Contains(Normalize("73 74 61 74 75 73 43 6f 64 65 71 00 00 01 9a"));
        await Assert.That(refusal).Contains(Convert.ToHexString(Encoding.ASCII.GetBytes("com.microsoft:session-lock-lost")));
        await Assert.That(await ReadStateAsync(second, "link")).IsEqualTo(StateReply("a0 01 05"));

        // The lock of the second receiver still ends at its first time.
        _harness.BrokerClock.Advance(TimeSpan.FromSeconds(60));
        await second.Protocol.SkipToAsync<Detach>();
        await first.CloseAsync();
        await second.CloseAsync();
    }

    [Test]
    public async Task Request_for_another_session_than_that_of_the_link_is_refused_and_a_request_without_a_link_is_accepted()
    {
        var client = await _harness.ConnectAsync();
        await AttachAsync(client, First, Session, name: "link");
        await AttachAsync(client, Second, OtherSession, name: "other link");
        await client.AttachAsync("sessions/$management");

        var refusal = Convert.ToHexString(await client.SendAsync(GetState, StateBody(Session), linkName: "other link"));
        var accepted = await client.SendAsync(GetState, StateBody(Session));

        await Assert.That(refusal).Contains(Normalize("73 74 61 74 75 73 43 6f 64 65 71 00 00 01 90"));
        await Assert.That(ReadBody(accepted)).IsEqualTo(StateReply(Null));
        await client.CloseAsync();
    }

    // The name of a link is unique only in its AMQP session.
    [Test]
    [Arguments(Renew)]
    [Arguments(GetState)]
    [Arguments(SetState)]
    public async Task Links_with_one_name_in_two_AMQP_sessions_are_told_apart_by_the_session_id(string operation)
    {
        var client = await _harness.ConnectAsync();
        await client.AttachAsync("sessions/$management");
        ushort channel = 1;
        foreach (var session in (string[])[Session, OtherSession])
        {
            await client.Protocol.SendAsync(Frames.Begin(channel, incomingWindow: 100_000));
            await client.Protocol.SkipToAsync<Begin>();
            await client.Protocol.SendAsync(AttachFrame(First, session, name: "receiver", channel: channel++));
            await client.Protocol.SkipToAsync<SessionAttach>();
        }

        foreach (var session in (string[])[Session, OtherSession])
        {
            var reply = Convert.ToHexString(await client.SendAsync(operation, StateBody(session), linkName: "receiver"));
            await Assert.That(reply).Contains(Normalize("73 74 61 74 75 73 43 6f 64 65 71 00 00 00 c8"));
        }

        await client.CloseAsync();
    }

    [After(Test)]
    public async Task Engine_caught_no_exception() => await Assert.That(_harness.Server.InternalErrors).IsEmpty();

    private static async Task<SessionAttach> AttachAsync(ManagementClient client, uint handle, string filter, string? name = null)
    {
        await client.Protocol.SendAsync(AttachFrame(handle, filter, name: name));
        return await client.Protocol.SkipToAsync<SessionAttach>();
    }

    private static byte[] AttachFrame(
        uint handle, string? filter, string address = "sessions", string? timeout = null, string? name = null, ushort channel = 0) =>
        AttachFrameWithFilters(handle, filter is null ? null : Map(FilterKey, filter), address, timeout, name, channel);

    /// <summary>An attach whose source and properties are literal bytes. The filters are a whole map.</summary>
    private static byte[] AttachFrameWithFilters(
        uint handle, string? filters, string address, string? timeout = null, string? name = null, ushort channel = 0) =>
        Frames.Encode(new AmqpAttach
        {
            Name = Encoding.UTF8.GetBytes(name ?? $"session-{handle}"),
            Handle = handle,
            IsReceiver = true,
            SenderSettleMode = AmqpSenderSettleMode.Unsettled,
            ReceiverSettleMode = AmqpReceiverSettleMode.Second,
            Source = Hex(filters is null
                ? "00 53 28" + Container("c0", 1, Text(address))
                : "00 53 28" + Container("c0", 8, Text(address), "40 40 40 40 40 40", filters)),
            Target = Frames.Target("client"),
            Properties = timeout is null ? default : Hex(Map(TimeoutKey, timeout)),
        }, channel);

    private static async Task<string?> ExpectRefusalAsync(ManagementClient client, string condition)
    {
        await Assert.That((await client.Protocol.ExpectAsync<Attach>()).HasSource).IsFalse();
        var detach = await client.Protocol.ExpectAsync<Detach>();
        await Assert.That((detach.Closed, detach.Error?.Condition)).IsEqualTo((true, condition));
        return detach.Error?.Description;
    }

    private static async Task<(uint DeliveryCount, byte[] Message)> ReceiveAsync(ManagementClient client, uint handle)
    {
        await client.Protocol.SendAsync(Frames.LinkFlow(handle, credit: 1, incomingWindow: 100_000));
        var message = (await client.Protocol.SkipToAsync<Transfer>()).Payload;
        return (AmqpMessageHeader.Decode(SectionScanner.Scan(message).Header.Slice(message)).DeliveryCount, message);
    }

    private static async Task<string> ReadStateAsync(ManagementClient client, string linkName) =>
        ReadBody(await client.SendAsync(GetState, StateBody(Session), linkName: linkName));

    private static string ReadBody(byte[] reply) => Convert.ToHexString(SectionScanner.Scan(reply).Body.Slice(reply));

    // The keys are the strings "session-id" and "session-state".
    private static byte[] StateBody(string session, string state = Null) => Hex(Container(
        "c1", 4, "a1 0a 73 65 73 73 69 6f 6e 2d 69 64", session, "a1 0d 73 65 73 73 69 6f 6e 2d 73 74 61 74 65", state));

    private static string StateReply(string state) => Body("a1 0d 73 65 73 73 69 6f 6e 2d 73 74 61 74 65", state);

    private static string Body(string key, string value) => Normalize("00 53 77" + Map(key, value));

    /// <summary>A message with the session in the group id, the eleventh property, and one data section.</summary>
    private static byte[] Message(string session) => Hex(
        "00 53 73" + Container("c0", 11, "40 40 40 40 40 40 40 40 40 40", Text(session)) + "00 53 75 a0 01 01");

    private static string Map(string key, string value) => Container("c1", 2, key, value);

    /// <summary>A list or map with a size and a count of one byte.</summary>
    private static string Container(string code, byte count, params string[] values)
    {
        var body = Normalize(string.Concat(values));
        return Normalize($"{code} {(body.Length / 2) + 1:x2} {count:x2} {body}");
    }

    private static string Text(string value) => $"a1 {value.Length:x2} {Convert.ToHexString(Encoding.ASCII.GetBytes(value))}";

    private static string Normalize(string hex) => Convert.ToHexString(Hex(hex));

    /// <summary>The parts of an attach that a session receiver reads, in hexadecimal.</summary>
    private sealed record SessionAttach(
        string? Address, string Filter, string Target, string Properties, AmqpSenderSettleMode SenderSettleMode, AmqpReceiverSettleMode ReceiverSettleMode)
        : IServerFrame<SessionAttach>
    {
        public static ulong Code => AmqpDescriptor.Attach;

        public static SessionAttach Decode(RawFrame frame)
        {
            var attach = AmqpAttach.Decode(frame.Body);
            if (attach.Source.IsEmpty)
            {
                throw new InvalidOperationException("The server refused the link.");
            }

            var source = AmqpSource.Decode(attach.Source);
            return new SessionAttach(
                source.Address.HasValue ? Encoding.UTF8.GetString(source.Address.Value) : null,
                Convert.ToHexString(source.Filter),
                Convert.ToHexString(attach.Target),
                Convert.ToHexString(attach.Properties),
                attach.SenderSettleMode,
                attach.ReceiverSettleMode);
        }
    }
}
