using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Cbs;
using Route127.Azure.Protocol.RequestResponse;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class CbsNodeTests
{
    private const string Accepted = "status-code=71 00 00 00 ca;status-description=a1 08 41 63 63 65 70 74 65 64";
    private const string NullBody = "00 53 77 40";
    private const string Signature = "c2VjcmV0LXNpZ25hdHVyZQ%3d%3d";
    private const string Token = $"SharedAccessSignature sr=sb%3a%2f%2flocalhost%2fqueue.1&sig={Signature}&se=1767225600&skn=RootManageSharedAccessKey";

    // 2026-01-01T00:00:00Z, which is also the "se" field of the token.
    private const long Expiry = 1767225600;
    private static readonly DateTime ExpiryTime = DateTime.UnixEpoch.AddSeconds(Expiry);

    private readonly HookedClock _clock = new(new DateTimeOffset(ExpiryTime).AddHours(-1));
    private readonly RecordingLogger _logger = new();
    private readonly object _session = new();
    private readonly CbsNode _node;
    private readonly TestClient _client;

    public CbsNodeTests()
    {
        _node = new CbsNode(path => !path.StartsWith("missing", StringComparison.Ordinal), new WaitingResponses(new MemoryBudget(long.MaxValue)), _clock, _logger);
        _client = new TestClient(context => _node.TryAttach(context, CancellationToken.None, out var result)
            ? result.Result
            : new LinkAttachResult { Refusal = new AmqpErrorInfo("not-this-node", null) });
    }

    /// <summary>How one SDK opens its links and sends a token.</summary>
    public sealed record SdkShape(
        string Sdk,
        string SenderName,
        string ReceiverName,
        string? ReceiverTarget,
        SenderSettleMode SenderMode,
        SenderSettleMode ReceiverMode,
        bool IsSettled,
        string DeliveryTag,
        string MessageId,
        string? ReplyTo,
        string? Expiration)
    {
        public override string ToString() => Sdk;
    }

    public static IEnumerable<Func<SdkShape>> Sdks()
    {
        const string Uuid = "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff";
        const string Tag = "30 31 32 33";
        const string Guid = "2f1c0d9e8b7a46f5a4b3c2d1e0f9a8b7";
        const string GoAddress = "$cbs$$cbs-reply-to-11111111-2222-3333-4444-555555555555";
        var timestamp = Wire.Write((ref AmqpWriter writer) => writer.WriteTimestamp(Expiry * 1000));

        // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/RequestResponseAmqpLink.cs
        // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/Cbs/AmqpCbsLink.cs
        yield return () => new(
            ".NET", "duplex1:1:1:sender", "duplex1:1:1:receiver", Guid, SenderSettleMode.Settled, SenderSettleMode.Settled,
            IsSettled: true, DeliveryTag: "", Text("request1"), Guid, timestamp);

        // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/core/azure-core-amqp/src/main/java/com/azure/core/amqp/implementation/RequestResponseChannel.java
        // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/core/azure-core-amqp/src/main/java/com/azure/core/amqp/implementation/ClaimsBasedSecurityChannel.java
        yield return () => new(
            "Java", "cbs", "cbs", "cbs-client-reply-to", SenderSettleMode.Settled, SenderSettleMode.Settled,
            IsSettled: true, Tag, "53 01", "cbs-client-reply-to", timestamp);

        // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/cbs.py
        // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/management_link.py
        yield return () => new(
            "Python", "sender-link-1", "receiver-link-2", "$cbs", SenderSettleMode.Unsettled, SenderSettleMode.Unsettled,
            IsSettled: false, Tag, Uuid, ReplyTo: null, timestamp);

        // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/core/core-amqp/src/cbs.ts
        yield return () => new(
            "JavaScript", "js-sender", "cbs-1234", ReceiverTarget: null, SenderSettleMode.Mixed, SenderSettleMode.Mixed,
            IsSettled: false, Tag, Text("11111111-2222-3333-4444-555555555555"), "cbs-1234", Expiration: null);

        // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/internal/rpc.go
        // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/internal/cbs.go
        yield return () => new(
            "Go", "go-sender", "go-receiver", GoAddress, SenderSettleMode.Mixed, SenderSettleMode.Settled,
            IsSettled: false, Tag, Text("22222222-2222-3333-4444-555555555555"), GoAddress, Text("1767225600"));
    }

    [Test]
    [MethodDataSource(nameof(Sdks))]
    public async Task Accepts_the_token_of_each_SDK(SdkShape sdk)
    {
        var sender = _client.OpenSender(_session, sdk.SenderName, mode: sdk.SenderMode);
        var receiver = _client.OpenReceiver(_session, sdk.ReceiverName, target: sdk.ReceiverTarget, mode: sdk.ReceiverMode);

        sender.Send(Request(sdk.MessageId, sdk.ReplyTo, expiration: sdk.Expiration), sdk.IsSettled, sdk.DeliveryTag);

        await Assert.That(receiver.Responses).IsEquivalentTo([new TestResponse(sdk.ReplyTo, sdk.MessageId, Accepted, NullBody)]);
        await Assert.That(receiver.Link.Transfers[0].Settled).IsEqualTo(sdk.ReceiverMode == SenderSettleMode.Settled);
        await Assert.That(sender.Outcomes).IsEquivalentTo(sdk.IsSettled ? [] : new[] { "Accepted" });
        await Assert.That(Tokens.GetExpiry("sb://localhost/queue.1")).IsEqualTo(ExpiryTime);
    }

    [Test]
    public async Task Request_link_gets_credit_and_a_size_limit()
    {
        var sender = _client.OpenSender(_session);

        await Assert.That(sender.Link.GrantedCredit).IsEqualTo(100u);
        await Assert.That(sender.Result.MaxMessageSize).IsGreaterThan(0ul).And.IsLessThanOrEqualTo((ulong)int.MaxValue);
    }

    [Test]
    [Arguments("$cbs")]
    [Arguments("$CBS")]
    [Arguments("/$cbs")]
    [Arguments("amqps://localhost/$cbs")]
    public async Task Resolver_finds_the_node_by_the_last_part_of_the_address(string address)
    {
        var client = TestClient.For(new ServiceBusLinkResolver(BrokerWithQueue(), new MemoryBudget(long.MaxValue), _clock, _logger));
        var sender = client.OpenSender(_session, address: address);
        var receiver = client.OpenReceiver(_session, address: "$cbs");

        sender.Send(Request());

        await Assert.That(receiver.Responses.Single().Properties).IsEqualTo(Accepted);
    }

    [Test]
    [Arguments("queue.1")]
    [Arguments("$cbs/queue.1")]
    [Arguments("$cbsx")]
    [Arguments(null)]
    public async Task Resolver_refuses_other_addresses(string? address)
    {
        var client = TestClient.For(new ServiceBusLinkResolver(new FakeBroker(), new MemoryBudget(long.MaxValue), _clock, _logger));

        var result = client.Attach(_session, new FakeAmqpLink(), "link", LinkDirection.Incoming, address);

        await Assert.That(result.Refusal?.Condition).IsEqualTo("amqp:not-found");
    }

    [Test]
    public async Task Resolver_can_get_further_nodes()
    {
        var expected = new LinkAttachResult { Incoming = new RecordingIncomingLink() };
        var client = TestClient.For(new ServiceBusLinkResolver(new FakeBroker(), new MemoryBudget(long.MaxValue), _clock, _logger, [new OtherNode("a", new()), new OtherNode("b", expected)]));

        var result = client.Attach(_session, new FakeAmqpLink(), "link", LinkDirection.Incoming, "b");

        await Assert.That(result).IsSameReferenceAs(expected);
    }

    [Test]
    [Arguments("a1 03 61 2e 62")]
    [Arguments("a3 03 61 2e 62")]
    [Arguments("a0 03 61 2e 62")]
    public async Task Token_can_be_a_string_symbol_or_binary(string token)
    {
        await Assert.That(Send(Request(token: token)).Properties).IsEqualTo(Accepted);
    }

    [Test]
    [Arguments("40")]
    [Arguments("a1 00")]
    [Arguments("a1 02 20 20")]
    [Arguments("a0 00")]
    [Arguments("54 01")]
    [Arguments("c1 01 00")]
    [Arguments("00 53 01 a1 01 61")]
    [Arguments(null)]
    public async Task Missing_or_malformed_token_gives_400(string? token)
    {
        var request = token is null ? Join(Properties((0, Text("id"))), PutToken()) : Request(token: token);

        await Assert.That(Send(request)).IsEqualTo(Failure(400, "The token is missing or malformed."));
        await Assert.That(_logger.GetTexts(LogLevel.Debug).Single()).Contains("400");
    }

    [Test]
    public async Task Data_body_gives_400()
    {
        var request = Join(Properties((0, Text("id"))), PutToken(), Wire.Bytes(Data));

        await Assert.That(Send(request)).IsEqualTo(Failure(400, "The token is missing or malformed."));
    }

    [Test]
    [Arguments("a1 06 64 65 6c 65 74 65", "The operation 'delete' is not supported.")]
    [Arguments("a1 03 61 0a 62", "The operation 'ab' is not supported.")]
    [Arguments("54 01", "The request does not name an operation.")]
    [Arguments(null, "The request does not name an operation.")]
    public async Task Other_operation_gives_400(string? operation, string description)
    {
        (string, string)[] properties = operation is null ? [("name", Text("a"))] : [("name", Text("a")), ("operation", operation)];

        var response = Send(Join(Properties((0, Text("id"))), ApplicationProperties(properties), Value(Text(Token))));

        await Assert.That(response).IsEqualTo(Failure(400, description));
        await Assert.That(_logger.GetTexts(LogLevel.Debug).Single()).Contains(description);
    }

    [Test]
    public async Task Request_in_a_transaction_gives_400()
    {
        var sender = _client.OpenSender(_session);
        var receiver = _client.OpenReceiver(_session);

        sender.Send(Request(), transactionId: "01");

        await Assert.That(receiver.Responses.Single())
            .IsEqualTo(Failure(400, "The operation 'put-token' cannot be part of a transaction."));
        await Assert.That(Tokens.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Request_without_message_id_gets_a_response_without_correlation_id()
    {
        var response = Send(Join(PutToken(), Value(Text(Token))));

        await Assert.That(response).IsEqualTo(new TestResponse(null, "", Accepted, NullBody));
    }

    [Test]
    [Arguments("83 00 00 01 9b 77 11 96 80", 1767229200L)]
    [Arguments("a1 0a 31 37 36 37 32 32 39 32 30 30", 1767229200L)]
    [Arguments("a3 0a 31 37 36 37 32 32 39 32 30 30", 1767229200L)]
    [Arguments("81 00 00 00 00 69 55 c7 10", 1767229200L)]
    [Arguments("80 00 00 00 00 69 55 c7 10", 1767229200L)]
    [Arguments("71 69 55 c7 10", 1767229200L)]
    [Arguments("82 41 da 55 71 c4 00 00 00", 1767229200L)]
    [Arguments("a1 04 73 6f 6f 6e", Expiry)]
    [Arguments("a1 00", Expiry)]
    [Arguments("80 ff ff ff ff ff ff ff ff", Expiry)]
    [Arguments("41", Expiry)]
    [Arguments("40", Expiry)]
    [Arguments("c1 01 00", Expiry)]
    [Arguments("00 53 01 54 01", Expiry)]
    [Arguments(null, Expiry)]
    public async Task Reads_every_form_of_expiration_and_falls_back_to_the_token(string? expiration, long expected)
    {
        await Assert.That(Send(Request(expiration: expiration)).Properties).IsEqualTo(Accepted);
        await Assert.That(Tokens.GetExpiry("sb://localhost/queue.1")).IsEqualTo(DateTime.UnixEpoch.AddSeconds(expected));
    }

    [Test]
    [Arguments("eyJh.eyJz.c2ln")]
    [Arguments("SharedAccessSignature ")]
    [Arguments("SharedAccessSignature sr=a&sig=b&skn=c")]
    [Arguments("SharedAccessSignature sr=a&sig=b&se=tomorrow&skn=c")]
    [Arguments("SharedAccessSignature sr=a&sig=b&se=12x&skn=c")]
    [Arguments("SharedAccessSignature sr=a&sig=b&se=99999999999999999999999&skn=c")]
    [Arguments("anything")]
    public async Task Token_without_a_readable_expiry_is_accepted(string token)
    {
        await Assert.That(Send(Request(token: Text(token))).Properties).IsEqualTo(Accepted);
        await Assert.That(Tokens.GetExpiry("sb://localhost/queue.1")).IsEqualTo(DateTime.MaxValue);
    }

    [Test]
    [Arguments("a1 13 39 32 32 33 33 37 32 30 33 36 38 35 34 37 37 35 38 30 37")]
    [Arguments("83 7f ff ff ff ff ff ff ff")]
    public async Task Expiry_beyond_the_range_of_a_date_never_comes(string expiration)
    {
        await Assert.That(Send(Request(expiration: expiration)).Properties).IsEqualTo(Accepted);
        await Assert.That(Tokens.GetExpiry("sb://localhost/queue.1")).IsEqualTo(DateTime.MaxValue);
    }

    [Test]
    [Arguments("sb://localhost/queue.1")]
    [Arguments("amqp://localhost:5672/queue.1/$management")]
    [Arguments("http://localhost/")]
    [Arguments("sb://localhost")]
    [Arguments("sb://")]
    [Arguments("sb://localhost/$cbs")]
    [Arguments("sb://localhost/$management")]
    [Arguments("missing")]
    [Arguments("localhost")]
    [Arguments("")]
    public async Task Accepts_an_audience_that_does_not_name_a_missing_entity(string audience)
    {
        await Assert.That(Send(Request(audience: audience)).Properties).IsEqualTo(Accepted);
        await Assert.That(Tokens.GetExpiry(audience)).IsEqualTo(ExpiryTime);
    }

    // Same scenario as TestNewClientNewSenderNotFound and TestNewClientNewReceiverNotFound in Go:
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/client_test.go#L151-L196
    [Test]
    [Arguments("sb://localhost/missing", "missing")]
    [Arguments("amqp://localhost:5672/missing/$management", "missing")]
    [Arguments("sb://localhost/missing%20topic/Subscriptions/s", "missing topic/Subscriptions/s")]
    public async Task Audience_of_a_missing_entity_gives_404(string audience, string path)
    {
        var response = Send(Request(audience: audience));

        await Assert.That(response.Properties).StartsWith("status-code=71 00 00 01 94;");
        var texts = _logger.GetTexts(LogLevel.Debug);
        await Assert.That(texts.Single()).Contains("The messaging entity '").And.Contains($"/{path}' could not be found.");
        await Assert.That(Tokens.Count).IsEqualTo(0);
    }

    // The answer repeats the path, and with it the query. The client gets it, but not the log.
    [Test]
    [Arguments("sb://localhost/missing?sig=secret")]
    [Arguments("sb://localhost/missing%3Fsig=secret")]
    [Arguments("sb://localhost/missing%253Fsig=secret")]
    public async Task Query_of_the_audience_of_a_missing_entity_is_not_logged(string audience)
    {
        var response = Send(Request(audience: audience));

        await Assert.That(response.Properties).StartsWith("status-code=71 00 00 01 94;");
        var entry = _logger.Entries.Single().Text;
        await Assert.That(entry).Contains("with status 404: (not logged, because the address has a query)").And.DoesNotContain("secret");
    }

    [Test]
    public async Task Long_audiences_stay_distinct()
    {
        var start = new string('a', 5000);

        await Assert.That(Send(Request(audience: start + "1")).Properties).IsEqualTo(Accepted);
        await Assert.That(Send(Request(audience: start + "2")).Properties).IsEqualTo(Accepted);
        await Assert.That(Tokens.Count).IsEqualTo(2);
    }

    // The behaviour of TestNamespaceNegotiateClaimRenewal:
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/internal/namespace_test.go#L99
    [Test]
    public async Task Renewal_replaces_the_expiry_time()
    {
        Send(Request());
        Send(Request(audience: "SB://LOCALHOST/queue.1", expiration: Text($"{Expiry + 3600}")));

        _clock.SetUtcNow(new DateTimeOffset(ExpiryTime).AddMinutes(1));

        await Assert.That(Tokens.Count).IsEqualTo(1);
        await Assert.That(Tokens.GetExpiry("sb://localhost/queue.1")).IsEqualTo(ExpiryTime.AddHours(1));
        await Assert.That(GetExpired()).IsEmpty();
    }

    [Test]
    public async Task Limits_the_audiences_of_a_connection()
    {
        var sender = _client.OpenSender(_session);
        var receiver = _client.OpenReceiver(_session, credit: 2000);
        for (var i = 0; i < 1000; i++)
        {
            sender.Send(Request(audience: $"sb://localhost/{i}"));
        }

        sender.Send(Request(audience: "sb://localhost/1000"));
        sender.Send(Request(audience: "sb://localhost/0"));

        var responses = receiver.Responses;
        await Assert.That(responses.Take(1000).All(response => response.Properties == Accepted)).IsTrue();
        await Assert.That(responses[1000])
            .IsEqualTo(Failure(403, "The maximum number of '1000' tokens per connection has been reached."));
        await Assert.That(responses[1001].Properties).IsEqualTo(Accepted);
    }

    // The timer runs on the thread pool, where the exception would end the process.
    [Test]
    public async Task Expired_token_is_removed_later_when_there_was_no_memory()
    {
        var sender = _client.OpenSender(_session);
        _client.OpenReceiver(_session);
        sender.Send(Request(audience: "first"));
        _clock.OnNextRead = () => throw new OutOfMemoryException();

        _clock.Advance(TimeSpan.FromHours(1));
        await Assert.That(GetExpired()).IsEmpty();
        await Assert.That(_logger.GetTexts(LogLevel.Error).Length).IsEqualTo(1);

        _clock.Advance(ConnectionTokens.RetryDelay);
        await Assert.That(GetExpired().Single()).Contains("first");
        await Assert.That(_logger.GetTexts(LogLevel.Error).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Expired_token_is_logged_once_and_the_links_stay_open()
    {
        var sender = _client.OpenSender(_session);
        var receiver = _client.OpenReceiver(_session);
        sender.Send(Request(audience: "first"));
        sender.Send(Request(audience: "second", expiration: Text($"{Expiry + 60}")));
        sender.Send(Request(audience: "far", expiration: Text($"{Expiry + (365 * 86400)}")));

        _clock.Advance(TimeSpan.FromMinutes(59));
        await Assert.That(GetExpired()).IsEmpty();

        _clock.Advance(TimeSpan.FromMinutes(1));
        await Assert.That(GetExpired().Single()).Contains("first");

        _clock.Advance(TimeSpan.FromDays(1));
        await Assert.That(GetExpired().Length).IsEqualTo(2);

        // Longer than one timer can wait.
        _clock.Advance(TimeSpan.FromDays(300));
        await Assert.That(GetExpired().Length).IsEqualTo(2);
        _clock.Advance(TimeSpan.FromDays(65));
        await Assert.That(GetExpired().Length).IsEqualTo(3);

        await Assert.That(sender.Link.IsDetached || receiver.Link.IsDetached).IsFalse();
        sender.Send(Request(audience: "first"));
        await Assert.That(receiver.Responses[^1].Properties).IsEqualTo(Accepted);
    }

    // The behaviour of TestAMQPLinksCBSLinkStillOpen:
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/internal/amqpLinks_test.go#L424
    [Test]
    public async Task Link_that_was_left_open_does_not_block_a_new_pair()
    {
        _client.OpenSender(new object());

        await Assert.That(Send(Request()).Properties).IsEqualTo(Accepted);
    }

    [Test]
    public async Task Tokens_belong_to_one_connection()
    {
        var other = new ConnectionInfo(_client.Connection.ConnectionId, null, false, false);

        Send(Request());

        await Assert.That(Tokens.Count).IsEqualTo(1);
        await Assert.That(_node.GetTokens(other).Count).IsEqualTo(0);
    }

    [Test]
    public async Task New_links_for_each_token_leave_nothing_behind()
    {
        var links = new List<WeakReference>();
        for (var i = 0; i < 10_000; i++)
        {
            links.Add(OpenSendAndClose($"sb://localhost/{i % 10}"));
        }

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        await Assert.That(_node.SessionCount).IsEqualTo(0);
        await Assert.That(Tokens.Count).IsEqualTo(10);

        // The last ones can still be in a register or on the stack.
        await Assert.That(links.Count(link => link.IsAlive)).IsLessThan(10);
    }

    [Test]
    public async Task Tokens_and_their_timer_end_with_the_connection()
    {
        Send(Request());
        var tokens = Tokens;
        await Assert.That(_node.ConnectionCount).IsEqualTo(1);

        _node.OnConnectionEnded(_client.Connection);

        await Assert.That(_node.ConnectionCount).IsEqualTo(0);
        await Assert.That(tokens.Count).IsEqualTo(0);
        _clock.Advance(TimeSpan.FromDays(1));
        await Assert.That(GetExpired()).IsEmpty();
    }

    [Test]
    public async Task Accepted_token_is_logged_with_its_audience_on_one_line()
    {
        Send(Request(audience: "sb://localhost/a\nb"));

        var entry = _logger.GetTexts(LogLevel.Debug).Single();
        await Assert.That(entry).Contains(@": accepted a token for sb://localhost/a\u000Ab.");
    }

    [Test]
    public async Task Password_and_query_of_an_audience_are_not_logged()
    {
        Send(Request(audience: "sb://user:secret@localhost/q?sig=secret"));

        var entry = _logger.GetTexts(LogLevel.Debug).Single();
        await Assert.That(entry).Contains(": accepted a token for sb://localhost/q.");
    }

    [Test]
    [Arguments("sb://user:", "@localhost/queue.1")]
    [Arguments("sb://", "@localhost")]
    [Arguments("sb://localhost?sig=", "")]
    public async Task Password_and_query_of_a_very_long_audience_are_not_logged(string start, string end)
    {
        // The audience is cut inside the secret, before the at sign that shows what it is.
        await Assert.That(Send(Request(audience: start + new string('p', 2000) + end)).Properties).IsEqualTo(Accepted);
        await Assert.That(Tokens.Count).IsEqualTo(1);
        _clock.Advance(TimeSpan.FromDays(1));

        var entries = _logger.GetTexts(LogLevel.Debug).ToList();
        await Assert.That(entries.Count).IsEqualTo(2);
        await Assert.That(entries[0]).Contains(": accepted a token for sb://");
        await Assert.That(entries[1]).Contains(": the token for sb://").And.Contains(" expired.");
        await Assert.That(entries.Where(entry => entry.Contains("ppp", StringComparison.Ordinal))).IsEmpty();
    }

    [Test]
    public async Task Very_long_audiences_without_a_path_stay_distinct()
    {
        var start = "sb://user:" + new string('p', 2000);

        await Assert.That(Send(Request(audience: start + "1@localhost")).Properties).IsEqualTo(Accepted);
        await Assert.That(Send(Request(audience: start + "2@localhost")).Properties).IsEqualTo(Accepted);

        await Assert.That(Tokens.Count).IsEqualTo(2);
    }

    [Test]
    public async Task Token_is_never_logged()
    {
        var client = TestClient.For(new ServiceBusLinkResolver(BrokerWithQueue(), new MemoryBudget(long.MaxValue), _clock, _logger));
        var sender = client.OpenSender(_session);
        sender.Send(Request());
        client.OpenReceiver(_session, credit: 2000);
        sender.Send(Request());
        sender.Send(Request(expiration: Text("soon")));
        sender.Send(Request(), transactionId: "01");
        sender.Send(Join(PutToken(), Value(Text(Token)), Value(Text(Token))));
        sender.Send(Join(ApplicationProperties(("operation", Text("other"))), Value(Text(Token))));
        for (var i = 0; i < 1001; i++)
        {
            sender.Send(Request(audience: $"{i}"));
        }

        _clock.Advance(TimeSpan.FromDays(1));

        // Every kind of entry must be there, or the test proves nothing.
        var entries = _logger.Entries;
        await Assert.That(entries.Count).IsGreaterThan(1000);
        await Assert.That(entries.Any(entry => entry.Text.Contains("not-allowed", StringComparison.Ordinal))).IsTrue();
        await Assert.That(entries.Any(entry => entry.Text.Contains("argument-error", StringComparison.Ordinal))).IsTrue();
        await Assert.That(entries.Any(entry => entry.Text.Contains("403", StringComparison.Ordinal))).IsTrue();
        await Assert.That(entries.Where(entry =>
            entry.Text.Contains(Signature, StringComparison.Ordinal)
            || entry.Text.Contains("SharedAccessSignature", StringComparison.Ordinal))).IsEmpty();
    }

    private static FakeBroker BrokerWithQueue()
    {
        var broker = new FakeBroker();
        broker.Add(new FakeMessageEntity("queue.1"));

        return broker;
    }

    private ConnectionTokens Tokens => _node.GetTokens(_client.Connection);

    private static byte[] PutToken(string audience = "sb://localhost/queue.1", string? expiration = null)
    {
        List<(string, string)> properties =
        [
            ("operation", Text("put-token")), ("type", Text("servicebus.windows.net:sastoken")), ("name", Text(audience)),
        ];
        if (expiration is not null)
        {
            properties.Add(("expiration", expiration));
        }

        return ApplicationProperties([.. properties]);
    }

    private static byte[] Value(string encoded) =>
        Section(AmqpDescriptor.AmqpValue, (ref AmqpWriter writer) => writer.WriteEncoded(Wire.Bytes(encoded)));

    /// <summary>A <c>put-token</c> request.</summary>
    internal static byte[] Request(
        string? messageId = null,
        string? replyTo = null,
        string audience = "sb://localhost/queue.1",
        string? expiration = null,
        string? token = null) => Join(
            Properties((0, messageId ?? Text("id")), (4, replyTo is null ? "40" : Text(replyTo))),
            PutToken(audience, expiration),
            Value(token ?? Text(Token)));

    private static TestResponse Failure(int status, string description) => new(
        null,
        Text("id"),
        $"status-code={Wire.Write((ref AmqpWriter writer) => writer.WriteInt32(status))};status-description={Text(description)}",
        NullBody);

    private TestResponse Send(byte[] request)
    {
        var session = new object();
        var sender = _client.OpenSender(session);
        var receiver = _client.OpenReceiver(session);
        sender.Send(request);
        return receiver.Responses.Single();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private WeakReference OpenSendAndClose(string audience)
    {
        var session = new object();
        var sender = _client.OpenSender(session);
        var receiver = _client.OpenReceiver(session, mode: SenderSettleMode.Settled);
        sender.Send(Request(audience: audience));
        sender.Endpoint.OnDetached();
        receiver.Endpoint.OnDetached();
        return new WeakReference(receiver.Endpoint);
    }

    private sealed class OtherNode(string address, LinkAttachResult answer) : ILinkNode
    {
        public bool TryAttach(AttachContext context, CancellationToken ct, out ValueTask<LinkAttachResult> result)
        {
            result = new(answer);
            return context.Address == address;
        }
    }

    private string[] GetExpired() => [.. _logger.GetTexts(LogLevel.Debug).Where(text => text.Contains(" expired.", StringComparison.Ordinal))];
}
