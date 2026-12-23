using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Server.Tests;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Management;
using Route127.Azure.Protocol.RequestResponse;
using Route127.Testing;
using Route127.Tests.Shared;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests the helper with a node that has nothing to do with <c>$cbs</c>.</summary>
public class RequestResponseNodeTests
{
    private const string Path = "orders/$management";
    private const string Ok = "statusCode=71 00 00 00 c8;statusDescription=a1 02 4f 4b";

    private readonly MemoryBudget _memory = new(long.MaxValue);
    private readonly RecordingLogger _logger = new();
    private readonly EchoHandler _handler = new();
    private readonly object _session = new();
    private readonly WaitingResponses _waitingResponses;
    private readonly RequestResponseNode _node;
    private readonly TestClient _client;

    public RequestResponseNodeTests()
    {
        _waitingResponses = new WaitingResponses(_memory);
        _node = new RequestResponseNode(_handler, new RequestResponseOptions("statusCode", "statusDescription", 1000), _waitingResponses, TimeProvider.System, _logger);
        _client = new TestClient(context => _node.Attach(context, context.Address!));
    }

    [Test]
    public async Task Uses_the_names_properties_and_body_of_the_node()
    {
        _handler.Answer = _ => new(new NodeResponse(404, "None")
        {
            WriteProperties = static (ref AmqpWriter writer) =>
            {
                writer.WriteString("errorCondition"u8);
                writer.WriteSymbol("amqp:not-found"u8);
                return 1;
            },
            WriteBody = static (ref AmqpWriter writer) => writer.EndMap(writer.BeginMap(), 0),
        });
        var (sender, receiver) = OpenPair();

        sender.Send(Request("53 07"));

        var response = receiver.Responses.Single();
        await Assert.That(response.CorrelationId).IsEqualTo("53 07");
        await Assert.That(response.Properties).IsEqualTo(
            "statusCode=71 00 00 01 94;statusDescription=a1 04 4e 6f 6e 65;errorCondition=a3 0e 61 6d 71 70 3a 6e 6f 74 2d 66 6f 75 6e 64");
        await Assert.That(response.Body).IsEqualTo("00 53 77 c1 01 00");
    }

    [Test]
    public async Task Handler_receives_the_context()
    {
        var (sender, _) = OpenPair();

        sender.Send(Request("43", property: "peek"), transactionId: "0a 0b");

        await Assert.That(_handler.Requests.Single()).IsEqualTo($"{Path} 0a 0b operation={Text("peek")} body=53 05");
        await Assert.That(_handler.Connection).IsSameReferenceAs(_client.Connection);
        await Assert.That(_handler.SessionKey).IsSameReferenceAs(_session);
    }

    [Test]
    public async Task Handler_receives_the_limit_of_the_link_that_gets_the_response()
    {
        var sender = _client.OpenSender(_session, address: Path);
        _client.OpenReceiver(_session, "limited", Path, "a", maxMessageSize: 5000);
        _client.OpenReceiver(_session, "huge", Path, "b", maxMessageSize: ulong.MaxValue);
        _client.OpenReceiver(_session, "unlimited", Path, "c");

        sender.Send(Request("53 01", replyTo: "a"));
        await Assert.That(_handler.MaxReplySize).IsEqualTo(5000);

        sender.Send(Request("53 01", replyTo: "b"));
        await Assert.That(_handler.MaxReplySize).IsEqualTo(long.MaxValue);

        sender.Send(Request("53 01"));
        await Assert.That(_handler.MaxReplySize).IsEqualTo(long.MaxValue);
    }

    [Test]
    [Arguments(1, 1)]
    [Arguments(300, 1)]
    [Arguments(1, 300)]
    [Arguments(300, 300)]
    public async Task Response_with_the_largest_body_fits_into_the_limit(int idLength, int replyToLength)
    {
        const int Limit = 5000;
        _handler.Answer = _ => new(LargeResponse((int)_handler.MaxBodySize - 5));
        var sender = _client.OpenSender(_session, address: Path);
        var receiver = _client.OpenReceiver(_session, address: Path, maxMessageSize: Limit);

        sender.Send(Request(Text(new string('i', idLength)), replyTo: new string('r', replyToLength)));

        await Assert.That(receiver.Link.Transfers.Single().Payload.Length).IsBetween(Limit - 100, Limit);
    }

    [Test]
    public async Task Pairs_by_target_address_before_name_before_the_newest()
    {
        var byName = _client.OpenReceiver(_session, "x", Path, "other");
        var byAddress = _client.OpenReceiver(_session, "y", Path, "x");
        var newest = _client.OpenReceiver(_session, "z", Path);
        var sender = _client.OpenSender(_session, address: Path);

        sender.Send(Request("53 01", "x"));
        sender.Send(Request("53 02", "y"));
        sender.Send(Request("53 03", "nothing"));
        sender.Send(Request("53 04"));
        byAddress.Endpoint.OnDetached();
        sender.Send(Request("53 05", "x"));

        await Assert.That(Ids(byAddress)).IsEquivalentTo(["53 01", "53 02"]);
        await Assert.That(Ids(newest)).IsEquivalentTo(["53 03", "53 04"]);
        await Assert.That(Ids(byName)).IsEquivalentTo(["53 05"]);
    }

    [Test]
    public async Task Newest_of_several_equal_links_wins()
    {
        var old = _client.OpenReceiver(_session, "a", Path, "same");
        var current = _client.OpenReceiver(_session, "b", Path, "same");
        var sender = _client.OpenSender(_session, address: Path);

        sender.Send(Request("53 01", "same"));

        await Assert.That(Ids(old)).IsEmpty();
        await Assert.That(Ids(current)).IsEquivalentTo(["53 01"]);
    }

    [Test]
    public async Task Pairs_only_inside_the_session_and_the_node()
    {
        var otherSession = new object();
        var receiver1 = _client.OpenReceiver(_session, "cbs", Path, "reply");
        var receiver2 = _client.OpenReceiver(otherSession, "cbs", Path, "reply");
        var otherNode = _client.OpenReceiver(_session, "cbs", "invoices/$management", "reply");
        var sender1 = _client.OpenSender(_session, "cbs", "ORDERS/$management");
        var sender2 = _client.OpenSender(otherSession, "cbs", Path);

        sender1.Send(Request("53 01", "reply"));
        sender2.Send(Request("53 02", "reply"));

        await Assert.That(Ids(receiver1)).IsEquivalentTo(["53 01"]);
        await Assert.That(Ids(receiver2)).IsEquivalentTo(["53 02"]);
        await Assert.That(Ids(otherNode)).IsEmpty();
        await Assert.That(_node.GroupCount).IsEqualTo(3);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Request_without_a_response_link_is_rejected(bool settled)
    {
        _client.OpenReceiver(new object(), address: Path);
        var sender = _client.OpenSender(_session, address: Path);

        sender.Send(Request("53 01"), settled);

        await Assert.That(sender.Outcomes).IsEquivalentTo(settled ? [] : new[] { "Rejected amqp:not-allowed" });
        var entry = _logger.GetTexts(LogLevel.Warning).Single();
        await Assert.That(entry).Contains("amqp:not-allowed: The session has no link for the response to the request. TrackingId:");
        if (!settled)
        {
            await Assert.That(entry).Contains(sender.Link.Settlements.Single().Outcome.Error?.Description!);
        }

        await Assert.That(_handler.Requests).IsEmpty();
        await Assert.That(sender.Link.IsDetached).IsFalse();
    }

    [Test]
    public async Task Warnings_about_rejected_requests_are_limited_and_debug_has_the_others()
    {
        var sender = _client.OpenSender(_session, address: Path);
        for (var i = 0; i < 12; i++)
        {
            sender.Send(Request("53 01"));
        }

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(10);
        await Assert.That(_logger.GetTexts(LogLevel.Debug).Length).IsEqualTo(2);
        await Assert.That(_logger.GetTexts(LogLevel.Debug)[0]).Contains("amqp:not-allowed: The session has no link for the response");
    }

    [Test]
    [Arguments("ff")]
    [Arguments("00 53 77")]
    [Arguments("00 53 99 40")]
    [Arguments("00 53 73 c0 02 01 41")]
    [Arguments("00 53 74 c1 07 02 a1 01 61 a1 05 62")]
    [Arguments("00 53 77 c0 03 01 a1 05")]
    public async Task Request_that_cannot_be_decoded_is_rejected_and_the_link_stays_open(string message)
    {
        var (sender, receiver) = OpenPair();

        sender.Send(Wire.Bytes(message));
        sender.Send(Request("53 01"));

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Rejected com.microsoft:argument-error", "Accepted"]);
        await Assert.That(Ids(receiver)).IsEquivalentTo(["53 01"]);
        await Assert.That(sender.Link.IsDetached).IsFalse();
    }

    [Test]
    public async Task Other_message_format_is_rejected()
    {
        var (sender, _) = OpenPair();

        sender.Send(Request("53 01"), format: 0x80013700);

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Rejected amqp:not-implemented"]);
    }

    [Test]
    public async Task Request_is_accepted_before_a_slow_response()
    {
        var pending = new TaskCompletionSource<NodeResponse>();
        _handler.Answer = _ => new(pending.Task);
        var (sender, receiver) = OpenPair();

        sender.Send(Request("53 01", "reply"));
        _handler.Answer = null;
        sender.Send(Request("53 02"));
        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted", "Accepted"]);
        await Assert.That(Ids(receiver)).IsEquivalentTo(["53 02"]);

        // Without RunContinuationsAsynchronously, the response is sent before this returns.
        pending.SetResult(new NodeResponse(200, "OK"));
        await Assert.That(receiver.Responses[1]).IsEqualTo(new TestResponse("reply", "53 01", Ok, "00 53 77 40"));
    }

    [Test]
    public async Task Slow_operation_is_cancelled_when_the_response_link_ends()
    {
        var hasStarted = new TaskCompletionSource();
        var isCancelled = new TaskCompletionSource();
        _handler.Answer = async ct =>
        {
            hasStarted.SetResult();
            try
            {
                await Task.Delay(Timeout.Infinite, ct);
            }
            finally
            {
                isCancelled.SetResult();
            }

            return default;
        };
        var (sender, receiver) = OpenPair();
        sender.Send(Request("53 01"));
        await hasStarted.Task;

        sender.Endpoint.OnDetached();
        await Assert.That(isCancelled.Task.IsCompleted).IsFalse();
        receiver.Endpoint.OnDetached();

        await isCancelled.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await Assert.That(receiver.Responses).IsEmpty();
        await Assert.That(_logger.Entries).IsEmpty();
        await Assert.That(_node.GroupCount).IsEqualTo(0);
    }

    [Test]
    [Arguments("throws")]
    [Arguments("fails")]
    [Arguments("writes")]
    public async Task Failure_of_the_handler_gives_500(string kind)
    {
        _handler.Answer = kind switch
        {
            "throws" => _ => throw new InvalidOperationException("broken"),
            "fails" => _ => ValueTask.FromException<NodeResponse>(new InvalidOperationException("broken")),
            _ => _ => new(new NodeResponse(200, "OK") { WriteBody = (ref AmqpWriter _) => throw new InvalidOperationException("broken") }),
        };
        var (sender, receiver) = OpenPair();

        sender.Send(Request("53 01"));

        var properties = ManagementFixture.ReadProperties(receiver.Responses.Single());
        var condition = Wire.Write((ref AmqpWriter writer) => writer.WriteSymbol("amqp:internal-error"));
        await Assert.That(properties["statusCode"]).IsEqualTo("71 00 00 01 f4");
        await Assert.That(properties["errorCondition"]).IsEqualTo(condition);
        await Assert.That(properties["error-condition"]).IsEqualTo(condition);
        var description = new AmqpReader(Wire.Bytes(properties["statusDescription"])).ReadString();
        var entry = _logger.GetTexts(LogLevel.Error).Single();
        await Assert.That(entry).Contains("broken");
        await Assert.That(entry).Contains(Regex.Match(description, "TrackingId:[0-9a-f-]{36}").Value + " ");
        await Assert.That(description).DoesNotContain("broken");
    }

    [Test]
    [Arguments("throws")]
    [Arguments("fails")]
    [Arguments("fails later")]
    [Arguments("writes")]
    public async Task Failure_gives_500_even_if_the_logger_throws(string kind)
    {
        var pending = new TaskCompletionSource<NodeResponse>();
        _handler.Answer = kind switch
        {
            "throws" => _ => throw new InvalidOperationException("broken"),
            "fails" => _ => ValueTask.FromException<NodeResponse>(new InvalidOperationException("broken")),
            "fails later" => _ => new(pending.Task),
            _ => _ => new(new NodeResponse(200, "OK") { WriteBody = (ref AmqpWriter _) => throw new InvalidOperationException("broken") }),
        };
        _logger.Failure = new InvalidOperationException("The logger is broken.");
        var (sender, receiver) = OpenPair();

        sender.Send(Request("53 01"));
        pending.TrySetException(new InvalidOperationException("broken"));

        await Assert.That(receiver.Responses.Single().Properties).StartsWith("statusCode=71 00 00 01 f4;");
    }

    [Test]
    public async Task Request_that_fails_before_its_response_does_not_count_as_pending()
    {
        var receiver = _client.OpenReceiver(_session, address: Path);
        var broken = _client.Attach(_session, new BrokenLink(), "broken", LinkDirection.Incoming, Path).Incoming!;
        for (var i = 0; i < ResponseLink.MaxPending; i++)
        {
            await Assert.That(() => broken.OnMessage(new IncomingDelivery { Payload = Request("53 01") }))
                .Throws<InvalidOperationException>();
        }

        var sender = _client.OpenSender(_session, address: Path);
        sender.Send(Request("53 02"));

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted"]);
        await Assert.That(Ids(receiver)).IsEquivalentTo(["53 02"]);
    }

    [Test]
    public async Task Responses_wait_for_credit_in_order()
    {
        var (sender, receiver) = OpenPair(credit: 0);
        for (var i = 1; i <= 4; i++)
        {
            sender.Send(Request($"53 0{i}"));
        }

        await Assert.That(Ids(receiver)).IsEmpty();
        receiver.Flow(1);
        await Assert.That(Ids(receiver)).IsEquivalentTo(["53 01"]);

        receiver.Link.IsWritable = false;
        receiver.Flow(5);
        sender.Send(Request("53 05"));
        await Assert.That(Ids(receiver)).IsEquivalentTo(["53 01"]);

        receiver.Link.IsWritable = true;
        receiver.Endpoint.OnWritable();
        await Assert.That(string.Join(',', Ids(receiver))).IsEqualTo("53 01,53 02,53 03,53 04,53 05");
        await Assert.That(receiver.Link.Transfers.Select(transfer => Wire.Hex(transfer.DeliveryTag)).Distinct().Count()).IsEqualTo(5);
    }

    [Test]
    public async Task Pending_responses_are_limited()
    {
        var pending = new TaskCompletionSource<NodeResponse>();
        var (sender, receiver) = OpenPair(credit: 0);
        _handler.Answer = _ => new(pending.Task);
        sender.Send(Request("53 01"));
        _handler.Answer = null;
        for (var i = 0; i < 999; i++)
        {
            sender.Send(Request("53 01"));
        }

        sender.Send(Request("53 02"));
        await Assert.That(sender.Outcomes.Count(outcome => outcome == "Accepted")).IsEqualTo(1000);
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Rejected com.microsoft:server-busy");

        receiver.Flow(1);
        sender.Send(Request("53 03"));
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Accepted");
    }

    // A connection can have 10,000 links, and could fill the queue of one after the other.
    [Test]
    public async Task Link_keeps_no_large_queue_when_its_responses_have_left()
    {
        var (sender, receiver) = OpenPair(credit: 0);
        for (var i = 0; i < ResponseLink.MaxPending; i++)
        {
            sender.Send(Request("53 01"));
        }

        var link = (ResponseLink)receiver.Endpoint;
        await Assert.That(link.WaitingCapacity).IsGreaterThanOrEqualTo(ResponseLink.MaxPending);

        // One that still waits does not keep the queue large.
        receiver.Flow(ResponseLink.MaxPending - 1);
        await Assert.That(link.WaitingCapacity).IsLessThanOrEqualTo(ResponseLink.KeptCapacity);

        receiver.Flow(1);
        await Assert.That(receiver.Link.Transfers.Count).IsEqualTo(ResponseLink.MaxPending);
    }

    [Test]
    public async Task Bytes_of_waiting_responses_are_limited()
    {
        const int Size = ResponseLink.MaxWaitingBytes / 4;
        _handler.Answer = _ => new(LargeResponse(Size));
        var (sender, receiver) = OpenPair(credit: 0);
        for (var i = 1; i <= 4; i++)
        {
            sender.Send(Request($"53 0{i}"));
        }

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted", "Accepted", "Accepted", "Accepted"]);
        sender.Send(Request("53 05"));
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Rejected com.microsoft:server-busy");
        await Assert.That(_handler.Requests.Count).IsEqualTo(4);

        // Another link of the same node has a limit of its own.
        var otherSession = new object();
        var otherReceiver = _client.OpenReceiver(otherSession, address: Path);
        var otherSender = _client.OpenSender(otherSession, address: Path);
        otherSender.Send(Request("53 06"));
        await Assert.That(otherSender.Outcomes).IsEquivalentTo(["Accepted"]);
        await Assert.That(CorrelationIds(otherReceiver)).IsEqualTo("53 06");

        // One response that leaves makes room for one more.
        receiver.Flow(1);
        sender.Send(Request("53 07"));
        sender.Send(Request("53 08"));
        await Assert.That(sender.Outcomes[^2]).IsEqualTo("Accepted");
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Rejected com.microsoft:server-busy");

        receiver.Flow(100);
        await Assert.That(CorrelationIds(receiver)).IsEqualTo("53 01,53 02,53 03,53 04,53 07");
        sender.Send(Request("53 09"));
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Accepted");
        await Assert.That(CorrelationIds(receiver)).EndsWith(",53 09");
    }

    [Test]
    public async Task Response_above_the_limit_of_waiting_bytes_is_delivered()
    {
        _handler.Answer = _ => new(LargeResponse(ResponseLink.MaxWaitingBytes + 1));
        var (sender, receiver) = OpenPair(credit: 0);

        sender.Send(Request("53 01"));
        sender.Send(Request("53 02"));
        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted", "Rejected com.microsoft:server-busy"]);

        receiver.Flow(1);
        await Assert.That(CorrelationIds(receiver)).IsEqualTo("53 01");
        await Assert.That(receiver.Link.Transfers.Single().Payload.Length).IsGreaterThan(ResponseLink.MaxWaitingBytes);
    }

    [Test]
    public async Task Slow_responses_are_delivered_when_they_pass_the_limit_of_waiting_bytes()
    {
        // One source for each request, because a task that several methods await resumes only one of them before SetResult returns.
        TaskCompletionSource<NodeResponse>[] pending = [new(), new()];
        var started = 0;
        _handler.Answer = _ => new(pending[started++].Task);
        var (sender, receiver) = OpenPair(credit: 0);
        sender.Send(Request("53 01"));
        sender.Send(Request("53 02"));
        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted", "Accepted"]);

        // Without RunContinuationsAsynchronously, each response waits before its call returns.
        pending[0].SetResult(LargeResponse(ResponseLink.MaxWaitingBytes));
        pending[1].SetResult(LargeResponse(ResponseLink.MaxWaitingBytes));
        sender.Send(Request("53 03"));
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Rejected com.microsoft:server-busy");
        await Assert.That(started).IsEqualTo(2);

        receiver.Flow(2);
        await Assert.That(CorrelationIds(receiver)).IsEqualTo("53 01,53 02");
    }

    [Test]
    public async Task Link_that_ends_releases_its_waiting_bytes()
    {
        _handler.Answer = _ => new(LargeResponse(ResponseLink.MaxWaitingBytes));
        var (sender, receiver) = OpenPair(credit: 0);
        sender.Send(Request("53 01"));
        var link = (ResponseLink)receiver.Endpoint;
        await Assert.That(link.TryReserve()).IsFalse();

        link.OnDetached();

        await Assert.That(link.TryReserve()).IsTrue();
    }

    [Test]
    public async Task Waiting_responses_use_the_memory_budget_until_they_are_sent()
    {
        var (sender, receiver) = OpenPair(credit: 0);
        sender.Send(Request("53 01"));
        sender.Send(Request("53 02"));
        var both = _memory.UsedInBytes;

        receiver.Flow(1);
        var one = both - receiver.Link.Transfers.Single().Payload.Length - ConnectionResponses.Overhead;
        await Assert.That(_memory.UsedInBytes).IsEqualTo(one);

        receiver.Flow(1);
        await Assert.That(_memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(both).IsEqualTo(receiver.Link.Transfers.Sum(transfer => transfer.Payload.Length + ConnectionResponses.Overhead));
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task A_response_with_a_large_message_counts_with_its_chunks_while_it_waits(bool isSent)
    {
        var chunks = ChunkedContent.Create([], 500_000);
        _handler.Answer = _ => new(new NodeResponse(200, "OK") { WriteBody = (ref AmqpWriter writer) => writer.ReserveBinary(0, chunks) });
        var (sender, receiver) = OpenPair(credit: 0);

        sender.Send(Request("53 01"));
        var waiting = _memory.UsedInBytes;
        await Assert.That(waiting).IsGreaterThan(chunks.Length);

        if (isSent)
        {
            receiver.Flow(1);
            await Assert.That(waiting).IsEqualTo(receiver.Link.Transfers.Single().Payload.Length + ConnectionResponses.Overhead);
        }
        else
        {
            receiver.Endpoint.OnDetached();
        }

        await Assert.That(_memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Link_that_ends_gives_the_memory_of_its_responses_back_once()
    {
        var pending = new TaskCompletionSource<NodeResponse>();
        var (sender, receiver) = OpenPair(credit: 0);
        sender.Send(Request("53 01"));
        _handler.Answer = _ => new(pending.Task);
        sender.Send(Request("53 02"));
        await Assert.That(_memory.UsedInBytes).IsGreaterThan(0);

        receiver.Endpoint.OnDetached();
        await Assert.That(_memory.UsedInBytes).IsEqualTo(0);

        // Its response has nowhere to go.
        pending.SetResult(new NodeResponse(200, "OK"));
        await Assert.That(_memory.UsedInBytes).IsEqualTo(0);
    }

    // Requests settle messages and renew locks, so a used budget must not stop them.
    [Test]
    public async Task Responses_wait_also_when_the_memory_budget_is_used()
    {
        _memory.Add(long.MaxValue / 2);
        _memory.RecordRefusal(BrokerErrorCode.ServerBusy);
        var (sender, receiver) = OpenPair(credit: 0);

        sender.Send(Request("53 01"));
        receiver.Flow(1);

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted"]);
        await Assert.That(Ids(receiver)).IsEquivalentTo(["53 01"]);
    }

    [Test]
    public async Task Bytes_of_waiting_responses_are_limited_for_all_links_of_a_connection()
    {
        _handler.Answer = _ => new(LargeResponse(ResponseLink.MaxWaitingBytes));
        var first = OpenPair(credit: 0);
        first.Sender.Send(Request("53 01"));

        // Another node with the same connection. One full link does not stop it.
        var node = new RequestResponseNode(
            _handler, new RequestResponseOptions("statusCode", "statusDescription", 1000), _waitingResponses, TimeProvider.System, _logger);
        var others = new TestClient(context => node.Attach(context, context.Address!)) { Connection = _client.Connection };
        var secondReceiver = others.OpenReceiver(_session, address: "$cbs", credit: 0);
        var secondSender = others.OpenSender(_session, address: "$cbs");
        secondSender.Send(Request("53 02"));
        await Assert.That(secondSender.Outcomes).IsEquivalentTo(["Accepted"]);

        // Now the connection is full, also for a link on which nothing waits.
        var thirdSession = new object();
        var thirdReceiver = _client.OpenReceiver(thirdSession, address: Path, credit: 0);
        var thirdSender = _client.OpenSender(thirdSession, address: Path);
        thirdSender.Send(Request("53 03"));
        await Assert.That(thirdSender.Outcomes).IsEquivalentTo(["Rejected com.microsoft:server-busy"]);

        // Another connection is not affected.
        var otherConnection = new TestClient(context => _node.Attach(context, context.Address!));
        var otherSession = new object();
        var otherReceiver = otherConnection.OpenReceiver(otherSession, address: Path);
        var otherSender = otherConnection.OpenSender(otherSession, address: Path);
        otherSender.Send(Request("53 04"));
        await Assert.That(otherSender.Outcomes).IsEquivalentTo(["Accepted"]);
        await Assert.That(CorrelationIds(otherReceiver)).IsEqualTo("53 04");

        // A link that ends makes room.
        secondReceiver.Endpoint.OnDetached();
        thirdSender.Send(Request("53 05"));
        await Assert.That(thirdSender.Outcomes[^1]).IsEqualTo("Accepted");

        first.Receiver.Endpoint.OnDetached();
        thirdReceiver.Endpoint.OnDetached();
        await Assert.That(_memory.UsedInBytes).IsEqualTo(0);
    }

    // 153 MB is 40% of what .NET gives the server in a container of 512 MB.
    [Test]
    [Arguments(1L)]
    [Arguments(8L * 1024 * 1024)]
    [Arguments(153L * 1024 * 1024)]
    public async Task Bytes_of_waiting_responses_are_limited_by_the_memory_budget(long budget)
    {
        var memory = new MemoryBudget(budget);
        var node = new RequestResponseNode(
            _handler, new RequestResponseOptions("statusCode", "statusDescription", 1000), new WaitingResponses(memory), TimeProvider.System, _logger);
        var client = new TestClient(context => node.Attach(context, context.Address!));

        // The largest reply of a management operation fits when nothing waits, also when it is larger than the limit.
        _handler.Answer = _ => new(LargeResponse(ReceiveBySequenceNumberOperation.MaxReplySize));
        client.OpenReceiver(_session, address: Path, credit: 0);
        var sender = client.OpenSender(_session, address: Path);
        sender.Send(Request("53 01"));
        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted"]);

        // Later requests are refused at an eighth of the budget for the link.
        while (sender.Outcomes[^1] == "Accepted")
        {
            sender.Send(Request("53 02"));
        }

        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Rejected com.microsoft:server-busy");
        await Assert.That(memory.UsedInBytes).IsGreaterThanOrEqualTo(memory.LimitInBytes / 8);
        await Assert.That(memory.UsedInBytes).IsLessThan((memory.LimitInBytes / 8) + (17 * 1024 * 1024));
    }

    [Test]
    public async Task Bytes_of_waiting_responses_are_limited_for_all_connections_together()
    {
        const int Megabyte = 1024 * 1024;
        var memory = new MemoryBudget(64 * Megabyte);
        var node = new RequestResponseNode(
            _handler, new RequestResponseOptions("statusCode", "statusDescription", 1000), new WaitingResponses(memory), TimeProvider.System, _logger);

        // The links of three connections that do not read. The first two use a quarter of the budget.
        _handler.Answer = _ => new(LargeResponse(8 * Megabyte));
        var full = Enumerable.Range(0, 2).Select(_ => Open(credit: 0)).ToList();
        foreach (var (sender, _) in full)
        {
            sender.Send(Request("53 01"));
            await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted"]);
        }

        // One that does not read either can keep a small amount.
        _handler.Answer = _ => new(LargeResponse(100 * 1024));
        var late = Open(credit: 0);
        late.Sender.Send(Request("53 01"));
        late.Sender.Send(Request("53 02"));
        late.Sender.Send(Request("53 03"));
        await Assert.That(late.Sender.Outcomes).IsEquivalentTo(["Accepted", "Accepted", "Rejected com.microsoft:server-busy"]);

        // One that reads is not refused.
        var usual = Open(credit: 100);
        for (var i = 0; i < 100; i++)
        {
            usual.Sender.Send(Request("53 01"));
        }

        await Assert.That(usual.Sender.Outcomes.Count(outcome => outcome == "Accepted")).IsEqualTo(100);

        // The others make room.
        full[0].Receiver.Endpoint.OnDetached();
        late.Sender.Send(Request("53 04"));
        await Assert.That(late.Sender.Outcomes[^1]).IsEqualTo("Accepted");

        full[1].Receiver.Endpoint.OnDetached();
        late.Receiver.Endpoint.OnDetached();
        await Assert.That(memory.UsedInBytes).IsEqualTo(0);

        (TestSender Sender, TestReceiver Receiver) Open(uint credit)
        {
            var client = new TestClient(context => node.Attach(context, context.Address!));
            var session = new object();
            var receiver = client.OpenReceiver(session, address: Path, credit: credit);
            return (client.OpenSender(session, address: Path), receiver);
        }
    }

    [Test]
    public async Task Response_that_cannot_wait_for_lack_of_memory_gives_its_room_back()
    {
        var (sender, receiver) = OpenPair(credit: 0);
        for (var i = 0; i < ResponseLink.MaxPending; i++)
        {
            await Assert.That(AllocationFault.Run(1, () => sender.Send(Request("53 01")))).IsTrue();
        }

        // Every place is free again, and no more than those.
        for (var i = 0; i < ResponseLink.MaxPending; i++)
        {
            sender.Send(Request("53 02"));
        }

        await Assert.That(sender.Outcomes.Count(outcome => outcome.StartsWith("Rejected", StringComparison.Ordinal))).IsEqualTo(0);
        sender.Send(Request("53 03"));
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Rejected com.microsoft:server-busy");

        // Making the queue smaller fails as well, and the client still gets everything.
        AllocationFault.RunWithoutMemory(() => receiver.Flow(ResponseLink.MaxPending, drain: true));
        await Assert.That(receiver.Link.Transfers.Count).IsEqualTo(ResponseLink.MaxPending);
        await Assert.That(receiver.Link.CompletedDrains).IsEqualTo(1);
        await Assert.That(_memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Drain_is_answered_after_the_waiting_responses()
    {
        var (sender, receiver) = OpenPair(credit: 0);
        receiver.Flow(0, drain: true);
        await Assert.That(receiver.Link.CompletedDrains).IsEqualTo(1);

        sender.Send(Request("53 01"));
        receiver.Flow(10, drain: true);

        await Assert.That(Ids(receiver)).IsEquivalentTo(["53 01"]);
        await Assert.That(receiver.Link.CompletedDrains).IsEqualTo(2);
        await Assert.That(receiver.Link.Credit).IsEqualTo(0u);
    }

    [Test]
    [Arguments(SenderSettleMode.Settled, true)]
    [Arguments(SenderSettleMode.Unsettled, false)]
    [Arguments(SenderSettleMode.Mixed, false)]
    public async Task Response_is_settled_as_the_link_asks(SenderSettleMode mode, bool settled)
    {
        var sender = _client.OpenSender(_session, address: Path);
        var receiver = _client.OpenReceiver(_session, address: Path, mode: mode);

        sender.Send(Request("53 01"));
        await Assert.That(receiver.Link.Transfers.Single().Settled).IsEqualTo(settled);

        // Nobody else keeps the response, so the outbox has to count it.
        await Assert.That(receiver.Link.Transfers.Single().CountsWhileQueued).IsTrue();

        receiver.Endpoint.OnDisposition(7, receiver.Link.Transfers[0].DeliveryTag, new DeliveryOutcome { Kind = OutcomeKind.Released });
        await Assert.That(receiver.Link.Settlements.Single().DeliveryId).IsEqualTo(7u);
        await Assert.That(receiver.Link.Settlements.Single().Outcome.Kind).IsEqualTo(OutcomeKind.Released);
    }

    private static string[] Ids(TestReceiver receiver) => [.. receiver.Responses.Select(response => response.CorrelationId)];

    /// <summary>The correlation ids in the order of arrival. Does not decode the bodies, which can be large.</summary>
    private static string CorrelationIds(TestReceiver receiver) => string.Join(',', receiver.Link.Transfers.Select(transfer =>
    {
        var message = transfer.Payload.Span;
        return Wire.Hex(AmqpMessageProperties.Decode(SectionScanner.Scan(message).Properties.Slice(message)).CorrelationId);
    }));

    private static NodeResponse LargeResponse(int size) =>
        new(200, "OK") { WriteBody = (ref AmqpWriter writer) => writer.WriteBinary(new byte[size]) };

    private static byte[] Request(string messageId, string? replyTo = null, string property = "x") => Join(
        Properties((0, messageId), (4, replyTo is null ? "40" : Text(replyTo))),
        ApplicationProperties(("operation", Text(property))),
        Wire.Bytes("00 53 77 53 05"));

    private (TestSender Sender, TestReceiver Receiver) OpenPair(uint credit = 100) =>
        (_client.OpenSender(_session, address: Path), _client.OpenReceiver(_session, address: Path, credit: credit));

    /// <summary>A link that fails when a request is settled.</summary>
    private sealed class BrokenLink : IAmqpLink
    {
        public bool TrySend(in LinkTransfer transfer) => false;

        public void Settle(uint deliveryId, in DeliveryOutcome outcome) => throw new InvalidOperationException("broken");

        public void GrantCredit(uint credit)
        {
        }

        public void CompleteDrain()
        {
        }

        public void Detach(AmqpErrorInfo? error)
        {
        }
    }

    private sealed class EchoHandler : IRequestHandler
    {
        public Func<CancellationToken, ValueTask<NodeResponse>>? Answer { get; set; }

        public List<string> Requests { get; } = [];

        public ConnectionInfo? Connection { get; private set; }

        public object? SessionKey { get; private set; }

        public long MaxReplySize { get; private set; }

        public long MaxBodySize { get; private set; }

        public ValueTask<NodeResponse> HandleAsync(scoped in NodeRequest request, CancellationToken ct)
        {
            Connection = request.Connection;
            SessionKey = request.SessionKey;
            MaxReplySize = request.MaxReplySize;
            MaxBodySize = request.MaxBodySize;
            Requests.Add(
                $"{request.EntityPath} {Wire.Hex(request.TransactionId)} {Pairs(request.ApplicationProperties)} body={Wire.Hex(request.Body)}");
            return Answer?.Invoke(ct) ?? new(new NodeResponse(200, "OK"));
        }
    }
}
