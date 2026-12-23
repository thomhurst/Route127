using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.Tests;
using static Route127.Azure.Protocol.Tests.TransactionClient;

namespace Route127.Azure.Protocol.Tests;

/// <summary>
/// Transactions that end after a link that did their work, as raw frames through the engine and the protocol layer to the real
/// broker. A commit must never succeed when a settlement of the transaction was not applied.
/// </summary>
/// <remarks>
/// AMQP 1.0 part 4, section 4.3, https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transactions-v1.0-os.html
/// The first three have the same scenarios as dischargeSettledAfterSenderDetach, dischargeUnsettledAfterSenderClose and
/// dischargeSettledAfterReceiverDetach in
/// https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transaction/DischargeTest.java#L134-L280
/// </remarks>
public class TransactionAfterDetachTests
{
    // Handles of the links. The coordinator has 0.
    private const uint Sender = 1;
    private const uint Receiver = 2;
    private const uint OtherReceiver = 3;

    private const string RolledBack = "amqp:transaction:rollback";
    private const string Unknown = "amqp:transaction:unknown-id";

    private readonly TransactionHarness _harness = new();

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Settlement_before_the_detach_ends_with_the_transaction(bool fail)
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        var message = await ReceiveOneAsync(client);
        var id = await client.BeginAsync();
        await SettleAsync(client, message, id);
        await DetachAsync(client, Receiver);

        await Assert.That(await client.EndAsync(id, fail)).IsNull();

        await ExpectAsync(isInQueue: fail);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Send_before_the_detach_ends_with_the_transaction(bool isSettled, bool fail)
    {
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "orders");
        var id = await client.BeginAsync();
        await client.Protocol.SendAsync(client.Transfer(Sender, Frames.Message("1"), id, settled: isSettled));
        if (!isSettled)
        {
            await client.Protocol.SkipToAsync<Disposition>();
        }

        await DetachAsync(client, Sender);
        await Assert.That(_harness.Bodies("orders")).IsEmpty();

        await Assert.That(await client.EndAsync(id, fail)).IsNull();

        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(fail ? Array.Empty<string>() : ["1"]);
        await client.Protocol.ExpectNothingElseAsync();
    }

    // Broker-J applies the settlement, and its test expects that the message is gone.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Category("Unconfirmed")]
    public async Task Settlement_after_the_detach_rolls_everything_back(bool fail)
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "orders");
        var message = await ReceiveOneAsync(client);
        var id = await client.BeginAsync();
        await client.SendAsync(Sender, "2", id);
        await DetachAsync(client, Receiver);

        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));

        await Assert.That(await client.EndAsync(id, fail)).IsEqualTo(fail ? null : RolledBack);
        await Assert.That(await client.EndAsync(id)).IsEqualTo(Unknown);
        await client.Protocol.ExpectNothingElseAsync();
        await ExpectAsync(isInQueue: true);
    }

    [Test]
    public async Task Next_transaction_can_commit_after_one_that_lost_a_settlement()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "orders");
        var message = await ReceiveOneAsync(client);
        var first = await client.BeginAsync();
        var second = await client.BeginAsync();
        await DetachAsync(client, Receiver);
        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(first, Accepted)));
        await client.SendAsync(Sender, "2", second);

        await Assert.That(await client.EndAsync(first)).IsEqualTo(RolledBack);
        await Assert.That(await client.EndAsync(second)).IsNull();
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["1", "2"]);
    }

    // The range has a delivery that is settled already, and ids that the server has not used yet.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Range_with_settled_and_unknown_ids_settles_the_others(bool fail)
    {
        await _harness.SendAsync("orders", "1", "2", "3");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 3);
        var first = await client.ReceiveAsync();
        var second = await client.ReceiveAsync();
        await client.ReceiveAsync();
        await SettleAsync(client, second);
        var id = await client.BeginAsync();

        await client.Protocol.SendAsync(Frames.Disposition(first.DeliveryId, first.DeliveryId + 50, State(id, Accepted)));

        await Assert.That(await EndAfterSettlementsAsync(client, id, fail)).IsNull();
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(fail ? ["1", "3"] : Array.Empty<string>());
    }

    // The same range, but one of its deliveries is lost. The others get their usual reply, and the commit fails.
    [Test]
    public async Task Range_with_a_lost_delivery_cannot_commit()
    {
        await _harness.SendAsync("orders", "1");
        await _harness.SendAsync("other", "2");
        var client = await _harness.ConnectAsync();
        var lost = await ReceiveOneAsync(client);
        await client.OpenReceiverAsync(OtherReceiver, "other", credit: 1);
        var other = await client.ReceiveAsync();
        await client.OpenCoordinatorAsync();
        await DetachAsync(client, Receiver);
        var id = await client.BeginAsync();

        await client.Protocol.SendAsync(Frames.Disposition(lost.DeliveryId, other.DeliveryId, State(id, Accepted)));
        var settled = await client.Protocol.ReadDispositionAsync();

        await Assert.That(AmqpDisposition.Decode(settled).First).IsEqualTo(other.DeliveryId);
        await Assert.That(ExactFrames.ReadError(settled)).IsNull();
        await Assert.That(await client.EndAsync(id)).IsEqualTo(RolledBack);
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["1"]);
        await Assert.That(_harness.Bodies("other")).IsEquivalentTo(["2"]);
    }

    // Settled again after the detach. Nothing is lost, because the message is gone already.
    [Test]
    public async Task Delivery_that_was_settled_before_the_detach_does_not_stop_the_commit()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        var message = await ReceiveOneAsync(client);
        await SettleAsync(client, message);
        await DetachAsync(client, Receiver);
        var id = await client.BeginAsync();

        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));

        await Assert.That(await client.EndAsync(id)).IsNull();
        await Assert.That(_harness.Bodies("orders")).IsEmpty();
    }

    // Another link with the same name takes over, so the server detaches the first one.
    [Test]
    public async Task Settlement_after_the_server_has_detached_the_receiver_cannot_commit()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        var message = await ReceiveOneAsync(client);
        var id = await client.BeginAsync();

        await client.Protocol.SendAsync(
            Frames.AttachReceiver(OtherReceiver, name: $"receiver-{Receiver}", address: "orders"),
            Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));

        await Assert.That(await client.EndAsync(id)).IsEqualTo(RolledBack);
        await ExpectAsync(isInQueue: true);
    }

    [Test]
    public async Task Settlement_after_the_server_has_ended_the_session_cannot_commit()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectAsync();
        var message = await ReceiveOneAsync(client);
        await client.BeginSessionAsync(1);
        await client.OpenCoordinatorAsync(channel: 1);
        var id = await client.BeginAsync(channel: 1);

        // The handle 9 is not attached, so the server ends the session.
        await client.Protocol.SendAsync(
            Frames.Detach(9),
            Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));

        await Assert.That(await client.EndAsync(id, channel: 1)).IsEqualTo(RolledBack);
        await ExpectAsync(isInQueue: true);
    }

    // The client gets the reason only for an outcome that it has not settled yet. It can then still commit the rest.
    [Test]
    [Arguments(false, null)]
    [Arguments(true, RolledBack)]
    public async Task Failed_settlement_that_the_client_cannot_learn_of_stops_the_commit(bool isSettled, string? expected)
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        var message = await ReceiveOneAsync(client);
        var id = await client.BeginAsync();
        _harness.BrokerClock.Advance(TimeSpan.FromSeconds(61));

        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, Accepted), settled: isSettled));
        if (!isSettled)
        {
            var reply = await client.Protocol.ReadDispositionAsync();
            await Assert.That(ExactFrames.ReadError(reply)).IsEqualTo("com.microsoft:message-lock-lost");
        }

        await Assert.That(await client.EndAsync(id)).IsEqualTo(expected);
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["1"]);
    }

    private static async Task<ReceivedMessage> ReceiveOneAsync(TransactionClient client)
    {
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        return await client.ReceiveAsync();
    }

    private static async Task SettleAsync(TransactionClient client, ReceivedMessage message, string? id = null)
    {
        await client.Protocol.SendAsync(
            Frames.Disposition(message.DeliveryId, state: id is null ? Wire.Bytes(Accepted) : State(id, Accepted)));
        await client.Protocol.SkipToAsync<Disposition>();
    }

    private static async Task DetachAsync(TransactionClient client, uint handle)
    {
        await client.Protocol.SendAsync(Frames.Detach(handle));
        await client.Protocol.SkipToAsync<Detach>();
    }

    /// <summary>Ends a transaction, and skips the replies to settlements. The reply to the command is the only one as a receiver.</summary>
    private static async Task<string?> EndAfterSettlementsAsync(TransactionClient client, string id, bool fail)
    {
        await client.Protocol.SendAsync(client.Discharge(id, fail));
        Disposition reply;
        do
        {
            reply = await client.Protocol.SkipToAsync<Disposition>();
        }
        while (!reply.IsReceiver);

        return reply.Error?.Condition;
    }

    /// <summary>Checks whether the message is still in the queue, and that it is available again after its lock.</summary>
    private async Task ExpectAsync(bool isInQueue)
    {
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(isInQueue ? ["1"] : Array.Empty<string>());
        if (isInQueue)
        {
            _harness.BrokerClock.Advance(TimeSpan.FromSeconds(61));
            await Assert.That(await _harness.ReceiveAsync("orders")).IsEqualTo("1");
        }
    }
}
