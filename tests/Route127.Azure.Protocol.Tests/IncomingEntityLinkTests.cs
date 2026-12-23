using Microsoft.Extensions.Logging;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Tests;

public class IncomingEntityLinkTests
{
    private const uint BatchFormat = 0x80013700;

    private static readonly byte[] Message = Wire.Bytes(TestMessage.Data);

    private readonly EntityLinkFixture _fixture = new();

    [Test]
    public async Task A_stored_message_is_accepted()
    {
        var sender = _fixture.OpenSender();

        sender.Send(TestMessage.Join(TestMessage.Properties((0, TestMessage.Text("id"))), Message));

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted"]);
        await Assert.That(_fixture.Queue.Enqueued.Single().Options.MessageId).IsEqualTo("id");
    }

    [Test]
    public async Task A_message_without_an_id_is_stored_with_a_new_one()
    {
        var sender = _fixture.OpenSender();

        sender.Send(Message);

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted"]);
        await Assert.That(TestMessage.ReadId(_fixture.Queue.Enqueued.Single().Message)).IsNotNull();
    }

    [Test]
    public async Task Stored_message_is_logged_only_at_trace()
    {
        _fixture.OpenSender().Send(Message);

        var (level, text) = _fixture.Logger.Entries.Single();
        await Assert.That(level).IsEqualTo(LogLevel.Trace);
        await Assert.That(text).Contains($" of {Message.Length} bytes in orders.");
    }

    [Test]
    [Arguments(BrokerErrorCode.EntityNotFound, "amqp:not-found", true)]
    [Arguments(BrokerErrorCode.EntityDisabled, "com.microsoft:entity-disabled", true)]
    [Arguments(BrokerErrorCode.ForwardingTargetNotFound, "com.microsoft:argument-error", false)]
    [Arguments(BrokerErrorCode.QuotaExceeded, "amqp:resource-limit-exceeded", false)]
    [Arguments(BrokerErrorCode.ServerBusy, "com.microsoft:server-busy", false)]
    [Arguments(BrokerErrorCode.NotAllowed, "amqp:not-allowed", false)]
    [Arguments(BrokerErrorCode.NotSupported, "amqp:not-implemented", false)]
    [Arguments(BrokerErrorCode.MessageSizeExceeded, "amqp:link:message-size-exceeded", false)]
    [Arguments(BrokerErrorCode.InternalError, "amqp:internal-error", false)]
    public async Task An_error_of_the_broker_rejects_the_message_and_ends_the_link_only_with_its_entity(
        BrokerErrorCode code, string condition, bool isEntityGone)
    {
        var sender = _fixture.OpenSender();
        _fixture.Queue.Error = new BrokerError(code);

        sender.Send(Message);

        await Assert.That(sender.Outcomes).IsEquivalentTo([$"Rejected {condition}"]);
        await Assert.That(sender.Link.DetachError).IsEqualTo(isEntityGone ? sender.Link.Settlements.Single().Outcome.Error : null);
        await _fixture.AssertLoggedAsync(LogLevel.Debug, sender.Link.Settlements.Single().Outcome.Error);
    }

    [Test]
    public async Task A_message_that_cannot_be_read_is_rejected_and_the_link_stays_open()
    {
        var sender = _fixture.OpenSender();

        sender.Send(Wire.Bytes("00 53 75 a0 ff 01"));
        sender.Send(TestMessage.Join(TestMessage.Properties((0, TestMessage.Text(new string('x', 129)))), Message));
        sender.Send(Message);

        await Assert.That(sender.Outcomes).IsEquivalentTo(
            ["Rejected com.microsoft:argument-error", "Rejected com.microsoft:argument-out-of-range", "Accepted"]);
        await Assert.That(sender.Link.IsDetached).IsFalse();
    }

    [Test]
    public async Task Other_formats_and_unknown_transactions_are_refused()
    {
        var sender = _fixture.OpenSender();

        sender.Send(Message, format: BatchFormat + 1);
        sender.Send(Message, transactionId: "01");

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Rejected amqp:not-implemented", "Rejected amqp:transaction:unknown-id"]);
        await Assert.That(_fixture.Queue.Enqueued).IsEmpty();
    }

    [Test]
    public async Task A_batch_gets_one_answer()
    {
        var sender = _fixture.OpenSender();
        var batch = TestMessage.Join(TestMessage.BatchEntry(Message), TestMessage.BatchEntry(Message));

        sender.Send(batch, format: BatchFormat);
        _fixture.Queue.Error = new BrokerError(BrokerErrorCode.EntityDisabled);
        sender.Send(batch, format: BatchFormat);

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted", "Rejected com.microsoft:entity-disabled"]);
        await Assert.That(_fixture.Queue.Enqueued.Count).IsEqualTo(2);
    }

    [Test]
    public async Task A_settled_message_gets_no_answer_and_its_failure_detaches_the_link()
    {
        var sender = _fixture.OpenSender();

        sender.Send(Message, settled: true);
        await Assert.That(sender.Link.IsDetached).IsFalse();
        sender.Send(Message, settled: true, format: BatchFormat + 1);

        await Assert.That(sender.Outcomes).IsEmpty();
        await Assert.That(sender.Link.DetachError?.Condition).IsEqualTo("amqp:not-implemented");
        await Assert.That(_fixture.Queue.Enqueued.Count).IsEqualTo(1);
        await _fixture.AssertLoggedAsync(LogLevel.Warning, sender.Link.DetachError);
    }

    // The link ends each time, so a client that sends again needs a new one.
    [Test]
    public async Task Warnings_about_lost_messages_are_limited_and_debug_has_the_others()
    {
        for (var i = 0; i < 12; i++)
        {
            _fixture.OpenSender().Send(Message, settled: true, format: BatchFormat + 1);
        }

        await Assert.That(_fixture.Logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(10);
        await Assert.That(_fixture.Logger.GetTexts(LogLevel.Debug).Count(text => text.Contains("refused a message for orders with amqp:not-implemented", StringComparison.Ordinal)))
            .IsEqualTo(2);
    }

    // Until https://github.com/thomhurst/Route127/issues/28, the broker refuses a time in the future.
    [Test]
    public async Task The_scheduled_time_reaches_the_broker()
    {
        var sender = _fixture.OpenSender();

        sender.Send(TestMessage.Join(TestMessage.Annotations(("x-opt-scheduled-enqueue-time", "83 00 00 00 00 00 00 03 e8")), Message));

        await Assert.That(_fixture.Queue.Enqueued.Single().Options.ScheduledEnqueueTime).IsEqualTo(DateTimeOffset.UnixEpoch.AddSeconds(1));
    }
}
