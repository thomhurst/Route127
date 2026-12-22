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
    [Arguments(BrokerErrorCode.EntityNotFound, "amqp:not-found")]
    [Arguments(BrokerErrorCode.NotAllowed, "amqp:not-allowed")]
    [Arguments(BrokerErrorCode.NotSupported, "amqp:not-implemented")]
    [Arguments(BrokerErrorCode.MessageSizeExceeded, "amqp:link:message-size-exceeded")]
    [Arguments(BrokerErrorCode.InternalError, "amqp:internal-error")]
    public async Task An_error_of_the_broker_rejects_the_message(BrokerErrorCode code, string condition)
    {
        var sender = _fixture.OpenSender();
        _fixture.Queue.Error = new BrokerError(code);

        sender.Send(Message);

        await Assert.That(sender.Outcomes).IsEquivalentTo([$"Rejected {condition}"]);
    }

    [Test]
    public async Task A_message_that_cannot_be_read_is_rejected_and_the_link_stays_open()
    {
        var sender = _fixture.OpenSender();

        sender.Send(Wire.Bytes("00 53 75 a0 ff 01"));
        sender.Send(TestMessage.Join(TestMessage.Properties((0, TestMessage.Text(new string('x', 129)))), Message));
        sender.Send(Message);

        await Assert.That(sender.Outcomes).IsEquivalentTo(
            ["Rejected amqp:decode-error", "Rejected com.microsoft:argument-out-of-range", "Accepted"]);
        await Assert.That(sender.Link.IsDetached).IsFalse();
    }

    [Test]
    public async Task Other_formats_and_transactions_are_refused()
    {
        var sender = _fixture.OpenSender();

        sender.Send(Message, format: BatchFormat + 1);
        sender.Send(Message, transactionId: "01");

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Rejected amqp:not-implemented", "Rejected amqp:not-implemented"]);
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
        await Assert.That(_fixture.Logger.GetTexts(LogLevel.Debug).Single()).Contains("refused a message for orders with amqp:not-implemented");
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
