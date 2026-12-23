using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Transactions;
using Route127.Testing;

namespace Route127.Azure.Protocol.Tests;

public class CoordinatorNodeTests
{
    private const string Declare = "00 53 77 00 53 31 45";

    private readonly FakeTransactionManager _transactions = new();
    private readonly RecordingLogger _logger = new();
    private readonly ConnectionInfo _connection = new("connection-1", null, false, false);
    private readonly CoordinatorNode _node;

    public CoordinatorNodeTests()
    {
        _node = new CoordinatorNode(_transactions, new TransferGroups(), new FakeTimeProvider(), _logger);
    }

    [Test]
    public async Task Accepts_only_links_to_a_coordinator()
    {
        var sender = Open();
        var isAccepted = _node.TryAttach(Context(new FakeAmqpLink(), _connection, isCoordinator: false), CancellationToken.None, out _);

        await Assert.That(sender.Link.GrantedCredit).IsEqualTo(CoordinatorNode.CommandCredit);
        await Assert.That(sender.Result.MaxMessageSize).IsGreaterThan(0ul);
        await Assert.That(isAccepted).IsFalse();
    }

    [Test]
    public async Task A_declare_starts_a_transaction_of_the_connection()
    {
        var sender = Open();

        sender.Send(Wire.Bytes(Declare));

        var transaction = (FakeBrokerTransaction)_transactions.Active.Single();
        var outcome = sender.Link.Settlements.Single().Outcome;
        await Assert.That(transaction.Owner).IsSameReferenceAs(_connection);
        await Assert.That(outcome.Kind).IsEqualTo(OutcomeKind.Declared);
        await Assert.That(outcome.TransactionId).IsEquivalentTo(transaction.Id.ToArray());
    }

    [Test]
    [Arguments("41", true)]
    [Arguments("42", false)]
    [Arguments("40", false)]
    public async Task A_discharge_ends_the_transaction_before_the_call_returns(string fail, bool isRollback)
    {
        var sender = Open();
        var id = Begin(sender);

        sender.Send(Discharge(id, fail));

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Declared", "Accepted"]);
        await Assert.That(_transactions.Active).IsEmpty();
        await Assert.That(_transactions.Discharges.Single().Fail).IsEqualTo(isRollback);
    }

    [Test]
    public async Task An_unknown_id_is_rejected()
    {
        var sender = Open();
        var other = Open(new ConnectionInfo("connection-1", null, false, false));
        var id = Begin(sender);
        var foreignId = Begin(other);

        sender.Send(Discharge([1, 2, 3]));
        sender.Send(Discharge([]));
        sender.Send(Discharge(foreignId));
        sender.Send(Discharge(id));
        sender.Send(Discharge(id));

        const string Unknown = "Rejected amqp:transaction:unknown-id";
        await Assert.That(string.Join(", ", sender.Outcomes)).IsEqualTo($"Declared, {Unknown}, {Unknown}, {Unknown}, Accepted, {Unknown}");
        await Assert.That(_transactions.Active.Single().Id.ToArray()).IsEquivalentTo(foreignId);
        await Assert.That(sender.Link.IsDetached).IsFalse();
    }

    [Test]
    public async Task Another_link_of_the_connection_can_discharge()
    {
        var first = Open();
        var second = Open();
        var id = Begin(first);

        second.Send(Discharge(id));
        first.Endpoint.OnDetached();

        await Assert.That(second.Outcomes).IsEquivalentTo(["Accepted"]);
        await Assert.That(_transactions.Discharges.Single().Fail).IsFalse();
    }

    [Test]
    [Arguments(BrokerErrorCode.TransactionRolledBack, "amqp:transaction:rollback")]
    [Arguments(BrokerErrorCode.TransactionTimeout, "amqp:transaction:timeout")]
    [Arguments(BrokerErrorCode.TransactionUnknown, "amqp:transaction:unknown-id")]
    [Arguments(BrokerErrorCode.EntityNotFound, "amqp:not-found")]
    [Arguments(BrokerErrorCode.InternalError, "amqp:internal-error")]
    public async Task A_failed_commit_gives_the_error_of_the_broker(BrokerErrorCode code, string condition)
    {
        var sender = Open();
        var id = Begin(sender);
        _transactions.CommitError = new BrokerError(code);

        sender.Send(Discharge(id));

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Declared", $"Rejected {condition}"]);
        await Assert.That(sender.Link.IsDetached).IsFalse();
    }

    [Test]
    [Arguments("00 53 77 00 53 31 c0 03 01 a0 00", "amqp:not-implemented")]
    [Arguments("00 53 77 00 53 31 c0 04 01 a1 01 61", "amqp:not-implemented")]
    [Arguments("00 53 77 40", "com.microsoft:argument-error")]
    [Arguments("00 53 77 a1 01 61", "com.microsoft:argument-error")]
    [Arguments("00 53 77 00 53 24 45", "com.microsoft:argument-error")]
    [Arguments("00 53 77 00 53 31 40", "com.microsoft:argument-error")]
    [Arguments("00 53 77 00 53 31 c0 03 02 40 40", "com.microsoft:argument-error")]
    [Arguments("00 53 77 00 53 32 45", "com.microsoft:argument-error")]
    [Arguments("00 53 77 00 53 32 c0 03 02 40 41", "com.microsoft:argument-error")]
    [Arguments("00 53 77 00 53 32 c0 06 02 a1 01 61 41", "com.microsoft:argument-error")]
    [Arguments("00 53 77 00 53 32 c0 06 02 a0 01 61 43", "com.microsoft:argument-error")]
    [Arguments("00 53 75 a0 03 00 53 31", "com.microsoft:argument-error")]
    [Arguments("00 53 76 45", "com.microsoft:argument-error")]
    [Arguments("00 53 31 45", "com.microsoft:argument-error")]
    [Arguments("00 53 77 00 53 31 45 00 53 77 00 53 31 45", "com.microsoft:argument-error")]
    [Arguments("", "com.microsoft:argument-error")]
    public async Task Another_command_is_rejected_and_the_link_stays_open(string message, string condition)
    {
        var sender = Open();

        sender.Send(Wire.Bytes(message));
        sender.Send(Wire.Bytes(Declare));

        await Assert.That(string.Join(", ", sender.Outcomes)).IsEqualTo($"Rejected {condition}, Declared");
        await Assert.That(sender.Link.IsDetached).IsFalse();
    }

    [Test]
    public async Task A_truncated_command_is_rejected()
    {
        var sender = Open();
        var id = Begin(sender);
        byte[][] commands = [Wire.Bytes(Declare), Discharge(id)];
        var truncated = commands.SelectMany(command => Enumerable.Range(0, command.Length).Select(length => command[..length])).ToArray();

        foreach (var command in truncated)
        {
            sender.Send(command);
        }

        await Assert.That(sender.Outcomes.Skip(1)).IsEquivalentTo(truncated.Select(_ => "Rejected com.microsoft:argument-error"));
        await Assert.That(_transactions.Active.Count).IsEqualTo(1);
    }

    [Test]
    public async Task A_command_with_other_sections_is_carried_out()
    {
        var sender = Open();

        sender.Send(TestMessage.Join(TestMessage.Properties((0, TestMessage.Text("id"))), Wire.Bytes(Declare)));

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Declared"]);
    }

    [Test]
    public async Task Another_format_and_a_command_in_a_transaction_are_rejected()
    {
        var sender = Open();

        sender.Send(Wire.Bytes(Declare), format: 1);
        sender.Send(Wire.Bytes(Declare), transactionId: "01");

        await Assert.That(string.Join(", ", sender.Outcomes)).IsEqualTo("Rejected amqp:not-implemented, Rejected amqp:not-allowed");
        await Assert.That(_transactions.Active).IsEmpty();
    }

    [Test]
    public async Task A_settled_discharge_takes_effect_without_a_reply()
    {
        var sender = Open();
        var id = Begin(sender);

        sender.Send(Discharge(id), settled: true);

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Declared"]);
        await Assert.That(_transactions.Discharges.Single().Fail).IsFalse();
        await Assert.That(_logger.Entries).IsEmpty();
    }

    [Test]
    public async Task A_settled_command_that_fails_is_only_logged()
    {
        var sender = Open();

        sender.Send(Wire.Bytes(Declare), settled: true);
        sender.Send(Discharge([1]), settled: true);
        sender.Send([], settled: true);

        var texts = _logger.GetTexts(LogLevel.Warning);
        await Assert.That(sender.Outcomes).IsEmpty();
        await Assert.That(sender.Link.IsDetached).IsFalse();
        await Assert.That(_transactions.Active).IsEmpty();
        await Assert.That(texts.Length).IsEqualTo(3);
        await Assert.That(texts[0]).Contains("amqp:not-allowed");
        await Assert.That(texts[1]).Contains("amqp:transaction:unknown-id");
        await Assert.That(texts[2]).Contains("com.microsoft:argument-error");
    }

    [Test]
    public async Task Warnings_about_settled_commands_are_limited_and_debug_has_the_others()
    {
        for (var i = 0; i < 12; i++)
        {
            Open().Send([], settled: true);
        }

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(10);
        await Assert.That(_logger.GetTexts(LogLevel.Debug).Length).IsEqualTo(2);
        await Assert.That(_logger.GetTexts(LogLevel.Debug)[0]).Contains("com.microsoft:argument-error");
    }

    [Test]
    public async Task The_end_of_a_link_rolls_back_only_its_own_active_transactions()
    {
        var first = Open();
        var second = Open();
        var committed = Begin(first);
        Begin(first);
        Begin(first);
        var other = Begin(second);
        first.Send(Discharge(committed));

        first.Endpoint.OnDetached();

        await Assert.That(_transactions.Active.Single().Id.ToArray()).IsEquivalentTo(other);
        await Assert.That(_transactions.Discharges.Select(discharge => discharge.Fail).ToArray()).IsEquivalentTo([false, true, true]);
    }

    [Test]
    public async Task The_end_of_a_connection_rolls_back_only_its_own_transactions()
    {
        // Equal to the first connection, but not the same object.
        var other = new ConnectionInfo("connection-1", null, false, false);
        Begin(Open());
        Begin(Open());
        var remaining = Begin(Open(other));

        _node.OnConnectionEnded(_connection);

        await Assert.That(_transactions.Active.Single().Id.ToArray()).IsEquivalentTo(remaining);
        await Assert.That(_transactions.Discharges.All(discharge => discharge.Fail)).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task A_link_has_a_limited_number_of_active_transactions(bool dischargesOnAnotherLink)
    {
        var sender = Open();
        var other = Open();
        byte[] id = [];
        for (var i = 0; i < CoordinatorLink.MaxActiveTransactions; i++)
        {
            id = Begin(sender);
        }

        sender.Send(Wire.Bytes(Declare));
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Rejected amqp:resource-limit-exceeded");
        await Assert.That(sender.Link.IsDetached).IsFalse();

        // The limit is for each link.
        Begin(other);

        (dischargesOnAnotherLink ? other : sender).Send(Discharge(id));
        sender.Send(Wire.Bytes(Declare));
        sender.Send(Wire.Bytes(Declare));

        await Assert.That(sender.Outcomes[^2]).IsEqualTo("Declared");
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Rejected amqp:resource-limit-exceeded");
    }

    [Test]
    public async Task Declare_that_the_broker_refuses_is_rejected()
    {
        var sender = Open();
        _transactions.BeginError = new BrokerError(BrokerErrorCode.QuotaExceeded, "Too many.");

        sender.Send(Wire.Bytes(Declare));

        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Rejected amqp:resource-limit-exceeded");
        await Assert.That(sender.Link.IsDetached).IsFalse();

        _transactions.BeginError = default;
        sender.Send(Wire.Bytes(Declare));
        await Assert.That(sender.Outcomes[^1]).IsEqualTo("Declared");
    }

    private static AttachContext Context(IAmqpLink link, ConnectionInfo connection, bool isCoordinator = true) => new()
    {
        Connection = connection,
        SessionKey = new object(),
        Link = link,
        Name = "coordinator",
        Direction = LinkDirection.Incoming,
        IsCoordinator = isCoordinator,
    };

    private static byte[] Discharge(byte[] id, string fail = "42") =>
        [0x00, 0x53, 0x77, 0x00, 0x53, 0x32, 0xc0, (byte)(id.Length + 4), 0x02, 0xa0, (byte)id.Length, .. id, .. Wire.Bytes(fail)];

    private static byte[] Begin(TestSender sender)
    {
        sender.Send(Wire.Bytes(Declare));
        return sender.Link.Settlements[^1].Outcome.TransactionId;
    }

    private TestSender Open(ConnectionInfo? connection = null)
    {
        var link = new FakeAmqpLink();
        return _node.TryAttach(Context(link, connection ?? _connection), CancellationToken.None, out var result)
            ? new TestSender(link, result.Result.Incoming!, result.Result)
            : throw new InvalidOperationException("The node did not accept the link.");
    }
}
