using System.Text;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Transactions;
using Route127.Testing;

namespace Route127.Azure.Protocol.Tests;

/// <summary>The coordinator behind the real engine, with raw frames. The commands and the expected replies are literal bytes.</summary>
public class CoordinatorProtocolTests
{
    private const string Declare = "00 53 77 00 53 31 45";
    private const string UnknownId = "00 53 77 00 53 32 c0 06 02 a0 02 01 02 42";

    private readonly FakeBroker _broker = new();
    private readonly ProtocolServer _server;

    public CoordinatorProtocolTests()
    {
        var node = new CoordinatorNode(_broker.Transactions, new FakeTimeProvider(DateTimeOffset.UnixEpoch), new RecordingLogger());
        _server = new ProtocolServer(new ServiceBusLinkResolver(_broker, new MemoryBudget(long.MaxValue), new FakeTimeProvider(), new RecordingLogger(), [node]));
    }

    private FakeTransactionManager Transactions => _broker.Transactions;

    [Test]
    public async Task The_attach_reply_has_the_coordinator_as_target()
    {
        var client = await ConnectAsync();
        await client.SendAsync(Attach(0));

        var attach = AmqpAttach.Decode((await client.ExpectAsync<RawBody<AttachCode>>()).Bytes);
        var target = Wire.Hex(attach.Target);
        var credit = (await client.ExpectAsync<Flow>()).LinkCredit;

        await Assert.That(target).IsEqualTo("00 53 30 c0 02 01 40");
        await Assert.That(credit).IsEqualTo(CoordinatorNode.CommandCredit);
    }

    [Test]
    public async Task A_declare_and_a_discharge_have_exact_replies()
    {
        var client = await OpenAsync();

        var declared = await SendAsync(client, 0, Declare);
        var id = Wire.Hex(Transactions.Active.Single().Id.Span);
        var accepted = await SendAsync(client, 1, $"00 53 77 00 53 32 c0 14 02 a0 10 {id} 42");

        await Assert.That(declared).IsEqualTo(DispositionOf("43", $"00 53 33 {List8($"a0 10 {id}", 1)}"));
        await Assert.That(accepted).IsEqualTo(DispositionOf("52 01", "00 53 24 45"));
        await Assert.That(_server.InternalErrors).IsEmpty();
    }

    [Test]
    [Arguments(UnknownId, "amqp:transaction:unknown-id", "The transaction does not exist.")]
    [Arguments("00 53 77 00 53 31 c0 04 01 a0 01 01", "amqp:not-implemented", "Global transactions are not supported.")]
    [Arguments("00 53 77 40", "com.microsoft:argument-error", "The command is not valid.")]
    [Arguments("00 53 75 a0 01 01", "com.microsoft:argument-error", "The command is not valid. The body of a command must be one amqp-value section.")]
    public async Task A_rejected_command_has_an_exact_reply(string command, string condition, string text)
    {
        var client = await OpenAsync();

        await client.SendAsync(Frames.Transfer(0, 0, "t", Wire.Bytes(command)));
        var body = (await client.ExpectAsync<RawBody<DispositionCode>>()).Bytes;
        var description = Disposition.Decode(new RawFrame(0, 0, body)).Error!.Description!;

        // The tracking id is random, so the expected bytes repeat it.
        await Assert.That(description).StartsWith(text);
        await Assert.That(description).Contains("TrackingId:");
        await Assert.That(Wire.Hex(body)).IsEqualTo(DispositionOf("43", Rejected(condition, description)));

        // The link still works.
        await Assert.That(await SendAsync(client, 1, Declare)).Contains("00 53 33");
    }

    [Test]
    [Arguments(BrokerErrorCode.TransactionRolledBack, "amqp:transaction:rollback")]
    [Arguments(BrokerErrorCode.TransactionTimeout, "amqp:transaction:timeout")]
    public async Task A_failed_commit_has_an_exact_reply(BrokerErrorCode code, string condition)
    {
        var client = await OpenAsync();
        await SendAsync(client, 0, Declare);
        var id = Wire.Hex(Transactions.Active.Single().Id.Span);
        Transactions.CommitError = new BrokerError(code, "The reason.");

        await client.SendAsync(Frames.Transfer(0, 1, "t", Wire.Bytes($"00 53 77 00 53 32 c0 14 02 a0 10 {id} 42")));
        var body = (await client.ExpectAsync<RawBody<DispositionCode>>()).Bytes;
        var description = Disposition.Decode(new RawFrame(0, 0, body)).Error!.Description!;

        await Assert.That(description).StartsWith("The reason. TrackingId:");
        await Assert.That(Wire.Hex(body)).IsEqualTo(DispositionOf("52 01", Rejected(condition, description)));
        await client.ExpectNothingElseAsync();
    }

    [Test]
    public async Task A_discharge_after_the_time_is_over_says_so()
    {
        var client = await OpenAsync();
        await SendAsync(client, 0, Declare);
        var transaction = Transactions.Active.Single();
        Transactions.TimeOut(transaction);

        await client.SendAsync(Frames.Transfer(0, 1, "t", Wire.Bytes($"00 53 77 00 53 32 c0 14 02 a0 10 {Wire.Hex(transaction.Id.Span)} 42")));

        await Assert.That((await client.ExpectAsync<Disposition>()).Error?.Condition).IsEqualTo("amqp:transaction:timeout");
    }

    [Test]
    public async Task A_settled_discharge_has_no_reply()
    {
        var client = await OpenAsync();
        await SendAsync(client, 0, Declare);
        var id = Wire.Hex(Transactions.Active.Single().Id.Span);

        await client.SendAsync(Frames.Transfer(0, 1, "t", Wire.Bytes($"00 53 77 00 53 32 c0 14 02 a0 10 {id} 41"), settled: true));
        await client.ExpectNothingElseAsync();

        await Assert.That(Transactions.Discharges.Single().Fail).IsTrue();
    }

    [Test]
    public async Task A_link_of_another_session_can_discharge()
    {
        var client = await OpenAsync();
        await SendAsync(client, 0, Declare);
        var id = Wire.Hex(Transactions.Active.Single().Id.Span);
        await client.SendAsync(Frames.Begin(channel: 1));
        await client.ExpectAsync<Begin>();
        await client.SendAsync(Attach(0, channel: 1));
        await client.ExpectAsync<Attach>();
        await client.ExpectAsync<Flow>();

        await client.SendAsync(Frames.Transfer(0, 0, "t", Wire.Bytes($"00 53 77 00 53 32 c0 14 02 a0 10 {id} 42"), channel: 1));

        await Assert.That((await client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await Assert.That(Transactions.Discharges.Single().Fail).IsFalse();
    }

    [Test]
    public async Task A_transaction_of_another_connection_is_unknown()
    {
        var first = await OpenAsync();
        var second = await OpenAsync();
        await SendAsync(first, 0, Declare);
        var id = Wire.Hex(Transactions.Active.Single().Id.Span);

        await second.SendAsync(Frames.Transfer(0, 0, "t", Wire.Bytes($"00 53 77 00 53 32 c0 14 02 a0 10 {id} 42")));

        await Assert.That((await second.ExpectAsync<Disposition>()).Error?.Condition).IsEqualTo("amqp:transaction:unknown-id");
        await Assert.That(Transactions.Active.Count).IsEqualTo(1);
    }

    [Test]
    public async Task A_detach_rolls_back()
    {
        var client = await OpenAsync();
        await SendAsync(client, 0, Declare);

        await client.SendAsync(Frames.Detach(0));
        await client.ExpectAsync<Detach>();

        await AssertRolledBackAsync();
    }

    [Test]
    public async Task The_end_of_a_session_rolls_back()
    {
        var client = await OpenAsync();
        await SendAsync(client, 0, Declare);

        await client.SendAsync(Frames.End());
        await client.ExpectAsync<End>();

        await AssertRolledBackAsync();
    }

    [Test]
    public async Task The_loss_of_a_connection_rolls_back()
    {
        var connection = _server.Connect();
        await connection.Client.BeginAsync();
        await AttachAsync(connection.Client);
        await SendAsync(connection.Client, 0, Declare);

        connection.Client.Disconnect();
        await connection.WaitForEndAsync();

        await AssertRolledBackAsync();
    }

    private static byte[] Attach(uint handle, ushort channel = 0) => Frames.Encode(
        new AmqpAttach
        {
            Name = "coordinator"u8,
            Handle = handle,
            Source = Frames.Source("client"),
            Target = [0x00, 0x53, 0x30, 0x45],
            InitialDeliveryCount = 0,
        },
        channel);

    private static async Task AttachAsync(ProtocolClient client)
    {
        await client.SendAsync(Attach(0));
        await client.ExpectAsync<Attach>();
        await client.ExpectAsync<Flow>();
    }

    /// <summary>Sends a command and returns the whole disposition frame without its header.</summary>
    private static async Task<string> SendAsync(ProtocolClient client, uint deliveryId, string command)
    {
        await client.SendAsync(Frames.Transfer(0, deliveryId, "t", Wire.Bytes(command)));
        return Wire.Hex((await client.ExpectAsync<RawBody<DispositionCode>>()).Bytes);
    }

    // The fields are role, first, last, settled, state and batchable (AMQP 1.0 part 2, section 2.7.6). The engine always writes the last id.
    private static string DispositionOf(string deliveryId, string state) => $"00 53 15 {List8($"41 {deliveryId} {deliveryId} 41 {state} 42", 6)}";

    // An error has a condition, a description and an info (AMQP 1.0 part 2, section 2.8.14).
    private static string Rejected(string condition, string description)
    {
        var error = $"a3 {condition.Length:x2} {Wire.Hex(Encoding.ASCII.GetBytes(condition))} a1 {description.Length:x2} {Wire.Hex(Encoding.ASCII.GetBytes(description))} 40";
        return $"00 53 25 {List8($"00 53 1d {List8(error, 3)}", 1)}";
    }

    private static string List8(string fields, int count) => $"c0 {Wire.Bytes(fields).Length + 1:x2} {count:x2} {fields}";

    private async Task<ProtocolClient> ConnectAsync()
    {
        var client = _server.Connect().Client;
        await client.BeginAsync();
        return client;
    }

    private async Task<ProtocolClient> OpenAsync()
    {
        var client = await ConnectAsync();
        await AttachAsync(client);
        return client;
    }

    private async Task AssertRolledBackAsync()
    {
        await Assert.That(Transactions.Active).IsEmpty();
        await Assert.That(Transactions.Discharges.Single().Fail).IsTrue();
        await Assert.That(_server.InternalErrors).IsEmpty();
    }

    private interface ICode
    {
        static abstract ulong Code { get; }
    }

    private sealed class AttachCode : ICode
    {
        public static ulong Code => AmqpDescriptor.Attach;
    }

    private sealed class DispositionCode : ICode
    {
        public static ulong Code => AmqpDescriptor.Disposition;
    }

    /// <summary>A frame as it arrived, without its header.</summary>
    private sealed record RawBody<T>(byte[] Bytes) : IServerFrame<RawBody<T>>
        where T : ICode
    {
        public static ulong Code => T.Code;

        public static RawBody<T> Decode(RawFrame frame) => new(frame.Body);
    }
}
