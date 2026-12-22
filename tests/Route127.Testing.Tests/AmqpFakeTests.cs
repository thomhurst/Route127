using System.Buffers;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp.Server;

namespace Route127.Testing.Tests;

public class AmqpFakeTests
{
    private static readonly AmqpErrorInfo Error = new("amqp:not-found", "No such entity.");

    [Test]
    public async Task Pipe_ends_are_connected_in_both_directions()
    {
        var pair = new DuplexPipePair();

        await pair.Client.Output.WriteAsync(new byte[] { 1 });
        await pair.Server.Output.WriteAsync(new byte[] { 2 });

        await Assert.That((await pair.Server.Input.ReadAsync()).Buffer.ToArray()).IsEquivalentTo(new byte[] { 1 });
        await Assert.That((await pair.Client.Input.ReadAsync()).Buffer.ToArray()).IsEquivalentTo(new byte[] { 2 });
    }

    [Test]
    public async Task Pipe_completion_passes_to_the_other_end_only()
    {
        var pair = new DuplexPipePair();

        await pair.Client.Output.CompleteAsync();

        await Assert.That((await pair.Server.Input.ReadAsync()).IsCompleted).IsTrue();
        await Assert.That(pair.Client.Input.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Pipe_completion_passes_the_exception()
    {
        var pair = new DuplexPipePair();

        await pair.Server.Output.CompleteAsync(new IOException("reset"));

        await Assert.That(async () => await pair.Client.Input.ReadAsync()).Throws<IOException>();
    }

    [Test]
    public async Task Link_sends_only_with_credit_and_room()
    {
        var link = new FakeAmqpLink();

        var withoutCredit = link.TrySend(new LinkTransfer());
        link.Credit = 1;
        link.IsWritable = false;
        var withoutRoom = link.TrySend(new LinkTransfer());
        link.IsWritable = true;
        var sent = link.TrySend(new LinkTransfer { DeliveryTag = [1], Prefix = [2], Payload = new byte[] { 3 }, Settled = true });
        var afterCreditWasUsed = link.TrySend(new LinkTransfer());

        await Assert.That(withoutCredit || withoutRoom || afterCreditWasUsed).IsFalse();
        await Assert.That(sent).IsTrue();
        await Assert.That(link.Transfers.Count).IsEqualTo(1);
        await Assert.That(link.Transfers[0].DeliveryTag).IsEquivalentTo(new byte[] { 1 });
        await Assert.That(link.Transfers[0].Prefix).IsEquivalentTo(new byte[] { 2 });
        await Assert.That(link.Transfers[0].Payload.ToArray()).IsEquivalentTo(new byte[] { 3 });
        await Assert.That(link.Transfers[0].Settled).IsTrue();
    }

    [Test]
    public async Task Link_copies_the_spans_of_transfers_and_outcomes()
    {
        var link = new FakeAmqpLink { Credit = 1 };
        byte[] buffer = [1];

        link.TrySend(new LinkTransfer { DeliveryTag = buffer, Prefix = buffer });
        link.Settle(7, new DeliveryOutcome { Kind = OutcomeKind.Declared, TransactionId = buffer });
        buffer[0] = 9;

        await Assert.That(link.Transfers[0].DeliveryTag[0]).IsEqualTo((byte)1);
        await Assert.That(link.Transfers[0].Prefix[0]).IsEqualTo((byte)1);
        await Assert.That(link.Settlements[0].DeliveryId).IsEqualTo(7u);
        await Assert.That(link.Settlements[0].Outcome.TransactionId[0]).IsEqualTo((byte)1);
    }

    [Test]
    public async Task Link_gives_up_its_credit_when_a_drain_completes()
    {
        var link = new FakeAmqpLink { Credit = 5 };

        link.CompleteDrain();

        await Assert.That(link.Credit).IsEqualTo(0u);
        await Assert.That(link.CompletedDrains).IsEqualTo(1);
    }

    [Test]
    public async Task Link_does_nothing_after_it_was_detached()
    {
        var link = new FakeAmqpLink { Credit = 5 };
        link.GrantCredit(2);

        link.Detach(Error);
        link.Detach(null);
        link.Settle(1, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        link.GrantCredit(1);
        link.CompleteDrain();

        await Assert.That(link.TrySend(new LinkTransfer())).IsFalse();
        await Assert.That(link.IsDetached).IsTrue();
        await Assert.That(link.DetachError).IsEqualTo(Error);
        await Assert.That(link.Settlements).IsEmpty();
        await Assert.That(link.GrantedCredit).IsEqualTo(2u);
        await Assert.That(link.CompletedDrains).IsEqualTo(0);
    }

    [Test]
    public async Task Resolver_accepts_or_refuses()
    {
        var incoming = new RecordingIncomingLink();
        var outgoing = new RecordingOutgoingLink();
        var context = CreateContext();
        var refusing = FakeLinkEndpointResolver.Refusing(Error);

        var acceptedIncoming = await FakeLinkEndpointResolver.Accepting(incoming).AttachAsync(context, CancellationToken.None);
        var acceptedOutgoing = await FakeLinkEndpointResolver.Accepting(outgoing).AttachAsync(context, CancellationToken.None);
        var refused = await refusing.AttachAsync(context, CancellationToken.None);

        await Assert.That(acceptedIncoming.Incoming).IsSameReferenceAs(incoming);
        await Assert.That(acceptedOutgoing.Outgoing).IsSameReferenceAs(outgoing);
        await Assert.That(refused.Refusal).IsEqualTo(Error);
        await Assert.That(refusing.Attaches.Single()).IsSameReferenceAs(context);
    }

    [Test]
    public async Task Resolver_answers_after_the_delay()
    {
        var clock = new FakeTimeProvider();
        var resolver = new FakeLinkEndpointResolver(_ => new LinkAttachResult { Refusal = Error }, TimeSpan.FromSeconds(5), clock);

        var attach = resolver.AttachAsync(CreateContext(), CancellationToken.None).AsTask();
        clock.Advance(TimeSpan.FromSeconds(4));
        var completedEarly = attach.IsCompleted;
        clock.Advance(TimeSpan.FromSeconds(1));

        await Assert.That(completedEarly).IsFalse();
        await Assert.That((await attach).Refusal).IsEqualTo(Error);
    }

    [Test]
    public async Task Resolver_can_be_cancelled_during_the_delay()
    {
        using var cancellation = new CancellationTokenSource();
        var resolver = new FakeLinkEndpointResolver(_ => new LinkAttachResult(), TimeSpan.FromSeconds(5), new FakeTimeProvider());

        var attach = resolver.AttachAsync(CreateContext(), cancellation.Token).AsTask();
        await cancellation.CancelAsync();

        await Assert.That(async () => await attach).Throws<OperationCanceledException>();
    }

    [Test]
    public async Task Recording_links_copy_what_the_engine_passes()
    {
        var incoming = new RecordingIncomingLink();
        var outgoing = new RecordingOutgoingLink();
        byte[] buffer = [1];

        incoming.OnMessage(new IncomingDelivery { DeliveryId = 3, DeliveryTag = buffer, TransactionId = buffer, Payload = buffer });
        incoming.OnDetached();
        outgoing.OnFlow(10, drain: true);
        outgoing.OnDisposition(4, buffer, new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = Error, EncodedInfo = buffer });
        outgoing.OnWritable();
        outgoing.OnDetached();
        buffer[0] = 9;

        var message = incoming.Messages.Single();
        await Assert.That(message.DeliveryId).IsEqualTo(3u);
        await Assert.That(new[] { message.DeliveryTag[0], message.TransactionId[0], message.Payload[0] }).IsEquivalentTo(new byte[] { 1, 1, 1 });
        await Assert.That(incoming.DetachedCalls).IsEqualTo(1);
        await Assert.That(outgoing.Flows.Single()).IsEqualTo(new RecordedFlow(10, true));
        var disposition = outgoing.Dispositions.Single();
        await Assert.That(disposition.DeliveryTag[0]).IsEqualTo((byte)1);
        await Assert.That(disposition.Outcome.Error).IsEqualTo(Error);
        await Assert.That(disposition.Outcome.EncodedInfo[0]).IsEqualTo((byte)1);
        await Assert.That(outgoing.WritableCalls).IsEqualTo(1);
        await Assert.That(outgoing.DetachedCalls).IsEqualTo(1);
    }

    [Test]
    public async Task Connection_host_records_the_connection_and_runs_the_delegate()
    {
        var running = new TaskCompletionSource();
        var host = new FakeAmqpConnectionHost((_, _, _) => running.Task);
        var info = new ConnectionInfo("1", null, false, false);

        var run = host.RunAsync(new DuplexPipePair().Server, info, CancellationToken.None);
        var completedEarly = run.IsCompleted;
        running.SetResult();
        await run;

        await Assert.That(completedEarly).IsFalse();
        await Assert.That(host.Connections.Single()).IsSameReferenceAs(info);
    }

    private static AttachContext CreateContext() => new()
    {
        Connection = new ConnectionInfo("1", null, false, false),
        SessionKey = new object(),
        Link = new FakeAmqpLink(),
        Name = "link",
        Direction = LinkDirection.Incoming,
    };
}
