using Route127.Tests.Shared.Fuzzing;

namespace Route127.Amqp.ProtocolTests.Fuzzing;

/// <summary>Valid conversations that use what the recorded ones of the SDKs do not.</summary>
internal static class Conversations
{
    public static IEnumerable<FuzzInput> All()
    {
        yield return Create(
            "SASL, a message in one frame and one in three",
            Frames.SaslHeader,
            Frames.SaslInit("PLAIN", "\0user\0SAS_KEY_VALUE"),
            Frames.AmqpHeader,
            Frames.Open(idleTimeOut: 60_000, hostname: "localhost"),
            Frames.Begin(),
            Frames.AttachSender(0),
            Frames.Transfer(0, 0, "a", Frames.Message("one"), settled: true),
            Frames.Transfer(0, 1, "b", Frames.Message("three")[..4], more: true),
            Frames.Transfer(0, null, null, Frames.Message("three")[4..9], more: true),
            Frames.Transfer(0, null, null, Frames.Message("three")[9..]),
            Frames.Detach(0),
            Frames.End(),
            Frames.Close());
        yield return Create(
            "an aborted delivery between two others",
            Frames.AmqpHeader,
            Frames.Open(),
            Frames.Begin(),
            Frames.AttachSender(7, receiverSettleMode: AmqpReceiverSettleMode.Second),
            Frames.Transfer(7, 0, "a", Frames.Message("one")),
            Frames.Transfer(7, 1, "b", Frames.Message("two")[..5], more: true),
            Frames.Transfer(7, null, null, [], aborted: true),
            Frames.Transfer(7, 2, "c", Frames.Message("three")),
            Frames.Close());
        yield return Create(
            "every outcome for received messages",
            Frames.AmqpHeader,
            Frames.Open(maxFrameSize: 512),
            Frames.Begin(),
            Frames.AttachReceiver(0),
            Frames.LinkFlow(0, credit: 3),
            Frames.Disposition(0, state: AmqpAccepted.Encoded),
            Frames.Disposition(1, state: AmqpReleased.Encoded, settled: true),
            Frames.Disposition(2, 2, [0x00, 0x53, 0x25, 0xc0, 0x01, 0x00]),
            Frames.LinkFlow(0, credit: 10, deliveryCount: 3, drain: true, echo: true, nextIncomingId: 4),
            Frames.Detach(0),
            Frames.End(),
            Frames.Close());
        yield return Create(
            "two sessions with links in both directions",
            Frames.AmqpHeader,
            Frames.Open(channelMax: 1),
            Frames.Begin(0),
            Frames.Begin(1, incomingWindow: 1),
            Frames.AttachSender(0),
            Frames.AttachReceiver(1),
            Frames.AttachSender(0, channel: 1),
            Frames.AttachReceiver(1, channel: 1, senderSettleMode: AmqpSenderSettleMode.Settled),
            Frames.LinkFlow(1, credit: 2),
            Frames.Transfer(0, 0, "a", Frames.Message("one"), channel: 1),
            Frames.SessionFlow(echo: true, channel: 1),
            Frames.Empty,
            Frames.End(1),
            Frames.Begin(1),
            Frames.Close());
    }

    private static FuzzInput Create(string name, params byte[][] parts) => new(name, [.. parts.SelectMany(part => part)]);
}
