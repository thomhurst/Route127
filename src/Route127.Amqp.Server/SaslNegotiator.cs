namespace Route127.Amqp.Server;

/// <summary>What the connection does after a SASL frame.</summary>
internal enum SaslResult
{
    /// <summary>The client is accepted. Its AMQP header comes next.</summary>
    Accepted,

    /// <summary>The client asked for an unknown mechanism. Close the transport after the outcome.</summary>
    Refused,

    /// <summary>The client broke the protocol. Close the transport.</summary>
    Invalid,
}

/// <summary>The server's side of the SASL exchange (part 5, section 5.3). It accepts all credentials.</summary>
internal static class SaslNegotiator
{
    private const byte CodeOk = 0;
    private const byte CodeAuth = 1;

    public static ReadOnlySpan<byte> SaslHeader => "AMQP\x03\x01\x00\x00"u8;

    public static ReadOnlySpan<byte> AmqpHeader => "AMQP\x00\x01\x00\x00"u8;

    /// <summary>Answers the client's SASL header and lists the mechanisms.</summary>
    public static void Start(ConnectionOutbox outbox)
    {
        outbox.SendBytes(SaslHeader);

        // An array, also for clients that would accept a single symbol: the .NET SDK needs MSSBCBS to be in it.
        Span<byte> buffer = stackalloc byte[64];
        var mechanisms = new AmqpWriter(buffer);
        mechanisms.WriteSymbolArray("MSSBCBS", "ANONYMOUS", "PLAIN");
        outbox.Send(FrameType.Sasl, new SaslMechanisms { Mechanisms = buffer[..(int)mechanisms.BytesWritten] });
    }

    /// <summary>
    /// Handles a SASL frame from the client. None of the mechanisms needs a challenge, so the first frame decides. The
    /// initial response can contain a key and is neither read nor logged.
    /// </summary>
    public static SaslResult OnFrame(ConnectionOutbox outbox, ReadOnlySpan<byte> body)
    {
        bool isKnown;
        try
        {
            if (AmqpDescriptor.Peek(body).Code != AmqpDescriptor.SaslInit)
            {
                return SaslResult.Invalid;
            }

            var mechanism = SaslInit.Decode(body).Mechanism;
            isKnown = mechanism.SequenceEqual("MSSBCBS"u8) || mechanism.SequenceEqual("ANONYMOUS"u8) || mechanism.SequenceEqual("PLAIN"u8);
        }
        catch (AmqpDecodeException)
        {
            return SaslResult.Invalid;
        }

        outbox.Send(FrameType.Sasl, new SaslOutcome { Code = isKnown ? CodeOk : CodeAuth });
        return isKnown ? SaslResult.Accepted : SaslResult.Refused;
    }
}
