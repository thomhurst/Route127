namespace Route127.Amqp;

/// <summary>The descriptor of a described value. Clients can send it as a number or as a symbol.</summary>
public readonly ref struct AmqpDescriptor
{
#pragma warning disable CS1591 // The names are those of the specification.
    public const ulong Open = 0x10;
    public const ulong Begin = 0x11;
    public const ulong Attach = 0x12;
    public const ulong Flow = 0x13;
    public const ulong Transfer = 0x14;
    public const ulong Disposition = 0x15;
    public const ulong Detach = 0x16;
    public const ulong End = 0x17;
    public const ulong Close = 0x18;
    public const ulong Error = 0x1d;
    public const ulong Received = 0x23;
    public const ulong Accepted = 0x24;
    public const ulong Rejected = 0x25;
    public const ulong Released = 0x26;
    public const ulong Modified = 0x27;
    public const ulong Source = 0x28;
    public const ulong Target = 0x29;
    public const ulong Coordinator = 0x30;
    public const ulong Declare = 0x31;
    public const ulong Discharge = 0x32;
    public const ulong Declared = 0x33;
    public const ulong TransactionalState = 0x34;
    public const ulong SaslMechanisms = 0x40;
    public const ulong SaslInit = 0x41;
    public const ulong SaslChallenge = 0x42;
    public const ulong SaslResponse = 0x43;
    public const ulong SaslOutcome = 0x44;
    public const ulong Header = 0x70;
    public const ulong DeliveryAnnotations = 0x71;
    public const ulong MessageAnnotations = 0x72;
    public const ulong Properties = 0x73;
    public const ulong ApplicationProperties = 0x74;
    public const ulong Data = 0x75;
    public const ulong AmqpSequence = 0x76;
    public const ulong AmqpValue = 0x77;
    public const ulong Footer = 0x78;
#pragma warning restore CS1591

    internal AmqpDescriptor(ulong code)
    {
        Code = code;
    }

    internal AmqpDescriptor(ReadOnlySpan<byte> symbol)
    {
        Symbol = symbol;
        Code = GetCode(symbol);
    }

    /// <summary>
    /// The numeric code. A symbol of the specification has its code here too. Zero for any other symbol.
    /// </summary>
    public ulong Code { get; }

    /// <summary>The symbol, or empty when the descriptor was a number.</summary>
    public ReadOnlySpan<byte> Symbol { get; }

    /// <summary>Returns the descriptor of an encoded value, for example to find out which performative a frame holds.</summary>
    public static AmqpDescriptor Peek(ReadOnlySpan<byte> encoded) => new AmqpReader(encoded).ReadDescriptor();

    private static ulong GetCode(ReadOnlySpan<byte> symbol)
    {
        if (!symbol.StartsWith("amqp:"u8))
        {
            return 0;
        }

        return symbol["amqp:"u8.Length..] switch
        {
            var s when s.SequenceEqual("open:list"u8) => Open,
            var s when s.SequenceEqual("begin:list"u8) => Begin,
            var s when s.SequenceEqual("attach:list"u8) => Attach,
            var s when s.SequenceEqual("flow:list"u8) => Flow,
            var s when s.SequenceEqual("transfer:list"u8) => Transfer,
            var s when s.SequenceEqual("disposition:list"u8) => Disposition,
            var s when s.SequenceEqual("detach:list"u8) => Detach,
            var s when s.SequenceEqual("end:list"u8) => End,
            var s when s.SequenceEqual("close:list"u8) => Close,
            var s when s.SequenceEqual("error:list"u8) => Error,
            var s when s.SequenceEqual("received:list"u8) => Received,
            var s when s.SequenceEqual("accepted:list"u8) => Accepted,
            var s when s.SequenceEqual("rejected:list"u8) => Rejected,
            var s when s.SequenceEqual("released:list"u8) => Released,
            var s when s.SequenceEqual("modified:list"u8) => Modified,
            var s when s.SequenceEqual("source:list"u8) => Source,
            var s when s.SequenceEqual("target:list"u8) => Target,
            var s when s.SequenceEqual("coordinator:list"u8) => Coordinator,
            var s when s.SequenceEqual("declare:list"u8) => Declare,
            var s when s.SequenceEqual("discharge:list"u8) => Discharge,
            var s when s.SequenceEqual("declared:list"u8) => Declared,
            var s when s.SequenceEqual("transactional-state:list"u8) => TransactionalState,
            var s when s.SequenceEqual("sasl-mechanisms:list"u8) => SaslMechanisms,
            var s when s.SequenceEqual("sasl-init:list"u8) => SaslInit,
            var s when s.SequenceEqual("sasl-challenge:list"u8) => SaslChallenge,
            var s when s.SequenceEqual("sasl-response:list"u8) => SaslResponse,
            var s when s.SequenceEqual("sasl-outcome:list"u8) => SaslOutcome,
            var s when s.SequenceEqual("header:list"u8) => Header,
            var s when s.SequenceEqual("delivery-annotations:map"u8) => DeliveryAnnotations,
            var s when s.SequenceEqual("message-annotations:map"u8) => MessageAnnotations,
            var s when s.SequenceEqual("properties:list"u8) => Properties,
            var s when s.SequenceEqual("application-properties:map"u8) => ApplicationProperties,
            var s when s.SequenceEqual("data:binary"u8) => Data,
            var s when s.SequenceEqual("amqp-sequence:list"u8) => AmqpSequence,
            var s when s.SequenceEqual("amqp-value:*"u8) => AmqpValue,
            var s when s.SequenceEqual("footer:map"u8) => Footer,
            _ => 0,
        };
    }
}
