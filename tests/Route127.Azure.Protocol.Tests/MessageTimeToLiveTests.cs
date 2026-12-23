using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Testing;
using Route127.Tests.Shared;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests the header field ttl and the properties creation-time and absolute-expiry-time.</summary>
public class MessageTimeToLiveTests
{
    private const long Created = 1_700_000_000_000;
    private const long HundredDays = 8_640_000_000;
    private const int AbsoluteExpiryTimeField = 8;
    private const int CreationTimeField = 9;

    private static readonly DateTimeOffset EnqueuedTime = DateTimeOffset.FromUnixTimeMilliseconds(Created);

    [Test]
    public async Task Without_a_ttl_in_the_header_there_is_none()
    {
        var times = Times(Created, Created + HundredDays);

        foreach (var item in new[] { Decode(times), Decode(Wire.Bytes("00 53 70 45"), times), Decode(Header(null), times) })
        {
            await Assert.That(item.Options.TimeToLive).IsNull();
            await Assert.That(Read(item)).IsNull();
        }
    }

    [Test]
    [Arguments(0u)]
    [Arguments(5u)]
    [Arguments(uint.MaxValue - 1)]
    public async Task A_ttl_below_the_maximum_is_used_as_it_is(uint ttl)
    {
        var expected = TimeSpan.FromMilliseconds((long)ttl);

        foreach (var item in new[] { Decode(Header(ttl)), Decode(Header(ttl), Times(Created, Created + HundredDays)) })
        {
            await Assert.That(item.Options.TimeToLive).IsEqualTo(expected);
            await Assert.That(Read(item)).IsEqualTo(expected);
        }
    }

    [Test]
    [Arguments(Created, Created + HundredDays, HundredDays)]
    [Arguments(Created, Created + uint.MaxValue + 1L, uint.MaxValue + 1L)]
    [Arguments(Created, Created + uint.MaxValue, (long)uint.MaxValue)]
    [Arguments(Created, Created + 1000, (long)uint.MaxValue)]
    [Arguments(Created, Created - 1000, (long)uint.MaxValue)]
    [Arguments(long.MaxValue, long.MinValue, (long)uint.MaxValue)]
    [Arguments(null, Created + HundredDays, (long)uint.MaxValue)]
    [Arguments(Created, null, (long)uint.MaxValue)]
    [Arguments(null, null, (long)uint.MaxValue)]
    public async Task The_maximum_ttl_gives_way_to_a_longer_time_in_the_properties(long? created, long? expires, long expected)
    {
        var item = Decode(Header(uint.MaxValue), Times(created, expires));

        await Assert.That(item.Options.TimeToLive).IsEqualTo(TimeSpan.FromMilliseconds(expected));
        await Assert.That(Read(item)).IsEqualTo(TimeSpan.FromMilliseconds(expected));
    }

    [Test]
    public async Task The_maximum_ttl_without_properties_is_used_as_it_is()
    {
        var item = Decode(Header(uint.MaxValue));

        await Assert.That(item.Options.TimeToLive).IsEqualTo(TimeSpan.FromMilliseconds((long)uint.MaxValue));
        await Assert.That(Read(item)).IsEqualTo(TimeSpan.FromMilliseconds((long)uint.MaxValue));
    }

    [Test]
    [Arguments(Created, AmqpTimestamp.MaxValue, DisplayName = "The maximum of the SDKs")]
    [Arguments(Created, AmqpTimestamp.MaxValue - 1, DisplayName = "The last whole millisecond")]
    [Arguments(Created, long.MaxValue, DisplayName = "An expiry time out of range")]
    [Arguments(long.MinValue, long.MaxValue, DisplayName = "A difference that overflows a long")]
    [Arguments(long.MinValue, Created, DisplayName = "A difference that overflows a TimeSpan")]
    [Arguments(-400_000_000_000_000, Created, DisplayName = "A difference that overflows a DateTimeOffset")]
    public async Task A_ttl_that_is_too_long_never_expires(long created, long expires)
    {
        var item = Decode(Header(uint.MaxValue), Times(created, expires));

        await Assert.That(item.Options.TimeToLive).IsNull();

        // A filter sees the largest duration, so that the message counts as longer than any finite time.
        await Assert.That(Read(item)).IsEqualTo(TimeSpan.MaxValue);
    }

    [Test]
    [Arguments(Created + HundredDays, "sys.TimeToLive = @hundredDays", true)]
    [Arguments(Created + HundredDays, "sys.TimeToLive > @hundredDays", false)]
    [Arguments(Created + HundredDays, "sys.TimeToLive < @hundredDays", false)]
    [Arguments(AmqpTimestamp.MaxValue, "sys.TimeToLive > @hundredDays", true)]
    [Arguments(AmqpTimestamp.MaxValue, "sys.TimeToLive IS NULL", false)]
    public async Task A_sql_filter_sees_the_exact_ttl(long expires, string expression, bool expected)
    {
        var filter = new SqlFilter(expression)
        {
            Parameters = new Dictionary<string, PropertyValue>
            {
                ["@hundredDays"] = PropertyValue.FromTimeSpan(TimeSpan.FromMilliseconds(HundredDays)),
            },
        };
        var evaluator = new RuleCompiler().Compile(new RuleDescription("rule", filter)).Value!;
        var item = Decode(Header(uint.MaxValue), Times(Created, expires));

        var result = evaluator.Evaluate(new MessagePropertyReaderFactory().Create(item.Message));

        await Assert.That(result.Outcome).IsEqualTo(expected ? RuleOutcome.Match : RuleOutcome.NoMatch);
    }

    [Test]
    public async Task Reading_a_long_ttl_allocates_nothing()
    {
        var item = Decode(Header(uint.MaxValue), Times(Created, Created + HundredDays));
        var reader = new MessagePropertyReaderFactory().Create(item.Message);

        await Assert.That(Allocations.Measure(() => reader.TryGetSystem("TimeToLive", out _))).IsEqualTo(0);
    }

    [Test]
    [Arguments((long)uint.MaxValue)]
    [Arguments(60_000L)]
    [Arguments(null)]
    public async Task A_new_ttl_does_not_give_way_to_the_old_times(long? milliseconds)
    {
        TimeSpan? expected = milliseconds is { } value ? TimeSpan.FromMilliseconds(value) : null;
        var original = Decode(Header(uint.MaxValue), Times(Created, Created + HundredDays), Wire.Bytes(Data));

        var changed = Rewrite(original.Message, [new PropertyChange(
            "TimeToLive", IsSystem: true, IsRemoval: false, expected is { } time ? PropertyValue.FromTimeSpan(time) : default)]);

        var decoded = Decode(changed.Bytes.ToArray());
        await Assert.That(decoded.Options.TimeToLive).IsEqualTo(expected);
        await Assert.That(Read(decoded)).IsEqualTo(expected);

        // The .NET SDK would read the old time-to-live from the two times. The creation time alone does no harm.
        await Assert.That(ReadProperties(changed)).IsEqualTo((Created, null));
    }

    [Test]
    public async Task A_rule_action_on_another_property_keeps_a_message_that_never_expires()
    {
        var action = FakeRuleEvaluator.MatchAll(
            new PropertyChange("color", IsSystem: false, IsRemoval: false, PropertyValue.FromString("blue")));
        var broker = new Broker.Broker(
            new BrokerClocks(TimeProvider.System, TimeProvider.System), new MessageRewriter(), new MessagePropertyReaderFactory(),
            new FakeRuleCompiler(_ => new BrokerResult<IRuleEvaluator>(default, action)));
        broker.Namespace.CreateTopic(new TopicDescription("topic"));
        broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", "sub"), new RuleDescription("r", new SqlFilter("fake")));
        broker.TryGetEntity("topic", out var topic);
        broker.TryGetEntity("topic/Subscriptions/sub", out var subscription);
        var item = Decode(Header(uint.MaxValue), Times(Created, AmqpTimestamp.MaxValue), Wire.Bytes(Data));

        await Assert.That(topic!.Enqueue(item.Message, item.Options).Error.IsSuccess).IsTrue();

        await Assert.That(subscription!.Peek(0, sessionId: null, new OutgoingDelivery[2]).Value).IsEqualTo(1);
    }

    [Test]
    [Arguments(0, 0u)]
    [Arguments(50_000, 50_000u)]
    [Arguments(uint.MaxValue, uint.MaxValue)]
    [Arguments(HundredDays, uint.MaxValue)]
    public async Task A_finite_ttl_sets_all_three_fields(long milliseconds, uint expectedTtl)
    {
        // The sender's own values are replaced.
        var item = Decode(Header(7), Times(1, 2), Wire.Bytes(Data));

        var fields = ReadTimes(CreateDelivery(item, TimeSpan.FromMilliseconds(milliseconds)));

        await Assert.That(fields).IsEqualTo((expectedTtl, Created, Created + milliseconds));
    }

    [Test]
    public async Task The_three_fields_agree_when_the_times_are_not_whole_milliseconds()
    {
        var delivery = CreateDelivery(Decode(), default) with
        {
            EnqueuedTime = EnqueuedTime.AddTicks(7_000),
            ExpiresAt = EnqueuedTime.AddTicks(7_000).AddMilliseconds(1.5),
        };

        await Assert.That(ReadTimes(delivery)).IsEqualTo((2u, Created, Created + 2));
    }

    [Test]
    public async Task An_expiry_time_before_the_enqueued_time_gives_a_ttl_of_zero()
    {
        await Assert.That(ReadTimes(CreateDelivery(Decode(), TimeSpan.FromSeconds(-1)))).IsEqualTo((0u, Created, Created));
    }

    [Test]
    public async Task A_message_that_never_expires_is_delivered_as_sent()
    {
        var properties = Properties((0, "53 07"), (AbsoluteExpiryTimeField, Timestamp(2)), (CreationTimeField, Timestamp(1)));
        var delivery = CreateDelivery(Decode(Header(7), properties, Wire.Bytes(Data)), null) with
        {
            EnqueuedTime = DateTimeOffset.FromUnixTimeMilliseconds(0x0102),
        };

        // Without an expiry time, the header keeps the ttl of the sender, and the prefix has no properties.
        await Assert.That(Wire.Hex(WritePrefix(delivery))).IsEqualTo(
            "00 53 70 c0 07 05 40 40 52 07 40 43 "
            + Wire.Hex(Annotations(
                ("x-opt-sequence-number", "55 01"),
                ("x-opt-enqueue-sequence-number", "55 01"),
                ("x-opt-enqueued-time", "83 00 00 00 00 00 00 01 02"),
                ("x-opt-message-state", "54 00"))));
        await Assert.That(Wire.Hex(MessageEncoder.GetPayload(delivery).Span)).IsEqualTo($"{Wire.Hex(properties)} {Data}");
    }

    [Test]
    [Arguments(5_000L)]
    [Arguments(HundredDays)]
    [Arguments(uint.MaxValue + 1L)]
    public async Task A_ttl_survives_encoding_and_decoding(long milliseconds)
    {
        var timeToLive = TimeSpan.FromMilliseconds(milliseconds);
        var delivery = CreateDelivery(Decode(Wire.Bytes(Data)), timeToLive);

        await Assert.That(Decode(Write(delivery)).Options.TimeToLive).IsEqualTo(timeToLive);
    }

    [Test]
    [MatrixDataSource]
    public async Task Every_other_field_and_section_is_unchanged(
        [Matrix("", "00 53 70 45", "00 53 70 c0 04 02 41 50 07", "00 53 70 c0 0c 05 42 50 09 70 00 01 00 00 41 52 09")] string header,
        [Matrix(-1, 0, 1, 8, 9, 10, 13)] int propertiesFields)
    {
        // The ids have types other than string, and the fields after the times are set too.
        string[] values =
        [
            "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff", "a0 01 05", Text("to"), Text("subject"), Text("reply"), "53 07",
            "a3 01 63", "a3 01 65", Timestamp(2), Timestamp(1), Text("session"), "52 03", Text("group"),
        ];
        var properties = propertiesFields < 0 ? [] : PropertiesList(values.Take(propertiesFields));
        var rest = Join(ApplicationProperties(("a", Text("b"))), Wire.Bytes(Data), Wire.Bytes(Data), Wire.Bytes(Footer));
        var item = Decode(Wire.Bytes(header), Annotations(("x-custom", "41")), properties, rest);
        var stored = Wire.Hex(item.Message.Bytes.Span);
        var never = CreateDelivery(item, null);
        var expiring = CreateDelivery(item, TimeSpan.FromSeconds(50));

        var before = Decode(Write(never)).Message;
        var after = Decode(Write(expiring)).Message;

        var expectedHeader = Fields(before, before.Sections.Header, 5);
        expectedHeader[2] = "70 00 00 c3 50";
        var expectedProperties = Fields(before, before.Sections.Properties, 13);
        expectedProperties[AbsoluteExpiryTimeField] = Timestamp(Created + 50_000);
        expectedProperties[CreationTimeField] = Timestamp(Created);
        await Assert.That(Join(Fields(after, after.Sections.Header, 5))).IsEqualTo(Join(expectedHeader));
        await Assert.That(Join(Fields(after, after.Sections.Properties, 13))).IsEqualTo(Join(expectedProperties));
        await Assert.That(Hex(after, after.Sections.MessageAnnotations)).IsEqualTo(Hex(before, before.Sections.MessageAnnotations));
        await Assert.That(Wire.Hex(MessageEncoder.GetPayload(expiring).Span)).IsEqualTo(Wire.Hex(rest));
        await Assert.That(Wire.Hex(item.Message.Bytes.Span)).IsEqualTo(stored);
    }

    [Test]
    [Arguments(-1)]
    [Arguments(0)]
    [Arguments(10)]
    [Arguments(500)]
    public async Task The_maximum_length_is_enough_for_the_largest_values(int textLength)
    {
        var properties = textLength < 0 ? [] : PropertiesList(textLength == 0 ? [] : ["40", "40", Text(new string('a', textLength))]);
        var delivery = new OutgoingDelivery
        {
            Message = Decode(properties, Wire.Bytes(Data)).Message,
            LockToken = Guid.NewGuid(),
            LockedUntil = DateTimeOffset.MaxValue,
            SequenceNumber = long.MaxValue,
            EnqueuedSequenceNumber = long.MinValue,
            EnqueuedTime = EnqueuedTime,
            ExpiresAt = DateTimeOffset.MaxValue,
            DeliveryCount = int.MaxValue,
        };

        // Write gives a buffer of exactly the maximum length.
        await Assert.That(ReadTimes(delivery)).IsEqualTo((uint.MaxValue, Created, AmqpTimestamp.MaxValue));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Writing_a_delivery_does_not_allocate(bool expires)
    {
        var item = Decode(Header(7), Properties((2, Text(new string('a', 300))), (10, Text("session"))), Wire.Bytes(Data));
        var delivery = CreateDelivery(item, expires ? TimeSpan.FromDays(100) : null);
        var buffer = new byte[1024];
        await Assert.That(Allocations.Measure(() => Encode(delivery, buffer))).IsEqualTo(0);

        static void Encode(in OutgoingDelivery delivery, Span<byte> buffer)
        {
            MessageEncoder.WritePrefix(delivery, buffer[..MessageEncoder.GetMaxPrefixLength(delivery)]);
            _ = MessageEncoder.GetPayload(delivery);
        }
    }

    /// <summary>Returns the time-to-live that a filter sees.</summary>
    private static TimeSpan? Read(EnqueueItem item) =>
        new MessagePropertyReaderFactory().Create(item.Message).TryGetSystem("TimeToLive", out var value)
            ? TimeSpan.FromTicks(value.Bits)
            : null;

    private static (long? CreationTime, long? AbsoluteExpiryTime) ReadProperties(EncodedMessage message)
    {
        var properties = AmqpMessageProperties.Decode(message.GetSection(message.Sections.Properties));
        return (properties.CreationTime, properties.AbsoluteExpiryTime);
    }

    private static OutgoingDelivery CreateDelivery(EnqueueItem item, TimeSpan? timeToLive) => new()
    {
        Message = item.Message,
        SequenceNumber = 1,
        EnqueuedSequenceNumber = 1,
        EnqueuedTime = EnqueuedTime,
        ExpiresAt = EnqueuedTime + timeToLive,
    };

    private static byte[] WritePrefix(OutgoingDelivery delivery)
    {
        var buffer = new byte[MessageEncoder.GetMaxPrefixLength(delivery)];
        return buffer[..MessageEncoder.WritePrefix(delivery, buffer)];
    }

    private static byte[] Write(OutgoingDelivery delivery) =>
        Join(WritePrefix(delivery), MessageEncoder.GetPayload(delivery).ToArray());

    private static (uint? Ttl, long? CreationTime, long? AbsoluteExpiryTime) ReadTimes(OutgoingDelivery delivery)
    {
        var bytes = Write(delivery);
        var layout = SectionScanner.Scan(bytes);
        var properties = AmqpMessageProperties.Decode(layout.Properties.Slice(bytes));
        return (AmqpMessageHeader.Decode(layout.Header.Slice(bytes)).TimeToLive, properties.CreationTime, properties.AbsoluteExpiryTime);
    }

    private static byte[] Header(uint? ttl) => Section(
        AmqpDescriptor.Header,
        (ref AmqpWriter writer) =>
        {
            var list = writer.BeginList();
            writer.WriteNull();
            writer.WriteNull();
            if (ttl is { } milliseconds)
            {
                writer.WriteUInt32(milliseconds);
            }
            else
            {
                writer.WriteNull();
            }

            writer.EndList(list, 3);
        });

    private static byte[] Times(long? created, long? expires) =>
        Properties((AbsoluteExpiryTimeField, Timestamp(expires)), (CreationTimeField, Timestamp(created)));

    private static string Timestamp(long? milliseconds) =>
        milliseconds is { } value ? Wire.Write((ref AmqpWriter writer) => writer.WriteTimestamp(value)) : "40";

    /// <summary>Builds a properties section that ends after the given fields.</summary>
    private static byte[] PropertiesList(IEnumerable<string> fields) => Section(
        AmqpDescriptor.Properties,
        (ref AmqpWriter writer) =>
        {
            var list = writer.BeginList();
            var count = 0;
            foreach (var field in fields)
            {
                writer.WriteEncoded(Wire.Bytes(field));
                count++;
            }

            writer.EndList(list, count);
        });

    /// <summary>Returns the encoded fields of a section, with null for those that are left out.</summary>
    private static string[] Fields(EncodedMessage message, SectionRange range, int count)
    {
        var fields = Enumerable.Repeat("40", count).ToArray();
        var section = message.GetSection(range);
        if (section.IsEmpty)
        {
            return fields;
        }

        var reader = new AmqpReader(section);
        reader.ReadDescriptor();
        var list = reader.ReadList(out var present);
        for (var i = 0; i < present; i++)
        {
            fields[i] = Wire.Hex(list.ReadEncodedValue());
        }

        return fields;
    }
}
