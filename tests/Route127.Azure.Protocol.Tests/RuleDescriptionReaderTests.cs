using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Rules;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class RuleDescriptionReaderTests
{
    private const string Null = "40";

    private static readonly string Sql = Map(("expression", Text("a = 1")));

    private static readonly string[] CorrelationKeys =
        ["correlation-id", "message-id", "to", "reply-to", "label", "session-id", "reply-to-session-id", "content-type"];

    private static readonly byte[] Name = Wire.Bytes(Text("rule"));

    // What the .NET SDK sends, with every kind of value.
    private static readonly byte[] Valid = Wire.Bytes(Map(
        ("correlation-filter", Map(
            [.. CorrelationKeys.Select(key => (key, Text(key))), ("properties", Map(
                ("a", "71 00 00 00 05"), ("b", "82 3f f0 00 00 00 00 00 00"), ("c", "41"), ("d", "83 00 00 00 00 00 00 03 e8"),
                ("e", "00 a3 16 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 74 69 6d 65 73 70 61 6e 55 2a"),
                ("f", "94 30 3e 00 00 00 00 00 00 00 00 00 00 00 00 00 0f"), ("g", "a0 02 01 02")))])),
        ("sql-rule-action", Map(("expression", Text("SET a = 1")))),
        ("rule-name", Text("rule"))));

    [Test]
    public async Task Reads_a_sql_filter()
    {
        await Assert.That(Read(("sql-filter", Sql))).IsEqualTo(new RuleDescription("rule", new SqlFilter("a = 1")));
    }

    [Test]
    [Arguments(null, null)]
    [Arguments(Null, null)]
    [Arguments("SET a = 1", "SET a = 1")]
    public async Task Reads_an_action_that_is_absent_null_or_present(string? action, string? expected)
    {
        var encoded = action is null or Null ? action : Map(("expression", Text(action)));
        var rule = encoded is null ? Read(("sql-filter", Sql)) : Read(("sql-filter", Sql), ("sql-rule-action", encoded));

        await Assert.That(rule.Action?.SqlExpression).IsEqualTo(expected);
    }

    [Test]
    public async Task Ignores_the_name_in_the_description()
    {
        await Assert.That(Read(("sql-filter", Sql), ("rule-name", Text("other"))).Name).IsEqualTo("rule");
    }

    [Test]
    public async Task A_filter_that_is_null_counts_as_absent()
    {
        var rule = Read(("sql-filter", Sql), ("correlation-filter", Null));

        await Assert.That(rule.Filter).IsEqualTo(new SqlFilter("a = 1"));
    }

    [Test]
    public async Task Reads_every_field_of_a_correlation_filter()
    {
        var filter = ReadCorrelation([.. CorrelationKeys.Select(key => (key, Text(key))), ("properties", Map(("k", Text("v"))))]);

        await Assert.That(filter with { Properties = null }).IsEqualTo(new CorrelationFilter
        {
            CorrelationId = "correlation-id",
            MessageId = "message-id",
            To = "to",
            ReplyTo = "reply-to",
            Label = "label",
            SessionId = "session-id",
            ReplyToSessionId = "reply-to-session-id",
            ContentType = "content-type",
        });
        await Assert.That(filter.Properties!.Single()).IsEqualTo(KeyValuePair.Create("k", PropertyValue.FromString("v")));
    }

    [Test]
    public async Task Conditions_that_are_null_or_absent_are_not_set()
    {
        var nulls = ReadCorrelation([.. CorrelationKeys.Append("properties").Select(key => (key, Null))]);

        await Assert.That(nulls).IsEqualTo(new CorrelationFilter());
        await Assert.That(ReadCorrelation()).IsEqualTo(new CorrelationFilter());
        await Assert.That(ReadCorrelation(("properties", Map())).Properties!.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Accepts_symbols_as_keys()
    {
        var filter = SymbolMap(("label", Text("red")), ("properties", SymbolMap(("k", Text("v")))));
        var result = RuleDescriptionReader.Read(Name, Wire.Bytes(SymbolMap(("correlation-filter", filter))));

        var read = (CorrelationFilter)result.Value!.Filter;
        await Assert.That(read.Label).IsEqualTo("red");
        await Assert.That(read.Properties!["k"]).IsEqualTo(PropertyValue.FromString("v"));
    }

    [Test]
    public async Task Names_that_differ_only_in_case_are_separate_conditions()
    {
        var properties = ReadCorrelation(("properties", Map(("a", Text("1")), ("A", Text("2"))))).Properties!;

        await Assert.That(properties["a"]).IsEqualTo(PropertyValue.FromString("1"));
        await Assert.That(properties["A"]).IsEqualTo(PropertyValue.FromString("2"));
    }

    // The last column is what a client gets back when it lists the rule.
    [Test]
    [Arguments("40", PropertyValueKind.Null, "40", DisplayName = "null")]
    [Arguments("a1 01 78", PropertyValueKind.String, "a1 01 78", DisplayName = "string")]
    [Arguments("a3 01 78", PropertyValueKind.String, "a1 01 78", DisplayName = "symbol")]
    [Arguments("41", PropertyValueKind.Boolean, "41", DisplayName = "true")]
    [Arguments("56 00", PropertyValueKind.Boolean, "42", DisplayName = "false")]
    [Arguments("51 ff", PropertyValueKind.Int32, "54 ff", DisplayName = "byte")]
    [Arguments("50 ff", PropertyValueKind.Int32, "71 00 00 00 ff", DisplayName = "ubyte")]
    [Arguments("61 80 00", PropertyValueKind.Int32, "71 ff ff 80 00", DisplayName = "short")]
    [Arguments("60 ff ff", PropertyValueKind.Int32, "71 00 00 ff ff", DisplayName = "ushort")]
    [Arguments("71 80 00 00 00", PropertyValueKind.Int32, "71 80 00 00 00", DisplayName = "int")]
    [Arguments("70 ff ff ff ff", PropertyValueKind.Int64, "81 00 00 00 00 ff ff ff ff", DisplayName = "uint")]
    [Arguments("55 05", PropertyValueKind.Int64, "55 05", DisplayName = "long")]
    [Arguments("80 7f ff ff ff ff ff ff ff", PropertyValueKind.Int64, "81 7f ff ff ff ff ff ff ff", DisplayName = "largest ulong")]
    [Arguments("72 3f c0 00 00", PropertyValueKind.Double, "82 3f f8 00 00 00 00 00 00", DisplayName = "float")]
    [Arguments("82 3f f8 00 00 00 00 00 00", PropertyValueKind.Double, "82 3f f8 00 00 00 00 00 00", DisplayName = "double")]
    [Arguments("94 30 3e 00 00 00 00 00 00 00 00 00 00 00 00 00 0f", PropertyValueKind.Double, "82 3f f8 00 00 00 00 00 00", DisplayName = "decimal")]
    [Arguments("83 00 00 00 00 00 00 03 e8", PropertyValueKind.DateTime, "83 00 00 00 00 00 00 03 e8", DisplayName = "timestamp")]
    [Arguments("83 ff ff c7 7c ed d3 28 00", PropertyValueKind.DateTime, "83 ff ff c7 7c ed d3 28 00", DisplayName = "smallest timestamp")]
    [Arguments("83 00 00 e6 77 d2 1f dc 00", PropertyValueKind.DateTime, "83 00 00 e6 77 d2 1f dc 00", DisplayName = "largest timestamp")]
    [Arguments("98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff", PropertyValueKind.Guid, "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff", DisplayName = "uuid")]
    [Arguments("a0 02 01 02", PropertyValueKind.Binary, "a0 02 01 02", DisplayName = "binary")]
    public async Task Reads_and_writes_every_type_of_property(string encoded, PropertyValueKind kind, string expected)
    {
        await Assert.That(ReadProperty(encoded).Kind).IsEqualTo(kind);
        await Assert.That(RoundTrip(encoded)).IsEqualTo(expected);
    }

    [Test]
    public async Task Reads_and_writes_the_described_types_of_the_sdks()
    {
        var duration = Described("com.microsoft:timespan", Number(42));
        var uri = Described("com.microsoft:uri", Text("https://localhost/a"));
        await Assert.That(ReadProperty(duration)).IsEqualTo(PropertyValue.FromTimeSpan(TimeSpan.FromTicks(42)));
        await Assert.That(RoundTrip(duration)).IsEqualTo(duration);
        await Assert.That(ReadProperty(uri).Kind).IsEqualTo(PropertyValueKind.Uri);
        await Assert.That(RoundTrip(uri)).IsEqualTo(uri);
    }

    [Test]
    public async Task Keeps_a_date_time_offset_exactly()
    {
        var time = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);
        var whole = Described("com.microsoft:datetime-offset", Number(time.Ticks));
        var fraction = Described("com.microsoft:datetime-offset", Number(time.Ticks + 1));

        await Assert.That(ReadProperty(whole)).IsEqualTo(PropertyValue.FromDateTime(time));
        await Assert.That(RoundTrip(whole))
            .IsEqualTo(Wire.Write((ref AmqpWriter writer) => writer.WriteTimestamp(time.ToUnixTimeMilliseconds())));

        // A timestamp has whole milliseconds, so it would lose the last digit.
        await Assert.That(ReadProperty(fraction)).IsEqualTo(PropertyValue.FromDateTime(time.AddTicks(1)));
        await Assert.That(RoundTrip(fraction)).IsEqualTo(fraction);
    }

    [Test]
    [Arguments("80 80 00 00 00 00 00 00 00", DisplayName = "ulong above the largest long")]
    [Arguments("73 00 00 00 41", DisplayName = "char")]
    [Arguments("c1 01 00", DisplayName = "map")]
    [Arguments("45", DisplayName = "list")]
    [Arguments("e0 03 01 54 01", DisplayName = "array")]
    [Arguments("00 a3 01 78 41", DisplayName = "unknown described type")]
    [Arguments("00 a3 1d 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 64 61 74 65 74 69 6d 65 2d 6f 66 66 73 65 74 55 ff", DisplayName = "date-time offset out of range")]
    [Arguments("83 7f ff ff ff ff ff ff ff", DisplayName = "timestamp after the largest")]
    [Arguments("83 80 00 00 00 00 00 00 00", DisplayName = "timestamp before the smallest")]
    public async Task Refuses_a_property_that_it_cannot_keep(string encoded)
    {
        await Assert.That(GetError(("correlation-filter", Map(("properties", Map(("size", encoded)))))))
            .IsEqualTo("The type or value of the property 'size' is not supported in a correlation filter.");
    }

    [Test]
    [Arguments("", "The name of the rule is missing or empty.")]
    [Arguments("40", "The name of the rule is missing or empty.")]
    [Arguments("a1 00", "The name of the rule is missing or empty.")]
    [Arguments("41", "The value of 'rule-name' is not a string.")]
    [Arguments("a1 05 61", "The rule cannot be decoded. A size is larger than the remaining bytes.")]
    public async Task Refuses_an_invalid_name(string name, string expected)
    {
        await Assert.That(GetError(name, Map(("sql-filter", Sql)))).IsEqualTo(expected);
    }

    [Test]
    public async Task Allows_a_name_of_50_characters()
    {
        var description = Map(("sql-filter", Sql));

        await Assert.That(GetError(Text(new string('é', 50)), description)).IsNull();
        await Assert.That(GetError(Text(new string('a', 51)), description)).IsEqualTo("The name of the rule has more than 50 characters.");
    }

    [Test]
    public async Task Refuses_an_invalid_description()
    {
        var name = Text("rule");
        await Assert.That(GetError(name, "")).IsEqualTo("The 'rule-description' is missing or is not a map.");
        await Assert.That(GetError(name, Null)).IsEqualTo("The 'rule-description' is missing or is not a map.");
        await Assert.That(GetError(name, "45")).IsEqualTo("The 'rule-description' is missing or is not a map.");
        await Assert.That(GetError()).IsEqualTo("The rule has no filter.");
        await Assert.That(GetError(("sql-filter", Null))).IsEqualTo("The rule has no filter.");
        await Assert.That(GetError(("sql-filter", Sql), ("correlation-filter", Map())))
            .IsEqualTo("The rule has two filters. Only one is allowed.");
        await Assert.That(GetError(("sql-filter", Sql), ("true-filter", Map())))
            .IsEqualTo("The key 'true-filter' in 'rule-description' is not supported.");
        await Assert.That(GetError(("sql-filter", Sql), ("sql-filter", Sql)))
            .IsEqualTo("The key 'sql-filter' occurs more than once in 'rule-description'.");
        await Assert.That(GetError(name, "c1 03 02 41 41")).IsEqualTo("A key in 'rule-description' is not a string.");
    }

    [Test]
    [Arguments("sql-filter")]
    [Arguments("sql-rule-action")]
    public async Task Refuses_an_invalid_expression(string key)
    {
        string? GetExpressionError(string value) =>
            key == "sql-filter" ? GetError((key, value)) : GetError(("sql-filter", Sql), (key, value));

        await Assert.That(GetExpressionError(Text("a = 1"))).IsEqualTo($"The '{key}' is missing or is not a map.");
        await Assert.That(GetExpressionError(Map())).IsEqualTo($"The '{key}' has no expression.");
        await Assert.That(GetExpressionError(Map(("expression", Null)))).IsEqualTo($"The '{key}' has no expression.");
        await Assert.That(GetExpressionError(Map(("expression", "41")))).IsEqualTo("The value of 'expression' is not a string.");
        await Assert.That(GetExpressionError(Map(("expression", Text("a")), ("parameters", Map()))))
            .IsEqualTo($"The key 'parameters' in '{key}' is not supported.");
    }

    [Test]
    public async Task Refuses_a_correlation_filter_that_would_lose_a_condition()
    {
        await Assert.That(GetError(("correlation-filter", "41"))).IsEqualTo("The 'correlation-filter' is missing or is not a map.");
        await Assert.That(GetCorrelationError(("subject", Text("a")))).IsEqualTo("The key 'subject' in 'correlation-filter' is not supported.");
        await Assert.That(GetCorrelationError(("to", Null), ("to", Text("a"))))
            .IsEqualTo("The key 'to' occurs more than once in 'correlation-filter'.");
        await Assert.That(GetCorrelationError(("properties", "45"))).IsEqualTo("The value of 'properties' is not a map.");
        await Assert.That(GetCorrelationError(("properties", "c1 03 02 41 41"))).IsEqualTo("The name of a property is not a string.");

        // The same name as a symbol and as a string.
        await Assert.That(GetCorrelationError(("properties", "c1 09 04 a1 01 61 41 a3 01 61 42")))
            .IsEqualTo("The property 'a' occurs more than once.");
        foreach (var key in CorrelationKeys)
        {
            await Assert.That(GetCorrelationError((key, "54 01"))).IsEqualTo($"The value of '{key}' is not a string.");
        }
    }

    [Test]
    public async Task Allows_1000_properties()
    {
        (string, string)[] properties = [.. Enumerable.Range(0, 1001).Select(i => ($"p{i}", "41"))];

        await Assert.That(ReadCorrelation(("properties", Map(properties[..1000]))).Properties!.Count).IsEqualTo(1000);
        await Assert.That(GetCorrelationError(("properties", Map(properties))))
            .IsEqualTo("The correlation filter has more than 1000 properties.");
    }

    [Test]
    public async Task Every_truncated_description_is_refused()
    {
        for (var length = 0; length < Valid.Length; length++)
        {
            await Assert.That(Use(Valid.AsSpan(0, length))).IsFalse();
        }

        await Assert.That(Use(Valid)).IsTrue();
    }

    [Test]
    public async Task No_changed_byte_causes_an_exception()
    {
        var accepted = 0;
        var description = Valid.ToArray();
        for (var i = 0; i < description.Length; i++)
        {
            for (var value = 0; value <= byte.MaxValue; value++)
            {
                description[i] = (byte)value;
                accepted += Use(description) ? 1 : 0;
            }

            description[i] = Valid[i];
        }

        await Assert.That(accepted).IsGreaterThan(description.Length);
    }

    [Test]
    public async Task No_random_input_causes_an_exception()
    {
        const int Seed = 86;
        var random = new Random(Seed);
        var accepted = 0;
        for (var i = 0; i < 50_000; i++)
        {
            var noise = new byte[random.Next(64)];
            random.NextBytes(noise);
            RuleDescriptionReader.Read(noise, Valid);
            Use(noise);

            var changed = Valid.ToArray();
            for (var changes = random.Next(1, 5); changes > 0; changes--)
            {
                changed[random.Next(changed.Length)] = (byte)random.Next(256);
            }

            accepted += Use(changed) ? 1 : 0;
        }

        await Assert.That(accepted).IsGreaterThan(0);
    }

    /// <summary>Reads a description and, when that succeeds, writes the rule, as a client that lists the rules would cause.</summary>
    private static bool Use(ReadOnlySpan<byte> description)
    {
        var result = RuleDescriptionReader.Read(Name, description);
        if (!result.IsSuccess)
        {
            return false;
        }

        var writer = new AmqpWriter(new byte[4096]);
        RuleDescriptionWriter.Write(ref writer, result.Value);
        return true;
    }

    private static RuleDescription Read(params (string Key, string Value)[] description)
    {
        var result = RuleDescriptionReader.Read(Name, Wire.Bytes(Map(description)));
        return result.IsSuccess ? result.Value : throw new InvalidOperationException(result.Error.Detail);
    }

    private static CorrelationFilter ReadCorrelation(params (string Key, string Value)[] filter) =>
        (CorrelationFilter)Read(("correlation-filter", Map(filter))).Filter;

    private static PropertyValue ReadProperty(string encoded) =>
        ReadCorrelation(("properties", Map(("k", encoded)))).Properties!["k"];

    /// <summary>Reads a property, writes the rule and returns the property in the result.</summary>
    private static string RoundTrip(string encoded)
    {
        var rule = Read(("correlation-filter", Map(("properties", Map(("k", encoded))))));
        var written = Wire.Bytes(Wire.Write((ref AmqpWriter writer) => RuleDescriptionWriter.Write(ref writer, rule)));

        var reader = new AmqpReader(written);
        reader.ReadDescriptor();
        var fields = reader.ReadList(out _);
        fields.ReadDescriptor();
        var filter = fields.ReadList(out _);
        for (var i = 0; i < 8; i++)
        {
            filter.Skip();
        }

        var properties = new AmqpMapReader(filter.ReadValidatedValue());
        properties.MoveNext();
        return Wire.Hex(properties.Value);
    }

    private static string? GetCorrelationError(params (string Key, string Value)[] filter) =>
        GetError(("correlation-filter", Map(filter)));

    private static string? GetError(params (string Key, string Value)[] description) => GetError(Text("rule"), Map(description));

    private static string? GetError(string name, string description)
    {
        var error = RuleDescriptionReader.Read(Wire.Bytes(name), Wire.Bytes(description)).Error;
        return error.Code is BrokerErrorCode.None or BrokerErrorCode.InvalidArgument
            ? error.Detail
            : throw new InvalidOperationException($"The code is {error.Code}.");
    }

    private static string Described(string name, string value) => Wire.Write((ref AmqpWriter writer) =>
    {
        writer.WriteDescriptor(System.Text.Encoding.ASCII.GetBytes(name));
        writer.WriteEncoded(Wire.Bytes(value));
    });

    private static string Map(params (string Key, string Value)[] entries) =>
        Wire.Write((ref AmqpWriter writer) => WriteMap(ref writer, entries, isSymbol: false));

    private static string SymbolMap(params (string Key, string Value)[] entries) =>
        Wire.Write((ref AmqpWriter writer) => WriteMap(ref writer, entries, isSymbol: true));
}
