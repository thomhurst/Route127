using System.Globalization;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

public class RuleTests
{
    private const string Schema = "http://www.w3.org/2001/XMLSchema";
    private const string Serialization = "http://schemas.microsoft.com/2003/10/Serialization/";

    private static readonly DateTimeOffset Time = new DateTimeOffset(2024, 9, 6, 21, 26, 38, TimeSpan.Zero).AddTicks(3897634);

    // Every type that a client can send, with values at the ends of their ranges.
    private static readonly Dictionary<string, PropertyValue> Values = new()
    {
        ["string"] = PropertyValue.FromString(" <a>\r\n\t& \"é\" 🚌 "),
        ["empty"] = PropertyValue.FromString(""),
        ["int"] = PropertyValue.FromInt32(3),
        ["INT"] = PropertyValue.FromInt32(int.MinValue),
        ["long"] = PropertyValue.FromInt64(3),
        ["long max"] = PropertyValue.FromInt64(long.MaxValue),
        ["true"] = PropertyValue.FromBoolean(true),
        ["false"] = PropertyValue.FromBoolean(false),
        ["double"] = PropertyValue.FromDouble(0.1),
        ["double whole"] = PropertyValue.FromDouble(3),
        ["double max"] = PropertyValue.FromDouble(double.MaxValue),
        ["double min"] = PropertyValue.FromDouble(double.Epsilon),
        ["infinity"] = PropertyValue.FromDouble(double.NegativeInfinity),
        ["nan"] = PropertyValue.FromDouble(double.NaN),
        ["time"] = PropertyValue.FromDateTime(Time),
        ["time min"] = PropertyValue.FromDateTime(DateTimeOffset.MinValue),
        ["time max"] = PropertyValue.FromDateTime(DateTimeOffset.MaxValue),
        ["duration"] = PropertyValue.FromTimeSpan(new TimeSpan(-1, 2, 3, 4, 567)),
        ["duration min"] = PropertyValue.FromTimeSpan(TimeSpan.MinValue),
        ["duration max"] = PropertyValue.FromTimeSpan(TimeSpan.MaxValue),
    };

    [Test]
    [Arguments(EntryForm.Get)]
    [Arguments(EntryForm.Create)]
    [Arguments(EntryForm.Update)]
    public async Task Every_property_and_type_survives_writing_and_reading(EntryForm form)
    {
        var sql = ReadBack(new RuleDescription("r", new SqlFilter("a=@a", Values), new RuleAction("SET a=@a", Values)), form);
        var correlation = new CorrelationFilter
        {
            CorrelationId = "1",
            MessageId = "2",
            To = "3",
            ReplyTo = "4",
            Label = "5",
            SessionId = "6",
            ReplyToSessionId = "7",
            ContentType = "",
        };
        var other = ReadBack(new RuleDescription("r", correlation with { Properties = Values }), form);

        await Assert.That(Describe(((SqlFilter)sql.Filter).Parameters)).IsEqualTo(Describe(Values));
        await Assert.That(Describe(sql.Action!.Parameters)).IsEqualTo(Describe(Values));
        await Assert.That(((SqlFilter)sql.Filter).Expression).IsEqualTo("a=@a");
        await Assert.That(sql.Action.SqlExpression).IsEqualTo("SET a=@a");
        await Assert.That(Describe(((CorrelationFilter)other.Filter).Properties)).IsEqualTo(Describe(Values));
        await Assert.That((CorrelationFilter)other.Filter with { Properties = null }).IsEqualTo(correlation);
        await Assert.That(other.Action).IsNull();
    }

    [Test]
    public async Task True_and_false_filters_are_written_with_their_expressions()
    {
        const string start = "xmlns:i=\"http://www.w3.org/2001/XMLSchema-instance\"><Filter i:type=";
        const string end = "<CompatibilityLevel>20</CompatibilityLevel></Filter><Action i:type=\"EmptyRuleAction\"/>";

        await Assert.That(Xml.WriteRule(new RuleDescription("r", new TrueFilter())))
            .Contains(start + "\"TrueFilter\"><SqlExpression>1=1</SqlExpression>" + end);
        await Assert.That(Xml.WriteRule(new RuleDescription("r", new FalseFilter())))
            .Contains(start + "\"FalseFilter\"><SqlExpression>1=0</SqlExpression>" + end);
    }

    // In the recordings of Python, which sends no Parameters without values, only the later get has the element.
    [Test]
    [Arguments(EntryForm.Get, true)]
    [Arguments(EntryForm.Create, false)]
    [Arguments(EntryForm.Update, false)]
    public async Task Parameters_that_were_not_sent_are_only_in_the_response_to_a_get(EntryForm form, bool expected)
    {
        var without = Xml.WriteRule(new RuleDescription("r", new SqlFilter("a=1"), new RuleAction("REMOVE a")), form);
        var with = Xml.WriteRule(
            new RuleDescription("r", new SqlFilter("a=1", new Dictionary<string, PropertyValue>())), form);

        await Assert.That(without.Split("</CompatibilityLevel><Parameters/>").Length).IsEqualTo(expected ? 3 : 1);
        await Assert.That(with).Contains("<Parameters/>");
    }

    // The SDKs know none of these types, and some cannot read a list with an unknown one.
    [Test]
    public async Task Values_that_only_AMQP_has_are_written_as_text()
    {
        var properties = new Dictionary<string, PropertyValue>
        {
            ["null"] = default,
            ["guid"] = PropertyValue.FromGuid(new Guid("0F8FAD5B-D9CB-469F-A165-70867728950E")),
            ["uri"] = PropertyValue.FromUri(new Uri("http://example.com/A")),
            ["binary"] = PropertyValue.FromBinary([1, 2, 255]),
        };

        var rule = ReadBack(new RuleDescription("r", new CorrelationFilter { Properties = properties }), EntryForm.Get);

        await Assert.That(Describe(((CorrelationFilter)rule.Filter).Properties)).IsEqualTo(Describe(new Dictionary<string, PropertyValue>
        {
            ["null"] = PropertyValue.FromString(""),
            ["guid"] = PropertyValue.FromString("0f8fad5b-d9cb-469f-a165-70867728950e"),
            ["uri"] = PropertyValue.FromString("http://example.com/A"),
            ["binary"] = PropertyValue.FromString("AQL/"),
        }));
    }

    [Test]
    [Arguments("")]
    [Arguments("<Action i:type=\"EmptyRuleAction\"/>")]
    [Arguments("<Action i:type=\"EmptyRuleAction\"><SqlExpression>x</SqlExpression></Action>")]
    [Arguments("<Action i:nil=\"true\"/>")]
    public async Task Missing_and_empty_actions_both_mean_no_action(string action)
    {
        var result = ReadRule($"""<Filter i:type="TrueFilter"/>{action}<Name>other</Name><CreatedAt>x</CreatedAt><New/>""");

        await Assert.That(result.Value).IsEqualTo(new RuleDescription("r", new TrueFilter()));
    }

    // Declares every prefix in another place, and one prefix with two namespaces.
    [Test]
    public async Task Prefixes_are_resolved_in_their_scope()
    {
        const string xml = $"""
            <a:entry xmlns:a="http://www.w3.org/2005/Atom" xmlns:s="urn:other"><a:content>
            <b:RuleDescription xmlns:b="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" xmlns:x="http://www.w3.org/2001/XMLSchema-instance">
            <b:Filter x:type=" b:CorrelationFilter "><b:Properties>
            <b:KeyValueOfstringanyType><b:Value x:type="s:int" xmlns:s="{Schema}">1</b:Value><b:Key>a</b:Key></b:KeyValueOfstringanyType>
            <b:KeyValueOfstringanyType xmlns:y="{Schema}"><b:Key>b</b:Key><b:Value x:type="y:duration">P1D</b:Value></b:KeyValueOfstringanyType>
            <b:KeyValueOfstringanyType xmlns:y="{Serialization}"><b:Key>c</b:Key><b:Value x:type="y:duration">P1D</b:Value></b:KeyValueOfstringanyType>
            <b:KeyValueOfstringanyType><b:Key>d</b:Key><b:Value x:type="string" xmlns="{Schema}">e</b:Value></b:KeyValueOfstringanyType>
            </b:Properties></b:Filter>
            </b:RuleDescription></a:content></a:entry>
            """;

        var filter = (CorrelationFilter)Xml.ReadRule(xml).Value!.Filter;

        await Assert.That(Describe(filter.Properties)).IsEqualTo(Describe(new Dictionary<string, PropertyValue>
        {
            ["a"] = PropertyValue.FromInt32(1),
            ["b"] = PropertyValue.FromTimeSpan(TimeSpan.FromDays(1)),
            ["c"] = PropertyValue.FromTimeSpan(TimeSpan.FromDays(1)),
            ["d"] = PropertyValue.FromString("e"),
        }));
    }

    [Test]
    [Arguments("boolean", "1", PropertyValueKind.Boolean, 1)]
    [Arguments("boolean", " false ", PropertyValueKind.Boolean, 0)]
    [Arguments("int", " -5\n", PropertyValueKind.Int32, -5)]
    [Arguments("dateTime", "2020-07-05T11:12:13", PropertyValueKind.DateTime, 637295443330000000)]
    [Arguments("dateTime", "2020-07-05T13:12:13+02:00", PropertyValueKind.DateTime, 637295443330000000)]
    [Arguments("dateTime", "2020-07-05T11:12:13.000000149Z", PropertyValueKind.DateTime, 637295443330000001)]
    [Arguments("duration", "P10675199DT2H48M5.477S", PropertyValueKind.TimeSpan, 9223372036854770000)]
    public async Task Other_spellings_of_values_are_read(string type, string text, PropertyValueKind kind, long bits)
    {
        var filter = (SqlFilter)ReadRule(SqlFilter(Item("a", type, text))).Value!.Filter;

        await Assert.That(filter.Parameters!["a"]).IsEqualTo(new PropertyValue { Kind = kind, Bits = bits });
    }

    [Test]
    [Arguments("int", "2147483648")]
    [Arguments("int", "1.5")]
    [Arguments("int", "")]
    [Arguments("long", "9223372036854775808")]
    [Arguments("boolean", "True")]
    [Arguments("double", "1,5")]
    [Arguments("dateTime", "11:12:13")]
    [Arguments("dateTime", "2020-07-05")]
    [Arguments("dateTime", "2020-13-05T11:12:13Z")]
    [Arguments("dateTime", "today, or Tomorrow")]
    [Arguments("duration", "1.00:00:00")]
    [Arguments("duration", "P99999999D")]
    public async Task Value_that_does_not_fit_its_type_is_an_error(string type, string text)
    {
        await Assert.That(ReadRule(SqlFilter(Item("@a", type, text))).Error)
            .IsEqualTo(new BrokerError(BrokerErrorCode.InvalidArgument, $"Bad Request. The value of '@a' is not a valid {type}."));
    }

    [Test]
    [Arguments("d:guid", Serialization)]
    [Arguments("d:int", Serialization)]
    [Arguments("d:decimal", Schema)]
    [Arguments("d:base64Binary", Schema)]
    [Arguments("d:String", Schema)]
    [Arguments("string", Schema)]
    [Arguments("other:string", Schema)]
    [Arguments("d:", Schema)]
    public async Task Unknown_type_of_a_value_is_an_error_that_names_it(string type, string schema)
    {
        var item = $"""<KeyValueOfstringanyType><Key>@a</Key><Value i:type="{type}" xmlns:d="{schema}">1</Value></KeyValueOfstringanyType>""";
        var expected = new BrokerError(
            BrokerErrorCode.InvalidArgument, $"Bad Request. The type '{type}' of the value of '@a' is not supported.");

        await Assert.That(ReadRule(SqlFilter(item)).Error).IsEqualTo(expected);
        await Assert.That(ReadRule($"""<Filter i:type="CorrelationFilter"><Properties>{item}</Properties></Filter>""").Error).IsEqualTo(expected);
        await Assert.That(ReadRule($"""<Filter i:type="TrueFilter"/><Action i:type="SqlRuleAction"><SqlExpression/><Parameters>{item}</Parameters></Action>""").Error)
            .IsEqualTo(expected);
    }

    [Test]
    [Arguments("", "The rule has no Filter.")]
    [Arguments("<Filter/>", "The Filter has no type.")]
    [Arguments("""<Filter i:type="New"/>""", "The type 'New' of the Filter is not supported.")]
    [Arguments("""<Filter i:type="i:SqlFilter"/>""", "The type 'i:SqlFilter' of the Filter is not supported.")]
    [Arguments("""<Filter i:type="none:SqlFilter"/>""", "The type 'none:SqlFilter' of the Filter is not supported.")]
    [Arguments("""<Filter i:type="SqlFilter"/>""", "The Filter has no SqlExpression.")]
    [Arguments("""<Filter i:type="TrueFilter"/><Filter i:type="FalseFilter"/>""", "The element 'Filter' occurs more than once.")]
    [Arguments("""<Filter i:type="TrueFilter"/><Action><SqlExpression>x</SqlExpression></Action>""", "The Action has no type.")]
    [Arguments("""<Filter i:type="TrueFilter"/><Action i:type="New"/>""", "The type 'New' of the Action is not supported.")]
    [Arguments("""<Filter i:type="TrueFilter"/><Action i:type="SqlRuleAction"/>""", "The Action has no SqlExpression.")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Label>a</Label><Label>b</Label></Filter>""", "The element 'Label' occurs more than once.")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Subject>a</Subject></Filter>""", "The element 'Subject' is not supported in a CorrelationFilter.")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Label><a/></Label></Filter>""", "The value of Label must be text.")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Properties><Other/></Properties></Filter>""", "The element 'Other' is not supported in a list of values.")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Properties><KeyValueOfstringanyType/></Properties></Filter>""", "A KeyValueOfstringanyType has no Key.")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Properties><KeyValueOfstringanyType><Key>a</Key></KeyValueOfstringanyType></Properties></Filter>""", "The value of 'a' is missing or has no type.")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Properties><KeyValueOfstringanyType><Key>a</Key><Value>b</Value></KeyValueOfstringanyType></Properties></Filter>""", "The value of 'a' is missing or has no type.")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Properties><KeyValueOfstringanyType><Key>a</Key><Value i:nil="true"/></KeyValueOfstringanyType></Properties></Filter>""", "The value of 'a' is missing or has no type.")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Properties><KeyValueOfstringanyType><Key>a</Key><Key>b</Key></KeyValueOfstringanyType></Properties></Filter>""", "The element 'Key' is not supported in a KeyValueOfstringanyType, or occurs more than once.")]
    public async Task Rule_that_would_lose_something_is_refused(string content, string expected)
    {
        await Assert.That(ReadRule(content).Error).IsEqualTo(new BrokerError(BrokerErrorCode.InvalidArgument, "Bad Request. " + expected));
    }

    [Test]
    public async Task Two_values_with_the_same_name_are_refused()
    {
        var same = ReadRule(SqlFilter(Item("a", "int", "1") + Item("a", "int", "1")));
        var differentCase = ReadRule(SqlFilter(Item("a", "int", "1") + Item("A", "int", "1")));

        await Assert.That(same.Error.Detail).IsEqualTo("Bad Request. The name 'a' occurs more than once.");
        await Assert.That(((SqlFilter)differentCase.Value!.Filter).Parameters!.Count).IsEqualTo(2);
    }

    [Test]
    public async Task Long_text_from_the_client_is_cut_in_errors()
    {
        var error = ReadRule($"""<Filter i:type="{new string('x', 100_000)}"/>""").Error;

        await Assert.That(error.Detail).IsEqualTo($"Bad Request. The type '{new string('x', 100)}...' of the Filter is not supported.");
    }

    [Test]
    [Arguments("")]
    [Arguments("<entry")]
    [Arguments("""<entry xmlns="http://www.w3.org/2005/Atom">""")]
    [Arguments("""<!DOCTYPE a [<!ENTITY e SYSTEM "file:///etc/passwd">]><a>&e;</a>""")]
    [Arguments("""<entry xmlns="http://www.w3.org/2005/Atom"><content/></entry>""")]
    public async Task Body_without_a_description_is_an_error(string body)
    {
        await Assert.That(Xml.ReadRule(body).Error.Detail).StartsWith("Bad Request. The body ");
        await Assert.That(Xml.ReadSubscription(body).Error.Detail).StartsWith("Bad Request. The body ");
    }

    // Cuts and changes requests at every position. The result does not matter, but there must be one.
    [Test]
    [Arguments("python-rule-create-request")]
    [Arguments("net-rule-parameters-create-request")]
    [Arguments("java-subscription-with-rule-create-request")]
    public async Task Damaged_requests_never_throw(string name)
    {
        var original = Recording.ReadBytes(name);
        var failures = 0;
        for (var i = 0; i < original.Length; i++)
        {
            failures += Read(original.AsMemory(0, i));
            foreach (var replacement in "<>&\"/:9T\0\u0080"u8)
            {
                var changed = original.ToArray();
                changed[i] = replacement;
                failures += Read(changed);
            }
        }

        await Assert.That(failures).IsGreaterThan(original.Length);

        static int Read(ReadOnlyMemory<byte> body) =>
            SubscriptionEntryXml.ReadRule(body, "r").IsSuccess
            || SubscriptionEntryXml.ReadSubscription(body, "t", "s", AdminApiVersion.V2021_05).IsSuccess ? 0 : 1;
    }

    private static BrokerResult<RuleDescription> ReadRule(string content) =>
        Xml.ReadRule(Xml.Entry($"<RuleDescription>{content}</RuleDescription>"));

    private static RuleDescription ReadBack(RuleDescription rule, EntryForm form)
    {
        var result = Xml.ReadRule(Xml.WriteRule(rule, form));

        return result.IsSuccess ? result.Value : throw new InvalidOperationException(result.Error.Detail);
    }

    private static string SqlFilter(string items) =>
        $"""<Filter i:type="SqlFilter"><SqlExpression>a</SqlExpression><Parameters>{items}</Parameters></Filter>""";

    private static string Item(string key, string type, string text) =>
        $"""<KeyValueOfstringanyType><Key>{key}</Key><Value i:type="l28:{type}" xmlns:l28="{Schema}">{text}</Value></KeyValueOfstringanyType>""";

    private static string Describe(IReadOnlyDictionary<string, PropertyValue>? values) => string.Join(
        '\n', values!.Select(pair => string.Create(
            CultureInfo.InvariantCulture, $"{pair.Key}: {pair.Value.Kind} {pair.Value.Bits} {pair.Value.Reference}")));
}
