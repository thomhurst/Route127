using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Rules;

namespace Route127.Azure.Protocol.Tests;

public class RuleDescriptionWriterTests
{
    private const string EmptyAction = "00 80 00 00 01 37 00 00 00 05 45";
    private const string TrueFilter = "00 80 00 00 00 13 70 00 00 07 45";

    // The name "r" and the time one second after the epoch.
    private const string NameAndTime = "a1 01 72 83 00 00 00 00 00 00 03 e8";

    private static readonly DateTimeOffset CreatedAt = DateTimeOffset.UnixEpoch.AddSeconds(1);

    [Test]
    public async Task Writes_a_true_filter_and_an_empty_action()
    {
        await Assert.That(Write(new TrueFilter())).IsEqualTo(Rule(TrueFilter, EmptyAction));
    }

    [Test]
    public async Task Writes_a_false_filter()
    {
        await Assert.That(Write(new FalseFilter())).IsEqualTo(Rule("00 80 00 00 00 13 70 00 00 08 45", EmptyAction));
    }

    [Test]
    public async Task Writes_a_sql_filter_as_the_client_wrote_it()
    {
        await Assert.That(Write(new SqlFilter("1=1")))
            .IsEqualTo(Rule("00 80 00 00 00 13 70 00 00 06 c0 08 02 a1 03 31 3d 31 54 14", EmptyAction));
    }

    [Test]
    public async Task Writes_a_sql_action()
    {
        await Assert.That(Write(new TrueFilter(), new RuleAction("SET a=1")))
            .IsEqualTo(Rule(TrueFilter, "00 80 00 00 01 37 00 00 00 06 c0 0c 02 a1 07 53 45 54 20 61 3d 31 54 14"));
    }

    [Test]
    public async Task Leaves_out_the_parameters_of_a_sql_filter_and_action()
    {
        var parameters = new Dictionary<string, PropertyValue> { ["@p"] = PropertyValue.FromInt32(1) };

        await Assert.That(Write(new SqlFilter("a=@p", parameters), new RuleAction("SET a=@p", parameters)))
            .IsEqualTo(Write(new SqlFilter("a=@p"), new RuleAction("SET a=@p")));
    }

    [Test]
    public async Task Writes_every_field_of_a_correlation_filter_in_order()
    {
        var filter = new CorrelationFilter
        {
            CorrelationId = "1",
            MessageId = "2",
            To = "3",
            ReplyTo = "4",
            Label = "5",
            SessionId = "6",
            ReplyToSessionId = "7",
            ContentType = "8",
            Properties = new Dictionary<string, PropertyValue> { ["k"] = PropertyValue.FromInt32(9) },
        };

        await Assert.That(Write(filter)).IsEqualTo(Rule(
            "00 80 00 00 00 13 70 00 00 09 c0 21 09 a1 01 31 a1 01 32 a1 01 33 a1 01 34 a1 01 35 a1 01 36 a1 01 37 a1 01 38 c1 06 02 a1 01 6b 54 09",
            EmptyAction));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Writes_nulls_and_an_empty_map_for_what_a_correlation_filter_does_not_have(bool hasMap)
    {
        var filter = new CorrelationFilter { Label = "5", Properties = hasMap ? new Dictionary<string, PropertyValue>() : null };

        await Assert.That(Write(filter)).IsEqualTo(Rule(
            "00 80 00 00 00 13 70 00 00 09 c0 0e 09 40 40 40 40 a1 01 35 40 40 40 c1 01 00", EmptyAction));
    }

    private static string Write(RuleFilter filter, RuleAction? action = null)
    {
        var rule = new RuleDescription("r", filter, action) { CreatedAt = CreatedAt };
        return Wire.Write((ref AmqpWriter writer) => RuleDescriptionWriter.Write(ref writer, rule));
    }

    private static string Rule(string filter, string action)
    {
        var fields = $"{filter} {action} {NameAndTime}";
        return $"00 80 00 00 01 37 00 00 00 04 c0 {Wire.Bytes(fields).Length + 1:x2} 04 {fields}";
    }
}
