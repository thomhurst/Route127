using System.Text;
using System.Text.RegularExpressions;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

/// <summary>Compares what is written for subscriptions and rules with recorded responses of the service, as text.</summary>
public class SubscriptionGoldenTests
{
    private const string TopicName = "basicsubscriptioncrudoperations5872fbc0";
    private const string SubscriptionPath = $"/{TopicName}/Subscriptions/0457b029?api-version=2021-05";
    private const string RulePath = "/9908142d/Subscriptions/b4a584a0/Rules/";

    [Test]
    [Arguments("net-subscription-create-request", "net-subscription-create", "", EntryForm.Create)]
    [Arguments("net-subscription-create-request", "net-subscription-get", "&enrich=False", EntryForm.Get)]
    [Arguments("net-subscription-update-request", "net-subscription-update", "", EntryForm.Update)]
    [Arguments("net-subscription-update-request", "net-subscription-get-updated", "&enrich=False", EntryForm.Get)]
    public async Task Subscription_entry_is_as_recorded(string request, string response, string query, EntryForm form)
    {
        var subscription = ReadSubscription(request, TopicName, "0457b029").Subscription;
        var expected = Recording.ReadResponse(response);

        var actual = Xml.Write(output => SubscriptionEntryXml.WriteEntry(
            output, Recording.Request(SubscriptionPath + query), subscription, ReadRuntime(expected, form), form));

        await Assert.That(actual).IsEqualTo(expected);
    }

    [Test]
    [Arguments("python-subscription-forwarding-create", "", EntryForm.Create)]
    [Arguments("python-subscription-forwarding-get", "enrich=false&", EntryForm.Get)]
    public async Task Subscription_with_forwarding_is_as_recorded(string response, string query, EntryForm form)
    {
        var request = ReadSubscription("python-subscription-forwarding-create-request", "iweidkforward", "kdosakoforward").Subscription;
        var subscription = Xml.Subscription with
        {
            Name = "kdosakoforward",
            ForwardTo = request.ForwardTo,
            ForwardDeadLetteredMessagesTo = request.ForwardDeadLetteredMessagesTo,
        };
        var expected = Recording.ReadResponse(response);

        var actual = Xml.Write(output => SubscriptionEntryXml.WriteEntry(
            output, Recording.Request($"/iweidkforward/subscriptions/kdosakoforward?{query}api-version=2021-05"), subscription,
            ReadRuntime(expected, form), form));

        await Assert.That(actual).IsEqualTo(expected);
    }

    [Test]
    public async Task List_of_subscriptions_is_as_recorded()
    {
        var subscription = ReadSubscription("net-subscription-update-request", TopicName, "0457b029").Subscription;
        var expected = Recording.ReadResponse("net-subscription-list");

        var actual = WriteFeed(
            $"/{TopicName}/Subscriptions?api-version=2021-05&enrich=False&$skip=0&$top=100", expected, TopicName,
            [(subscription, ReadRuntime(expected, EntryForm.Get))]);

        await Assert.That(actual).IsEqualTo(expected);
    }

    [Test]
    public async Task List_of_two_subscriptions_is_as_recorded_apart_from_capital_letters()
    {
        var expected = Recording.ReadResponse("python-subscription-list");
        var entries = SplitEntries(expected);

        var actual = WriteFeed(
            "/lkoqxc/subscriptions?$skip=0&$top=100&api-version=2021-05", expected, "lkoqxc",
            [.. entries.Select((entry, i) => (Xml.Subscription with { Name = $"testsub{i + 1}" }, ReadRuntime(entry, EntryForm.Get)))]);

        await Assert.That(entries.Length).IsEqualTo(2);
        await Assert.That(actual).IsEqualTo(WithCapitals(expected));
    }

    [Test]
    public async Task Empty_list_of_subscriptions_is_as_recorded()
    {
        var expected = Recording.ReadResponse("python-subscription-list-empty");

        await Assert.That(WriteFeed("/lkoqxc/subscriptions?$skip=0&$top=100&api-version=2021-05", expected, "lkoqxc", []))
            .IsEqualTo(expected);
    }

    [Test]
    [Arguments("net-rule-sql-create-request", "net-rule-sql-create", RulePath + "rule2", "", EntryForm.Create)]
    [Arguments("net-rule-sql-create-request", "net-rule-sql-get", RulePath + "rule2", "&enrich=False", EntryForm.Get)]
    [Arguments("net-rule-correlation-create-request", "net-rule-correlation-create", RulePath + "rule3", "", EntryForm.Create)]
    [Arguments("net-rule-correlation-create-request", "net-rule-correlation-get", RulePath + "rule3", "&enrich=False", EntryForm.Get)]
    [Arguments("net-rule-correlation-update-request", "net-rule-correlation-update", RulePath + "rule3", "", EntryForm.Update)]
    [Arguments("net-rule-parameters-create-request", "net-rule-parameters-create", "/4952b835/Subscriptions/9b4bd1ab/Rules/rule1", "", EntryForm.Create)]
    [Arguments("net-rule-properties-create-request", "net-rule-properties-create", "/8da240f6/Subscriptions/5d325080/Rules/rule1", "", EntryForm.Create)]
    [Arguments("python-rule-update-request", "python-rule-update", "/fjrui/subscriptions/eqkovc/rules/rule", "", EntryForm.Update)]
    public async Task Rule_entry_is_as_recorded(string request, string response, string path, string query, EntryForm form)
    {
        var expected = Recording.ReadResponse(response);

        await Assert.That(WriteRule(ReadRule(request, path), expected, $"{path}?api-version=2021-05{query}", form)).IsEqualTo(expected);
    }

    // The service returns RequiresPreprocessing, which Route127 does not store, and a time without a zone as it was sent.
    [Test]
    [Arguments("python-rule-create", "", EntryForm.Create)]
    [Arguments("python-rule-get", "enrich=false&", EntryForm.Get)]
    public async Task Rule_from_Python_is_as_recorded_apart_from_known_differences(string response, string query, EntryForm form)
    {
        const string path = "/topic_testaddf/subscriptions/sub_testkkk/rules/test_rule_1";
        var expected = Recording.Without(Recording.ReadResponse(response), "RequiresPreprocessing")
            .Replace("2020-07-05T11:12:13<", "2020-07-05T11:12:13Z<");

        var actual = WriteRule(ReadRule("python-rule-create-request", path), expected, $"{path}?{query}api-version=2021-05", form);

        await Assert.That(actual).IsEqualTo(expected);
    }

    [Test]
    public async Task Default_rules_are_as_recorded_when_they_are_read_back()
    {
        var expected = Recording.ReadResponse("net-rule-true-get");
        var custom = Recording.ReadResponse("java-subscription-with-rule-get-rule");
        var customRule = ReadSubscription("java-subscription-with-rule-create-request", "topic-0", "sub294530").DefaultRule!;

        await Assert.That(WriteRule(
            new RuleDescription("rule1", new TrueFilter()), expected, $"{RulePath}rule1?api-version=2021-05&enrich=False", EntryForm.Get))
            .IsEqualTo(expected);
        await Assert.That(WriteRule(
            customRule, custom, "/topic-0/subscriptions/sub294530/rules/rule16123?enrich=true&api-version=2021-05", EntryForm.Get))
            .IsEqualTo(custom);
    }

    [Test]
    public async Task List_of_rules_is_as_recorded_apart_from_capital_letters()
    {
        var expected = Recording.ReadResponse("net-rule-list");
        RuleDescription[] rules =
        [
            new("rule1", new TrueFilter()),
            ReadRule("net-rule-sql-create-request", "/rule2"),
            ReadRule("net-rule-correlation-create-request", "/rule3"),
        ];

        var actual = WriteFeed(
            "/9908142d/Subscriptions/b4a584a0/rules?api-version=2021-05&enrich=False&$skip=0&$top=100", expected, "9908142d", "b4a584a0",
            [.. rules.Zip(SplitEntries(expected), (rule, entry) => rule with { CreatedAt = Recording.ReadTime(entry, "CreatedAt") })]);

        await Assert.That(actual).IsEqualTo(WithCapitals(expected));
    }

    // Has $Default, the three SQL filter types, and rules with and without an action.
    [Test]
    public async Task List_of_rules_from_Java_is_as_recorded_apart_from_capital_letters()
    {
        var expected = Recording.ReadResponse("java-rule-list");
        var rules = new List<RuleDescription>();
        foreach (var entry in SplitEntries(expected))
        {
            var name = Regex.Match(entry, "<Name>(.*?)</Name>").Groups[1].Value;
            var xml = entry.Replace("<entry ", "<entry xmlns=\"http://www.w3.org/2005/Atom\" ");
            rules.Add(SubscriptionEntryXml.ReadRule(Encoding.UTF8.GetBytes(xml), name).Value! with
            {
                CreatedAt = Recording.ReadTime(entry, "CreatedAt"),
            });
        }

        var actual = WriteFeed(
            "/topic-13/subscriptions/subscription/rules?$skip=0&$top=100&api-version=2021-05", expected, "topic-13", "subscription", rules);

        await Assert.That(rules.Count).IsEqualTo(14);
        await Assert.That(actual).IsEqualTo(WithCapitals(expected));
    }

    private static string WriteRule(RuleDescription rule, string recorded, string target, EntryForm form) =>
        Xml.Write(output => SubscriptionEntryXml.WriteEntry(
            output, Recording.Request(target), rule with { CreatedAt = Recording.ReadTime(recorded, "CreatedAt") }, form));

    private static string WriteFeed(
        string target, string recorded, string topic, IReadOnlyList<(SubscriptionDescription, EntityRuntimeInfo)> subscriptions) =>
        Xml.Write(output => SubscriptionEntryXml.WriteFeed(
            output, Recording.Request(target), new FeedPage(0, 100, Recording.ReadTime(recorded, "updated")), topic, subscriptions));

    private static string WriteFeed(
        string target, string recorded, string topic, string subscription, IReadOnlyList<RuleDescription> rules) =>
        Xml.Write(output => SubscriptionEntryXml.WriteFeed(
            output, Recording.Request(target), new FeedPage(0, 100, Recording.ReadTime(recorded, "updated")), topic, subscription, rules));

    private static SubscriptionEntry ReadSubscription(string request, string topic, string name)
    {
        var result = SubscriptionEntryXml.ReadSubscription(Recording.ReadBytes(request), topic, name, AdminApiVersion.V2021_05);

        return result.IsSuccess ? result.Value : throw new InvalidOperationException(result.Error.Detail);
    }

    private static RuleDescription ReadRule(string request, string path)
    {
        var result = SubscriptionEntryXml.ReadRule(Recording.ReadBytes(request), path[(path.LastIndexOf('/') + 1)..]);

        return result.IsSuccess ? result.Value : throw new InvalidOperationException(result.Error.Detail);
    }

    private static EntityRuntimeInfo ReadRuntime(string recorded, EntryForm form) => default(EntityRuntimeInfo) with
    {
        CreatedAt = Recording.ReadTime(recorded, "CreatedAt"),
        UpdatedAt = Recording.ReadTime(recorded, "UpdatedAt"),
        AccessedAt = form == EntryForm.Get ? Recording.ReadTime(recorded, "AccessedAt") : default,
    };

    private static string[] SplitEntries(string feed) => [.. Regex.Matches(feed, "<entry .*?</entry>").Select(match => match.Value)];

    // The service repeats the letters of the request in the URLs of entries. Route127 always writes capitals, because the
    // JavaScript SDK splits the id with a case-sensitive comparison.
    internal static string WithCapitals(string feed) => Regex.Replace(
        feed, "(?<=<entry [^>]*>)<id>.*?</id>|<link rel=\"self\" href=\"[a-z]+/",
        match => match.Value
            .Replace("/subscriptions/", "/Subscriptions/").Replace("/rules/", "/Rules/")
            .Replace("\"subscriptions/", "\"Subscriptions/").Replace("\"rules/", "\"Rules/"));
}
