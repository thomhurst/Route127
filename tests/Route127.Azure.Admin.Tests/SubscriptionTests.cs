using System.Xml.Linq;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

public class SubscriptionTests
{
    [Test]
    [Arguments(EntryForm.Get)]
    [Arguments(EntryForm.Create)]
    [Arguments(EntryForm.Update)]
    public async Task Every_property_survives_writing_and_reading(EntryForm form)
    {
        // No value is the default of the property or of another property of the same type.
        var subscription = new SubscriptionDescription("t", "s")
        {
            LockDuration = TimeSpan.FromSeconds(31),
            RequiresSession = true,
            DefaultMessageTimeToLive = new TimeSpan(1, 2, 3, 4, 567),
            DeadLetteringOnMessageExpiration = true,
            DeadLetteringOnFilterEvaluationExceptions = false,
            MaxDeliveryCount = 3,
            EnableBatchedOperations = false,
            Status = "ReceiveDisabled",
            ForwardTo = $"sb://{Recording.Host}/a/b%20c",
            UserMetadata = " <a>\r\n\t& \"é\" 🚌 ",
            ForwardDeadLetteredMessagesTo = $"sb://{Recording.Host}/dead",
            AutoDeleteOnIdle = TimeSpan.FromHours(5),
        };

        var result = Xml.ReadSubscription(Xml.WriteSubscription(subscription, form));

        await Assert.That(result.Value).IsEqualTo(new SubscriptionEntry(subscription, null));
    }

    // The element list of the specification in https://github.com/thomhurst/Route127/issues/36.
    [Test]
    [Arguments(EntryForm.Get, " CountDetails")]
    [Arguments(EntryForm.Create, "")]
    [Arguments(EntryForm.Update, "")]
    public async Task Elements_are_in_the_specified_order(EntryForm form, string counts)
    {
        var subscription = Xml.Subscription with { ForwardTo = "a", ForwardDeadLetteredMessagesTo = "b", UserMetadata = "c" };

        var names = Describe(Xml.WriteSubscription(subscription, form)).Elements().Select(e => e.Name.LocalName);

        await Assert.That(string.Join(' ', names)).IsEqualTo(
            $"LockDuration RequiresSession DefaultMessageTimeToLive DeadLetteringOnMessageExpiration DeadLetteringOnFilterEvaluationExceptions MessageCount MaxDeliveryCount EnableBatchedOperations Status ForwardTo CreatedAt UpdatedAt AccessedAt UserMetadata{counts} ForwardDeadLetteredMessagesTo AutoDeleteOnIdle EntityAvailabilityStatus IsClientAffine");
    }

    [Test]
    public async Task Optional_elements_are_left_out_and_required_ones_must_have_a_value()
    {
        var xml = Xml.WriteSubscription(Xml.Subscription);

        await Assert.That(xml).DoesNotContain("<Forward");
        await Assert.That(xml).DoesNotContain("<UserMetadata");
        await Assert.That(() => Xml.WriteSubscription(Xml.Subscription with { LockDuration = null })).Throws<ArgumentException>();
    }

    [Test]
    [Arguments(EntryForm.Get, "2026-01-02T03:04:07.0000001Z")]
    [Arguments(EntryForm.Create, "0001-01-01T00:00:00")]
    [Arguments(EntryForm.Update, "0001-01-01T00:00:00")]
    public async Task Counts_and_exact_times_come_from_the_runtime_information(EntryForm form, string accessed)
    {
        var created = new DateTimeOffset(2026, 1, 2, 5, 4, 5, TimeSpan.FromHours(2)).AddTicks(1234567);
        var runtime = new EntityRuntimeInfo(
            1, 2, 4, 8, 16, 32, 64, created, created.AddDays(1), new DateTimeOffset(2026, 1, 2, 3, 4, 7, TimeSpan.Zero).AddTicks(1));

        var xml = Xml.WriteSubscription(Xml.Subscription, form, runtime);

        // A scheduled message counts on the topic.
        await Assert.That(xml).Contains("<MessageCount>3</MessageCount>");
        await Assert.That(xml).Contains("<CreatedAt>2026-01-02T03:04:05.1234567Z</CreatedAt><UpdatedAt>2026-01-03T03:04:05.1234567Z</UpdatedAt>");
        await Assert.That(xml).Contains($"<AccessedAt>{accessed}</AccessedAt>");
        await Assert.That(xml).Contains("<published>2026-01-02T03:04:05Z</published><updated>2026-01-03T03:04:05Z</updated><link ");
        if (form == EntryForm.Get)
        {
            await Assert.That(string.Join(' ', Describe(xml).Element(Xml.Description + "CountDetails")!.Elements().Select(e => e.Value)))
                .IsEqualTo("1 2 4 8 16");
        }
    }

    [Test]
    [Arguments(EntryForm.Get, "sb")]
    [Arguments(EntryForm.Create, "http")]
    [Arguments(EntryForm.Update, "http")]
    public async Task Only_a_get_has_the_scheme_of_Service_Bus(EntryForm form, string scheme)
    {
        var request = Recording.Request("/t/Subscriptions/s/Rules/r") with { Scheme = "http", Host = "localhost:32768" };
        var url = $"{scheme}://localhost:32768/t/Subscriptions/s/Rules/r";

        var subscription = Xml.Write(output => SubscriptionEntryXml.WriteEntry(output, request, Xml.Subscription, default, form));
        var rule = Xml.Write(output => SubscriptionEntryXml.WriteEntry(output, request, new RuleDescription("r", new TrueFilter()), form));

        foreach (var xml in new[] { subscription, rule })
        {
            await Assert.That(xml).Contains($"<id>{url}</id>");
            await Assert.That(xml).Contains($"<link rel=\"self\" href=\"{url}\"/>");
            await Assert.That(xml).DoesNotContain("<author>");
        }
    }

    [Test]
    [Arguments(0, false)]
    [Arguments(1, false)]
    [Arguments(99, false)]
    [Arguments(100, true)]
    public async Task Full_page_has_a_next_link_directly_behind_self(int count, bool expected)
    {
        var page = new FeedPage(100, 100, default);
        var subscriptions = Enumerable.Range(0, count)
            .Select(i => (Xml.Subscription with { Name = $"s{i}" }, default(EntityRuntimeInfo))).ToArray();
        var rules = Enumerable.Range(0, count).Select(i => new RuleDescription($"r{i}", new TrueFilter())).ToArray();

        var subscriptionFeed = Xml.Write(output => SubscriptionEntryXml.WriteFeed(
            output, Recording.Request("/a/b/subscriptions"), page, "a/b", subscriptions));
        var ruleFeed = Xml.Write(output => SubscriptionEntryXml.WriteFeed(
            output, Recording.Request("/a/b/subscriptions/s/rules"), page, "a/b", "s", rules));

        await AssertFeed(subscriptionFeed, "Subscriptions", "a/b/Subscriptions");
        await AssertFeed(ruleFeed, "Rules", "a/b/Subscriptions/s/Rules");

        async Task AssertFeed(string xml, string title, string path)
        {
            var feed = XDocument.Parse(xml).Root!;
            var links = feed.Elements(Xml.Atom + "link").Select(link => $"{link.Attribute("rel")!.Value} {link.Attribute("href")!.Value}").ToArray();

            await Assert.That(feed.Element(Xml.Atom + "title")!.Value).IsEqualTo(title);
            await Assert.That(feed.Elements(Xml.Atom + "entry").Count()).IsEqualTo(count);
            await Assert.That(links.Length).IsEqualTo(expected ? 2 : 1);
            if (expected)
            {
                await Assert.That(links[1]).IsEqualTo(
                    $"next https://{Recording.Host}/{path}?api-version=2021-05&enrich=False&%24skip=200&%24top=100");
                await Assert.That(feed.Elements().ElementAt(4).Name.LocalName).IsEqualTo("link");
            }
        }
    }

    [Test]
    public async Task Topic_name_can_contain_the_name_of_the_collection()
    {
        const string topic = "a/Subscriptions/b c";
        var read = SubscriptionEntryXml.ReadSubscription(
            System.Text.Encoding.UTF8.GetBytes(Xml.Entry("<SubscriptionDescription/>")), topic, "s", AdminApiVersion.V2024_05);

        var subscriptions = Xml.Write(output => SubscriptionEntryXml.WriteFeed(
            output, Recording.Request("/", AdminApiVersion.V2024_05), default, topic, [(Xml.Subscription, default(EntityRuntimeInfo))]));
        var rules = Xml.Write(output => SubscriptionEntryXml.WriteFeed(
            output, Recording.Request("/"), default, topic, "s", [new RuleDescription("$Default", new TrueFilter())]));

        await Assert.That(read.Value!.Subscription).IsEqualTo(new SubscriptionDescription(topic, "s"));
        await Assert.That(subscriptions).Contains($"<id>https://{Recording.Host}/a/Subscriptions/b%20c/Subscriptions/s?api-version=2024-05</id>");
        await Assert.That(subscriptions).Contains("href=\"Subscriptions/s?api-version=2024-05\"");
        await Assert.That(rules).Contains($"<id>https://{Recording.Host}/a/Subscriptions/b%20c/Subscriptions/s/Rules/$Default?api-version=2021-05</id>");
        await Assert.That(rules).Contains("href=\"Rules/$Default?api-version=2021-05\"");
    }

    [Test]
    public async Task Reads_the_recorded_request_with_its_default_rule()
    {
        var result = SubscriptionEntryXml.ReadSubscription(
            Recording.ReadBytes("net-subscription-create-request"), "t", "s", AdminApiVersion.V2021_05);

        await Assert.That(result.Value!.Subscription).IsEqualTo(new SubscriptionDescription("t", "s")
        {
            LockDuration = TimeSpan.FromSeconds(45),
            RequiresSession = true,
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DeadLetteringOnMessageExpiration = true,
            DeadLetteringOnFilterEvaluationExceptions = true,
            MaxDeliveryCount = 8,
            EnableBatchedOperations = false,
            Status = "Active",
            UserMetadata = "BasicSubscriptionCrudOperations",
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
        });
        await Assert.That(result.Value.DefaultRule).IsEqualTo(new RuleDescription("$Default", new TrueFilter()));
    }

    // The cases of https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/admin/admin_client_test.go#L560-L681
    [Test]
    public async Task Reads_default_rules_with_other_filters_and_an_action()
    {
        var falseRule = ReadDefaultRule("""<Filter i:type="FalseFilter"><SqlExpression>1=0</SqlExpression></Filter>""");
        var customRule = ReadDefaultRule("""<Name>custom</Name><Action i:type="SqlRuleAction"><SqlExpression>SET a='b'</SqlExpression></Action><Filter i:type="SqlFilter"><SqlExpression>a='c'</SqlExpression></Filter>""");

        await Assert.That(falseRule).IsEqualTo(new RuleDescription("$Default", new FalseFilter()));
        await Assert.That(customRule).IsEqualTo(new RuleDescription("custom", new SqlFilter("a='c'"), new RuleAction("SET a='b'")));

        static RuleDescription? ReadDefaultRule(string content) => Xml.ReadSubscription(Xml.Entry(
            $"<SubscriptionDescription><DefaultRuleDescription>{content}</DefaultRuleDescription></SubscriptionDescription>")).Value!.DefaultRule;
    }

    [Test]
    [Arguments("")]
    [Arguments("""<DefaultRuleDescription i:nil="true"/>""")]
    [Arguments("<IsClientAffine>false</IsClientAffine><MessageCount>x</MessageCount><SkippedUpdate>x</SkippedUpdate><New><Filter/></New>")]
    public async Task Elements_without_a_known_name_are_not_supplied(string content)
    {
        var result = Xml.ReadSubscription(Xml.Entry($"<SubscriptionDescription>{content}</SubscriptionDescription>"));

        await Assert.That(result.Value).IsEqualTo(new SubscriptionEntry(new SubscriptionDescription("t", "s"), null));
    }

    [Test]
    public async Task Reads_requests_from_Python()
    {
        var empty = SubscriptionEntryXml.ReadSubscription(
            Recording.ReadBytes("python-subscription-create-request"), "t", "s", AdminApiVersion.V2021_05);
        var update = SubscriptionEntryXml.ReadSubscription(
            Recording.ReadBytes("python-subscription-update-request"), "t", "s", AdminApiVersion.V2021_05);

        await Assert.That(empty.Value).IsEqualTo(new SubscriptionEntry(new SubscriptionDescription("t", "s"), null));
        await Assert.That(update.Value!.Subscription.AutoDeleteOnIdle).IsEqualTo(TimeSpan.FromMinutes(10));
        await Assert.That(update.Value.Subscription.ForwardTo).IsEqualTo($"sb://{Recording.Host}/fjrui");
    }

    [Test]
    [Arguments("<QueueDescription/>", "Bad Request. The body must be an Atom entry with a SubscriptionDescription in its content.")]
    [Arguments("<SubscriptionDescription><LockDuration>x</LockDuration></SubscriptionDescription>", "Bad Request. The value of LockDuration must be an ISO 8601 duration.")]
    [Arguments("<SubscriptionDescription><IsClientAffine>true</IsClientAffine></SubscriptionDescription>", "IsClientAffine is not supported by Route127.")]
    [Arguments("<SubscriptionDescription><DefaultRuleDescription/></SubscriptionDescription>", "Bad Request. The rule has no Filter.")]
    [Arguments("""<SubscriptionDescription><DefaultRuleDescription><Filter i:type="New"/></DefaultRuleDescription></SubscriptionDescription>""", "Bad Request. The type 'New' of the Filter is not supported.")]
    [Arguments("""<SubscriptionDescription><DefaultRuleDescription><Filter i:type="TrueFilter"/></DefaultRuleDescription><DefaultRuleDescription><Filter i:type="FalseFilter"/></DefaultRuleDescription></SubscriptionDescription>""", "Bad Request. The element 'DefaultRuleDescription' occurs more than once.")]
    [Arguments("""<SubscriptionDescription><DefaultRuleDescription><Filter i:type="TrueFilter"/></DefaultRuleDescription><DefaultRuleDescription i:nil="true"/></SubscriptionDescription>""", "Bad Request. The element 'DefaultRuleDescription' occurs more than once.")]
    [Arguments("""<SubscriptionDescription><DefaultRuleDescription i:nil="true"/><DefaultRuleDescription><Filter i:type="TrueFilter"/></DefaultRuleDescription></SubscriptionDescription>""", "Bad Request. The element 'DefaultRuleDescription' occurs more than once.")]
    public async Task Request_that_cannot_be_read_is_an_error(string description, string expected)
    {
        await Assert.That(Xml.ReadSubscription(Xml.Entry(description)).Error.Detail).IsEqualTo(expected);
    }

    [Test]
    public async Task Characters_that_XML_does_not_allow_are_replaced()
    {
        const string text = "a\u0001\uD800b";
        const string replaced = "a\uFFFD\uFFFDb";
        var values = new Dictionary<string, PropertyValue> { [text] = PropertyValue.FromString(text) };
        var rule = new RuleDescription(text, new SqlFilter(text, values), new RuleAction(text, values));

        var subscriptions = XDocument.Parse(Xml.Write(output => SubscriptionEntryXml.WriteFeed(
            output, Recording.Request("/" + text), default, text, [(Xml.Subscription with { Name = text }, default(EntityRuntimeInfo))])));
        var rules = XDocument.Parse(Xml.Write(output => SubscriptionEntryXml.WriteFeed(
            output, Recording.Request("/" + text), default, text, text, [rule])));

        await Assert.That(subscriptions.Descendants(Xml.Atom + "title").Last().Value).IsEqualTo(replaced);
        foreach (var name in new[] { "Name", "SqlExpression", "Key", "Value" })
        {
            await Assert.That(rules.Descendants(Xml.Description + name).All(e => e.Value == replaced)).IsTrue();
        }
    }

    private static XElement Describe(string entry) =>
        XDocument.Parse(entry).Descendants(Xml.Description + "SubscriptionDescription").Single();
}
