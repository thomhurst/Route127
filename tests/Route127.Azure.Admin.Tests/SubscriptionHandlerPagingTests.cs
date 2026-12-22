using System.Xml.Linq;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

public class SubscriptionHandlerPagingTests
{
    // How the SDKs read all pages: by the links (Python, Java and JavaScript), until a page is not full (.NET), and with $skip
    // until a page is empty (Go).
    [Test]
    [Arguments(false, 0)]
    [Arguments(false, 100)]
    [Arguments(false, 101)]
    [Arguments(true, 0)]
    [Arguments(true, 100)]
    [Arguments(true, 101)]
    public async Task Every_subscription_or_rule_is_on_exactly_one_page(bool rules, int count)
    {
        var fixture = new HandlerFixture();
        var path = Create(fixture, rules, count);
        var expected = string.Join(' ', Enumerable.Range(0, count).Select(Name));

        var byLink = new List<string>();
        for (var target = $"{path}?api-version=2021-05"; target is not null;)
        {
            var (names, next) = Read(fixture.Get(target));
            byLink.AddRange(names);
            await Assert.That(next is not null).IsEqualTo(names.Length == 100);
            target = next?[$"https://{Recording.Host}".Length..];
        }

        var byCount = new List<string>();
        for (var length = 100; length == 100;)
        {
            var (names, _) = Read(fixture.Get($"{path}?api-version=2021-05&enrich=False&$skip={byCount.Count}&$top=100"));
            byCount.AddRange(names);
            length = names.Length;
        }

        var bySkip = new List<string>();
        for (var length = -1; length != 0;)
        {
            var (names, _) = Read(fixture.Get($"{path}?&$top=100&$skip={bySkip.Count}&api-version=2021-05"));
            bySkip.AddRange(names);
            length = names.Length;
        }

        await Assert.That(string.Join(' ', byLink)).IsEqualTo(expected);
        await Assert.That(string.Join(' ', byCount)).IsEqualTo(expected);
        await Assert.That(string.Join(' ', bySkip)).IsEqualTo(expected);
    }

    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/admin/admin_client_test.go#L1496
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Page_can_have_one_entry_and_links_to_the_next(bool rules)
    {
        var fixture = new HandlerFixture();
        var path = Create(fixture, rules, 3);

        var (names, next) = Read(fixture.Get($"{path}?&$top=1&$skip=1&api-version=2021-05"));

        await Assert.That(names.Single()).IsEqualTo(Name(1));
        await Assert.That(next).IsEqualTo($"https://{Recording.Host}{path}?api-version=2021-05&enrich=False&%24skip=2&%24top=1");
    }

    // The empty list is not a missing one.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Empty_list_has_its_title_and_the_change_of_the_topic(bool rules)
    {
        var fixture = new HandlerFixture();
        var path = Create(fixture, rules, 0);

        var response = fixture.Get(path);

        await Assert.That((response.StatusCode, response.ContentType)).IsEqualTo((200, "application/atom+xml; type=feed; charset=utf-8"));
        await Assert.That(response.Element("title")).IsEqualTo(rules ? "Rules" : "Subscriptions");
        await Assert.That(response.ETag).IsEqualTo($"{fixture.Clock.GetUtcNow().UtcTicks}");
    }

    private static string Name(int index) => $"n-{index:D3}";

    /// <summary>Creates subscriptions of a topic, or rules of a subscription, and returns the path of the list.</summary>
    private static string Create(HandlerFixture fixture, bool rules, int count)
    {
        fixture.Namespaces.CreateTopic(new TopicDescription("t"));
        if (rules)
        {
            fixture.Namespaces.CreateSubscription(new SubscriptionDescription("t", "s"), defaultRule: null);
            fixture.Namespaces.DeleteRule("t", "s", "$Default");
        }

        for (var i = 0; i < count; i++)
        {
            var error = rules
                ? fixture.Namespaces.CreateRule("t", "s", new RuleDescription(Name(i), new TrueFilter()))
                : fixture.Namespaces.CreateSubscription(new SubscriptionDescription("t", Name(i)), defaultRule: null).Error;
            if (!error.IsSuccess)
            {
                throw new InvalidOperationException(error.Detail);
            }
        }

        return rules ? "/t/Subscriptions/s/Rules" : "/t/Subscriptions";
    }

    private static (string[] Names, string? Next) Read(AdminHttpResponse response)
    {
        var feed = XDocument.Parse(response.Text()).Root!;
        var next = feed.Elements(Xml.Atom + "link").SingleOrDefault(link => (string?)link.Attribute("rel") == "next");

        return ([.. feed.Elements(Xml.Atom + "entry").Select(entry => entry.Element(Xml.Atom + "title")!.Value)],
            (string?)next?.Attribute("href"));
    }
}
