using System.Xml.Linq;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

public class HandlerPagingTests
{
    private const string Url = $"https://{Recording.Host}/$Resources/queues";

    // How .NET, Java and JavaScript, and Go read all pages: until a page is not full, by the links, and until one is empty.
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(99)]
    [Arguments(100)]
    [Arguments(101)]
    [Arguments(250)]
    public async Task Every_queue_is_on_exactly_one_page(int count)
    {
        var fixture = CreateQueues(count);
        var expected = Join(Enumerable.Range(0, count).Select(Name));

        var byLink = new List<string>();
        for (var target = "/$Resources/queues?api-version=2021-05"; target is not null;)
        {
            var page = Read(fixture.Get(target));
            byLink.AddRange(page.Names);
            await Assert.That(page.Next is not null).IsEqualTo(page.Names.Length == 100);
            target = page.Next?[$"https://{Recording.Host}".Length..];
        }

        var bySkip = new List<string>();
        for (var skip = 0; ; skip += 100)
        {
            var page = Read(fixture.Get($"/$Resources/queues?api-version=2021-05&enrich=False&$skip={skip}&$top=100"));
            bySkip.AddRange(page.Names);
            if (page.Names.Length == 0)
            {
                break;
            }
        }

        await Assert.That(Join(byLink)).IsEqualTo(expected);
        await Assert.That(Join(bySkip)).IsEqualTo(expected);
    }

    [Test]
    [Arguments("?$skip=2&$top=3", 2, 3, true)]
    [Arguments("?%24top=3&%24skip=2", 2, 3, true)]
    [Arguments("?&$top=3&api-version=2021-05&$skip=2", 2, 3, true)] // Go
    [Arguments("?$skip=148", 148, 2, false)]
    [Arguments("?$top=3", 0, 3, true)]
    [Arguments("?$top=1000", 0, 100, true)]
    [Arguments("?$top=99999999999", 0, 100, true)]
    [Arguments("?$top=0", 0, 0, false)]
    [Arguments("?$skip=150", 150, 0, false)]
    [Arguments("?$skip=99999999999999999999", 150, 0, false)]
    [Arguments("", 0, 100, true)]
    public async Task Skip_and_top_select_the_page(string query, int first, int count, bool hasNext)
    {
        var response = CreateQueues(150).Get("/$Resources/queues" + query);
        var page = Read(response);

        await Assert.That(response.StatusCode).IsEqualTo(200);
        await Assert.That(Join(page.Names)).IsEqualTo(Join(Enumerable.Range(first, count).Select(Name)));
        await Assert.That(page.Next).IsEqualTo(
            hasNext ? $"{Url}?api-version=2021-05&enrich=False&%24skip={first + count}&%24top={count}" : null);
    }

    [Test]
    [Arguments("$skip=-1")]
    [Arguments("$skip=x")]
    [Arguments("$top=")]
    [Arguments("$top=1.5")]
    [Arguments("$top=%zz")]
    public async Task Skip_or_top_that_is_not_a_number_is_refused(string query)
    {
        var response = new HandlerFixture().Get("/$Resources/topics?" + query);

        await Assert.That(response.StatusCode).IsEqualTo(400);
        await Assert.That(response.Element("Detail")).StartsWith("SubCode=40000. Bad Request. The values of $skip and $top ");
    }

    [Test]
    public async Task Lists_have_only_their_own_kind()
    {
        var fixture = CreateQueues(1);
        fixture.Put("/topic", "<TopicDescription />");

        var queues = Read(fixture.Get("/$resources/QUEUES"));
        var topics = Read(fixture.Get("/%24RESOURCES/Topics"));

        await Assert.That(Join(queues.Names)).IsEqualTo(Name(0));
        await Assert.That(Join(topics.Names)).IsEqualTo("topic");
    }

    // Clients take a page that is not full for the last one.
    [Test]
    public async Task Queue_that_is_deleted_while_the_list_is_read_stays_on_the_page()
    {
        // This fake has no counts and times for its queues, as if they were gone.
        var fixture = new HandlerFixture(new Route127.Testing.FakeNamespaceManager());
        for (var i = 0; i < 2; i++)
        {
            fixture.Namespaces.CreateQueue(Xml.Queue with { Name = Name(i) });
        }

        var page = Read(fixture.Get("/$Resources/queues?$top=2"));

        await Assert.That(page.Names.Length).IsEqualTo(2);
        await Assert.That(page.Next).IsNotNull();
    }

    // Comparing collections needs reflection, which the Native AOT build of the tests does not allow.
    private static string Join(IEnumerable<string> names) => string.Join(' ', names);

    private static string Name(int index) => $"queue-{index:D3}";

    private static HandlerFixture CreateQueues(int count)
    {
        var fixture = new HandlerFixture();
        for (var i = 0; i < count; i++)
        {
            fixture.Namespaces.CreateQueue(new QueueDescription(Name(i)));
        }

        return fixture;
    }

    private static (string[] Names, string? Next) Read(AdminHttpResponse response)
    {
        var feed = XDocument.Parse(response.Text()).Root!;
        var next = feed.Elements(Xml.Atom + "link").SingleOrDefault(link => (string?)link.Attribute("rel") == "next");

        return ([.. feed.Elements(Xml.Atom + "entry").Select(entry => entry.Element(Xml.Atom + "title")!.Value)],
            (string?)next?.Attribute("href"));
    }
}
