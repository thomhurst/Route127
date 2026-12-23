using System.Text;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Admin.Tests;

/// <summary>A handler with an empty broker, on a clock and with ids that the test controls.</summary>
internal sealed class HandlerFixture
{
    /// <summary>Stands for every id in a response.</summary>
    public static readonly Guid Id = Guid.Parse("11111111-2222-3333-4444-555555555555");

    private readonly AdminHandler _handler;

    public HandlerFixture(INamespaceManager? namespaces = null, IRuleCompiler? ruleCompiler = null)
    {
        var readers = new FakeMessagePropertyReaderFactory();
        var broker = new Broker.Broker(
            new BrokerClocks(Clock, new FakeTimeProvider()), new FakeMessageRewriter(readers), readers,
            ruleCompiler ?? FakeRuleCompiler.Returning(FakeRuleEvaluator.MatchAll()));
        Namespaces = namespaces ?? broker.Namespace;
        _handler = new AdminHandler(Namespaces, "example", Clock, () => Id);
    }

    public FakeTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 1, 2, 3, 4, 5, 678, TimeSpan.Zero));

    public INamespaceManager Namespaces { get; }

    public AdminHttpResponse Send(string method, string target, ReadOnlyMemory<byte> body = default, bool ifMatch = false) =>
        _handler.Handle(new AdminHttpRequest
        {
            Method = method,
            Target = target,
            Scheme = "https",
            Host = Recording.Host,
            HasIfMatch = ifMatch,
            Body = body,
        });

    public AdminHttpResponse Get(string target) => Send("GET", target);

    public AdminHttpResponse Put(string target, string description, bool ifMatch = false) =>
        Send("PUT", target, Encoding.UTF8.GetBytes(Xml.Entry(description)), ifMatch);

    /// <summary>Sends a recorded request.</summary>
    public AdminHttpResponse PutRecorded(string target, string request, bool ifMatch = false) =>
        Send("PUT", target, Recording.ReadBytes(request), ifMatch);
}

internal static class ResponseExtensions
{
    /// <summary>Returns the body, in the form that <see cref="Recording.Normalize"/> gives.</summary>
    public static string Text(this AdminHttpResponse response) => Recording.Normalize(Encoding.UTF8.GetString(response.Body.Span));

    /// <summary>Returns the text of the first element with the name.</summary>
    public static string Element(this AdminHttpResponse response, string name) =>
        System.Xml.Linq.XDocument.Parse(response.Text()).Descendants().First(element => element.Name.LocalName == name).Value;
}
