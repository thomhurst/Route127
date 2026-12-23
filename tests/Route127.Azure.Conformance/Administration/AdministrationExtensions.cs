using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

namespace Route127.Azure.Conformance.Administration;

/// <summary>Steps that the tests of the management API share.</summary>
internal static class AdministrationExtensions
{
    public static string NewName() => $"admin-{Guid.NewGuid():N}";

    public static async Task<List<T>> ToListAsync<T>(this AsyncPageable<T> pages, CancellationToken ct)
        where T : notnull
    {
        var items = new List<T>();
        await foreach (var item in pages.WithCancellation(ct))
        {
            items.Add(item);
        }

        return items;
    }

    public static Task AssertNotFoundAsync(Task operation) =>
        AssertFailsAsync(operation, ServiceBusFailureReason.MessagingEntityNotFound);

    public static async Task AssertFailsAsync(Task operation, ServiceBusFailureReason reason)
    {
        var exception = await Assert.That(async () => await operation).Throws<ServiceBusException>();
        await Assert.That(exception!.Reason).IsEqualTo(reason);
        await Assert.That(exception.InnerException).IsTypeOf<RequestFailedException>();
    }

    public static async Task AssertInvalidAsync(Task operation)
    {
        var exception = await Assert.That(async () => await operation).Throws<ArgumentException>();
        await Assert.That(exception!.InnerException).IsTypeOf<RequestFailedException>();
    }

    /// <summary>
    /// Compares two rules completely. <c>Equals</c> of the SDK ignores the case of an expression, so this also compares the text,
    /// and the name and type of each value.
    /// </summary>
    public static async Task AssertSameAsync(RuleProperties actual, CreateRuleOptions expected)
    {
        await Assert.That(new CreateRuleOptions(actual)).IsEqualTo(expected);
        await Assert.That(Describe(actual.Name, actual.Filter, actual.Action)).IsEqualTo(Describe(expected.Name, expected.Filter, expected.Action));
    }

    private static string Describe(string name, RuleFilter filter, RuleAction? action)
    {
        var (text, values) = filter switch
        {
            SqlRuleFilter sql => (sql.SqlExpression, sql.Parameters),
            CorrelationRuleFilter correlation => (correlation.ToString(), correlation.ApplicationProperties),
            _ => throw new ArgumentException($"Unknown filter {filter.GetType().Name}.", nameof(filter)),
        };

        return $"{name}: {filter.GetType().Name} {text} [{string.Join(", ", values.OrderBy(value => value.Key, StringComparer.Ordinal).Select(value =>
            $"{value.Key} = {value.Value.GetType().Name} {(value.Value is DateTime time ? time.ToString("O") : value.Value)}"))}] {(action as SqlRuleAction)?.SqlExpression}";
    }
}
