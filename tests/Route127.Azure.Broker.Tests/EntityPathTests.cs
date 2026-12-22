namespace Route127.Azure.Broker.Tests;

public class EntityPathTests
{
    [Test]
    [Arguments("queue", null, "queue", "queue", "")]
    [Arguments("a/b~c/D.e-f_1", null, "a/b~c/D.e-f_1", "a/b~c/D.e-f_1", "")]
    [Arguments("queue/$DeadLetterQueue", EntityKind.DeadLetterQueue, "queue", "queue", "")]
    [Arguments("A/b~/$deadLETTERqueue", EntityKind.DeadLetterQueue, "A/b~", "A/b~", "")]
    [Arguments("queue/$Transfer/$DeadLetterQueue", EntityKind.TransferDeadLetterQueue, "queue", "queue", "")]
    [Arguments("a/b/$TRANSFER/$deadletterqueue", EntityKind.TransferDeadLetterQueue, "a/b", "a/b", "")]
    [Arguments("Topic/Subscriptions/Sub", EntityKind.Subscription, "Topic/Subscriptions/Sub", "Topic", "Sub")]
    [Arguments("a/b~c/sUBSCRIPTIONS/s~1", EntityKind.Subscription, "a/b~c/sUBSCRIPTIONS/s~1", "a/b~c", "s~1")]
    [Arguments("t/subscriptions/s/$deadletterqueue", EntityKind.DeadLetterQueue, "t/subscriptions/s", "t", "s")]
    [Arguments("a/T/Subscriptions/s/$transfer/$DEADLETTERQUEUE", EntityKind.TransferDeadLetterQueue, "a/T/Subscriptions/s", "a/T", "s")]
    [Arguments("Subscriptions", null, "Subscriptions", "Subscriptions", "")]
    [Arguments("a/Subscriptions2/b", null, "a/Subscriptions2/b", "a/Subscriptions2/b", "")]
    [Arguments("t/Subscriptions/Subscriptions", EntityKind.Subscription, "t/Subscriptions/Subscriptions", "t", "Subscriptions")]
    [Arguments("$DeadLetterQueue2", null, null, null, null)]
    [Arguments("", null, null, null, null)]
    [Arguments("/", null, null, null, null)]
    [Arguments("/queue", null, null, null, null)]
    [Arguments("queue/", null, null, null, null)]
    [Arguments("$DeadLetterQueue", null, null, null, null)]
    [Arguments("$cbs", null, null, null, null)]
    [Arguments("queue/$management", null, null, null, null)]
    [Arguments("queue/$Transfer", null, null, null, null)]
    [Arguments("queue//$DeadLetterQueue", null, null, null, null)]
    [Arguments("a//b", null, null, null, null)]
    [Arguments("a//b/$DeadLetterQueue", null, null, null, null)]
    [Arguments("a//b/Subscriptions/s", null, null, null, null)]
    [Arguments("queue/$DeadLetterQueue/$DeadLetterQueue", null, null, null, null)]
    [Arguments("queue/$DeadLetterQueue/$Transfer/$DeadLetterQueue", null, null, null, null)]
    [Arguments("t/Subscriptions", null, null, null, null)]
    [Arguments("t/Subscriptions/", null, null, null, null)]
    [Arguments("t//Subscriptions/s", null, null, null, null)]
    [Arguments("t/Subscriptions/$management", null, null, null, null)]
    [Arguments("t/Subscriptions/$DeadLetterQueue", null, null, null, null)]
    [Arguments("t/Subscriptions/s/", null, null, null, null)]
    [Arguments("t/Subscriptions/s/Rules/r", null, null, null, null)]
    [Arguments("t/Subscriptions/s/Subscriptions/u", null, null, null, null)]
    public async Task Path_is_parsed_with_and_without_a_leading_slash(
        string path, EntityKind? kind, string? mainPath, string? name, string? subscription)
    {
        var expected = name is null ? null : new Parts(kind, mainPath!, name, subscription!);

        // One leading slash is removed, so "/queue" is valid but "//queue" is not. The rows without a name that start with a
        // slash therefore stand for the form with two.
        await Assert.That(Parse("/" + path)).IsEqualTo(expected);
        if (!path.StartsWith('/'))
        {
            await Assert.That(Parse(path)).IsEqualTo(expected);
        }
    }

    [Test]
    public async Task Parsing_does_not_allocate()
    {
        string[] paths =
        [
            "queue", "/Queue/$DeadLetterQueue", "topic/Subscriptions/sub", "a/topic/subscriptions/sub/$Transfer/$DeadLetterQueue",
        ];
        var parsed = ParseAll();

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 1000; i++)
        {
            parsed += ParseAll();
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0);
        await Assert.That(parsed).IsEqualTo(1001 * paths.Length);

        int ParseAll()
        {
            var count = 0;
            foreach (var path in paths)
            {
                count += EntityPath.TryParse(path, out _) ? 1 : 0;
            }

            return count;
        }
    }

    [Test]
    [Arguments("queue", "queue")]
    [Arguments("/queue", "/queue")]
    [Arguments("sb://any.host/a/Queue", "a/Queue")]
    [Arguments("https://any.host:5300/a~b", "a~b")]
    [Arguments("sb://any.host/a%20b", "a b")]
    [Arguments("sb://any.host/queue?a#b", "queue?a#b")]
    [Arguments("sb://any.host", "")]
    [Arguments("sb://any.host/", "")]
    [Arguments("sb://any.host//other", "/other")]
    [Arguments("sb://any.host/%2Fother", "/other")]
    [Arguments("://queue", null)]
    public async Task Forwarding_target_is_a_name_or_a_URI(string value, string? expected)
    {
        var isValid = EntityPath.TryGetForwardingTarget(value, out var name);

        await Assert.That(isValid).IsEqualTo(expected is not null);
        await Assert.That(name).IsEqualTo(expected);
    }

    private static Parts? Parse(string path) =>
        EntityPath.TryParse(path, out var result)
            ? new Parts(result.Kind, result.MainPath.ToString(), result.Name.ToString(), result.SubscriptionName.ToString())
            : null;

    private sealed record Parts(EntityKind? Kind, string MainPath, string Name, string SubscriptionName);
}
