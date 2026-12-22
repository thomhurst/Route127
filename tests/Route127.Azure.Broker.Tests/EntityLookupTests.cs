namespace Route127.Azure.Broker.Tests;

public class EntityLookupTests
{
    [Test]
    [Arguments("queue/one", EntityKind.Queue)]
    [Arguments("/QUEUE/One", EntityKind.Queue)]
    [Arguments("topic", EntityKind.Topic)]
    [Arguments("topic/Subscriptions/sub", EntityKind.Subscription)]
    [Arguments("/TOPIC/subscriptions/SUB", EntityKind.Subscription)]
    public async Task Path_finds_its_entity(string path, EntityKind kind)
    {
        var fixture = CreateEntities();

        await Assert.That(fixture.GetEntity(path).Kind).IsEqualTo(kind);
    }

    // The dead-letter paths change with https://github.com/thomhurst/Route127/issues/12 and
    // https://github.com/thomhurst/Route127/issues/33.
    [Test]
    [Arguments("")]
    [Arguments("queue")]
    [Arguments("//queue/one")]
    [Arguments("queue/one/")]
    [Arguments("queue/one/Subscriptions/sub")]
    [Arguments("topic/Subscriptions/other")]
    [Arguments("topic/Subscriptions")]
    [Arguments("queue/one/$DeadLetterQueue")]
    [Arguments("topic/Subscriptions/sub/$DeadLetterQueue")]
    [Arguments("queue/one/$Transfer/$DeadLetterQueue")]
    public async Task Path_without_an_entity_is_not_found(string path)
    {
        var fixture = CreateEntities();

        await Assert.That(fixture.Broker.TryGetEntity(path, out _)).IsFalse();
        await Assert.That(fixture.Namespace.GetRuntimeInfo(path)).IsNull();
    }

    [Test]
    public async Task Brokers_share_nothing()
    {
        CreateEntities();

        await Assert.That(new BrokerFixture().Broker.TryGetEntity("topic", out _)).IsFalse();
    }

    [Test]
    public async Task Lookup_allocates_nothing()
    {
        const int Lookups = 100_000;
        var broker = CreateEntities().Broker;
        var found = Lookup(broker, 1);

        var before = GC.GetAllocatedBytesForCurrentThread();
        found += Lookup(broker, Lookups);
        var perLookup = (double)(GC.GetAllocatedBytesForCurrentThread() - before) / Lookups;

        // An average, for the reason given in StoreMemoryTests.
        await Assert.That(found).IsEqualTo((Lookups + 1) * 3);
        await Assert.That(perLookup).IsLessThan(1);

        static int Lookup(Broker broker, int count)
        {
            var found = 0;
            for (var i = 0; i < count; i++)
            {
                found += broker.TryGetEntity("queue/one", out _) ? 1 : 0;
                found += broker.TryGetEntity("topic", out _) ? 1 : 0;
                found += broker.TryGetEntity("Topic/Subscriptions/SUB", out _) ? 1 : 0;
            }

            return found;
        }
    }

    private static BrokerFixture CreateEntities()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue("queue/one");
        fixture.CreateTopic();
        fixture.CreateSubscription();

        return fixture;
    }
}
