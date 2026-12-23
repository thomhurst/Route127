namespace Route127.Azure.Broker.Tests;

public class EntityLookupTests
{
    [Test]
    [Arguments("queue/one", EntityKind.Queue)]
    [Arguments("/QUEUE/One", EntityKind.Queue)]
    [Arguments("topic", EntityKind.Topic)]
    [Arguments("topic/Subscriptions/sub", EntityKind.Subscription)]
    [Arguments("/TOPIC/subscriptions/SUB", EntityKind.Subscription)]
    [Arguments("queue/one/$DeadLetterQueue", EntityKind.DeadLetterQueue)]
    [Arguments("/Queue/ONE/$deadletterqueue", EntityKind.DeadLetterQueue)]
    [Arguments("topic/Subscriptions/sub/$DeadLetterQueue", EntityKind.DeadLetterQueue)]
    [Arguments("TOPIC/subscriptions/SUB/$DEADLETTERQUEUE", EntityKind.DeadLetterQueue)]
    public async Task Path_finds_its_entity(string path, EntityKind kind)
    {
        var fixture = CreateEntities();

        await Assert.That(fixture.GetEntity(path).Kind).IsEqualTo(kind);
    }

    [Test]
    [Arguments("queue/one")]
    [Arguments("topic/Subscriptions/sub")]
    public async Task Dead_letter_path_finds_the_subqueue_of_its_entity(string path)
    {
        var fixture = CreateEntities();

        var subqueue = fixture.GetEntity(path.ToUpperInvariant() + "/$deadletterqueue");

        await Assert.That(subqueue).IsSameReferenceAs(((MessageEntity)fixture.GetEntity(path)).DeadLetterQueue);
        await Assert.That(subqueue.Path).IsEqualTo(path + "/$DeadLetterQueue");

        // Its counts belong to those of its parent.
        await Assert.That(fixture.Namespace.GetRuntimeInfo(subqueue.Path)).IsNull();
    }

    [Test]
    [Arguments("")]
    [Arguments("queue")]
    [Arguments("//queue/one")]
    [Arguments("queue/one/")]
    [Arguments("queue/one/Subscriptions/sub")]
    [Arguments("topic/Subscriptions/other")]
    [Arguments("topic/Subscriptions")]
    [Arguments("topic/$DeadLetterQueue")]
    [Arguments("queue/$DeadLetterQueue")]
    [Arguments("queue/one/Subscriptions/sub/$DeadLetterQueue")]
    [Arguments("topic/Subscriptions/other/$DeadLetterQueue")]
    [Arguments("queue/one/$DeadLetterQueue/$DeadLetterQueue")]
    [Arguments("queue/$Transfer/$DeadLetterQueue")]
    [Arguments("topic/Subscriptions/other/$Transfer/$DeadLetterQueue")]
    [Arguments("queue/one/$Transfer")]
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
        await Assert.That(found).IsEqualTo((Lookups + 1) * 4);
        await Assert.That(perLookup).IsLessThan(1);

        static int Lookup(Broker broker, int count)
        {
            var found = 0;
            for (var i = 0; i < count; i++)
            {
                found += broker.TryGetEntity("queue/one", out _) ? 1 : 0;
                found += broker.TryGetEntity("topic", out _) ? 1 : 0;
                found += broker.TryGetEntity("Topic/Subscriptions/SUB", out _) ? 1 : 0;
                found += broker.TryGetEntity("Topic/Subscriptions/SUB/$DeadLetterQueue", out _) ? 1 : 0;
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
