using System.Runtime.CompilerServices;
using Route127.Azure.Protocol.Transactions;
using Route127.Testing;

namespace Route127.Azure.Protocol.Tests;

public class TransferGroupTests
{
    private readonly TransferGroups _groups = new();
    private readonly object _session = new();

    [Test]
    public async Task Session_is_a_group_when_the_coordinator_is_its_first_link()
    {
        await Assert.That(_groups.Find(_session)).IsNull();

        _groups.OnCoordinatorLink(_session);
        await Assert.That(_groups.Find(_session)!.ViaPath).IsNull();
        _groups.OnEntityLink(_session, new FakeMessageEntity("a"));
        _groups.OnEntityLink(_session, new FakeMessageEntity("b"));
        _groups.OnCoordinatorLink(_session);

        await Assert.That(_groups.Find(_session)!.ViaPath).IsEqualTo("a");
        await Assert.That(_groups.Find(new object())).IsNull();
    }

    [Test]
    public async Task Session_is_not_a_group_when_an_entity_comes_first()
    {
        _groups.OnEntityLink(_session, new FakeMessageEntity("a"));
        _groups.OnCoordinatorLink(_session);
        _groups.OnEntityLink(_session, new FakeMessageEntity("b"));

        await Assert.That(_groups.Find(_session)).IsNull();
    }

    [Test]
    [Arguments("news/Subscriptions/first", "news", false)]
    [Arguments("news/Subscriptions/first", "news/Subscriptions/second", false)]
    [Arguments("news/Subscriptions/first", "NEWS/Subscriptions/second/$DeadLetterQueue", false)]
    [Arguments("news/Subscriptions/first", "orders", true)]
    [Arguments("orders/$DeadLetterQueue", "orders", false)]
    [Arguments("orders", "orders2", true)]
    public async Task Queue_or_topic_decides_whether_an_entity_is_another_one(string first, string next, bool isOther)
    {
        _groups.OnCoordinatorLink(_session);
        var group = _groups.Find(_session)!;
        await Assert.That(group.IsOther(new FakeMessageEntity(next))).IsFalse();

        _groups.OnEntityLink(_session, new FakeMessageEntity(first));

        await Assert.That(group.IsOther(new FakeMessageEntity(next))).IsEqualTo(isOther);
    }

    [Test]
    public async Task Ended_session_is_forgotten()
    {
        AddSessions(_groups);

        // The runtime removes an entry some time after it has collected the key, so collect until it has.
        while (_groups.Count > 0)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        await Assert.That(_groups.Count).IsEqualTo(0);
    }

    // In a method of its own, so that no local variable of the test keeps the sessions.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void AddSessions(TransferGroups groups)
    {
        groups.OnCoordinatorLink(new object());
        groups.OnEntityLink(new object(), new FakeMessageEntity("a"));
    }
}
