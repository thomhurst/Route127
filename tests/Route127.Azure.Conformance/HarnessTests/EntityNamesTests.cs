using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

public sealed class EntityNamesTests
{
    [Test]
    public async Task Names_have_the_documented_form_and_fit_the_limit()
    {
        var longest = new Topology(new string('A', 36)) { Queues = [new("source"), new("target")], Topics = [new("topic")] };

        var names = EntityNames.Assign(longest);

        await Assert.That(names.Keys).IsEquivalentTo(["source", "target", "topic"]);
        await Assert.That(names.Values.Distinct().Count()).IsEqualTo(3);
        foreach (var name in names.Values)
        {
            await Assert.That(name).Matches("^r127-a{36}-[0-9a-f]{8}$");
            await Assert.That(name.Length).IsEqualTo(EntityNames.MaxLength);
        }
    }

    [Test]
    [Arguments("")]
    [Arguments("under_score")]
    [Arguments("1234567890123456789012345678901234567")]
    public async Task A_topology_name_that_gives_an_invalid_entity_name_is_refused(string name) =>
        await Assert.That(() => EntityNames.Assign(new Topology(name))).Throws<ArgumentException>();

    [Test]
    public async Task Two_entities_with_one_local_name_are_refused() =>
        await Assert.That(() => EntityNames.Assign(new Topology("twice") { Queues = [new("same")], Topics = [new("same")] }))
            .Throws<ArgumentException>()
            .WithMessageContaining("'same'");
}
