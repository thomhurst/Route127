namespace Route127.Azure.Broker.Tests;

public class ExpiryTimeTests
{
    private const long Start = 1_000_000_000;

    private static readonly TimeSpan Ceiling = TimeSpan.FromMinutes(10);

    [Test]
    [Arguments(null, 600)]
    [Arguments(599, 599)]
    [Arguments(600, 600)]
    [Arguments(601, 600)]
    [Arguments(0, 0)]
    public async Task Entity_value_is_a_default_and_a_ceiling(int? seconds, int expectedSeconds)
    {
        TimeSpan? timeToLive = seconds is { } value ? TimeSpan.FromSeconds(value) : null;

        await Assert.That(ExpiryTime.Calculate(timeToLive, Ceiling, Start))
            .IsEqualTo(Start + (expectedSeconds * TimeSpan.TicksPerSecond));
    }

    [Test]
    public async Task Largest_time_to_live_is_reduced_to_the_entity_value()
    {
        await Assert.That(ExpiryTime.Calculate(TimeSpan.MaxValue, Ceiling, Start)).IsEqualTo(Start + Ceiling.Ticks);
    }

    [Test]
    public async Task Largest_entity_value_leaves_the_message_value()
    {
        await Assert.That(ExpiryTime.Calculate(Ceiling, TimeSpan.MaxValue, Start)).IsEqualTo(Start + Ceiling.Ticks);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Message_never_expires_with_the_largest_values(bool hasTimeToLive)
    {
        TimeSpan? timeToLive = hasTimeToLive ? TimeSpan.MaxValue : null;

        await Assert.That(ExpiryTime.Calculate(timeToLive, TimeSpan.MaxValue, 0)).IsEqualTo(ExpiryTime.Never);
        await Assert.That(ExpiryTime.Calculate(timeToLive, TimeSpan.MaxValue, DateTimeOffset.MaxValue.UtcTicks))
            .IsEqualTo(ExpiryTime.Never);
    }

    [Test]
    public async Task Message_never_expires_when_the_sum_passes_the_last_date()
    {
        var last = DateTimeOffset.MaxValue.UtcTicks;
        var from = last - Ceiling.Ticks;

        await Assert.That(ExpiryTime.Calculate(null, Ceiling, from)).IsEqualTo(last);
        await Assert.That(ExpiryTime.Calculate(null, Ceiling, from + 1)).IsEqualTo(ExpiryTime.Never);
        await Assert.That(ExpiryTime.Calculate(Ceiling, TimeSpan.MaxValue, from + 1)).IsEqualTo(ExpiryTime.Never);
    }
}
