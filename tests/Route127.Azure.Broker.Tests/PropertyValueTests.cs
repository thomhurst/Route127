namespace Route127.Azure.Broker.Tests;

public class PropertyValueTests
{
    [Test]
    public async Task Default_is_null()
    {
        await Assert.That(default(PropertyValue).Kind).IsEqualTo(PropertyValueKind.Null);
    }

    [Test]
    public async Task Numbers_and_times_are_stored_in_Bits()
    {
        var time = new DateTimeOffset(2026, 1, 2, 5, 4, 5, TimeSpan.FromHours(2));

        await Assert.That(PropertyValue.FromBoolean(true).Bits).IsEqualTo(1);
        await Assert.That(PropertyValue.FromInt32(-5).Bits).IsEqualTo(-5);
        await Assert.That(PropertyValue.FromInt64(long.MinValue).Bits).IsEqualTo(long.MinValue);
        await Assert.That(BitConverter.Int64BitsToDouble(PropertyValue.FromDouble(-1.5).Bits)).IsEqualTo(-1.5);
        await Assert.That(PropertyValue.FromDateTime(time).Bits).IsEqualTo(new DateTime(2026, 1, 2, 3, 4, 5).Ticks);
        await Assert.That(PropertyValue.FromTimeSpan(TimeSpan.FromSeconds(1)).Bits).IsEqualTo(TimeSpan.TicksPerSecond);
    }

    [Test]
    public async Task Other_values_are_stored_in_Reference()
    {
        byte[] bytes = [1, 2];

        await Assert.That(PropertyValue.FromString("a").Reference).IsEqualTo("a");
        await Assert.That(PropertyValue.FromUri(new Uri("http://Example.com/A")).Reference).IsEqualTo("http://Example.com/A");
        await Assert.That(PropertyValue.FromGuid(new Guid("0F8FAD5B-D9CB-469F-A165-70867728950E")).Reference)
            .IsEqualTo("0f8fad5b-d9cb-469f-a165-70867728950e");
        await Assert.That(PropertyValue.FromBinary(bytes).Reference).IsSameReferenceAs(bytes);
        await Assert.That(PropertyValue.FromEncoded(bytes).Reference).IsSameReferenceAs(bytes);
    }

    [Test]
    public async Task Int32_and_Int64_with_the_same_number_stay_different()
    {
        await Assert.That(PropertyValue.FromInt32(1)).IsNotEqualTo(PropertyValue.FromInt64(1));
    }
}
