using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class SegmentListTests
{
    [Test]
    public async Task Order_is_kept_when_segments_leave_from_any_position()
    {
        // The seed makes a failure repeatable.
        var random = new Random(11);
        var list = new SegmentList();
        var expected = new List<long>();
        var next = 0L;

        for (var step = 0; step < 5_000; step++)
        {
            // Grows for a while, then shrinks, so that the buffer wraps and resizes in both directions.
            var grows = step / 250 % 2 == 0;
            if (expected.Count == 0 || random.Next(4) < (grows ? 3 : 1))
            {
                list.Add(new MessageSegment { FirstNumber = next });
                expected.Add(next++);
            }
            else
            {
                var position = random.Next(3) switch
                {
                    0 => 0,
                    1 => expected.Count - 1,
                    _ => random.Next(expected.Count),
                };
                list.RemoveAt(position);
                expected.RemoveAt(position);
            }

            await Assert.That(Numbers(list).SequenceEqual(expected)).IsTrue();
        }
    }

    [Test]
    public async Task Capacity_shrinks_after_a_peak()
    {
        var list = new SegmentList();
        var idle = list.Capacity;
        for (var number = 0; number < 1000; number++)
        {
            list.Add(new MessageSegment { FirstNumber = number });
        }

        await Assert.That(list.Capacity).IsGreaterThanOrEqualTo(1000);

        while (list.Count > 10)
        {
            list.RemoveAt(0);
        }

        await Assert.That(list.Capacity).IsLessThanOrEqualTo(40);
        await Assert.That(Numbers(list)).IsEquivalentTo(DeliveryExtensions.Range(990, 999), CollectionOrdering.Matching);

        while (list.Count > 0)
        {
            list.RemoveAt(0);
        }

        await Assert.That(list.Capacity).IsEqualTo(idle);
    }

    [Test]
    public async Task Position_outside_the_list_is_refused()
    {
        var list = new SegmentList();
        list.Add(new MessageSegment());

        await Assert.That(() => list[1]).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => list[-1]).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => list.RemoveAt(1)).Throws<ArgumentOutOfRangeException>();
    }

    private static long[] Numbers(SegmentList list)
    {
        var numbers = new long[list.Count];
        for (var i = 0; i < numbers.Length; i++)
        {
            numbers[i] = list[i].FirstNumber;
        }

        return numbers;
    }
}
