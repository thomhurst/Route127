namespace Route127.Tests.Shared.Fuzzing;

/// <summary>
/// Random numbers that depend only on the seed (SplitMix64). <see cref="Random"/> does not promise the same numbers in
/// every version of .NET.
/// </summary>
internal sealed class FuzzRandom(ulong seed)
{
    private ulong _state = seed;

    /// <summary>Returns the numbers for one mutation, so that it can be repeated without those before it.</summary>
    public static FuzzRandom ForMutation(ulong seed, int number) =>
        new(new FuzzRandom(seed).NextUInt64() ^ new FuzzRandom((ulong)number).NextUInt64());

    public ulong NextUInt64()
    {
        var value = _state += 0x9e3779b97f4a7c15;
        value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9;
        value = (value ^ (value >> 27)) * 0x94d049bb133111eb;
        return value ^ (value >> 31);
    }

    /// <summary>Returns a number from zero up to, but not including, <paramref name="limit"/>.</summary>
    public int Next(int limit)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        return (int)(NextUInt64() % (ulong)limit);
    }
}
