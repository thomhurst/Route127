using BenchmarkDotNet.Attributes;
using Route127.Amqp;

namespace Route127.Bench.Micro.Codec;

/// <summary>Finding the sections of a message. The scan skips the body, so its size makes no difference.</summary>
public class SectionScanBenchmarks
{
    private readonly byte[] _message = SampleMessage.Encode();

    [Benchmark]
    public int Scan() => SectionScanner.Scan(_message).Body.Offset;
}
