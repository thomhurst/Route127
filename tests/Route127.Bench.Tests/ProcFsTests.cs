using Route127.Bench.Common;

namespace Route127.Bench.Tests;

public class ProcFsTests
{
    [Test]
    public async Task Reads_the_resident_memory()
    {
        await Assert.That(ProcFs.ParseRssBytes("Name:\troute127-azure\nVmHWM:\t   20000 kB\nVmRSS:\t   18000 kB\n")).IsEqualTo(18_000 * 1_024);
    }

    [Test]
    public async Task Reads_the_peaks()
    {
        await Assert.That(ProcFs.ParsePeakRssBytes("Name:\troute127-azure\nVmHWM:\t   20000 kB\nVmRSS:\t   18000 kB\n")).IsEqualTo(20_000 * 1_024);
        await Assert.That(ProcFs.ParseLimitHits("low 0\nhigh 0\nmax 12\noom 1\noom_kill 1\n")).IsEqualTo(12);
        await Assert.That(ProcFs.ParseLimitHits(null)).IsNull();
    }

    [Test]
    public async Task Reads_the_CPU_time_of_a_program_with_a_difficult_name()
    {
        const string stat = "1 (a) b (c) S 0 1 1 0 -1 4194560 1000 0 0 0 250 50 0 0 20 0 12 0 100 1000000 5000";

        await Assert.That(ProcFs.ParseCpuTime(stat)).IsEqualTo(TimeSpan.FromSeconds(3));
    }

    [Test]
    public async Task Reads_the_huge_page_mode_in_use()
    {
        await Assert.That(ProcFs.ParseSelectedOption("always [madvise] never")).IsEqualTo("madvise");
        await Assert.That(ProcFs.ParseSelectedOption(null)).IsNull();
    }

    [Test]
    public async Task Reads_the_CPU_model_on_both_architectures()
    {
        await Assert.That(ProcFs.ParseCpuModel("processor\t: 0\nmodel name\t: AMD EPYC 7763\nprocessor\t: 1\nmodel name\t: AMD EPYC 7763")).IsEqualTo("AMD EPYC 7763");
        await Assert.That(ProcFs.ParseCpuModel("processor\t: 0\nCPU implementer\t: 0x41\nCPU part\t: 0xd49")).IsEqualTo("arm64 implementer 0x41 part 0xd49");
    }
}
