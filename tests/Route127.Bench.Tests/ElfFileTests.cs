using System.Buffers.Binary;
using Route127.Bench.Footprint;

namespace Route127.Bench.Tests;

public class ElfFileTests
{
    [Test]
    [Arguments(3u, true)]
    [Arguments(2u, false)]
    public async Task A_symbol_table_means_that_the_file_is_not_stripped(uint sectionType, bool expected)
    {
        var file = new byte[64 + 64];
        new byte[] { 0x7f, (byte)'E', (byte)'L', (byte)'F', 2, 1 }.CopyTo(file, 0);
        BinaryPrimitives.WriteUInt64LittleEndian(file.AsSpan(0x28), 64);
        BinaryPrimitives.WriteUInt16LittleEndian(file.AsSpan(0x3a), 64);
        BinaryPrimitives.WriteUInt16LittleEndian(file.AsSpan(0x3c), 1);
        BinaryPrimitives.WriteUInt32LittleEndian(file.AsSpan(64 + 4), sectionType);

        await Assert.That(ElfFile.IsStripped(file)).IsEqualTo(expected);
    }

    [Test]
    public async Task A_script_is_not_an_executable_file()
    {
        await Assert.That(ElfFile.IsStripped(new byte[100])).IsNull();
    }
}
