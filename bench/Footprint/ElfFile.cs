using System.Buffers.Binary;

namespace Route127.Bench.Footprint;

internal static class ElfFile
{
    /// <summary>
    /// Says whether a 64-bit little-endian ELF file has no symbol table, which is what <c>strip</c> removes. Returns
    /// null for any other kind of file.
    /// </summary>
    /// <remarks>Offsets are from the ELF-64 object file format, sections "File header" and "Section header".</remarks>
    public static bool? IsStripped(ReadOnlySpan<byte> file)
    {
        const int symbolTable = 2;

        if (file.Length < 64 || file is not [0x7f, (byte)'E', (byte)'L', (byte)'F', 2, 1, ..])
        {
            return null;
        }

        var tableOffset = checked((int)BinaryPrimitives.ReadUInt64LittleEndian(file[0x28..]));
        int entrySize = BinaryPrimitives.ReadUInt16LittleEndian(file[0x3a..]);
        int entries = BinaryPrimitives.ReadUInt16LittleEndian(file[0x3c..]);
        for (var index = 0; index < entries; index++)
        {
            if (BinaryPrimitives.ReadUInt32LittleEndian(file[(tableOffset + (index * entrySize) + 4)..]) == symbolTable)
            {
                return false;
            }
        }

        return true;
    }
}
