using System.Formats.Tar;
using System.IO.Compression;
using System.Text.Json;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>The size of an image's layers.</summary>
/// <param name="CompressedIsEstimate">
/// True when Docker stores the layers uncompressed. The compressed size is then what gzip makes of them, and a registry
/// can report a slightly different number.
/// </param>
internal sealed record ImageSize(long CompressedBytes, long UncompressedBytes, bool CompressedIsEstimate)
{
    /// <summary>
    /// Measures a local image from the archive that <c>docker save</c> writes. <c>docker image inspect</c> is not used,
    /// because its size is compressed or uncompressed depending on how Docker stores images.
    /// </summary>
    public static async Task<ImageSize> MeasureAsync(string image, CancellationToken cancellationToken)
    {
        var archive = Path.Combine(Path.GetTempPath(), $"{Docker.NewName("image")}.tar");
        try
        {
            await Docker.RunAsync(["save", "--output", archive, image], cancellationToken);
            return Measure(archive);
        }
        finally
        {
            File.Delete(archive);
        }
    }

    internal static ImageSize Measure(string archive)
    {
        var layers = ReadLayerNames(archive);
        long compressed = 0;
        long uncompressed = 0;
        var isEstimate = false;

        // An image can use the same layer twice. The manifest lists it twice, but a registry stores and sends it once.
        var remaining = layers.ToHashSet();
        using var reader = new TarReader(File.OpenRead(archive));
        Span<byte> magic = stackalloc byte[4];
        while (reader.GetNextEntry() is { } entry)
        {
            if (!remaining.Remove(entry.Name) || entry.DataStream is not { } data)
            {
                continue;
            }

            var start = data.Position;
            data.ReadAtLeast(magic, magic.Length, throwOnEndOfStream: false);
            data.Position = start;

            if (magic is [0x1f, 0x8b, ..])
            {
                compressed += entry.Length;
                using var gzip = new GZipStream(data, CompressionMode.Decompress, leaveOpen: true);
                uncompressed += CountBytes(gzip);
            }
            else if (magic is [0x28, 0xb5, 0x2f, 0xfd])
            {
                compressed += entry.Length;
                using var zstandard = new ZstandardStream(data, CompressionMode.Decompress, leaveOpen: true);
                uncompressed += CountBytes(zstandard);
            }
            else
            {
                isEstimate = true;
                uncompressed += entry.Length;
                compressed += CountGzippedBytes(data);
            }
        }

        return remaining.Count == 0
            ? new ImageSize(compressed, uncompressed, isEstimate)
            : throw new InvalidDataException($"The image archive lacks {remaining.Count} of its layers.");
    }

    private static string[] ReadLayerNames(string archive)
    {
        using var reader = new TarReader(File.OpenRead(archive));
        while (reader.GetNextEntry() is { } entry)
        {
            if (entry.Name == "manifest.json")
            {
                using var manifest = JsonDocument.Parse(entry.DataStream!);
                return [.. manifest.RootElement[0].GetProperty("Layers").EnumerateArray().Select(layer => layer.GetString()!)];
            }
        }

        throw new InvalidDataException("The image archive has no manifest.json.");
    }

    private static long CountBytes(Stream stream)
    {
        using var counter = new CountingStream();
        stream.CopyTo(counter);
        return counter.Written;
    }

    private static long CountGzippedBytes(Stream stream)
    {
        using var counter = new CountingStream();
        using (var gzip = new GZipStream(counter, CompressionLevel.Optimal, leaveOpen: true))
        {
            stream.CopyTo(gzip);
        }

        return counter.Written;
    }

    /// <summary>Counts what is written to it and keeps nothing.</summary>
    private sealed class CountingStream : Stream
    {
        public long Written { get; private set; }

        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => Written;

        public override long Position { get => Written; set => throw new NotSupportedException(); }

        public override void Write(byte[] buffer, int offset, int count) => Written += count;

        public override void Write(ReadOnlySpan<byte> buffer) => Written += buffer.Length;

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();
    }
}
