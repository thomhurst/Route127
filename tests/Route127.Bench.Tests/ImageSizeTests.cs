using System.Formats.Tar;
using System.IO.Compression;
using Route127.Bench.Footprint;

namespace Route127.Bench.Tests;

public class ImageSizeTests
{
    private static readonly byte[] Layer = [.. Enumerable.Range(0, 100_000).Select(index => (byte)(index % 7))];

    [Test]
    public async Task Counts_compressed_layers_as_they_are()
    {
        var gzip = Compress(stream => new GZipStream(stream, CompressionLevel.Fastest));
        var zstandard = Compress(stream => new ZstandardStream(stream, CompressionLevel.Fastest));

        var size = Measure(gzip, zstandard);

        await Assert.That(size).IsEqualTo(new ImageSize(gzip.Length + zstandard.Length, Layer.Length * 2, CompressedIsEstimate: false));
    }

    [Test]
    public async Task Compresses_layers_that_Docker_stores_uncompressed()
    {
        var size = Measure(Layer);

        await Assert.That(size.UncompressedBytes).IsEqualTo(Layer.Length);
        await Assert.That(size.CompressedBytes).IsLessThan(Layer.Length / 10);
        await Assert.That(size.CompressedIsEstimate).IsTrue();
    }

    private static byte[] Compress(Func<Stream, Stream> create)
    {
        using var result = new MemoryStream();
        using (var stream = create(result))
        {
            stream.Write(Layer);
        }

        return result.ToArray();
    }

    private static ImageSize Measure(params byte[][] layers)
    {
        var path = Path.GetTempFileName();
        try
        {
            using (var writer = new TarWriter(File.Create(path)))
            {
                // Docker writes the layers before the manifest.
                for (var index = 0; index < layers.Length; index++)
                {
                    Write(writer, $"blobs/sha256/{index}", layers[index]);
                }

                Write(writer, "blobs/sha256/not-a-layer", Layer);
                var names = string.Join(",", layers.Select((_, index) => $"\"blobs/sha256/{index}\""));
                Write(writer, "manifest.json", System.Text.Encoding.UTF8.GetBytes($$"""[{"Config":"c","Layers":[{{names}}]}]"""));
            }

            return ImageSize.Measure(path);
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static void Write(TarWriter writer, string name, byte[] content) =>
        writer.WriteEntry(new PaxTarEntry(TarEntryType.RegularFile, name) { DataStream = new MemoryStream(content) });
}
