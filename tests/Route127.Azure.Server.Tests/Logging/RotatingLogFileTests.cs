using Route127.Azure.Server.Logging;

namespace Route127.Azure.Server.Tests.Logging;

public sealed class RotatingLogFileTests : IDisposable
{
    private readonly DirectoryInfo _parent = Directory.CreateTempSubdirectory("route127-");

    private string LogDirectory => Path.Combine(_parent.FullName, "a", "logs");

    public void Dispose() => _parent.Delete(recursive: true);

    [Test]
    public async Task Creates_the_directory_and_writes_utf8_without_a_mark()
    {
        using (var file = new RotatingLogFile(LogDirectory))
        {
            Write(file, "caf\u00e9 \U0001F68C\n");
        }

        await Assert.That(File.ReadAllBytes(PathOf("route127.log"))).IsEquivalentTo("caf\u00e9 \U0001F68C\n"u8.ToArray());
    }

    [Test]
    public async Task Continues_the_file_of_an_earlier_start()
    {
        using (var file = new RotatingLogFile(LogDirectory, maxBytes: 8))
        {
            Write(file, "one\n");
        }

        using (var file = new RotatingLogFile(LogDirectory, maxBytes: 8))
        {
            Write(file, "two\n");
            Write(file, "new\n");
        }

        await Assert.That(Read("route127.1.log")).IsEqualTo("one\ntwo\n");
        await Assert.That(Read("route127.log")).IsEqualTo("new\n");
    }

    [Test]
    public async Task Keeps_only_the_newest_files()
    {
        using (var file = new RotatingLogFile(LogDirectory, maxBytes: 4, maxFiles: 3))
        {
            for (var i = 1; i <= 6; i++)
            {
                Write(file, $"  {i}\n");
            }
        }

        await Assert.That(Directory.GetFiles(LogDirectory, "*.log").Length).IsEqualTo(3);
        await Assert.That(Read("route127.2.log")).IsEqualTo("  4\n");
        await Assert.That(Read("route127.1.log")).IsEqualTo("  5\n");
        await Assert.That(Read("route127.log")).IsEqualTo("  6\n");
    }

    [Test]
    public async Task One_write_can_fill_several_files_and_never_splits_a_line()
    {
        using (var file = new RotatingLogFile(LogDirectory, maxBytes: 9))
        {
            // The limit is in bytes, and each of these letters takes two.
            Write(file, "\u00e9\u00e9\n\u00e9\n\u00e9\u00e9\u00e9\nlonger than a file\nz\n");
        }

        await Assert.That(Read("route127.3.log")).IsEqualTo("\u00e9\u00e9\n\u00e9\n");
        await Assert.That(Read("route127.2.log")).IsEqualTo("\u00e9\u00e9\u00e9\n");
        await Assert.That(Read("route127.1.log")).IsEqualTo("longer than a file\n");
        await Assert.That(Read("route127.log")).IsEqualTo("z\n");
    }

    [Test]
    public async Task Writes_again_after_a_failure()
    {
        using (var file = new RotatingLogFile(LogDirectory, maxBytes: 4, maxFiles: 2))
        {
            Write(file, "one\n");
            // A directory cannot be replaced by a file, so the next file cannot start.
            var obstacle = Directory.CreateDirectory(PathOf("route127.1.log"));
            await Assert.That(() => Write(file, "two\n")).Throws<IOException>();

            obstacle.Delete();
            Write(file, "new\n");
        }

        await Assert.That(Read("route127.1.log")).IsEqualTo("one\n");
        await Assert.That(Read("route127.log")).IsEqualTo("new\n");
    }

    [Test]
    public async Task A_second_server_cannot_use_the_same_file()
    {
        using var file = new RotatingLogFile(LogDirectory);

        await Assert.That(() => new RotatingLogFile(LogDirectory)).Throws<IOException>();
    }

    [Test]
    public async Task A_second_server_cannot_use_the_directory_while_the_next_file_starts()
    {
        using var file = new RotatingLogFile(LogDirectory, maxBytes: 4, maxFiles: 2);
        Write(file, "one\n");
        // The next file cannot start, so the log file stays closed, as it is for a moment between two files.
        var obstacle = Directory.CreateDirectory(PathOf("route127.1.log"));
        await Assert.That(() => Write(file, "two\n")).Throws<IOException>();
        obstacle.Delete();

        await Assert.That(() => new RotatingLogFile(LogDirectory)).Throws<IOException>();
    }

    [Test]
    public async Task Another_server_can_use_the_directory_after_the_first_one()
    {
        new RotatingLogFile(LogDirectory).Dispose();

        await Assert.That(() => new RotatingLogFile(LogDirectory).Dispose()).ThrowsNothing();
    }

    [Test]
    [Arguments(0L, 2)]
    [Arguments(1L, 1)]
    public async Task Rejects_limits_that_leave_no_room_for_a_line(long maxBytes, int maxFiles)
    {
        await Assert.That(() => new RotatingLogFile(LogDirectory, maxBytes, maxFiles)).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task The_smallest_limits_still_write_every_line()
    {
        using (var file = new RotatingLogFile(LogDirectory, maxBytes: 1, maxFiles: 2))
        {
            Write(file, "one\ntwo\nnew\n");
        }

        await Assert.That(Read("route127.1.log")).IsEqualTo("two\n");
        await Assert.That(Read("route127.log")).IsEqualTo("new\n");
    }

    private static void Write(RotatingLogFile file, string text) => file.Write(text.ToCharArray(), 0, text.Length);

    private string PathOf(string name) => Path.Combine(LogDirectory, name);

    private string Read(string name) => File.ReadAllText(PathOf(name));
}
