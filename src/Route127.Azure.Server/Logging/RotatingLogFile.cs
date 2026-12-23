using System.Text;

namespace Route127.Azure.Server.Logging;

/// <summary>
/// Appends log lines to a file. A full file gets a number in its name and a new one starts, and only the newest files are
/// kept. After a failed write, the next one opens the file again. Not thread-safe: a <see cref="LogQueue"/> writes to it.
/// </summary>
internal sealed class RotatingLogFile : TextWriter
{
    /// <summary>The name of the file that receives new lines. The one before it is <c>route127.1.log</c>.</summary>
    public const string FileName = "route127.log";

    /// <summary>An empty file. Its lock keeps other servers away from the directory.</summary>
    public const string LockFileName = "route127.lock";

    public const long DefaultMaxBytes = 10 * 1000 * 1000;
    public const int DefaultMaxFiles = 5;

    private static readonly UTF8Encoding Utf8 = new(encoderShouldEmitUTF8Identifier: false);

    private readonly string _directory;
    private readonly long _maxBytes;
    private readonly int _maxFiles;
    private readonly FileStream _lock;
    private StreamWriter? _writer;
    private long _length;

    /// <summary>Creates the directory when it is missing, and opens the file.</summary>
    /// <param name="directory">The directory of the files.</param>
    /// <param name="maxBytes">The most bytes in one file, at least 1. Only a single line that is longer can exceed it.</param>
    /// <param name="maxFiles">The most files, at least 2, with the one that receives new lines.</param>
    /// <exception cref="IOException">The directory or a file cannot be used, or another server uses the directory.</exception>
    /// <exception cref="UnauthorizedAccessException">The user is not allowed to write there.</exception>
    public RotatingLogFile(string directory, long maxBytes = DefaultMaxBytes, int maxFiles = DefaultMaxFiles)
    {
        // With less, starting the next file would not make room, and a write would never end.
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBytes, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxFiles, 2);

        _directory = directory;
        _maxBytes = maxBytes;
        _maxFiles = maxFiles;
        _lock = Lock();

        try
        {
            _writer = Open();
        }
        catch
        {
            _lock.Dispose();
            throw;
        }
    }

    public override Encoding Encoding => Utf8;

    /// <summary>Writes whole lines to the file, not to a buffer.</summary>
    public override void Write(char[] buffer, int index, int count)
    {
        var text = buffer.AsSpan(index, count);

        try
        {
            while (!text.IsEmpty)
            {
                _writer ??= Open();
                var (chars, bytes) = MeasureFittingLines(text);

                if (chars == 0)
                {
                    StartNextFile();
                    continue;
                }

                _writer.Write(text[..chars]);
                _writer.Flush();
                _length += bytes;
                text = text[chars..];
            }
        }
        catch
        {
            CloseFile();
            throw;
        }
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            CloseFile();
            _lock.Dispose();
        }

        base.Dispose(disposing);
    }

    private string PathOf(int number) =>
        Path.Combine(_directory, number == 0 ? FileName : $"route127.{number}.log");

    /// <summary>
    /// Locks the directory until the lock file closes, so that two containers with the same volume cannot rename each
    /// other's files. A lock on the log file would not be enough, because that file is closed while the next one starts.
    /// </summary>
    private FileStream Lock()
    {
        Directory.CreateDirectory(_directory);

        // FileShare.None also locks the file on Linux.
        return new FileStream(Path.Combine(_directory, LockFileName), new FileStreamOptions
        {
            Mode = FileMode.OpenOrCreate,
            Access = FileAccess.Write,
            Share = FileShare.None,
            BufferSize = 0,
        });
    }

    private StreamWriter Open()
    {
        Directory.CreateDirectory(_directory);

        var stream = new FileStream(PathOf(0), new FileStreamOptions
        {
            Mode = FileMode.Append,
            Access = FileAccess.Write,
            Share = FileShare.Read,
            BufferSize = 0,
        });
        _length = stream.Length;

        return new StreamWriter(stream, Utf8);
    }

    /// <summary>Closes the file without writing what a failed write left in the buffer.</summary>
    private void CloseFile()
    {
        var writer = _writer;
        _writer = null;
        writer?.BaseStream.Dispose();
    }

    private void StartNextFile()
    {
        CloseFile();

        for (var number = _maxFiles - 1; number > 0; number--)
        {
            if (File.Exists(PathOf(number - 1)))
            {
                File.Move(PathOf(number - 1), PathOf(number), overwrite: true);
            }
        }
    }

    /// <summary>Returns the size of the lines that fit in the file. An empty file takes at least one line.</summary>
    private (int Chars, long Bytes) MeasureFittingLines(ReadOnlySpan<char> text)
    {
        var free = _maxBytes - _length;
        long all = Utf8.GetByteCount(text);
        if (all <= free)
        {
            return (text.Length, all);
        }

        var chars = 0;
        var bytes = 0L;
        while (chars < text.Length)
        {
            var rest = text[chars..];
            var end = rest.IndexOf('\n');
            var line = end < 0 ? rest : rest[..(end + 1)];
            var size = Utf8.GetByteCount(line);

            if (bytes + size > free && _length + bytes > 0)
            {
                break;
            }

            chars += line.Length;
            bytes += size;
        }

        return (chars, bytes);
    }
}
