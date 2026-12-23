namespace Route127.Azure;

/// <summary>Explains why a file that a setting names cannot be read.</summary>
internal static class UnreadableFile
{
    /// <summary>Whether <see cref="GetReason"/> can explain an exception from opening or reading a file.</summary>
    public static bool IsReadError(Exception exception) => exception is IOException or UnauthorizedAccessException or ArgumentException;

    /// <summary>The reason, and what to do where that is known. One line, without the path.</summary>
    public static string GetReason(string path, Exception exception) => exception switch
    {
        // Its own error only says that access is denied.
        _ when Directory.Exists(path) =>
            "It is a directory. Docker creates one when the file to mount does not exist on the host, so check that path.",
        FileNotFoundException or DirectoryNotFoundException => "The file does not exist.",
        UnauthorizedAccessException => "The user that runs the server is not allowed to read it.",
        // For example, it has a null character.
        ArgumentException => "The path is not valid.",
        _ => exception.Message.ReplaceLineEndings(" "),
    };
}
