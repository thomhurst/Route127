namespace Route127.Azure;

/// <summary>
/// The configuration of a server cannot be used, so it did not start. The message has one line for each error.
/// </summary>
public class Route127ConfigurationException : Exception
{
    internal Route127ConfigurationException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
