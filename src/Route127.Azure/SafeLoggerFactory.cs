using Microsoft.Extensions.Logging;
using Route127.Logging;

namespace Route127.Azure;

/// <summary>
/// Creates loggers that drop the exceptions of the host's loggers, so that no part of a server has to expect them. For example, a
/// send must not fail after its message is stored, because the client would send it again.
/// </summary>
/// <param name="inner">The factory of the host. Its owner disposes it.</param>
internal sealed class SafeLoggerFactory(ILoggerFactory inner) : ILoggerFactory
{
    public ILogger CreateLogger(string categoryName) => new SafeLogger(inner.CreateLogger(categoryName));

    public void AddProvider(ILoggerProvider provider) => inner.AddProvider(provider);

    public void Dispose()
    {
    }
}
