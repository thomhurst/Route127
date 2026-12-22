using System.Diagnostics.CodeAnalysis;
using System.Globalization;

namespace Route127.Azure.Server;

/// <summary>The ports inside the container. They match Microsoft's emulator.</summary>
internal static class EmulatorPorts
{
    public const string HttpPortVariable = "EMULATOR_HTTP_PORT";
    public const int Amqp = 5672;
    public const int DefaultHttp = 5300;

    /// <summary>Reads the value of <see cref="HttpPortVariable"/>. Docker Compose can pass an empty string for an unset variable.</summary>
    public static bool TryParseHttpPort(string? value, out int port, [NotNullWhen(false)] out string? error)
    {
        error = null;

        if (string.IsNullOrEmpty(value))
        {
            port = DefaultHttp;
            return true;
        }

        if (int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out port)
            && port is >= 1 and <= 65535 and not Amqp)
        {
            return true;
        }

        error = $"{HttpPortVariable} must be a port from 1 to 65535 other than {Amqp}, but it is '{value}'.";
        return false;
    }
}
