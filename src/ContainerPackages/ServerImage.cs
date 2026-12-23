using System.Reflection;

namespace Route127.Azure;

/// <summary>The Docker image that belongs to this package.</summary>
internal static class ServerImage
{
    public const string Registry = "ghcr.io";
    public const string Repository = "thomhurst/route127-azure";
    public const string ConfigDirectory = "/ServiceBus_Emulator/ConfigFiles";
    public const string ConfigFileName = "Config.json";
    public const int AmqpPort = 5672;
    public const int HttpPort = 5300;

    /// <summary>The version of the package. A release gives the image and the packages the same one.</summary>
    public static string Tag { get; } = typeof(ServerImage).Assembly
        .GetCustomAttribute<AssemblyInformationalVersionAttribute>()!
        // The commit follows the plus sign.
        .InformationalVersion.Split('+')[0];
}
