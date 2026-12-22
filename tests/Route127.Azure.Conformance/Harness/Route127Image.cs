using Docker.DotNet;
using DotNet.Testcontainers.Configurations;

namespace Route127.Azure.Conformance.Harness;

/// <summary>The image under test.</summary>
internal static class Route127Image
{
    public const string Variable = "ROUTE127_TEST_IMAGE";

    private const string Default = "route127-azure:local";

    public static string Name { get; } = Environment.GetEnvironmentVariable(Variable) is { Length: > 0 } name ? name : Default;

    /// <summary>Fails when Docker does not have the image. The tests never pull it, so they cannot test an old one by accident.</summary>
    public static async Task RequireAsync(string name, CancellationToken cancellationToken)
    {
        using var docker = CreateDockerClient();
        try
        {
            await docker.Images.InspectImageAsync(name, cancellationToken);
        }
        catch (DockerImageNotFoundException)
        {
            throw new InvalidOperationException(
                $"Docker has no image named '{name}'. Build it from the repository root with "
                + $"`docker build -f docker/Dockerfile -t {name} .`, or set {Variable} to an image that you have.");
        }
    }

    /// <summary>Creates a client for the Docker engine that Testcontainers uses.</summary>
    public static IDockerClient CreateDockerClient()
    {
        var endpoint = TestcontainersSettings.OS.DockerEndpointAuthConfig
            ?? throw new InvalidOperationException("The conformance tests need Docker, and it is not running or not configured.");

        return endpoint.GetDockerClientBuilder(Guid.NewGuid()).Build();
    }
}
