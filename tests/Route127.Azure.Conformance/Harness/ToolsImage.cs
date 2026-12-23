using Docker.DotNet;
using Docker.DotNet.Models;

namespace Route127.Azure.Conformance.Harness;

/// <summary>A small image with a shell and tools, which the Route127 image does not have.</summary>
internal static class ToolsImage
{
    /// <summary>The digest is that of the index for all architectures.</summary>
    public const string Name = Repository + "@" + Digest;

    private const string Repository = "busybox";

    // Version 1.37.0. tests/interop/test.sh uses the same image.
    private const string Digest = "sha256:5b0da975d434fb4475a57a353c505122dffbe8b066b7414a3a4391e20bc41028";

    /// <summary>
    /// Pulls the image when Docker does not have it. This happens once, before the first test, so that no test needs the
    /// registry. A container with this image uses <c>PullPolicy.Never</c>.
    /// </summary>
    public static async Task FetchAsync(CancellationToken cancellationToken)
    {
        using var docker = Route127Image.CreateDockerClient();
        try
        {
            await docker.Images.InspectImageAsync(Name, cancellationToken);
        }
        catch (DockerImageNotFoundException)
        {
            try
            {
                await docker.Images.CreateImageAsync(
                    new() { FromImage = Repository, Tag = Digest }, authConfig: null, new Progress<JSONMessage>(), cancellationToken);
            }
            catch (DockerApiException exception)
            {
                throw new InvalidOperationException(
                    $"The conformance tests need the image '{Name}', and Docker could not pull it. Try `docker pull {Name}`.", exception);
            }
        }
    }
}
