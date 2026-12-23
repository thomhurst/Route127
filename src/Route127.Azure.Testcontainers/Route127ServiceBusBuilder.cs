using System.Text;
using Docker.DotNet.Models;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Images;

namespace Route127.Azure.Testcontainers;

/// <summary>Configures a container with Route127.Azure, an in-memory emulator of Azure Service Bus.</summary>
public sealed class Route127ServiceBusBuilder
    : ContainerBuilder<Route127ServiceBusBuilder, Route127ServiceBusContainer, ContainerConfiguration>
{
    /// <summary>The port inside the container for AMQP.</summary>
    public const ushort AmqpPort = ServerImage.AmqpPort;

    /// <summary>The port inside the container for administration and <c>/health</c>.</summary>
    public const ushort HttpPort = ServerImage.HttpPort;

    /// <summary>Uses the image of the release with the same version as this package.</summary>
    public Route127ServiceBusBuilder()
        : this($"{ServerImage.Registry}/{ServerImage.Repository}:{ServerImage.Tag}")
    {
    }

    /// <summary>Uses another image.</summary>
    /// <param name="image">The full name of the image, with its tag or digest.</param>
    public Route127ServiceBusBuilder(string image)
        : this(new DockerImage(image))
    {
    }

    /// <summary>Uses another image.</summary>
    /// <param name="image">The image.</param>
    public Route127ServiceBusBuilder(IImage image)
        : this(new ContainerConfiguration()) =>
        DockerResourceConfiguration = Init().WithImage(image).DockerResourceConfiguration;

    private Route127ServiceBusBuilder(ContainerConfiguration configuration)
        : base(configuration) => DockerResourceConfiguration = configuration;

    /// <inheritdoc />
    protected override ContainerConfiguration DockerResourceConfiguration { get; }

    /// <summary>
    /// Creates the entities of a <c>Config.json</c> for Microsoft's emulator. Without this, the container has the entities of
    /// Microsoft's default file, such as <c>queue.1</c>.
    /// </summary>
    /// <param name="config">The path of a file, or JSON text, which starts with <c>{</c>.</param>
    /// <returns>A builder with this configuration.</returns>
    /// <exception cref="FileNotFoundException">The file does not exist.</exception>
    public Route127ServiceBusBuilder WithConfig(string config)
    {
        if (string.IsNullOrWhiteSpace(config))
        {
            throw new ArgumentException("Pass the path of a file, or JSON text.", nameof(config));
        }

        var content = config.TrimStart().StartsWith("{", StringComparison.Ordinal)
            ? Encoding.UTF8.GetBytes(config)
            : File.ReadAllBytes(config);

        // The default mode lets every user read the file. The server does not run as root.
        return WithResourceMapping(content, FilePath.Of($"{ServerImage.ConfigDirectory}/{ServerImage.ConfigFileName}"));
    }

    /// <inheritdoc />
    public override Route127ServiceBusContainer Build()
    {
        Validate();

        return new Route127ServiceBusContainer(DockerResourceConfiguration);
    }

    /// <inheritdoc />
    protected override Route127ServiceBusBuilder Init() => base.Init()
        .WithPortBinding(AmqpPort, assignRandomHostPort: true)
        .WithPortBinding(HttpPort, assignRandomHostPort: true)
        .WithWaitStrategy(Wait.ForUnixContainer()
            .UntilHttpRequestIsSucceeded(request => request.ForPort(HttpPort).ForPath("/health")));

    /// <inheritdoc />
    protected override Route127ServiceBusBuilder Clone(IResourceConfiguration<CreateContainerParameters> resourceConfiguration) =>
        Merge(DockerResourceConfiguration, new ContainerConfiguration(resourceConfiguration));

    /// <inheritdoc />
    protected override Route127ServiceBusBuilder Clone(IContainerConfiguration resourceConfiguration) =>
        Merge(DockerResourceConfiguration, new ContainerConfiguration(resourceConfiguration));

    /// <inheritdoc />
    protected override Route127ServiceBusBuilder Merge(ContainerConfiguration oldValue, ContainerConfiguration newValue) =>
        new(new ContainerConfiguration(oldValue, newValue));
}
