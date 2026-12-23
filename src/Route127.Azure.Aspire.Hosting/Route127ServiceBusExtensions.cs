// Adapted from microsoft/aspire at 5c94a6324b8e4ad95af4397cbd16994715a9ece7
//   src/Aspire.Hosting.Azure.ServiceBus/AzureServiceBusExtensions.cs (RunAsEmulator)
// Copyright (c) .NET Foundation and Contributors. Licensed under the MIT License.
using System.Text.Json.Nodes;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Azure;
using Route127.Azure;

namespace Aspire.Hosting;

/// <summary>Runs Azure Service Bus resources on Route127.Azure, an in-memory emulator.</summary>
public static class Route127ServiceBusExtensions
{
    // The names in Aspire's own integration, whose resource builds its connection string from the first one.
    private const string AmqpEndpointName = "emulator";
    private const string HttpEndpointName = "emulatorhealth";

    /// <summary>
    /// Runs this resource in a container with Route127.Azure, instead of in Azure. It replaces <c>RunAsEmulator</c>, and starts no
    /// SQL Server. It has no effect when the application is published, so the resource is then in Azure.
    /// </summary>
    /// <param name="builder">The Azure Service Bus resource.</param>
    /// <param name="configureContainer">Changes the container, for example its image or its configuration file.</param>
    /// <returns>The same builder.</returns>
    /// <exception cref="InvalidOperationException">The resource already runs in an emulator.</exception>
    public static IResourceBuilder<AzureServiceBusResource> RunAsRoute127(
        this IResourceBuilder<AzureServiceBusResource> builder,
        Action<IResourceBuilder<Route127ServiceBusEmulatorResource>>? configureContainer = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (builder.Resource.IsEmulator)
        {
            throw new InvalidOperationException($"The Azure Service Bus resource '{builder.Resource.Name}' already runs in an emulator.");
        }

        var application = builder.ApplicationBuilder;
        if (application.ExecutionContext.IsPublishMode)
        {
            return builder;
        }

        builder
            .WithAnnotation(new EmulatorResourceAnnotation())
            .WithAnnotation(new ContainerImageAnnotation
            {
                Registry = ServerImage.Registry,
                Image = ServerImage.Repository,
                Tag = ServerImage.Tag,
            })
            .WithEndpoint(name: AmqpEndpointName, targetPort: ServerImage.AmqpPort)
            .WithHttpEndpoint(name: HttpEndpointName, targetPort: ServerImage.HttpPort)
            .WithEndpoint(HttpEndpointName, endpoint => endpoint.ExcludeReferenceEndpoint = true)
            .WithUrlForEndpoint(HttpEndpointName, url => url.DisplayLocation = UrlDisplayLocation.DetailsOnly)
            .WithHttpHealthCheck("/health", endpointName: HttpEndpointName);

        var container = application.CreateResourceBuilder(new Route127ServiceBusEmulatorResource(builder.Resource));
        configureContainer?.Invoke(container);

        // Entities can be added until the application starts, so nothing reads them before that.
        application.Eventing.Subscribe<BeforeStartEvent>((_, _) =>
        {
            EmulatorConfiguration.Validate(builder.Resource, application.Resources);

            return Task.CompletedTask;
        });
        container.WithContainerFiles(
            ServerImage.ConfigDirectory,
            (_, _) => Task.FromResult<IEnumerable<ContainerFileSystemItem>>(
                [EmulatorConfiguration.CreateFile(builder.Resource, application.Resources)]));

        return builder;
    }

    /// <summary>
    /// Uses the entities of a <c>Config.json</c> for Microsoft's emulator. The application does not start when it also declares
    /// entities of this resource in code.
    /// </summary>
    /// <param name="builder">The container.</param>
    /// <param name="path">The path of the file. A relative path starts at the directory of the AppHost.</param>
    /// <returns>The same builder.</returns>
    /// <exception cref="FileNotFoundException">The file does not exist.</exception>
    public static IResourceBuilder<Route127ServiceBusEmulatorResource> WithConfigurationFile(
        this IResourceBuilder<Route127ServiceBusEmulatorResource> builder, string path)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrEmpty(path);

        var fullPath = Path.GetFullPath(path, builder.ApplicationBuilder.AppHostDirectory);
        if (!File.Exists(fullPath))
        {
            throw new FileNotFoundException($"The configuration file '{fullPath}' does not exist.", fullPath);
        }

        return builder.WithAnnotation(new ConfigurationFileAnnotation(fullPath), ResourceAnnotationMutationBehavior.Replace);
    }

    /// <summary>
    /// Changes the <c>Config.json</c> that is created from the entities in code, for what Aspire cannot declare, such as a rule
    /// with a SQL filter. It cannot be used with <see cref="WithConfigurationFile"/>.
    /// </summary>
    /// <param name="builder">The container.</param>
    /// <param name="configure">
    /// Changes the document. It runs when the application starts, to check the names of the entities, and again when the container
    /// is created. Each time it gets a new document.
    /// </param>
    /// <returns>The same builder.</returns>
    public static IResourceBuilder<Route127ServiceBusEmulatorResource> WithConfiguration(
        this IResourceBuilder<Route127ServiceBusEmulatorResource> builder, Action<JsonNode> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        return builder.WithAnnotation(new ConfigurationAnnotation(configure));
    }

    /// <summary>
    /// Returns the connection string for <c>ServiceBusAdministrationClient</c>, which the emulator serves on another port than
    /// messages. In Azure, both clients use the same one.
    /// </summary>
    /// <param name="builder">The Azure Service Bus resource, after <see cref="RunAsRoute127"/>.</param>
    /// <returns>An expression, for example for <c>WithEnvironment</c>.</returns>
    public static ReferenceExpression GetAdministrationConnectionString(this IResourceBuilder<AzureServiceBusResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (!builder.Resource.IsEmulator)
        {
            return builder.Resource.ConnectionStringExpression;
        }

        var address = builder.GetEndpoint(HttpEndpointName).Property(EndpointProperty.HostAndPort);

        return ReferenceExpression.Create(
            $"Endpoint=sb://{address};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
    }
}
