using Aspire.Hosting.Azure;

namespace Aspire.Hosting.ApplicationModel;

/// <summary>
/// The container of an <see cref="AzureServiceBusResource"/> that runs on Route127.Azure. It exists only while it is configured,
/// and is not in the application model: what is set on it belongs to the Azure Service Bus resource.
/// </summary>
/// <param name="serviceBus">The Azure Service Bus resource.</param>
public class Route127ServiceBusEmulatorResource(AzureServiceBusResource serviceBus)
    : ContainerResource((serviceBus ?? throw new ArgumentNullException(nameof(serviceBus))).Name)
{
    /// <inheritdoc />
    public override ResourceAnnotationCollection Annotations => serviceBus.Annotations;
}
