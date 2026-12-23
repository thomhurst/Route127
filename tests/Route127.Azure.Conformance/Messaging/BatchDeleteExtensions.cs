using System.Runtime.CompilerServices;
using Azure.Messaging.ServiceBus;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>
/// The methods of the .NET SDK that delete messages. No published version has them as public methods, but 7.21.0 contains them.
/// Remove this class when the SDK is updated to 7.22.0, which returns an object with the count.
/// </summary>
/// <remarks>https://github.com/Azure/azure-sdk-for-net/blob/main/sdk/servicebus/Azure.Messaging.ServiceBus/CHANGELOG.md</remarks>
internal static class BatchDeleteExtensions
{
    private const string TransportReceiver = "Azure.Messaging.ServiceBus.Core.TransportReceiver, Azure.Messaging.ServiceBus";

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DeleteMessagesAsync")]
    public static extern Task<int> DeleteBatchAsync(
        this ServiceBusReceiver receiver, int messageCount, DateTimeOffset? beforeEnqueueTime, CancellationToken cancellationToken);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "PurgeMessagesAsync")]
    public static extern Task<int> PurgeAsync(
        this ServiceBusReceiver receiver, DateTimeOffset? beforeEnqueueTime, CancellationToken cancellationToken);

    /// <summary>Sends a request that the receiver would refuse itself, because the count is above the limit.</summary>
    public static Task<int> DeleteBatchUncheckedAsync(
        this ServiceBusReceiver receiver, int messageCount, DateTimeOffset beforeEnqueueTime, CancellationToken cancellationToken) =>
        DeleteBatchAsync(GetInnerReceiver(receiver), messageCount, beforeEnqueueTime, cancellationToken);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_InnerReceiver")]
    [return: UnsafeAccessorType(TransportReceiver)]
    private static extern object GetInnerReceiver(ServiceBusReceiver receiver);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DeleteMessagesAsync")]
    private static extern Task<int> DeleteBatchAsync(
        [UnsafeAccessorType(TransportReceiver)] object receiver, int messageCount, DateTimeOffset beforeEnqueueTime,
        CancellationToken cancellationToken);
}
