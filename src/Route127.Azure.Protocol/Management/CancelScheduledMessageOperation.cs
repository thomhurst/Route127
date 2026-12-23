namespace Route127.Azure.Protocol.Management;

/// <summary>Removes scheduled messages before they become active.</summary>
internal sealed class CancelScheduledMessageOperation : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:cancel-scheduled-message";

    /// <inheritdoc/>
    public bool IsTransactional => true;

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Cancel(in request));

    private static ManagementResult Cancel(scoped in ManagementRequest request) =>
        request.Body.TryReadLongs(
            "sequence-numbers"u8, ReceiveBySequenceNumberOperation.MaxSequenceNumbers, out var sequenceNumbers, out var error)
            ? request.Entity.CancelScheduled(sequenceNumbers, request.Transaction)
            : error;
}
