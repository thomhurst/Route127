namespace Route127.Amqp.Server;

/// <summary>An end, close or detach frame with an error in it.</summary>
/// <param name="descriptor">Which of the frames to write.</param>
/// <param name="error">The error, or null for a normal end.</param>
/// <param name="handle">The handle, for a detach.</param>
internal readonly struct ErrorFrame(ulong descriptor, AmqpErrorInfo? error, uint handle = 0) : IAmqpPerformative
{
    /// <summary>The same frame without the text for people, for a client whose maximum frame size is too small for it.</summary>
    public ErrorFrame WithoutDescription() =>
        new(descriptor, error is { } value ? value with { Description = null } : null, handle);

    public void WriteTo(ref AmqpWriter writer)
    {
        var isDetach = descriptor == AmqpDescriptor.Detach;
        writer.WriteDescriptor(descriptor);
        var list = writer.BeginList();
        if (isDetach)
        {
            writer.WriteUInt32(handle);
            writer.WriteBoolean(true);
        }

        if (error is { } value)
        {
            AmqpError.Write(ref writer, value.Condition, value.Description);
        }
        else
        {
            writer.WriteNull();
        }

        writer.EndList(list, isDetach ? 3 : 1);
    }
}
