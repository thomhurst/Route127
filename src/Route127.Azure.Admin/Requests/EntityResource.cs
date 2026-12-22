using System.Buffers;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>One queue or topic, at <c>/{name}</c>. The path does not say which of the two it is.</summary>
internal sealed class EntityResource : IAdminResource
{
    private delegate void EntryWriter<T>(
        IBufferWriter<byte> output, AdminRequest request, T entity, in EntityRuntimeInfo runtime, EntryForm form);

    public AdminHttpResponse? Handle(AdminCall call) => IsEntityPath(call.Path)
        ? call.Method switch
        {
            "GET" => Get(call),
            "PUT" => Put(call),
            "DELETE" => Delete(call),
            _ => null,
        }
        : null;

    /// <summary>Returns the counts and times of an entity, or those of a new one when somebody has just deleted it.</summary>
    public static EntityRuntimeInfo GetRuntimeInfo(AdminCall call, string name) =>
        call.Namespaces.GetRuntimeInfo(name)
        ?? default(EntityRuntimeInfo) with { CreatedAt = call.Now, UpdatedAt = call.Now };

    /// <summary>
    /// Whether a path can only be a queue or topic. It cannot when it names a node such as <c>$Resources</c>, a subqueue, or a
    /// subscription.
    /// </summary>
    private static bool IsEntityPath(string path)
    {
        foreach (var range in path.AsSpan().Split('/'))
        {
            var segment = path.AsSpan()[range];
            if (segment.StartsWith('$')
                || (range.Start.Value > 0 && segment.Equals("Subscriptions", StringComparison.OrdinalIgnoreCase)))
            {
                return false;
            }
        }

        return true;
    }

    private static AdminHttpResponse Get(AdminCall call) =>
        call.Namespaces.GetQueue(call.Path) is { } queue ? Entry(call, 200, queue, EntityXml.WriteEntry, EntryForm.Get)
        : call.Namespaces.GetTopic(call.Path) is { } topic ? Entry(call, 200, topic, EntityXml.WriteEntry, EntryForm.Get)
        : call.MissingEntity();

    private static AdminHttpResponse Put(AdminCall call)
    {
        var description = EntityXml.ReadEntry(call.Body, call.Path, call.Request.ApiVersion);

        return !description.IsSuccess ? call.Refused(description.Error)
            : description.Value is QueueDescription queue
                ? Save(call, "queues", queue, call.Namespaces.CreateQueue, call.Namespaces.UpdateQueue, EntityXml.WriteEntry)
                : Save(
                    call, "topics", (TopicDescription)description.Value, call.Namespaces.CreateTopic, call.Namespaces.UpdateTopic,
                    EntityXml.WriteEntry);
    }

    private static AdminHttpResponse Save<T>(
        AdminCall call, string collection, T description, Func<T, BrokerResult<T>> create, Func<T, BrokerResult<T>> update,
        EntryWriter<T> write)
        where T : EntityDescription
    {
        if (call.Path.Length == 0)
        {
            // The service names a path in the Azure Resource Manager here, which Route127 does not have.
            return call.Error(401, $"Generic: Provided resource identifier '/{collection}/' is invalid. ");
        }

        // An update tells the client the time before it, as the service does.
        var before = call.IsUpdate ? call.Namespaces.GetRuntimeInfo(call.Path)?.UpdatedAt : null;
        var result = call.IsUpdate ? update(description) : create(description);
        if (!result.IsSuccess)
        {
            return call.Refused(result.Error);
        }

        return call.IsUpdate
            ? Entry(call, 200, result.Value, write, EntryForm.Update, before)
            : Entry(call, 201, result.Value, write, EntryForm.Create);
    }

    private static AdminHttpResponse Delete(AdminCall call)
    {
        var updatedAt = call.Namespaces.GetRuntimeInfo(call.Path)?.UpdatedAt;
        var error = call.Namespaces.DeleteQueue(call.Path);
        if (error.Code == BrokerErrorCode.EntityNotFound)
        {
            error = call.Namespaces.DeleteTopic(call.Path);
        }

        return error.IsSuccess ? AdminCall.Deleted(updatedAt)
            : error.Code == BrokerErrorCode.EntityNotFound ? call.NothingToDelete()
            : call.Refused(error);
    }

    private static AdminHttpResponse Entry<T>(
        AdminCall call, int statusCode, T entity, EntryWriter<T> write, EntryForm form, DateTimeOffset? updatedAt = null)
        where T : EntityDescription
    {
        var runtime = GetRuntimeInfo(call, entity.Name);

        return call.Entry(
            statusCode, form == EntryForm.Get ? runtime.UpdatedAt : updatedAt,
            output => write(output, call.Request, entity, runtime, form));
    }
}
