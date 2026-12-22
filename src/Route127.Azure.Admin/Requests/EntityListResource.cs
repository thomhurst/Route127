using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>The lists at <c>/$Resources/queues</c> and <c>/$Resources/topics</c>.</summary>
internal sealed class EntityListResource : IAdminResource
{
    public AdminHttpResponse? Handle(AdminCall call)
    {
        if (call.Method != "GET")
        {
            return null;
        }

        if (call.HasPath("$Resources/queues"))
        {
            return call.Page(
                (skip, top) => WithRuntime(call, call.Namespaces.ListQueues(skip, top)),
                (output, page, queues) => EntityXml.WriteFeed(output, call.Request, page, queues));
        }

        return call.HasPath("$Resources/topics")
            ? call.Page(
                (skip, top) => WithRuntime(call, call.Namespaces.ListTopics(skip, top)),
                (output, page, topics) => EntityXml.WriteFeed(output, call.Request, page, topics))
            : null;
    }

    /// <summary>
    /// Adds the counts and times. An entity that was deleted after the list was read stays: clients take a page that is not
    /// full for the last one.
    /// </summary>
    private static IReadOnlyList<(T Description, EntityRuntimeInfo Runtime)> WithRuntime<T>(AdminCall call, IReadOnlyList<T> entities)
        where T : EntityDescription =>
        [.. entities.Select(entity => (entity, EntityResource.GetRuntimeInfo(call, entity.Name)))];
}
