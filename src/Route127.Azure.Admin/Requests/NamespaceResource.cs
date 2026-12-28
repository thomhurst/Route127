namespace Route127.Azure.Admin;

/// <summary>The properties of the namespace, at <c>/$namespaceinfo</c>.</summary>
internal sealed class NamespaceResource : IAdminResource
{
    public AdminHttpResponse? Handle(AdminCall call) =>
        call.Method == "GET" && call.HasPath("$namespaceinfo")
            ? call.Entry(
                200, updatedAt: null,
                output => NamespaceXml.WriteNamespaceInfo(output, call.Request, call.StartedAt, call.Now, call.Tier))
            : null;
}
