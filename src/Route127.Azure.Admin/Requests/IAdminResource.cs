namespace Route127.Azure.Admin;

/// <summary>Handles the requests for one kind of path. To add one, list it in <see cref="AdminHandler"/>.</summary>
internal interface IAdminResource
{
    /// <summary>
    /// Handles a request. Returns null when the path belongs to another resource, or when the method is not one that the path
    /// has. Any thread can call it, several at once.
    /// </summary>
    AdminHttpResponse? Handle(AdminCall call);
}
