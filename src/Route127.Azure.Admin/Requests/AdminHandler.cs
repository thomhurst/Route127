using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Answers the requests of the management API. Knows nothing about the HTTP server.</summary>
/// <remarks>
/// Any thread can call it, several at once. It does not block, and it takes the locks of the broker for a moment, so do not
/// call it while holding one.
/// </remarks>
public sealed class AdminHandler
{
    /// <summary>The most bytes in the body of a request. The caller refuses a larger one with <see cref="RefuseLargeBody"/>.</summary>
    public const int MaxBodySize = 1024 * 1024;

    // The first resource that knows the path answers. Entities come last, because almost every path can be a name.
    private static readonly IAdminResource[] Resources =
    [
        new NamespaceResource(),
        new EntityListResource(),
        new SubscriptionResource(),
        new RuleResource(),
        new EntityResource(),
    ];

    private readonly INamespaceManager _namespaces;
    private readonly string _namespaceName;
    private readonly NamespaceTier _tier;
    private readonly TimeProvider _brokerClock;
    private readonly Func<Guid> _createId;
    private readonly DateTimeOffset _startedAt;

    /// <summary>Creates a handler. The namespace gets the current time as its creation time.</summary>
    /// <param name="namespaces">The entities.</param>
    /// <param name="namespaceName">The name of the namespace.</param>
    /// <param name="brokerClock">The clock for every time in a response.</param>
    /// <param name="createId">
    /// Creates the ids in errors and in the feed for a missing entity, or null for random ones. Any thread can call it.
    /// </param>
    /// <param name="tier">The tier that the namespace reports.</param>
    public AdminHandler(
        INamespaceManager namespaces, string namespaceName, TimeProvider brokerClock, Func<Guid>? createId = null,
        NamespaceTier tier = NamespaceTier.Standard)
    {
        ArgumentNullException.ThrowIfNull(namespaces);
        ArgumentNullException.ThrowIfNull(namespaceName);
        ArgumentNullException.ThrowIfNull(brokerClock);
        _namespaces = namespaces;
        _namespaceName = namespaceName;
        _tier = tier;
        _brokerClock = brokerClock;
        _createId = createId ?? Guid.NewGuid;
        _startedAt = brokerClock.GetUtcNow();
    }

    /// <summary>
    /// Answers a request. Whatever the client sent, the result is a response and not an exception. The caller logs
    /// <see cref="AdminHttpResponse.Exception"/>.
    /// </summary>
    public AdminHttpResponse Handle(AdminHttpRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var call = CreateCall(request, out var isValid);
        try
        {
            if (isValid && !IsReserved(call.Path))
            {
                foreach (var resource in Resources)
                {
                    if (resource.Handle(call) is { } response)
                    {
                        return response;
                    }
                }
            }

            return call.InvalidVerb();
        }
        catch (Exception exception)
        {
            return call.Failed(exception);
        }
    }

    /// <summary>Returns the answer to a request whose body is larger than <see cref="MaxBodySize"/>.</summary>
    /// <param name="request">The request, without its body.</param>
    public AdminHttpResponse RefuseLargeBody(AdminHttpRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        // Not 413, which the SDKs do not know. They report a 400 as an invalid argument.
        return CreateCall(request, out _).Error(400, $"SubCode=40000. Bad Request. The body is larger than {MaxBodySize} bytes. ");
    }

    /// <summary>Reads the target of a request. One that is not valid counts as <c>/</c>.</summary>
    private AdminCall CreateCall(AdminHttpRequest request, out bool isValid)
    {
        var target = AdminTarget.Parse(request.Target);
        isValid = target is not null;

        return new AdminCall(
            request,
            target ?? AdminTarget.Root,
            new AdminRequest
            {
                Scheme = request.Scheme,
                Host = request.Host,
                Target = target?.Display ?? "/",
                NamespaceName = _namespaceName,
                ApiVersion = target?.ApiVersion ?? AdminApiVersion.V2021_05,
            },
            _namespaces, _startedAt, _brokerClock.GetUtcNow(), _createId, _tier);
    }

    /// <summary>Whether a path belongs to the server itself, so that no entity can be managed under it.</summary>
    /// <remarks>
    /// Azure allows the name <c>health</c>, but Microsoft's emulator has its health check there. See docs/compatibility.md.
    /// </remarks>
    private static bool IsReserved(string path) =>
        path.Equals("health", StringComparison.OrdinalIgnoreCase)
        || path.Equals(".route127", StringComparison.OrdinalIgnoreCase)
        || path.StartsWith(".route127/", StringComparison.OrdinalIgnoreCase);
}
