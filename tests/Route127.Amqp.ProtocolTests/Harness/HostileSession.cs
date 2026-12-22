using System.IO.Pipelines;

namespace Route127.Amqp.ProtocolTests;

/// <summary>A server with a hostile client and a healthy one, which must not notice the other.</summary>
internal sealed class HostileSession
{
    private readonly ServerConnection _healthy;
    private uint _nextHealthyId;

    private HostileSession(ProtocolServer server)
    {
        Server = server;
        _healthy = server.Connect();
    }

    public ProtocolServer Server { get; }

    /// <summary>The first hostile connection.</summary>
    public ServerConnection Hostile { get; private set; } = null!;

    public ProtocolClient Client => Hostile.Client;

    public static async Task<HostileSession> StartAsync(TestNode? node = null)
    {
        var session = new HostileSession(new ProtocolServer(node));
        await session._healthy.Client.BeginAsync();
        await session._healthy.Client.AttachSenderAsync();
        session.Hostile = session.Server.Connect();
        return session;
    }

    public ServerConnection Connect(PipeOptions? options = null) => Server.Connect(options);

    /// <summary>Checks that the healthy client can still send, and that the engine has caught no exception of its own.</summary>
    public async Task ExpectHealthyAsync()
    {
        var id = _nextHealthyId++;
        await _healthy.Client.SendAsync(Frames.Transfer(0, id, "healthy", Frames.Message("healthy")));
        var disposition = await _healthy.Client.SkipToAsync<Disposition>();
        await Assert.That((disposition.First, disposition.State)).IsEqualTo((id, AmqpDescriptor.Accepted));
        await Assert.That(_healthy.Completion.IsCompleted).IsFalse();
        await Assert.That(Server.InternalErrors).IsEmpty();
    }

    /// <summary>Ends the hostile connection from the side of the client, and checks that nothing is left over.</summary>
    public async Task EndAsync()
    {
        Client.Disconnect();
        await Hostile.WaitForEndAsync();
        await ExpectHealthyAsync();
    }
}
