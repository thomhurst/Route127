using System.IO.Pipelines;

namespace Route127.Testing;

/// <summary>
/// Two connected in-memory transports. What one end writes, the other end reads. Completing the output of one end completes
/// the input of the other.
/// </summary>
public sealed class DuplexPipePair
{
    /// <param name="options">The options of both pipes.</param>
    /// <param name="toServerOptions">Other options for the pipe that the server reads.</param>
    public DuplexPipePair(PipeOptions? options = null, PipeOptions? toServerOptions = null)
    {
        var toServer = new Pipe(toServerOptions ?? options ?? PipeOptions.Default);
        var toClient = new Pipe(options ?? PipeOptions.Default);

        Client = new End(toClient.Reader, toServer.Writer);
        Server = new End(toServer.Reader, toClient.Writer);
    }

    public IDuplexPipe Client { get; }

    public IDuplexPipe Server { get; }

    private sealed class End(PipeReader input, PipeWriter output) : IDuplexPipe
    {
        public PipeReader Input { get; } = input;

        public PipeWriter Output { get; } = output;
    }
}
