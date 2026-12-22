namespace Route127.Azure;

/// <summary>Records whether one server can do its work. Each server has its own instance.</summary>
internal sealed class ReadinessState
{
    private const int Starting = 0;
    private const int Ready = 1;
    private const int Stopping = 2;

    private int _state = Starting;

    public bool IsReady => Volatile.Read(ref _state) == Ready;

    /// <summary>Marks all start-up work as finished. Has no effect once the server is stopping.</summary>
    public void SetReady() => Interlocked.CompareExchange(ref _state, Ready, Starting);

    /// <summary>Marks the server as stopping. It never becomes ready again.</summary>
    public void SetStopping() => Volatile.Write(ref _state, Stopping);
}
