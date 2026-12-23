namespace Route127.Azure.Conformance.Harness;

/// <summary>How a <c>ServiceBusClient</c> reaches the broker.</summary>
public enum ClientRoute
{
    /// <summary>AMQP over TCP, on the AMQP port.</summary>
    Tcp,

    /// <summary>AMQP over a WebSocket, on the AMQP port.</summary>
    WebSocket,

    /// <summary>AMQP over a WebSocket, on the HTTP port.</summary>
    WebSocketToHttpPort,
}
