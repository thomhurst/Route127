namespace Route127.Amqp;

/// <summary>A type that can be the body of a frame. Lets code that writes frames handle all of them without boxing.</summary>
public interface IAmqpPerformative
{
    /// <summary>Writes the value with all its fields.</summary>
    void WriteTo(ref AmqpWriter writer);
}
