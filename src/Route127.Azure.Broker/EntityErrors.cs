namespace Route127.Azure.Broker;

/// <summary>The errors about an entity as a whole. The Java and JavaScript SDKs look for the text of the first one.</summary>
internal static class EntityErrors
{
    public static BrokerError NotFound(string path) =>
        new(BrokerErrorCode.EntityNotFound, $"The messaging entity '{path}' could not be found.");

    public static BrokerError AlreadyExists(string path) =>
        new(BrokerErrorCode.EntityAlreadyExists, $"The messaging entity '{path}' already exists.");

    public static BrokerError Disabled(string path) =>
        new(BrokerErrorCode.EntityDisabled, $"The messaging entity '{path}' is currently disabled.");
}
