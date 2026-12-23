using Microsoft.Extensions.Logging;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>Entities that forward to each other. Unless a test asks for the thread pool, <see cref="Forward"/> runs the forwarders.</summary>
internal sealed class ForwardingFixture(
    bool runForwarders = false, IRuleCompiler? ruleCompiler = null, long memoryBudgetInBytes = long.MaxValue,
    IExpiryObserver? expiryObserver = null, ILogger? logger = null, int forwardingPercentage = MemoryBudget.ForwardingPercentage)
{
    public BrokerFixture Broker { get; } = new(
        ruleCompiler, memoryBudgetInBytes: memoryBudgetInBytes, runForwarders: runForwarders, expiryObserver: expiryObserver,
        logger: logger, forwardingPercentage: forwardingPercentage);

    public INamespaceManager Namespace => Broker.Namespace;

    public MessageEntity CreateQueue(string name, string? forwardTo = null, string? deadLettersTo = null) =>
        CreateQueue(new QueueDescription(name) { ForwardTo = forwardTo, ForwardDeadLetteredMessagesTo = deadLettersTo });

    public MessageEntity CreateQueue(QueueDescription description)
    {
        BrokerFixture.Require(Namespace.CreateQueue(description));

        return Get(description.Name);
    }

    public MessageEntity Subscribe(string topic, string name, string? forwardTo = null, string? deadLettersTo = null)
    {
        if (Namespace.GetTopic(topic) is null)
        {
            Broker.CreateTopic(topic);
        }

        BrokerFixture.Require(Namespace.CreateSubscription(
            new SubscriptionDescription(topic, name) { ForwardTo = forwardTo, ForwardDeadLetteredMessagesTo = deadLettersTo }, null));

        return Get($"{topic}/Subscriptions/{name}");
    }

    public MessageEntity Get(string path) => (MessageEntity)Broker.GetEntity(path);

    /// <summary>The subqueue for messages that could not be forwarded.</summary>
    public MessageEntity GetFailed(string path) => Get(path + "/$Transfer/$DeadLetterQueue");

    public void Update(string queue, Func<QueueDescription, QueueDescription> change) =>
        BrokerFixture.Require(Namespace.UpdateQueue(change(new QueueDescription(queue))));

    /// <summary>Creates a message whose encoded properties have the ids and the time-to-live, as those of a client do.</summary>
    public EncodedMessage CreateMessage(
        string body = "body", string? messageId = null, string? sessionId = null, TimeSpan? timeToLive = null)
    {
        var system = new Dictionary<string, PropertyValue>();
        if (messageId is not null)
        {
            system["MessageId"] = PropertyValue.FromString(messageId);
        }

        if (sessionId is not null)
        {
            system["SessionId"] = PropertyValue.FromString(sessionId);
        }

        if (timeToLive is { } value)
        {
            system["TimeToLive"] = PropertyValue.FromTimeSpan(value);
        }

        return Broker.Properties.SetProperties(TestMessages.CreateText(body), new FakeMessagePropertyReader(system: system));
    }

    public EncodedMessage Send(
        string entity, string body = "body", string? messageId = null, string? sessionId = null, DateTimeOffset? scheduled = null,
        TimeSpan? timeToLive = null)
    {
        var message = CreateMessage(body, messageId, sessionId, timeToLive);
        var options = new SendOptions
        {
            MessageId = messageId, SessionId = sessionId, ScheduledEnqueueTime = scheduled, TimeToLive = timeToLive,
        };
        BrokerFixture.Require(Broker.GetEntity(entity).Enqueue(message, options).Error);

        return message;
    }

    /// <summary>Sends a message, and dead-letters it as an application does.</summary>
    public void SendAndDeadLetter(string queue, string body = "body")
    {
        Send(queue, body);
        var entity = Get(queue);
        var (sink, consumer) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);
        consumer.Close();
        BrokerFixture.Require(entity.Settle(
            sink.Deliveries.Single().LockToken,
            new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "reason", DeadLetterDescription = "description" }));
    }

    public int Forward() => Broker.Forward();

    public static OutgoingDelivery[] Peek(MessageEntity entity) => TopicFixture.Peek(entity);

    public static string[] PeekBodies(MessageEntity entity) => [.. Peek(entity).Select(GetBody)];

    public static string GetBody(OutgoingDelivery delivery) => System.Text.Encoding.UTF8.GetString(delivery.Message.Bytes.Span);

    /// <summary>Returns the dead-letter reason and description of a message.</summary>
    public (string? Reason, string? Description) GetReason(OutgoingDelivery delivery)
    {
        var properties = Broker.Properties.Create(delivery.Message);

        return (Get("DeadLetterReason"), Get("DeadLetterErrorDescription"));

        string? Get(string name) => properties.TryGetUser(name, out var value) ? (string?)value.Reference : null;
    }

    public EntityRuntimeInfo GetInfo(string path) =>
        Namespace.GetRuntimeInfo(path) ?? throw new InvalidOperationException($"There is no entity {path}.");
}
