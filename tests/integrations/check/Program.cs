// Checks a running server with the .NET SDK, for the tools that have no .NET code of their own. See ../README.md.
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

if (args is not [var command, var connectionString, .. var rest])
{
    return Usage();
}

// Without this flag the clients use TLS and could reach a real namespace. This project never does that.
if (!connectionString.Contains(";UseDevelopmentEmulator=true", StringComparison.Ordinal))
{
    Console.Error.WriteLine("The connection string must contain UseDevelopmentEmulator=true.");
    return 2;
}

// Only ends a run that hangs. Shorter than the 10 minutes that ../testcontainers-go/test.sh gives its tests.
using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(8));
var ct = timeout.Token;

switch (command, rest)
{
    case ("message", [var queue]):
        await SendAndCompleteAsync(queue);
        break;
    case ("admin", []):
        await CreateAndDeleteQueueAsync();
        break;
    case ("default-entities", []):
        await ExpectDefaultEntitiesAsync();
        break;
    default:
        return Usage();
}

Console.WriteLine($"passed: {command}");
return 0;

static int Usage()
{
    Console.Error.WriteLine("usage: message <connection string> <queue> | admin <connection string> | default-entities <connection string>");
    return 2;
}

async Task SendAndCompleteAsync(string queue)
{
    await using var client = new ServiceBusClient(connectionString);
    await using var sender = client.CreateSender(queue);
    await using var receiver = client.CreateReceiver(queue);

    await sender.SendMessageAsync(new ServiceBusMessage("hello"), ct);
    // Shorter than the limit of the program, so that the check can say what is missing.
    var message = await receiver.ReceiveMessageAsync(TimeSpan.FromMinutes(5), ct);
    Expect("hello", message?.Body.ToString());
    await receiver.CompleteMessageAsync(message, ct);
    Expect(null, (await receiver.PeekMessageAsync(cancellationToken: ct))?.Body.ToString());
}

async Task CreateAndDeleteQueueAsync()
{
    var client = new ServiceBusAdministrationClient(connectionString);
    var queue = $"check-{Guid.NewGuid():N}";
    await client.CreateQueueAsync(queue, ct);
    Expect(true, (await client.QueueExistsAsync(queue, ct)).Value);
    await client.DeleteQueueAsync(queue, ct);
    Expect(false, (await client.QueueExistsAsync(queue, ct)).Value);
}

// https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/ServiceBus-Emulator/Config/Config.json
async Task ExpectDefaultEntitiesAsync()
{
    var client = new ServiceBusAdministrationClient(connectionString);
    List<string> names = [];
    await foreach (var queue in client.GetQueuesAsync(ct))
    {
        names.Add(queue.Name);
    }

    await foreach (var topic in client.GetTopicsAsync(ct))
    {
        names.Add(topic.Name);
        await foreach (var subscription in client.GetSubscriptionsAsync(topic.Name, ct))
        {
            names.Add($"{topic.Name}/{subscription.SubscriptionName}");
        }
    }

    names.Sort(StringComparer.Ordinal);
    Expect(
        "queue.1, topic.1, topic.1/subscription.1, topic.1/subscription.2, topic.1/subscription.3, topic.1/subscription.4",
        string.Join(", ", names));
}

static void Expect<T>(T expected, T actual)
{
    if (!EqualityComparer<T>.Default.Equals(expected, actual))
    {
        throw new InvalidOperationException($"Expected '{expected}' but got '{actual}'.");
    }
}
