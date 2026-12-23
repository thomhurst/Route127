using System.Net;
using System.Net.Sockets;
using System.Runtime;
using System.Runtime.CompilerServices;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Broker.Tests;

namespace Route127.Azure.Tests;

/// <summary>The public API, used as an application would: through the official SDK, and with a clock that the test controls.</summary>
// Not parallel, because another server could take a port that a test expects to be free.
[NotInParallel]
public class Route127AzureTests
{
    // Only for a receive that must find nothing.
    private static readonly TimeSpan ShortWait = TimeSpan.FromMilliseconds(200);

    [Test]
    public async Task Example_of_the_documentation_works(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);

        await using var bus = await Route127Azure.StartAsync(
            options =>
            {
                options.TimeProvider = time;
                options.AddQueue("orders", q => q.LockDuration = TimeSpan.FromMinutes(1));
            },
            cancellationToken);

        await using var client = new ServiceBusClient(bus.ConnectionString);
        var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);

        await admin.CreateQueueAsync("created", cancellationToken);
        foreach (var name in new[] { "orders", "created" })
        {
            await SendAsync(client, name, new ServiceBusMessage(name), cancellationToken);
            var receiver = client.CreateReceiver(name);
            var message = await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken);
            await Assert.That(message.Body.ToString()).IsEqualTo(name);
            await receiver.CompleteMessageAsync(message, cancellationToken);
        }

        await Assert.That((await admin.GetQueueRuntimePropertiesAsync("orders", cancellationToken)).Value.TotalMessageCount).IsEqualTo(0);
    }

    [Test]
    public async Task Lock_ends_when_the_clock_advances(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var bus = await StartAsync(time, options => options.AddQueue("queue"));
        await using var client = new ServiceBusClient(bus.ConnectionString);
        await SendAsync(client, "queue", new ServiceBusMessage("body"), cancellationToken);
        var receiver = client.CreateReceiver("queue");
        var first = await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken);

        time.Advance(TimeSpan.FromMinutes(1));

        var second = await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken);
        await Assert.That(second.SequenceNumber).IsEqualTo(first.SequenceNumber);
        await Assert.That(second.DeliveryCount).IsEqualTo(2);
        await Assert.That(second.LockedUntil).IsEqualTo(first.LockedUntil.AddMinutes(1));
    }

    [Test]
    public async Task Message_expires_when_the_clock_advances(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var bus = await StartAsync(time, options => options.AddQueue("queue", queue => queue.DeadLetteringOnMessageExpiration = true));
        await using var client = new ServiceBusClient(bus.ConnectionString);
        await SendAsync(client, "queue", new ServiceBusMessage("body") { TimeToLive = TimeSpan.FromMinutes(10) }, cancellationToken);

        time.Advance(TimeSpan.FromMinutes(10));

        await Assert.That(await client.CreateReceiver("queue").ReceiveMessageAsync(ShortWait, cancellationToken)).IsNull();
        var deadLetters = client.CreateReceiver("queue", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var message = await deadLetters.ReceiveMessageAsync(cancellationToken: cancellationToken);
        await Assert.That(message.DeadLetterReason).IsEqualTo("TTLExpiredException");
    }

    [Test]
    public async Task Scheduled_message_arrives_when_the_clock_advances(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var bus = await StartAsync(time, options => options.AddQueue("queue"));
        await using var client = new ServiceBusClient(bus.ConnectionString);
        await client.CreateSender("queue").ScheduleMessageAsync(new ServiceBusMessage("body"), time.GetUtcNow().AddDays(1), cancellationToken);
        var receiver = client.CreateReceiver("queue");
        await Assert.That(await receiver.ReceiveMessageAsync(ShortWait, cancellationToken)).IsNull();

        time.Advance(TimeSpan.FromDays(1));

        await Assert.That((await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken)).Body.ToString()).IsEqualTo("body");
    }

    [Test]
    public async Task Message_id_is_forgotten_when_the_clock_advances(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var bus = await StartAsync(time, options => options.AddQueue("queue", queue =>
        {
            queue.RequiresDuplicateDetection = true;
            queue.DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5);
        }));
        await using var client = new ServiceBusClient(bus.ConnectionString);
        var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);

        await SendAsync(client, "queue", new ServiceBusMessage { MessageId = "id" }, cancellationToken);
        await SendAsync(client, "queue", new ServiceBusMessage { MessageId = "id" }, cancellationToken);
        await Assert.That((await admin.GetQueueRuntimePropertiesAsync("queue", cancellationToken)).Value.ActiveMessageCount).IsEqualTo(1);

        time.Advance(TimeSpan.FromMinutes(6));

        await SendAsync(client, "queue", new ServiceBusMessage { MessageId = "id" }, cancellationToken);
        await Assert.That((await admin.GetQueueRuntimePropertiesAsync("queue", cancellationToken)).Value.ActiveMessageCount).IsEqualTo(2);
    }

    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration#idleness
    [Test]
    public async Task Idle_queue_is_deleted_when_the_clock_advances(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var bus = await StartAsync(time, _ => { });
        await using var client = new ServiceBusClient(bus.ConnectionString);
        var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);
        await admin.CreateQueueAsync(new CreateQueueOptions("queue") { AutoDeleteOnIdle = TimeSpan.FromMinutes(5) }, cancellationToken);

        time.Advance(TimeSpan.FromMinutes(3));
        await SendAsync(client, "queue", new ServiceBusMessage("body"), cancellationToken);
        time.Advance(TimeSpan.FromMinutes(3));
        await Assert.That((await admin.QueueExistsAsync("queue", cancellationToken)).Value).IsTrue();

        time.Advance(TimeSpan.FromMinutes(2));

        await Assert.That((await admin.QueueExistsAsync("queue", cancellationToken)).Value).IsFalse();
        var error = await Assert.ThrowsAsync<ServiceBusException>(
            () => SendAsync(client, "queue", new ServiceBusMessage("body"), cancellationToken));
        await Assert.That(error!.Reason).IsEqualTo(ServiceBusFailureReason.MessagingEntityNotFound);
    }

    // Any operation on a subscription also counts for its topic, so this topic has none.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration#idleness
    [Test]
    public async Task Idle_topic_is_deleted_when_the_clock_advances(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var bus = await StartAsync(time, _ => { });
        await using var client = new ServiceBusClient(bus.ConnectionString);
        var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);
        await admin.CreateTopicAsync(new CreateTopicOptions("topic") { AutoDeleteOnIdle = TimeSpan.FromMinutes(5) }, cancellationToken);

        time.Advance(TimeSpan.FromMinutes(3));
        await SendAsync(client, "topic", new ServiceBusMessage("body"), cancellationToken);
        time.Advance(TimeSpan.FromMinutes(3));
        await Assert.That((await admin.TopicExistsAsync("topic", cancellationToken)).Value).IsTrue();

        time.Advance(TimeSpan.FromMinutes(2));

        await Assert.That((await admin.TopicExistsAsync("topic", cancellationToken)).Value).IsFalse();
        var error = await Assert.ThrowsAsync<ServiceBusException>(
            () => SendAsync(client, "topic", new ServiceBusMessage("body"), cancellationToken));
        await Assert.That(error!.Reason).IsEqualTo(ServiceBusFailureReason.MessagingEntityNotFound);
    }

    // A receive keeps a subscription. A message that its topic adds does not.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration#idleness
    [Test]
    public async Task Idle_subscription_is_deleted_when_the_clock_advances(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var bus = await StartAsync(time, options => options.AddTopic("topic"));
        await using var client = new ServiceBusClient(bus.ConnectionString);
        var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);
        await admin.CreateSubscriptionAsync(
            new CreateSubscriptionOptions("topic", "subscription") { AutoDeleteOnIdle = TimeSpan.FromMinutes(5) }, cancellationToken);

        time.Advance(TimeSpan.FromMinutes(3));
        await ReceiveNothingAsync();
        time.Advance(TimeSpan.FromMinutes(3));
        await Assert.That((await admin.SubscriptionExistsAsync("topic", "subscription", cancellationToken)).Value).IsTrue();
        await SendAsync(client, "topic", new ServiceBusMessage("body"), cancellationToken);

        time.Advance(TimeSpan.FromMinutes(2));

        await Assert.That((await admin.SubscriptionExistsAsync("topic", "subscription", cancellationToken)).Value).IsFalse();
        await Assert.That((await admin.TopicExistsAsync("topic", cancellationToken)).Value).IsTrue();
        var error = await Assert.ThrowsAsync<ServiceBusException>(ReceiveNothingAsync);
        await Assert.That(error!.Reason).IsEqualTo(ServiceBusFailureReason.MessagingEntityNotFound);

        async Task ReceiveNothingAsync()
        {
            await using var receiver = client.CreateReceiver("topic", "subscription");
            await Assert.That(await receiver.ReceiveMessageAsync(ShortWait, cancellationToken)).IsNull();
        }
    }

    [Test]
    public async Task Connection_stays_open_when_the_clock_advances_by_an_hour(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var log = new RecordingLoggerFactory();
        await using var bus = await StartAsync(time, options =>
        {
            options.LoggerFactory = log;
            options.AddQueue("queue");
        });
        await using var client = new ServiceBusClient(bus.ConnectionString);
        var sender = client.CreateSender("queue");
        await sender.SendMessageAsync(new ServiceBusMessage(), cancellationToken);
        var opened = CountOpened();

        time.Advance(TimeSpan.FromHours(1));
        await sender.SendMessageAsync(new ServiceBusMessage(), cancellationToken);

        await Assert.That(opened).IsEqualTo(1);
        await Assert.That(CountOpened()).IsEqualTo(1);

        int CountOpened() => log.Entries.Count(entry => entry.Contains(" opened. Client: ", StringComparison.Ordinal));
    }

    [Test]
    public async Task Two_servers_with_the_same_queue_and_different_clocks_are_separate(CancellationToken cancellationToken)
    {
        var firstTime = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var secondTime = new FakeTimeProvider(DateTimeOffset.UtcNow.AddHours(-1));
        await using var first = await StartAsync(firstTime, options => options.AddQueue("queue"));
        await using var second = await StartAsync(secondTime, options => options.AddQueue("queue"));
        await using var firstClient = new ServiceBusClient(first.ConnectionString);
        await using var secondClient = new ServiceBusClient(second.ConnectionString);
        await SendAsync(firstClient, "queue", new ServiceBusMessage("first"), cancellationToken);
        await SendAsync(secondClient, "queue", new ServiceBusMessage("second"), cancellationToken);
        var firstReceiver = firstClient.CreateReceiver("queue");
        var secondReceiver = secondClient.CreateReceiver("queue");
        await firstReceiver.ReceiveMessageAsync(cancellationToken: cancellationToken);
        var locked = await secondReceiver.ReceiveMessageAsync(cancellationToken: cancellationToken);

        firstTime.Advance(TimeSpan.FromMinutes(2));

        var again = await firstReceiver.ReceiveMessageAsync(cancellationToken: cancellationToken);
        await Assert.That(again.Body.ToString()).IsEqualTo("first");
        await Assert.That(again.DeliveryCount).IsEqualTo(2);
        await Assert.That(locked.Body.ToString()).IsEqualTo("second");
        await Assert.That(locked.EnqueuedTime).IsLessThan(again.EnqueuedTime.AddMinutes(-50));
        await secondReceiver.CompleteMessageAsync(locked, cancellationToken);
    }

    [Test]
    public async Task Stop_leaves_no_port_open_and_no_timer_set(CancellationToken cancellationToken)
    {
        var timers = new RecordingTimers(new FakeTimeProvider(DateTimeOffset.UtcNow));

        await RunWithLockedMessageAsync(timers, cancellationToken);

        await Assert.That(timers.Created.Count).IsGreaterThanOrEqualTo(1);
        await Assert.That(timers.Created.Count(timer => timer.IsSet)).IsEqualTo(0);
    }

    [Test]
    public async Task Clock_that_outlives_its_servers_does_not_keep_them_in_memory(CancellationToken cancellationToken)
    {
        // Never advances, so a timer that is still set would hold its queue for ever.
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        List<WeakReference> queues = [];
        for (var i = 0; i < 5; i++)
        {
            queues.Add(await RunWithLockedMessageAsync(time, cancellationToken));
        }

        // Threads that ran the servers can hold a reference for a moment longer.
        while (queues.Any(queue => queue.IsAlive))
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(10, cancellationToken);
        }

        GC.KeepAlive(time);
    }

    [Test]
    public async Task Entities_in_code_have_the_given_settings_and_the_defaults_of_Azure()
    {
        await using var bus = await Route127Azure.StartAsync(options => options
            .AddQueue("source", queue =>
            {
                queue.ForwardTo = "target";
                queue.MaxDeliveryCount = 3;
            })
            .AddQueue("target")
            .AddTopic("topic", topic => topic
                .AddSubscription("all")
                .AddSubscription("some", subscription =>
                {
                    subscription.RequiresSession = true;
                    subscription.AddSqlRule("sql", "size > 10", "SET colour = 'red'");
                    subscription.AddCorrelationRule("correlation", rule =>
                    {
                        rule.Subject = "red";
                        rule.ApplicationProperties["size"] = 5;
                    });
                })));
        var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);

        QueueProperties source = await admin.GetQueueAsync("source");
        await Assert.That(source.ForwardTo).EndsWith("target");
        await Assert.That(source.MaxDeliveryCount).IsEqualTo(3);
        QueueProperties target = await admin.GetQueueAsync("target");
        await Assert.That(target.MaxDeliveryCount).IsEqualTo(10);
        await Assert.That(target.LockDuration).IsEqualTo(TimeSpan.FromMinutes(1));
        await Assert.That(target.DefaultMessageTimeToLive).IsEqualTo(TimeSpan.MaxValue);
        SubscriptionProperties some = await admin.GetSubscriptionAsync("topic", "some");
        await Assert.That(some.RequiresSession).IsTrue();
        await Assert.That(some.EnableDeadLetteringOnFilterEvaluationExceptions).IsTrue();

        RuleProperties all = await admin.GetRuleAsync("topic", "all", "$Default");
        await Assert.That(all.Filter).IsEqualTo(new TrueRuleFilter());
        List<RuleProperties> rules = [];
        await foreach (var rule in admin.GetRulesAsync("topic", "some"))
        {
            rules.Add(rule);
        }

        await Assert.That(string.Join(',', rules.Select(rule => rule.Name).Order(StringComparer.Ordinal))).IsEqualTo("correlation,sql");
        var correlation = (CorrelationRuleFilter)rules.Single(rule => rule.Name == "correlation").Filter;
        await Assert.That(correlation.Subject).IsEqualTo("red");
        await Assert.That(correlation.ApplicationProperties["size"]).IsEqualTo(5);
        await Assert.That(((SqlRuleAction)rules.Single(rule => rule.Name == "sql").Action).SqlExpression).IsEqualTo("SET colour = 'red'");
    }

    [Test]
    public async Task Entities_in_code_can_use_those_of_the_configuration_file()
    {
        const string Json = """{ "UserConfig": { "Namespaces": [{ "Name": "n", "Queues": [{ "Name": "target" }] }] } }""";

        await using var bus = await Route127Azure.StartAsync(options =>
        {
            options.ConfigJson = Json;
            options.AddQueue("source", queue => queue.ForwardTo = "target");
        });

        await Assert.That(bus.Emulator.Broker.Namespace.GetQueue("source")!.ForwardTo).IsEqualTo("target");
    }

    [Test]
    public async Task Server_has_the_entities_of_the_file_at_the_path_and_those_in_code(CancellationToken cancellationToken)
    {
        const string Json = """{ "UserConfig": { "Namespaces": [{ "Name": "n", "Queues": [{ "Name": "in-file" }] }] } }""";
        var directory = Directory.CreateTempSubdirectory("route127-");
        try
        {
            var path = Path.Combine(directory.FullName, "Config.json");
            await File.WriteAllTextAsync(path, Json, cancellationToken);

            await using var bus = await Route127Azure.StartAsync(
                options =>
                {
                    options.ConfigPath = path;
                    options.AddQueue("in-code");
                },
                cancellationToken);

            var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);
            await Assert.That((await admin.QueueExistsAsync("in-file", cancellationToken)).Value).IsTrue();
            await Assert.That((await admin.QueueExistsAsync("in-code", cancellationToken)).Value).IsTrue();
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Test]
    public async Task Start_names_the_path_of_a_missing_file()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "missing", "Config.json");

        var exception = await Assert.That(async () => await Route127Azure.StartAsync(options => options.ConfigPath = path))
            .Throws<Route127ConfigurationException>();

        await Assert.That(exception!.Message).Contains(path);
    }

    [Test]
    public async Task Start_refuses_a_path_and_a_text_together() =>
        await Assert.That(async () => await Route127Azure.StartAsync(options =>
        {
            options.ConfigPath = "Config.json";
            options.ConfigJson = "{}";
        })).ThrowsExactly<ArgumentException>();

    [Test]
    public async Task Memory_budget_of_the_options_is_that_of_the_broker(CancellationToken cancellationToken)
    {
        const long Budget = 5 * 1024 * 1024;

        await using var bus = await Route127Azure.StartAsync(options => options.MemoryBudgetInBytes = Budget, cancellationToken);

        await Assert.That(((Broker.Broker)bus.Emulator.Broker).Memory.LimitInBytes).IsEqualTo(Budget);
    }

    [Test]
    [Arguments(0)]
    [Arguments(-1)]
    public async Task Start_refuses_a_memory_budget_that_is_not_positive(long budget)
    {
        var exception = await Assert.That(async () => await Route127Azure.StartAsync(options => options.MemoryBudgetInBytes = budget))
            .Throws<ArgumentOutOfRangeException>();

        await Assert.That(exception!.ParamName).IsEqualTo(nameof(Route127Options.MemoryBudgetInBytes));
    }

    [Test]
    public async Task Start_names_every_entity_that_is_not_valid_and_releases_the_ports()
    {
        var port = GetFreePort();

        var exception = await Assert.That(async () => await Route127Azure.StartAsync(options =>
        {
            options.AmqpPort = port;
            options.AddQueue("long", queue => queue.LockDuration = TimeSpan.FromHours(1));
            options.AddQueue("twice").AddQueue("twice");
            options.AddQueue("a", queue => queue.ForwardTo = "missing");
            options.AddTopic("topic", topic => topic.AddSubscription("sub", subscription => subscription.AddSqlRule("rule", "size >")));
        })).Throws<Route127ConfigurationException>();

        var lines = exception!.Message.Split('\n');
        await Assert.That(lines.Length).IsEqualTo(5);
        foreach (var name in new[] { "Queue 'long'", "Queue 'twice'", "Queue 'a'", "Subscription 'sub' of topic 'topic'" })
        {
            await Assert.That(lines.Count(line => line.StartsWith($"  {name}: ", StringComparison.Ordinal))).IsEqualTo(1);
        }

        await AssertFreeAsync(port);
    }

    [Test]
    public async Task Start_throws_for_an_invalid_file_or_options_and_for_a_port_in_use()
    {
        using var occupied = new TcpListener(IPAddress.Loopback, 0);
        occupied.Start();
        var port = ((IPEndPoint)occupied.LocalEndpoint).Port;

        await Assert.That(async () => await Route127Azure.StartAsync(options => options.ConfigJson = "{")).Throws<Route127ConfigurationException>();
        await Assert.That(async () => await Route127Azure.StartAsync(options => options.HttpPort = 65_536)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await Route127Azure.StartAsync(options => options.AmqpPort = port)).Throws<IOException>();
    }

    [Test]
    public async Task Server_does_not_change_the_process_or_the_host_of_the_application(CancellationToken cancellationToken)
    {
        using var host = new HostBuilder().Build();
        await host.StartAsync(cancellationToken);
        var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        var (latency, compaction) = (GCSettings.LatencyMode, GCSettings.LargeObjectHeapCompactionMode);

        await using (var bus = await Route127Azure.StartAsync(cancellationToken: cancellationToken))
        {
            await Assert.That(GCSettings.LatencyMode).IsEqualTo(latency);
            await Assert.That(GCSettings.LargeObjectHeapCompactionMode).IsEqualTo(compaction);
            // It would force collections in the application.
            await Assert.That(bus.Emulator.Trimmer).IsNull();
        }

        await Assert.That(lifetime.ApplicationStopping.IsCancellationRequested).IsFalse();
        await host.StopAsync(cancellationToken);
    }

    /// <summary>Runs a server that stops while a message is locked, and returns its queue.</summary>
    // Not inlined, so that no local of the caller keeps the queue in memory.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<WeakReference> RunWithLockedMessageAsync(TimeProvider clock, CancellationToken cancellationToken)
    {
        var bus = await StartAsync(clock, options => options.AddQueue("queue"));
        bus.Emulator.Broker.TryGetEntity("queue", out var queue);
        await using (var client = new ServiceBusClient(bus.ConnectionString))
        {
            await SendAsync(client, "queue", new ServiceBusMessage(), cancellationToken);
            await client.CreateReceiver("queue").ReceiveMessageAsync(cancellationToken: cancellationToken);
            await bus.DisposeAsync();
            await bus.DisposeAsync();
        }

        await AssertFreeAsync(bus.AmqpPort);
        await AssertFreeAsync(bus.HttpPort);

        return new WeakReference(queue!);
    }

    private static Task<Route127Server> StartAsync(TimeProvider clock, Action<Route127Options> configure) => Route127Azure.StartAsync(options =>
    {
        options.TimeProvider = clock;
        configure(options);
    });

    private static async Task SendAsync(ServiceBusClient client, string queue, ServiceBusMessage message, CancellationToken cancellationToken)
    {
        await using var sender = client.CreateSender(queue);
        await sender.SendMessageAsync(message, cancellationToken);
    }

    /// <summary>Checks that nothing accepts connections on a port.</summary>
    private static async Task AssertFreeAsync(int port)
    {
        using var client = new TcpClient(AddressFamily.InterNetwork);

        await Assert.That(async () => await client.ConnectAsync(IPAddress.Loopback, port)).Throws<SocketException>();
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();

        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
