using System.Text.Json.Nodes;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Azure;

namespace Route127.Azure.Tests;

/// <summary>The application model. tests/integrations/route127-aspire starts it.</summary>
public sealed class RunAsRoute127Tests
{
    [Test]
    public async Task Entities_become_the_approved_file()
    {
        var builder = CreateBuilder();
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127(container => container
            .WithConfiguration(document =>
            {
                var rules = document["UserConfig"]!["Namespaces"]![0]!["Topics"]![0]!["Subscriptions"]![0]!["Rules"]!;
                rules[1]!["Properties"]!["SqlFilter"] = new JsonObject { ["SqlExpression"] = "priority > 5" };
            }));

        // After RunAsRoute127, because entities can be added until the application starts.
        messaging.AddServiceBusQueue("orders", "orders-queue").WithProperties(queue =>
        {
            queue.DeadLetteringOnMessageExpiration = true;
            queue.DefaultMessageTimeToLive = TimeSpan.FromHours(2);
            queue.DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5);
            queue.ForwardDeadLetteredMessagesTo = "plain";
            queue.ForwardTo = "events-topic";
            queue.LockDuration = TimeSpan.FromSeconds(30.5);
            queue.MaxDeliveryCount = 7;
            queue.RequiresDuplicateDetection = true;
            queue.RequiresSession = true;
        });
        messaging.AddServiceBusQueue("plain");
        var topic = messaging.AddServiceBusTopic("events", "events-topic").WithProperties(properties =>
        {
            properties.DefaultMessageTimeToLive = TimeSpan.FromMinutes(10);
            properties.DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1);
            properties.RequiresDuplicateDetection = true;
        });
        topic.AddServiceBusSubscription("audit", "audit-subscription").WithProperties(subscription =>
        {
            subscription.DeadLetteringOnMessageExpiration = true;
            subscription.DefaultMessageTimeToLive = TimeSpan.FromMinutes(5);
            subscription.ForwardDeadLetteredMessagesTo = "plain";
            subscription.ForwardTo = "orders-queue";
            subscription.LockDuration = TimeSpan.FromMinutes(2);
            subscription.MaxDeliveryCount = 4;
            subscription.RequiresSession = false;
            subscription.Rules.Add(new AzureServiceBusRule("correlation")
            {
                CorrelationFilter = new AzureServiceBusCorrelationFilter
                {
                    ContentType = "application/json",
                    CorrelationId = "correlation",
                    MessageId = "message",
                    ReplyTo = "reply",
                    ReplyToSessionId = "reply-session",
                    SendTo = "to",
                    SessionId = "session",
                    Subject = "subject",
                    Properties = { ["text"] = "a", ["number"] = 1, ["flag"] = true },
                },
            });
            subscription.Rules.Add(new AzureServiceBusRule("sql") { FilterType = AzureServiceBusFilterType.SqlFilter });
        });
        topic.AddServiceBusSubscription("everything");

        var actual = JsonNode.Parse(await ReadConfigurationAsync(messaging.Resource));
        var approved = JsonNode.Parse(await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Approved.json")));

        await Assert.That(actual!.ToJsonString()).IsEqualTo(approved!.ToJsonString());
    }

    [Test]
    public async Task Each_resource_has_a_file_with_only_its_own_entities()
    {
        var builder = CreateBuilder();
        var sales = builder.AddAzureServiceBus("sales").RunAsRoute127();
        var support = builder.AddAzureServiceBus("support").RunAsRoute127();

        // One switch for each queue, because the approved file sets all of them and cannot show that two are swapped.
        sales.AddServiceBusQueue("orders").WithProperties(queue => queue.DeadLetteringOnMessageExpiration = true);
        support.AddServiceBusQueue("tickets").WithProperties(queue => queue.RequiresDuplicateDetection = true);
        sales.AddServiceBusTopic("sold").AddServiceBusSubscription("invoicing");
        support.AddServiceBusTopic("solved").AddServiceBusSubscription("survey");

        await Assert.That(await ReadNamespaceAsync(sales.Resource))
            .IsEqualTo(Expected("sales", "orders", "DeadLetteringOnMessageExpiration", "sold", "invoicing"));
        await Assert.That(await ReadNamespaceAsync(support.Resource))
            .IsEqualTo(Expected("support", "tickets", "RequiresDuplicateDetection", "solved", "survey"));

        static async Task<string> ReadNamespaceAsync(IResource resource) =>
            JsonNode.Parse(await ReadConfigurationAsync(resource))!["UserConfig"]!["Namespaces"]!.AsArray().Single()!.ToJsonString();

        static string Expected(string name, string queue, string queueSwitch, string topic, string subscription) => JsonNode.Parse(
            $$"""
            {
              "Name": "{{name}}",
              "Queues": [{ "Name": "{{queue}}", "Properties": { "{{queueSwitch}}": true } }],
              "Topics": [
                {
                  "Name": "{{topic}}",
                  "Properties": {},
                  "Subscriptions": [{ "Name": "{{subscription}}", "Properties": {}, "Rules": [] }]
                }
              ]
            }
            """)!.ToJsonString();
    }

    [Test]
    public async Task Adds_one_container_and_no_sql_server()
    {
        var builder = CreateBuilder();
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127();

        var containers = builder.Resources.Where(resource => resource.IsContainer()).Select(resource => resource.Name);

        await Assert.That(string.Join(' ', containers)).IsEqualTo("messaging");
        await Assert.That(builder.Resources.Any(resource => resource.Name.Contains("sql", StringComparison.OrdinalIgnoreCase))).IsFalse();
        await Assert.That(messaging.Resource.IsEmulator).IsTrue();
        await Assert.That(messaging.Resource.Annotations.OfType<EndpointAnnotation>().Select(endpoint => $"{endpoint.Name}:{endpoint.TargetPort}").Order())
            .IsEquivalentTo(["emulator:5672", "emulatorhealth:5300"]);
    }

    [Test]
    public async Task Image_can_be_changed()
    {
        var messaging = CreateBuilder().AddAzureServiceBus("messaging")
            .RunAsRoute127(container => container.WithImageRegistry("example.com").WithImage("mirror", "1.0"));

        await Assert.That(messaging.Resource.TryGetContainerImageName(out var image)).IsTrue();
        await Assert.That(image).IsEqualTo("example.com/mirror:1.0");
    }

    [Test]
    public async Task Publishing_keeps_the_resource_in_azure()
    {
        var builder = CreateBuilder("--publisher", "manifest", "--output-path", Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N")));
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127();

        await Assert.That(builder.ExecutionContext.IsPublishMode).IsTrue();
        await Assert.That(messaging.Resource.IsEmulator).IsFalse();
        await Assert.That(messaging.GetAdministrationConnectionString().ValueExpression)
            .IsEqualTo(messaging.Resource.ConnectionStringExpression.ValueExpression);
    }

    [Test]
    public async Task Administration_uses_the_http_endpoint()
    {
        var messaging = CreateBuilder().AddAzureServiceBus("messaging").RunAsRoute127();

        await Assert.That(messaging.GetAdministrationConnectionString().ValueExpression)
            .StartsWith("Endpoint=sb://{messaging.bindings.emulatorhealth.");
    }

    [Test]
    public async Task Refuses_a_second_emulator()
    {
        var messaging = CreateBuilder().AddAzureServiceBus("messaging").RunAsRoute127();

        await Assert.That(() => messaging.RunAsRoute127()).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Uses_a_configuration_file_as_it_is()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Approved.json");
        var messaging = CreateBuilder().AddAzureServiceBus("messaging").RunAsRoute127(container => container.WithConfigurationFile(path));

        var file = await CreateFileAsync(messaging.Resource);

        await Assert.That(file.Name).IsEqualTo("Config.json");
        await Assert.That(file.SourcePath).IsEqualTo(path);
    }

    [Test]
    public async Task Refuses_a_missing_configuration_file()
    {
        var messaging = CreateBuilder().AddAzureServiceBus("messaging");

        await Assert.That(() => messaging.RunAsRoute127(container => container.WithConfigurationFile("missing.json")))
            .Throws<FileNotFoundException>();
    }

    [Test]
    [Arguments("queue", "'messaging' uses WithConfigurationFile, but 'orders' is declared in code.")]
    [Arguments("topic", "'messaging' uses WithConfigurationFile, but 'orders' is declared in code.")]
    [Arguments("configuration", "'messaging' uses WithConfigurationFile and WithConfiguration.")]
    public async Task Does_not_start_with_a_file_together_with_code(string code, string expected)
    {
        var builder = CreateBuilder();
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127(container =>
        {
            container.WithConfigurationFile(Path.Combine(AppContext.BaseDirectory, "Approved.json"));
            if (code == "configuration")
            {
                container.WithConfiguration(_ => { });
            }
        });
        if (code == "queue")
        {
            messaging.AddServiceBusQueue("orders");
        }
        else if (code == "topic")
        {
            messaging.AddServiceBusTopic("orders");
        }

        await AssertDoesNotStartAsync(builder, expected);
    }

    // The limits are in https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    [Test]
    public async Task Does_not_start_with_names_that_service_bus_does_not_allow()
    {
        var builder = CreateBuilder();
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127();
        messaging.AddServiceBusQueue("orders", "orders?");
        var topic = messaging.AddServiceBusTopic("events", new string('t', 261));
        topic.AddServiceBusSubscription("audit").Resource.Rules.Add(CreateRule(new string('r', 51)));
        topic.AddServiceBusSubscription("everything", new string('s', 51));

        await AssertDoesNotStartAsync(builder, string.Join(
            Environment.NewLine,
            "'messaging' has names that Service Bus does not allow:",
            "  Queue 'orders': \"orders?\" is not allowed. 'orders?' contains characters that aren't allowed by Service Bus. Entity segments can contain only letters, numbers, periods(.), hyphens(-), and underscores(_).",
            $"  Topic 'events': \"{new string('t', 261)}\" is not allowed. The value supplied must have at most 260 characters.",
            $"  Rule of subscription 'audit': \"{new string('r', 51)}\" is not allowed. The value supplied must have at most 50 characters.",
            $"  Subscription 'everything': \"{new string('s', 51)}\" is not allowed. The value supplied must have at most 50 characters."));
    }

    [Test]
    public async Task Accepts_the_longest_names_and_the_default_rule()
    {
        var builder = CreateBuilder();
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127();
        messaging.AddServiceBusQueue("orders", new string('q', 260));
        var subscription = messaging.AddServiceBusTopic("events", new string('t', 260))
            .AddServiceBusSubscription("audit", new string('s', 50));
        subscription.Resource.Rules.Add(CreateRule(new string('r', 50)));
        subscription.Resource.Rules.Add(CreateRule("$Default"));

        await Assert.That(() => EmulatorConfiguration.Validate(messaging.Resource, builder.Resources)).ThrowsNothing();
    }

    [Test]
    public async Task Checks_the_names_after_the_configuration_callbacks()
    {
        var builder = CreateBuilder();
        var ruleName = "short";
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127(container => container.WithConfiguration(document =>
        {
            var topic = document["UserConfig"]!["Namespaces"]![0]!["Topics"]![0]!;
            topic["Subscriptions"]![0]!["Name"] = "renamed";
            topic["Subscriptions"]![0]!["Rules"]![0]!["Name"] = ruleName;
        }));
        messaging.AddServiceBusTopic("events").AddServiceBusSubscription("audit").Resource.Rules.Add(CreateRule(new string('r', 60)));

        await Assert.That(() => EmulatorConfiguration.Validate(messaging.Resource, builder.Resources)).ThrowsNothing();

        // The message has the name of the resource, not the one that the callback gave the subscription.
        ruleName = "line\nbreak";
        await Assert.That(() => EmulatorConfiguration.Validate(messaging.Resource, builder.Resources))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("  Rule of subscription 'audit': \"line\\nbreak\" is not allowed. 'line break' contains characters");
    }

    [Test]
    public async Task Checks_the_names_of_entities_that_a_configuration_callback_adds()
    {
        var builder = CreateBuilder();
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127(container => container.WithConfiguration(document =>
            document["UserConfig"]!["Namespaces"]![0]!["Queues"]!.AsArray().Add(new JsonObject { ["name"] = "-added" })));

        await Assert.That(() => EmulatorConfiguration.Validate(messaging.Resource, builder.Resources))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("  Queue '-added': \"-added\" is not allowed. The value supplied must start with a letter or a digit.");
    }

    [Test]
    public async Task Leaves_other_mistakes_of_a_configuration_callback_to_the_server()
    {
        var builder = CreateBuilder();
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127(container => container.WithConfiguration(document =>
        {
            var configured = document["UserConfig"]!["Namespaces"]![0]!;
            configured["Queues"] = new JsonArray(1, new JsonObject { ["Name"] = 2 });
            configured["Topics"] = "none";
        }));

        await Assert.That(() => EmulatorConfiguration.Validate(messaging.Resource, builder.Resources)).ThrowsNothing();
    }

    private static AzureServiceBusRule CreateRule(string name) => new(name)
    {
        CorrelationFilter = new AzureServiceBusCorrelationFilter { Subject = "a" },
    };

    private static async Task AssertDoesNotStartAsync(IDistributedApplicationBuilder builder, string expected)
    {
        // Aspire reads these paths before the event that checks the entities. It runs neither program before that, so any file will do.
        builder.Configuration["DcpPublisher:CliPath"] = typeof(RunAsRoute127Tests).Assembly.Location;
        builder.Configuration["DcpPublisher:DashboardPath"] = typeof(RunAsRoute127Tests).Assembly.Location;

        await using var app = builder.Build();
        var exception = await Assert.That(async () => await app.StartAsync()).Throws<Exception>();

        // Aspire can wrap the exception.
        await Assert.That(exception!.ToString()).Contains(expected);
    }

    private static IDistributedApplicationBuilder CreateBuilder(params string[] arguments) =>
        DistributedApplication.CreateBuilder(new DistributedApplicationOptions { Args = arguments, DisableDashboard = true });

    private static async Task<string> ReadConfigurationAsync(IResource resource) => (await CreateFileAsync(resource)).Contents!;

    private static async Task<ContainerFile> CreateFileAsync(IResource resource)
    {
        var annotation = resource.Annotations.OfType<ContainerFileSystemCallbackAnnotation>().Single();
        var items = await annotation.Callback(null!, CancellationToken.None);

        await Assert.That(annotation.DestinationPath).IsEqualTo("/ServiceBus_Emulator/ConfigFiles");

        return (ContainerFile)items.Single();
    }
}
