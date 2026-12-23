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

        // Aspire reads these paths before the event that checks the file. It runs neither program before that, so any file will do.
        builder.Configuration["DcpPublisher:CliPath"] = typeof(RunAsRoute127Tests).Assembly.Location;
        builder.Configuration["DcpPublisher:DashboardPath"] = typeof(RunAsRoute127Tests).Assembly.Location;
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
