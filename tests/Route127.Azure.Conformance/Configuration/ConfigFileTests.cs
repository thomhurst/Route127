using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Administration;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Configuration;

/// <summary>What an application sees of the entities in <c>Config.json</c>. Each test starts a container with its own file.</summary>
[Category("Container")]
public sealed class ConfigFileTests
{
    // The format:
    // https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/ServiceBus-Emulator/Schema/Config-schema.json
    private const string Json = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "sbemulatorns",
              "Queues": [{
                "Name": "queue",
                "Properties": {
                  "DefaultMessageTimeToLive": "PT1H", "LockDuration": "PT10S", "MaxDeliveryCount": 4, "RequiresSession": true,
                  "DeadLetteringOnMessageExpiration": true, "RequiresDuplicateDetection": true,
                  "DuplicateDetectionHistoryTimeWindow": "PT2M"
                }
              }],
              "Topics": [{
                "Name": "topic",
                "Properties": { "DefaultMessageTimeToLive": "PT2H", "RequiresDuplicateDetection": false },
                "Subscriptions": [
                  { "Name": "all", "Properties": { "LockDuration": "PT20S", "MaxDeliveryCount": 5 } },
                  {
                    "Name": "red",
                    "Rules": [
                      {
                        "Name": "by-color",
                        "Properties": {
                          "FilterType": "Sql", "SqlFilter": { "SqlExpression": "color = 'red'" },
                          "Action": { "SqlExpression": "SET size = 'large'" }
                        }
                      },
                      {
                        "Name": "by-label",
                        "Properties": {
                          "FilterType": "Correlation", "CorrelationFilter": { "Label": "red", "Properties": { "size": "small" } }
                        }
                      }
                    ]
                  }
                ]
              }]
            }],
            "Logging": { "Type": "Console" }
          }
        }
        """;

    [Test]
    public async Task Entities_have_the_options_and_rules_of_the_file_and_filter_messages(CancellationToken ct)
    {
        await using var container = await Route127Container.StartAsync(new() { ConfigJson = Json }, ct);
        var admin = new ServiceBusAdministrationClient(container.AdministrationConnectionString);

        QueueProperties queue = await admin.GetQueueAsync("queue", ct);
        await Assert.That((queue.DefaultMessageTimeToLive, queue.LockDuration, queue.MaxDeliveryCount, queue.DuplicateDetectionHistoryTimeWindow))
            .IsEqualTo((TimeSpan.FromHours(1), TimeSpan.FromSeconds(10), 4, TimeSpan.FromMinutes(2)));
        await Assert.That((queue.RequiresSession, queue.DeadLetteringOnMessageExpiration, queue.RequiresDuplicateDetection))
            .IsEqualTo((true, true, true));
        TopicProperties topic = await admin.GetTopicAsync("topic", ct);
        await Assert.That((topic.DefaultMessageTimeToLive, topic.RequiresDuplicateDetection)).IsEqualTo((TimeSpan.FromHours(2), false));
        SubscriptionProperties all = await admin.GetSubscriptionAsync("topic", "all", ct);
        await Assert.That((all.LockDuration, all.MaxDeliveryCount)).IsEqualTo((TimeSpan.FromSeconds(20), 5));

        await AdministrationExtensions.AssertSameAsync(
            await admin.GetRuleAsync("topic", "all", "$Default", ct), new CreateRuleOptions("$Default", new TrueRuleFilter()));
        var rules = await admin.GetRulesAsync("topic", "red", ct).ToListAsync(ct);
        await Assert.That(rules.Count).IsEqualTo(2);
        await AdministrationExtensions.AssertSameAsync(
            rules[0], new CreateRuleOptions("by-color", new SqlRuleFilter("color = 'red'")) { Action = new SqlRuleAction("SET size = 'large'") });
        await AdministrationExtensions.AssertSameAsync(
            rules[1], new CreateRuleOptions("by-label", new CorrelationRuleFilter { Subject = "red", ApplicationProperties = { ["size"] = "small" } }));

        await using var client = new ServiceBusClient(container.ConnectionString);
        await client.CreateSender("topic").SendMessagesAsync(
            [
                new ServiceBusMessage { MessageId = "blue", ApplicationProperties = { ["color"] = "blue" } },
                new ServiceBusMessage { MessageId = "red", ApplicationProperties = { ["color"] = "red" } },
            ],
            ct);
        var received = await client.CreateReceiver("topic", "red").ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That((received.MessageId, received.ApplicationProperties["size"])).IsEqualTo(("red", (object)"large"));
    }

    // The schema has neither property. A user of Microsoft's emulator has such a file, so it must not stop the server:
    // https://github.com/Azure/azure-service-bus-emulator-installer/issues/56
    [Test]
    [Category("Unconfirmed")]
    public async Task Partitioning_and_a_large_message_limit_give_a_warning_and_have_no_effect(CancellationToken ct)
    {
        const string Properties = """{ "EnablePartitioning": true, "MaxMessageSizeInKilobytes": 102400 }""";
        await using var container = await Route127Container.StartAsync(
            new()
            {
                ConfigJson = $$"""
                    {
                      "UserConfig": {
                        "Namespaces": [{
                          "Name": "sbemulatorns",
                          "Queues": [{ "Name": "queue", "Properties": {{Properties}} }],
                          "Topics": [{ "Name": "topic", "Properties": {{Properties}} }]
                        }]
                      }
                    }
                    """,
            },
            ct);
        var admin = new ServiceBusAdministrationClient(container.AdministrationConnectionString);

        QueueProperties queue = await admin.GetQueueAsync("queue", ct);
        TopicProperties topic = await admin.GetTopicAsync("topic", ct);

        await Assert.That((queue.EnablePartitioning, queue.MaxMessageSizeInKilobytes)).IsEqualTo((false, 256L));
        await Assert.That((topic.EnablePartitioning, topic.MaxMessageSizeInKilobytes)).IsEqualTo((false, 256L));
        string[] paths =
        [
            "Queues[0].Properties.EnablePartitioning", "Queues[0].Properties.MaxMessageSizeInKilobytes",
            "Topics[0].Properties.EnablePartitioning", "Topics[0].Properties.MaxMessageSizeInKilobytes",
        ];
        // The server writes its log in the background.
        await Eventually.AssertAsync(
            token => container.GetLogAsync(cancellationToken: token),
            log => paths.All(path => log.Contains($"$.UserConfig.Namespaces[0].{path}", StringComparison.Ordinal)),
            TimeSpan.FromMinutes(1),
            ct);
    }
}
