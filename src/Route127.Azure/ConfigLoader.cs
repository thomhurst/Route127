using Microsoft.Extensions.Logging;
using Route127.Azure.Admin;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Azure;

/// <summary>A broker with the entities of a <c>Config.json</c>.</summary>
/// <param name="Broker">The broker.</param>
/// <param name="Clocks">The clocks of the broker.</param>
/// <param name="NamespaceName">The name of the namespace.</param>
internal sealed record ConfiguredBroker(IBroker Broker, BrokerClocks Clocks, string NamespaceName);

/// <summary>Creates a broker from the configuration in the options.</summary>
internal static partial class ConfigLoader
{
    // The only name that Microsoft documents for its emulator.
    private const string DefaultNamespaceName = "sbemulatorns";

    /// <summary>
    /// The part of the available memory that is the default budget. The rest is for garbage, buffers and native memory.
    /// Provisional, until https://github.com/thomhurst/Route127/issues/25 has measured the broker.
    /// </summary>
    private const int DefaultBudgetPercentage = 60;

    /// <summary>Reads the configuration in the options and creates its entities.</summary>
    /// <exception cref="ConfigFileException">The configuration cannot be used.</exception>
    public static async Task<ConfiguredBroker> LoadAsync(
        EmulatorServerOptions options, ILoggerFactory loggerFactory, CancellationToken cancellationToken)
    {
        if (options is { ConfigPath: not null, ConfigJson: not null })
        {
            throw new ArgumentException(
                $"Set {nameof(options.ConfigPath)} or {nameof(options.ConfigJson)}, but not both.", nameof(options));
        }

        var ruleCompiler = new RuleCompiler();
        var clocks = new BrokerClocks(TimeProvider.System, options.ConnectionTime);
        var logger = loggerFactory.CreateLogger(typeof(ConfigLoader));
        var broker = new Broker.Broker(
            clocks, new MessageRewriter(), new MessagePropertyReaderFactory(), ruleCompiler,
            memoryBudgetInBytes: options.MemoryBudgetInBytes ?? GetDefaultBudget());
        var json = options.ConfigPath is { } path
            ? await ReadFileAsync(path, cancellationToken).ConfigureAwait(false)
            : options.ConfigJson;
        if (json is null)
        {
            LogMemoryBudget(logger, broker.Memory, options);
            return new ConfiguredBroker(broker, clocks, DefaultNamespaceName);
        }

        var result = ConfigFileReader.Read(json);
        if (result.File is { } content)
        {
            options.LoggingConfigured?.Invoke(content.Logging);
        }

        foreach (var warning in result.Warnings)
        {
            LogWarning(logger, warning.Path, warning.Message);
        }

        var errors = ConfigFileValidator.GetErrors(result, ruleCompiler);
        if (errors.Count > 0)
        {
            throw new ConfigFileException(options.ConfigPath, errors);
        }

        // There are no errors, so there is a file.
        var file = result.File!;
        if (CreateEntities(file, broker.Namespace) is { } error)
        {
            throw new ConfigFileException(options.ConfigPath, [error]);
        }

        LogLoaded(logger, file.NamespaceName, file.Queues.Count, file.Topics.Count, file.Subscriptions.Count);
        LogMemoryBudget(logger, broker.Memory, options);

        return new ConfiguredBroker(broker, clocks, file.NamespaceName);
    }

    // In a container with a memory limit, .NET reports its heap limit here, which is 75% of that by default.
    private static long GetDefaultBudget() => GC.GetGCMemoryInfo().TotalAvailableMemoryBytes / 100 * DefaultBudgetPercentage;

    // Only after the configuration is known to be valid, so that an invalid one gives nothing but its errors.
    private static void LogMemoryBudget(ILogger logger, MemoryBudget memory, EmulatorServerOptions options) => LogMemoryBudget(
        logger, memory.LimitInBytes / (1024 * 1024),
        options.MemoryBudgetInBytes is null ? $"{DefaultBudgetPercentage}% of the available memory" : "the settings");

    private static async Task<string> ReadFileAsync(string path, CancellationToken cancellationToken)
    {
        try
        {
            return await File.ReadAllTextAsync(path, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            var reason = exception switch
            {
                // Its own error only says that access is denied.
                _ when Directory.Exists(path) =>
                    "It is a directory. Docker creates one when the file to mount does not exist on the host, so check that path.",
                FileNotFoundException or DirectoryNotFoundException => "The file does not exist.",
                UnauthorizedAccessException => "The user that runs the server is not allowed to read it.",
                _ => exception.Message.ReplaceLineEndings(" "),
            };
            throw new ConfigFileException(path, reason, exception);
        }
    }

    /// <summary>
    /// Creates every entity, forwarding targets first. Returns the first error. The values are already checked, so only a limit
    /// on the number of entities or filters can give one, and it would give the same error for every entity after it.
    /// </summary>
    private static ConfigFileProblem? CreateEntities(ConfigFile file, INamespaceManager entities)
    {
        foreach (var topic in file.Topics)
        {
            if (entities.CreateTopic(topic.Description) is { IsSuccess: false } refused)
            {
                return ToProblem(topic.Path, refused.Error);
            }
        }

        foreach (var queue in file.Queues)
        {
            if (entities.CreateQueue(queue.Description) is { IsSuccess: false } refused)
            {
                return ToProblem(queue.Path, refused.Error);
            }
        }

        foreach (var subscription in file.Subscriptions)
        {
            var description = subscription.Description;
            if (entities.CreateSubscription(description, subscription.Rules[0].Description) is { IsSuccess: false } refused)
            {
                return ToProblem(subscription.Path, refused.Error);
            }

            foreach (var rule in subscription.Rules.Skip(1))
            {
                if (entities.CreateRule(description.TopicName, description.Name, rule.Description) is { IsSuccess: false } error)
                {
                    return ToProblem(rule.Path, error);
                }
            }
        }

        return null;
    }

    private static ConfigFileProblem ToProblem(string path, BrokerError error) =>
        new(path, (error.Detail ?? error.Code.ToString()).ReplaceLineEndings(" "));

    [LoggerMessage(EventId = 9, Level = LogLevel.Information, Message = "Messages can use {BudgetMegabytes} MB of memory, from {BudgetSource}.")]
    private static partial void LogMemoryBudget(ILogger logger, long budgetMegabytes, string budgetSource);

    [LoggerMessage(EventId = 5, Level = LogLevel.Warning, Message = "Config.json: {Path}: {Problem}")]
    private static partial void LogWarning(ILogger logger, string path, string problem);

    [LoggerMessage(EventId = 6, Level = LogLevel.Information, Message = "Created namespace {NamespaceName} with {QueueCount} queues, {TopicCount} topics and {SubscriptionCount} subscriptions from Config.json.")]
    private static partial void LogLoaded(ILogger logger, string namespaceName, int queueCount, int topicCount, int subscriptionCount);
}
