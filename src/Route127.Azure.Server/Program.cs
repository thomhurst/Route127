using Route127.Azure.Server.Logging;
using Route127.Azure.Tls;

namespace Route127.Azure.Server;

internal static class Program
{
    internal static async Task<int> Main(string[] args)
    {
        if (args is not ([] or ["healthcheck"]))
        {
            return Fail("Usage: route127-azure [healthcheck]");
        }

        if (!EmulatorPorts.TryParseHttpPort(Environment.GetEnvironmentVariable(EmulatorPorts.HttpPortVariable), out var httpPort, out var error))
        {
            return Fail(error);
        }

        if (args is ["healthcheck"])
        {
            return await HealthCheckCommand.RunAsync(httpPort, HealthCheckCommand.Timeout);
        }

        if (!LogLevelSetting.TryParse(Environment.GetEnvironmentVariable(LogLevelSetting.Variable), out var logLevel, out error))
        {
            return Fail(error);
        }

        var available = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
        if (!MemoryBudgetSetting.TryParse(
            Environment.GetEnvironmentVariable(MemoryBudgetSetting.Variable), available, out var memoryBudget, out error))
        {
            return Fail(error);
        }

        if (!TierSetting.TryParse(Environment.GetEnvironmentVariable(TierSetting.Variable), out var tier, out error))
        {
            return Fail(error);
        }

        if (!TlsSettings.TryParse(Environment.GetEnvironmentVariable, httpPort, out var tls, out error))
        {
            return Fail(error);
        }

        try
        {
            return await ServerCommand.RunAsync(httpPort, logLevel, memoryBudget, tier, tls);
        }
        catch (TlsOptionsException exception)
        {
            return Fail(TlsSettings.Describe(exception));
        }
        catch (ConfigFileException exception)
        {
            // Has a line for each error.
            Console.Error.WriteLine(exception.Message);
            return 1;
        }
        catch (Exception exception)
        {
            return Fail($"Route127 failed: {exception.Message}");
        }
    }

    private static int Fail(string message)
    {
        Console.Error.WriteLine(message.ReplaceLineEndings(" "));
        return 1;
    }
}
