using System.Globalization;

namespace Route127.Bench.Common;

/// <summary>What the kernel says about one process: its resident memory, the memory of its cgroup and its CPU time.</summary>
public sealed record ProcessReading(long RssBytes, long? CgroupBytes, TimeSpan CpuTime);

/// <summary>
/// Reads another process through <c>/proc</c>. The tools do this from a container that shares the server's process
/// namespace, because the server's image has no shell and Docker Desktop hides the processes of its virtual machine.
/// </summary>
public static class ProcFs
{
    /// <summary>
    /// The kernel reports CPU time in clock ticks. Linux fixes them at 100 per second for user space on every
    /// architecture that .NET supports.
    /// </summary>
    private const double ClockTicksPerSecond = 100;

    /// <summary>
    /// Reads a process. The cgroup value needs a container that was started with <c>--cgroupns host</c>, and cgroup
    /// version 2. It is null otherwise.
    /// </summary>
    public static ProcessReading Read(int processId)
    {
        var root = $"/proc/{processId}";
        return new ProcessReading(
            ParseRssBytes(File.ReadAllText($"{root}/status")),
            ReadCgroupBytes(File.ReadAllText($"{root}/cgroup")),
            ParseCpuTime(File.ReadAllText($"{root}/stat")));
    }

    public static long ParseRssBytes(string status)
    {
        foreach (var line in status.AsSpan().EnumerateLines())
        {
            if (line.StartsWith("VmRSS:", StringComparison.Ordinal))
            {
                var value = line["VmRSS:".Length..].Trim();
                return long.Parse(value[..value.IndexOf(' ')], CultureInfo.InvariantCulture) * 1024;
            }
        }

        throw new InvalidDataException("The process has no VmRSS line, so it has exited.");
    }

    public static TimeSpan ParseCpuTime(string stat)
    {
        // The second field is the program name in brackets, and it can contain spaces and brackets. User and system
        // time are fields 14 and 15, so they are at index 11 and 12 after the name.
        var fields = stat[(stat.LastIndexOf(')') + 2)..].Split(' ');
        var ticks = long.Parse(fields[11], CultureInfo.InvariantCulture) + long.Parse(fields[12], CultureInfo.InvariantCulture);
        return TimeSpan.FromSeconds(ticks / ClockTicksPerSecond);
    }

    /// <summary>Returns the option in square brackets, which is how the kernel marks the one in use.</summary>
    public static string? ParseSelectedOption(string? options)
    {
        var start = options?.IndexOf('[') ?? -1;
        var end = options?.IndexOf(']') ?? -1;
        return start >= 0 && end > start ? options![(start + 1)..end] : null;
    }

    public static string? ParseCpuModel(string? cpuInfo)
    {
        if (cpuInfo is null)
        {
            return null;
        }

        var fields = cpuInfo.Split('\n')
            .Select(line => line.Split(':', 2, StringSplitOptions.TrimEntries))
            .Where(parts => parts.Length == 2)
            .DistinctBy(parts => parts[0])
            .ToDictionary(parts => parts[0], parts => parts[1]);

        // arm64 kernels give numbers instead of a name.
        return fields.GetValueOrDefault("model name")
            ?? (fields.TryGetValue("CPU implementer", out var implementer) && fields.TryGetValue("CPU part", out var part)
                ? $"arm64 implementer {implementer} part {part}"
                : null);
    }

    private static long? ReadCgroupBytes(string cgroup)
    {
        // Version 2 has one line, "0::<path>".
        var path = cgroup.Split('\n').FirstOrDefault(line => line.StartsWith("0::", StringComparison.Ordinal))?[3..].Trim();
        var file = $"/sys/fs/cgroup{path}/memory.current";

        // Without the host's cgroup namespace, the path is relative and starts with "/..".
        return path is null or "/" || path.StartsWith("/..", StringComparison.Ordinal) || !File.Exists(file)
            ? null
            : long.Parse(File.ReadAllText(file), CultureInfo.InvariantCulture);
    }
}
