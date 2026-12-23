using System.Globalization;

namespace Route127.Bench.Common;

/// <summary>What the kernel says about one process: its resident memory, the memory of its cgroup and its CPU time.</summary>
public sealed record ProcessReading(long RssBytes, long? CgroupBytes, TimeSpan CpuTime);

/// <summary>The highest values so far, as the kernel recorded them.</summary>
/// <param name="CgroupLimitHits">How often the cgroup reached its limit, so that the kernel had to free memory first.</param>
public sealed record ProcessPeak(long RssBytes, long? CgroupBytes, long? CgroupLimitHits);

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
            ParseNumber(ReadCgroupFile(File.ReadAllText($"{root}/cgroup"), "memory.current")),
            ParseCpuTime(File.ReadAllText($"{root}/stat")));
    }

    /// <summary>Reads the peaks of a process. The cgroup values need the same as for <see cref="Read"/>, and Linux 5.19.</summary>
    public static ProcessPeak ReadPeak(int processId)
    {
        var root = $"/proc/{processId}";
        var cgroup = File.ReadAllText($"{root}/cgroup");
        return new ProcessPeak(
            ParsePeakRssBytes(File.ReadAllText($"{root}/status")),
            ParseNumber(ReadCgroupFile(cgroup, "memory.peak")),
            ParseLimitHits(ReadCgroupFile(cgroup, "memory.events")));
    }

    public static long ParseRssBytes(string status) => ParseStatusBytes(status, "VmRSS:");

    public static long ParsePeakRssBytes(string status) => ParseStatusBytes(status, "VmHWM:");

    /// <summary>Reads the line <c>max</c> of the file <c>memory.events</c>.</summary>
    public static long? ParseLimitHits(string? events) => ParseNumber(
        events?.Split('\n').FirstOrDefault(line => line.StartsWith("max ", StringComparison.Ordinal))?["max ".Length..]);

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

    private static long ParseStatusBytes(string status, string name)
    {
        foreach (var line in status.AsSpan().EnumerateLines())
        {
            if (line.StartsWith(name, StringComparison.Ordinal))
            {
                var value = line[name.Length..].Trim();
                return long.Parse(value[..value.IndexOf(' ')], CultureInfo.InvariantCulture) * 1024;
            }
        }

        throw new InvalidDataException($"The process has no {name.TrimEnd(':')} line, so it has exited.");
    }

    private static long? ParseNumber(string? text) => text is null ? null : long.Parse(text, CultureInfo.InvariantCulture);

    /// <summary>Returns the content of a file of the cgroup, or null when it is not readable.</summary>
    private static string? ReadCgroupFile(string cgroup, string name)
    {
        // Version 2 has one line, "0::<path>".
        var path = cgroup.Split('\n').FirstOrDefault(line => line.StartsWith("0::", StringComparison.Ordinal))?[3..].Trim();
        var file = $"/sys/fs/cgroup{path}/{name}";

        // Without the host's cgroup namespace, the path is relative and starts with "/..".
        return path is null or "/" || path.StartsWith("/..", StringComparison.Ordinal) || !File.Exists(file) ? null : File.ReadAllText(file);
    }
}
