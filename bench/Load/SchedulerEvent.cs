using System.Globalization;

namespace Route127.Bench.Load;

internal enum SchedulerEventKind
{
    /// <summary>A CPU changes to <see cref="SchedulerEvent.Other"/>.</summary>
    Switch,

    /// <summary>The thread wakes <see cref="SchedulerEvent.Other"/>.</summary>
    Wake,

    /// <summary>A system call starts.</summary>
    CallStart,

    /// <summary>The system call with the number <see cref="SchedulerEvent.Other"/> ends.</summary>
    CallEnd,

    /// <summary>The kernel could not record <see cref="SchedulerEvent.Result"/> events, because the buffer was full.</summary>
    Lost,
}

/// <summary>One line of <c>perf script</c>. The time is in seconds.</summary>
/// <param name="Other">Another thread, or the number of a system call.</param>
internal readonly record struct SchedulerEvent(SchedulerEventKind Kind, int Process, int Thread, double Time, int Other, bool StillRunnable, long Result)
{
    /// <summary>Returns null for a line that is not one of the events.</summary>
    /// <exception cref="InvalidDataException">The line is one of the events, in a format that this does not know.</exception>
    public static SchedulerEvent? TryParse(string line)
    {
        // 4731/4783    [009] 70469.373079928:     sched:sched_switch: prev_comm=.NET Sockets prev_pid=4783 ...
        var text = line.AsSpan().Trim();
        var cpu = text.IndexOf('[');
        var separator = text.IndexOf(": ");
        if (cpu < 0 || separator < cpu)
        {
            return null;
        }

        var head = text[..separator];
        var rest = text[(separator + 2)..].TrimStart();
        const string lost = "PERF_RECORD_LOST lost ";
        if (rest.StartsWith(lost))
        {
            return long.TryParse(rest[lost.Length..], CultureInfo.InvariantCulture, out var count)
                ? new SchedulerEvent(SchedulerEventKind.Lost, 0, 0, 0, 0, false, count)
                : throw new InvalidDataException($"The trace has a line in an unknown format: {line}");
        }

        var nameEnd = rest.IndexOf(": ");
        if (nameEnd < 0)
        {
            return null;
        }

        var details = rest[(nameEnd + 2)..].Trim();
        SchedulerEventKind kind;
        switch (rest[..nameEnd])
        {
            case "sched:sched_switch":
                kind = SchedulerEventKind.Switch;
                break;
            case "sched:sched_waking":
                kind = SchedulerEventKind.Wake;
                break;
            case "raw_syscalls:sys_enter":
                kind = SchedulerEventKind.CallStart;
                break;
            case "raw_syscalls:sys_exit":
                kind = SchedulerEventKind.CallEnd;
                break;
            default:
                return null;
        }

        try
        {
            var ids = head[..cpu].Trim();
            var slash = ids.IndexOf('/');
            var process = ParseNumber(ids[..slash]);
            var thread = ParseNumber(ids[(slash + 1)..]);
            var time = double.Parse(head[(head.IndexOf(']') + 1)..], CultureInfo.InvariantCulture);
            return kind switch
            {
                // A name can contain spaces, so the fields are found from the last one that has the name.
                SchedulerEventKind.Switch => new SchedulerEvent(
                    kind, process, thread, time, ParseNumber(ValueOf(details, " next_pid=")), ValueOf(details, " prev_state=").StartsWith("R"), 0),
                SchedulerEventKind.Wake => new SchedulerEvent(kind, process, thread, time, ParseNumber(ValueOf(details, " pid=")), false, 0),
                SchedulerEventKind.CallStart => new SchedulerEvent(kind, process, thread, time, 0, false, 0),
                _ => new SchedulerEvent(
                    kind, process, thread, time, ParseNumber(details["NR ".Length..details.IndexOf(" =")]), false,
                    long.Parse(ValueOf(details, " = "), CultureInfo.InvariantCulture)),
            };
        }
        catch (Exception exception) when (exception is FormatException or ArgumentOutOfRangeException)
        {
            throw new InvalidDataException($"The trace has a line in an unknown format: {line}", exception);
        }
    }

    private static int ParseNumber(ReadOnlySpan<char> text) => int.Parse(text, CultureInfo.InvariantCulture);

    private static ReadOnlySpan<char> ValueOf(ReadOnlySpan<char> details, string field)
    {
        var start = details.LastIndexOf(field);
        if (start < 0)
        {
            throw new FormatException($"The field{field} is missing.");
        }

        // With call stacks, perf adds an address and a function to the end of a line without one.
        var value = details[(start + field.Length)..];
        var end = value.IndexOf(' ');
        return end < 0 ? value : value[..end];
    }
}
