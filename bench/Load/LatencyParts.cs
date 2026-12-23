using System.Globalization;
using Route127.Bench.Common;

namespace Route127.Bench.Load;

/// <summary>What one part of the latency can be.</summary>
internal enum LatencyPart
{
    /// <summary>A thread of the client runs, outside a system call.</summary>
    ClientCode,

    /// <summary>A thread of the client is in a system call. Sending on a socket also does the work of receiving at the other end.</summary>
    ClientSystemCalls,

    /// <summary>A thread of the client was woken and does not run yet.</summary>
    ClientWakeUps,

    ServerCode,

    ServerSystemCalls,

    ServerWakeUps,

    /// <summary>Another process, a kernel thread, or a thread that lost its CPU to another one.</summary>
    Other,
}

/// <summary>One message of a trace.</summary>
/// <param name="Microseconds">The time of each part, by the number of the part.</param>
/// <param name="ServerWaits">The threads of the server that were woken, from the last to the first.</param>
internal sealed record TracedMessage(double[] Microseconds, int ClientWakeUps, IReadOnlyList<TracedWakeUp> ServerWaits)
{
    public double Total { get; } = Microseconds.Sum();

    public int ServerWakeUps => ServerWaits.Count;
}

/// <summary>One thread of the server that was woken.</summary>
/// <param name="Reason">The code that woke it, or null when the trace has no call stack for it.</param>
/// <param name="Microseconds">How long it took until the thread ran.</param>
internal readonly record struct TracedWakeUp(string? Reason, double Microseconds);

/// <summary>
/// Splits the latency of messages into parts, from the events of the Linux scheduler. It starts where the client has read
/// the last answer for a message and goes back in time: through the running thread to where it was woken, then to the
/// thread that woke it, and so on, until the thread that starts the sends. The parts of that path are the whole time since
/// that thread first woke another one for the message.
/// </summary>
/// <remarks>
/// It needs messages that do not overlap, and a thread that starts the sends without ever sleeping. The raw client with one
/// connection at 500 messages per second has both, because it busy-waits for the last two milliseconds before each send.
/// </remarks>
internal sealed class LatencyParts
{
    /// <summary>The numbers of <c>recvfrom</c> and <c>recvmsg</c> on x64, and then on arm64. The other architecture uses none of them for a call that .NET makes.</summary>
    private static readonly int[] ReceiveCalls = [45, 47, 207, 212];

    /// <summary>The reason of a wake-up of the server by the client.</summary>
    private const string ClientReason = "client";

    /// <summary>Two starts that are closer belong to the same message.</summary>
    private const double SameMessageSeconds = 0.000_5;

    /// <summary>With more dropped messages than this, the others may not be typical.</summary>
    private const double MaxDroppedPercent = 20;

    private readonly Dictionary<int, TracedThread> _threads = [];
    private readonly List<double> _starts = [];
    private readonly List<(TracedThread Thread, double Time)> _answers = [];
    private readonly List<TracedMessage> _messages = [];
    private readonly int _server;
    private readonly int _client;

    private LatencyParts(int server, int client)
    {
        _server = server;
        _client = client;
    }

    public IReadOnlyList<TracedMessage> Messages => _messages;

    /// <summary>Messages whose path could not be followed, for example because an interrupt woke a thread.</summary>
    public int Dropped { get; private set; }

    private double DroppedPercent => 100.0 * Dropped / (_messages.Count + Dropped);

    /// <param name="lines">The output of <c>perf script -F pid,tid,cpu,time,event,trace</c>, in the order of time.</param>
    /// <exception cref="InvalidDataException">The trace does not have what the analysis needs.</exception>
    public static LatencyParts Read(IEnumerable<string> lines, int serverProcess, int clientProcess)
    {
        var parts = new LatencyParts(serverProcess, clientProcess);
        var wakes = new List<(TracedThread Waker, double Time)>();
        double? first = null;
        var last = 0.0;
        var lost = 0L;
        List<string>? stack = null;
        foreach (var line in lines)
        {
            if (SchedulerEvent.TryParse(line) is not { } entry)
            {
                // The call stack of an event follows it, one function in each line.
                if (stack is not null && WakeUpReason.TryParseFrame(line) is { } frame)
                {
                    stack.Add(frame);
                }
            }
            else
            {
                if (entry.Kind == SchedulerEventKind.Lost)
                {
                    lost += entry.Result;
                    continue;
                }

                first ??= entry.Time;
                last = entry.Time;
                stack = entry.Kind == SchedulerEventKind.Wake && entry.Process == serverProcess ? [] : null;
                parts.Add(entry, wakes, stack);
            }
        }

        // Without a wake-up or the end of a call, the path can lead to the wrong thread, and the parts would look right.
        if (lost > 0)
        {
            throw new InvalidDataException($"The kernel lost {lost} events of the trace, so the parts can be wrong. Trace again with less other work on the machine, or with a larger buffer.");
        }

        // The thread that starts the sends busy-waits, so no other thread of the client runs for nearly as long.
        var starter = parts._threads.Values.Where(thread => thread.Process == clientProcess).MaxBy(thread => thread.RunningSeconds(last));
        if (starter is null || starter.RunningSeconds(last) < (last - first) / 2)
        {
            throw new InvalidDataException("No thread of the client runs all the time, so the start of a message is unknown. Trace a latency run of the raw client with a rate of 500.");
        }

        foreach (var (waker, time) in wakes)
        {
            if (waker == starter && (parts._starts.Count == 0 || time - parts._starts[^1] > SameMessageSeconds))
            {
                parts._starts.Add(time);
            }
        }

        parts.FollowMessages(starter);
        return parts._messages.Count == 0 ? throw new InvalidDataException("The trace has no message that could be followed.") : parts;
    }

    /// <summary>Refuses a trace that does not describe the measurement, because its parts would look right.</summary>
    /// <param name="measured">The messages of the measurement. The trace also has some of the warm-up, so it has more.</param>
    /// <exception cref="InvalidDataException">The trace is too short, or too few of its messages could be followed.</exception>
    public void RequireMeasurement(double measured)
    {
        if (_messages.Count + Dropped < measured)
        {
            throw new InvalidDataException($"The trace has {_messages.Count + Dropped} messages and the measurement {measured}, so the trace does not cover it. Start the trace earlier.");
        }

        if (DroppedPercent > MaxDroppedPercent)
        {
            throw new InvalidDataException($"The path of {Dropped} of {_messages.Count + Dropped} messages could not be followed, so the parts may not describe the usual message. Trace again with less other work on the machine.");
        }
    }

    /// <summary>
    /// The mean of each part, over the half of the messages whose latency is nearest to the median. The medians of the parts
    /// would not add up, and a few very slow messages would decide a mean of all.
    /// </summary>
    public IReadOnlyList<Metric> ToMetrics()
    {
        var ordered = _messages.OrderBy(message => message.Total).ToArray();
        var middle = ordered[(ordered.Length / 4)..(ordered.Length - (ordered.Length / 4))];
        var metrics = new List<Metric>
        {
            new("traced-latency-p50", "us", Percentiles.Median([.. ordered.Select(message => message.Total)]), Better.Lower,
                "From the wake-up of the first sending thread. Tracing changes it."),
        };
        foreach (var part in Enum.GetValues<LatencyPart>())
        {
            metrics.Add(new Metric(NameOf(part), "us", middle.Average(message => message.Microseconds[(int)part]), Better.Lower));
        }

        metrics.Add(new Metric("client-threads-woken", "threads", middle.Average(message => message.ClientWakeUps), Better.Lower, "For each message, one after the other."));
        metrics.Add(new Metric("server-threads-woken", "threads", middle.Average(message => message.ServerWakeUps), Better.Lower, "For each message, one after the other."));
        // Only a trace with call stacks has reasons.
        var waits = middle.SelectMany(message => message.ServerWaits).ToArray();
        if (waits.Any(wait => wait.Reason is not (null or ClientReason)))
        {
            foreach (var reason in waits.GroupBy(wait => wait.Reason ?? "unknown").OrderByDescending(reason => reason.Count()))
            {
                metrics.Add(new Metric($"woken-by {reason.Key}", "threads", (double)reason.Count() / middle.Length, Better.Lower, "Threads of the server, for each message."));
                metrics.Add(new Metric($"wait-after {reason.Key}", "us", reason.Average(wait => wait.Microseconds), Better.Lower, "For each of these threads, until it runs."));
            }
        }

        metrics.Add(new Metric("messages", "messages", _messages.Count, Better.Neither));
        metrics.Add(new Metric("messages-dropped", "messages", Dropped, Better.Neither, "Their path could not be followed."));
        metrics.Add(new Metric("messages-dropped-share", "%", DroppedPercent, Better.Neither, "When it is high, the parts describe only some of the messages."));
        return metrics;
    }

    private static string NameOf(LatencyPart part) => part switch
    {
        LatencyPart.ClientCode => "client-code",
        LatencyPart.ClientSystemCalls => "client-system-calls",
        LatencyPart.ClientWakeUps => "client-wake-ups",
        LatencyPart.ServerCode => "server-code",
        LatencyPart.ServerSystemCalls => "server-system-calls",
        LatencyPart.ServerWakeUps => "server-wake-ups",
        _ => "other",
    };

    private void Add(SchedulerEvent entry, List<(TracedThread Waker, double Time)> wakes, IReadOnlyList<string>? stack)
    {
        // The idle task has the same number on every CPU, so it cannot be followed.
        var thread = entry.Thread == 0 ? null : ThreadOf(entry.Thread);
        thread?.Process = entry.Process;
        switch (entry.Kind)
        {
            case SchedulerEventKind.Switch:
                thread?.SwitchOut(entry.Time, entry.StillRunnable);
                if (entry.Other != 0)
                {
                    ThreadOf(entry.Other).SwitchIn(entry.Time);
                }

                break;
            case SchedulerEventKind.Wake:
                // A thread can only wake another one in a system call. Outside of one, an interrupt did it, and the kernel
                // names the thread that was interrupted. That is often the starter, because it is always running.
                if (thread is { InCall: false } && (entry.Process == _server || entry.Process == _client))
                {
                    thread = null;
                }

                ThreadOf(entry.Other).Wake(entry.Time, thread, stack);
                if (thread is not null && entry.Process == _client)
                {
                    wakes.Add((thread, entry.Time));
                }

                break;
            case SchedulerEventKind.CallStart when entry.Process == _server || entry.Process == _client:
                thread!.StartCall(entry.Time);
                break;
            case SchedulerEventKind.CallEnd when entry.Process == _server || entry.Process == _client:
                thread!.EndCall(entry.Time);
                if (entry.Process == _client && entry.Result > 0 && ReceiveCalls.Contains(entry.Other))
                {
                    _answers.Add((thread, entry.Time));
                }

                break;
        }
    }

    private TracedThread ThreadOf(int id)
    {
        if (!_threads.TryGetValue(id, out var thread))
        {
            _threads.Add(id, thread = new TracedThread());
        }

        return thread;
    }

    private void FollowMessages(TracedThread starter)
    {
        var next = 0;
        for (var index = 0; index + 1 < _starts.Count; index++)
        {
            (TracedThread Thread, double Time)? answer = null;
            while (next < _answers.Count && _answers[next].Time < _starts[index + 1])
            {
                answer = _answers[next].Time > _starts[index] ? _answers[next] : answer;
                next++;
            }

            if (answer is { } found && Follow(found.Thread, found.Thread.EndOfWork(found.Time), starter, _starts[index]) is { } message)
            {
                _messages.Add(message);
            }
            else
            {
                Dropped++;
            }
        }
    }

    /// <summary>Goes back from the end of a message to its start. Returns null when the path does not lead there.</summary>
    private TracedMessage? Follow(TracedThread thread, double end, TracedThread starter, double start)
    {
        var microseconds = new double[Enum.GetValues<LatencyPart>().Length];
        var clientWakeUps = 0;
        var serverWaits = new List<TracedWakeUp>();
        var time = end;
        void Count(LatencyPart part, double seconds) => microseconds[(int)part] += seconds * 1_000_000;

        while (thread != starter)
        {
            var isClient = thread.Process == _client;
            var isServer = thread.Process == _server;
            if (time < start || thread.FindRun(time) is not { } index)
            {
                return null;
            }

            var run = thread.Runs[index];
            var inCalls = thread.SecondsInCalls(run.Start, time);
            Count(isClient ? LatencyPart.ClientCode : isServer ? LatencyPart.ServerCode : LatencyPart.Other, time - run.Start - inCalls);
            Count(isClient ? LatencyPart.ClientSystemCalls : isServer ? LatencyPart.ServerSystemCalls : LatencyPart.Other, inCalls);
            if (run.Waker is { } waker)
            {
                Count(isClient ? LatencyPart.ClientWakeUps : isServer ? LatencyPart.ServerWakeUps : LatencyPart.Other, run.Start - run.WokenAt);
                clientWakeUps += isClient ? 1 : 0;
                if (isServer)
                {
                    var reason = waker.Process == _client ? ClientReason : run.WakerStack is { } stack ? WakeUpReason.Find(stack) : null;
                    serverWaits.Add(new TracedWakeUp(reason, (run.Start - run.WokenAt) * 1_000_000));
                }

                (thread, time) = (waker, run.WokenAt);
            }
            else if (index > 0 && thread.Runs[index - 1].StillRunnable)
            {
                // Another thread took the CPU, and the work before that is still part of the path.
                var lost = thread.Runs[index - 1].End;
                Count(LatencyPart.Other, run.Start - lost);
                time = lost;
            }
            else
            {
                return null;
            }
        }

        if (time < start)
        {
            return null;
        }

        // The starter can wake another thread first, or need time before it wakes the one that the path came from. It can lose
        // its CPU in that time too. Without a known start of its run, it has run since before the trace.
        while (true)
        {
            var index = starter.FindRun(time);
            var from = index is { } known ? Math.Max(start, starter.Runs[known].Start) : start;
            var inCalls = starter.SecondsInCalls(from, time);
            Count(LatencyPart.ClientCode, time - from - inCalls);
            Count(LatencyPart.ClientSystemCalls, inCalls);
            if (from <= start)
            {
                return new TracedMessage(microseconds, clientWakeUps, serverWaits);
            }

            // When it slept instead, it waited for something that this path does not have.
            if (index is not > 0 || starter.Runs[index.Value - 1] is not { StillRunnable: true } previous)
            {
                return null;
            }

            Count(LatencyPart.Other, from - previous.End);
            time = previous.End;
        }
    }

    /// <summary>What one thread did. All times are in seconds, and all lists in the order of time.</summary>
    private sealed class TracedThread
    {
        private readonly List<(double Start, double End)> _calls = [];
        private double? _callStart;
        private (double Time, TracedThread? Waker, IReadOnlyList<string>? Stack)? _wake;

        public int Process { get; set; }

        public List<Run> Runs { get; } = [];

        public bool InCall => _callStart is not null;

        public void SwitchIn(double time)
        {
            Runs.Add(new Run(time, double.PositiveInfinity, false, _wake?.Waker, _wake?.Time ?? time, _wake?.Stack));
            _wake = null;
        }

        public void SwitchOut(double time, bool stillRunnable)
        {
            if (stillRunnable)
            {
                // It was woken before it slept, and does not sleep now either.
                _wake = null;
            }

            if (Runs.Count == 0)
            {
                // It has run since before the trace.
                Runs.Add(new Run(double.NegativeInfinity, time, stillRunnable, null, 0, null));
                return;
            }

            Runs[^1] = Runs[^1] with { End = time, StillRunnable = stillRunnable };
        }

        /// <summary>The last wake-up before a run counts. An earlier one came before the thread slept, and had no effect.</summary>
        public void Wake(double time, TracedThread? waker, IReadOnlyList<string>? stack) => _wake = (time, waker, stack);

        public void StartCall(double time) => _callStart = time;

        public void EndCall(double time)
        {
            // A call that started before the trace has lasted for the whole time.
            _calls.Add((_callStart ?? double.NegativeInfinity, time));
            _callStart = null;
        }

        /// <summary>How long the thread ran. A thread that never left its CPU has no event that says so, except its calls.</summary>
        public double RunningSeconds(double end)
        {
            if (Runs.Count == 0)
            {
                return _calls.Count == 0 ? 0 : end - _calls[0].End;
            }

            var first = _calls.Count == 0 ? Runs[0].End : Math.Min(_calls[0].End, Runs[0].End);
            return Runs.Sum(run => Math.Min(run.End, end) - (double.IsNegativeInfinity(run.Start) ? first : run.Start));
        }

        /// <summary>When the thread did something else after a time: its next call, or the end of its run.</summary>
        public double EndOfWork(double time)
        {
            var call = LastAtOrBefore(_calls.Count, index => _calls[index].Start, time) + 1;
            var next = call < _calls.Count ? _calls[call].Start : double.PositiveInfinity;
            var end = FindRun(time) is { } run ? Runs[run].End : double.PositiveInfinity;
            return Math.Min(next, end) is var found && double.IsPositiveInfinity(found) ? time : found;
        }

        /// <summary>Returns the number of the run at a time, or null when the trace does not have its start.</summary>
        public int? FindRun(double time)
        {
            var index = LastAtOrBefore(Runs.Count, item => Runs[item].Start, time);
            return index < 0 || double.IsNegativeInfinity(Runs[index].Start) ? null : index;
        }

        public double SecondsInCalls(double from, double to)
        {
            var seconds = _callStart is { } open && open < to ? to - Math.Max(open, from) : 0;
            for (var index = LastAtOrBefore(_calls.Count, item => _calls[item].Start, to); index >= 0 && _calls[index].End > from; index--)
            {
                seconds += Math.Min(_calls[index].End, to) - Math.Max(_calls[index].Start, from);
            }

            return seconds;
        }

        private static int LastAtOrBefore(int count, Func<int, double> timeOf, double time)
        {
            var (low, high) = (0, count);
            while (low < high)
            {
                var middle = (low + high) / 2;
                if (timeOf(middle) <= time)
                {
                    low = middle + 1;
                }
                else
                {
                    high = middle;
                }
            }

            return low - 1;
        }
    }

    /// <summary>One time on a CPU.</summary>
    /// <param name="StillRunnable">The thread did not end the run itself.</param>
    /// <param name="Waker">Null when the thread did not sleep before the run, or an idle CPU woke it.</param>
    /// <param name="WakerStack">The functions of the server that woke it, from the innermost. The trace adds them after the event.</param>
    private readonly record struct Run(double Start, double End, bool StillRunnable, TracedThread? Waker, double WokenAt, IReadOnlyList<string>? WakerStack);
}
