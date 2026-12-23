using Route127.Bench.Common;
using Route127.Bench.Load;

namespace Route127.Bench.Tests;

public class LatencyPartsTests
{
    private const int Server = 100;
    private const int Client = 200;

    // The thread of the client that starts the sends, and one that sends and reads the answers.
    private const int Starter = 200;
    private const int Worker = 201;

    /// <summary>
    /// One message, in microseconds after its start. The worker wakes after 10, runs for 5, and is in a call for 20, where it
    /// wakes the server after 15. The server wakes after 30, runs for 7 and is in a call for 10, at the end of which it wakes
    /// the client. That needs 40 to wake, reads the answer in 3 and handles it in 6.
    /// </summary>
    private static readonly (double At, string Line)[] Message =
    [
        (0, $"{Client}/{Starter} [000] {{0}}: raw_syscalls:sys_enter: NR 98 (aaaadde5f380, 81, 1, 0, 0, 0)"),
        (0, $"{Client}/{Starter} [000] {{0}}: sched:sched_waking: comm=.NET TP Worker pid={Worker} prio=120 target_cpu=001"),
        (1, $"{Client}/{Starter} [000] {{0}}: raw_syscalls:sys_exit: NR 98 = 1"),
        (10, $"0/0 [001] {{0}}: sched:sched_switch: prev_comm=swapper/1 prev_pid=0 prev_prio=120 prev_state=R ==> next_comm=.NET TP Worker next_pid={Worker} next_prio=120"),
        (15, $"{Client}/{Worker} [001] {{0}}: raw_syscalls:sys_enter: NR 206 (29, ffbf74400050, 51, 0, 0, 0)"),
        (30, $"{Client}/{Worker} [001] {{0}}: sched:sched_waking: comm=.NET Sockets pid={Server} prio=120 target_cpu=002"),
        (35, $"{Client}/{Worker} [001] {{0}}: raw_syscalls:sys_exit: NR 206 = 81"),
        (36, $"{Client}/{Worker} [001] {{0}}: sched:sched_switch: prev_comm=.NET TP Worker prev_pid={Worker} prev_prio=120 prev_state=S ==> next_comm=swapper/1 next_pid=0 next_prio=120"),
        (60, $"0/0 [002] {{0}}: sched:sched_switch: prev_comm=swapper/2 prev_pid=0 prev_prio=120 prev_state=R ==> next_comm=.NET Sockets next_pid={Server} next_prio=120"),
        (67, $"{Server}/{Server} [002] {{0}}: raw_syscalls:sys_enter: NR 206 (29, ffbf74400050, 51, 0, 0, 0)"),
        (77, $"{Server}/{Server} [002] {{0}}: sched:sched_waking: comm=.NET TP Worker pid={Worker} prio=120 target_cpu=001"),
        (78, $"{Server}/{Server} [002] {{0}}: raw_syscalls:sys_exit: NR 206 = 31"),
        (79, $"{Server}/{Server} [002] {{0}}: sched:sched_switch: prev_comm=.NET Sockets prev_pid={Server} prev_prio=120 prev_state=S ==> next_comm=swapper/2 next_pid=0 next_prio=120"),
        (117, $"0/0 [001] {{0}}: sched:sched_switch: prev_comm=swapper/1 prev_pid=0 prev_prio=120 prev_state=R ==> next_comm=.NET TP Worker next_pid={Worker} next_prio=120"),
        (117, $"{Client}/{Worker} [001] {{0}}: raw_syscalls:sys_enter: NR 207 (29, ffbf74065a88, 10000, 0, 0, 0)"),
        (120, $"{Client}/{Worker} [001] {{0}}: raw_syscalls:sys_exit: NR 207 = 31"),
        (126, $"{Client}/{Worker} [001] {{0}}: raw_syscalls:sys_enter: NR 207 (29, ffbf74065a88, 10000, 0, 0, 0)"),
        (127, $"{Client}/{Worker} [001] {{0}}: raw_syscalls:sys_exit: NR 207 = -11"),
        (130, $"{Client}/{Worker} [001] {{0}}: sched:sched_switch: prev_comm=.NET TP Worker prev_pid={Worker} prev_prio=120 prev_state=S ==> next_comm=swapper/1 next_pid=0 next_prio=120"),
    ];

    /// <summary>
    /// The message, but the starter wakes another thread 8 before the worker. Between the two wake-ups it loses its CPU for 2
    /// outside a call and for 1 in a call. It runs for 2 outside calls and for 3 in them.
    /// </summary>
    private static readonly (double At, string Line)[] InterruptedStarter =
    [
        (-8, $"{Client}/{Starter} [000] {{0}}: raw_syscalls:sys_enter: NR 98 (aaaadde5f380, 81, 1, 0, 0, 0)"),
        (-8, $"{Client}/{Starter} [000] {{0}}: sched:sched_waking: comm=.NET TP Worker pid=202 prio=120 target_cpu=003"),
        (-7, $"{Client}/{Starter} [000] {{0}}: raw_syscalls:sys_exit: NR 98 = 1"),
        (-6, $"{Client}/{Starter} [000] {{0}}: sched:sched_switch: prev_comm=dotnet prev_pid={Starter} prev_prio=120 prev_state=R+ ==> next_comm=other next_pid=300 next_prio=120"),
        (-4, $"300/300 [000] {{0}}: sched:sched_switch: prev_comm=other prev_pid=300 prev_prio=120 prev_state=S ==> next_comm=dotnet next_pid={Starter} next_prio=120"),
        (-3, $"{Client}/{Starter} [000] {{0}}: raw_syscalls:sys_enter: NR 98 (aaaadde5f380, 81, 1, 0, 0, 0)"),
        (-2, $"{Client}/{Starter} [000] {{0}}: sched:sched_switch: prev_comm=dotnet prev_pid={Starter} prev_prio=120 prev_state=R+ ==> next_comm=other next_pid=300 next_prio=120"),
        (-1, $"300/300 [000] {{0}}: sched:sched_switch: prev_comm=other prev_pid=300 prev_prio=120 prev_state=S ==> next_comm=dotnet next_pid={Starter} next_prio=120"),
        .. Message[1..],
    ];

    [Test]
    public async Task Follows_a_message_from_its_last_answer_to_its_start()
    {
        var parts = LatencyParts.Read(TraceOf(messages: 5), Server, Client);

        // Nothing says where the last message ends.
        await Assert.That(parts.Messages.Count).IsEqualTo(4);
        await Assert.That(parts.Dropped).IsEqualTo(0);
        await Assert.That(parts.Messages.All(message => message is { ClientWakeUps: 2, ServerWakeUps: 1 })).IsTrue();
        await AssertPartsAsync(parts, clientCode: 5 + 6, clientCalls: 15 + 3, clientWakeUps: 10 + 40, serverCode: 7, serverCalls: 10, serverWakeUps: 30, other: 0);
        await Assert.That(ValueOf(parts, "traced-latency-p50")).IsEqualTo(126).Within(0.01);
    }

    [Test]
    public async Task A_thread_that_loses_its_CPU_is_still_followed()
    {
        // Another process takes the CPU of the server for 3 of the 7 microseconds before its call.
        (double, string)[] interruption =
        [
            (62, $"{Server}/{Server} [002] {{0}}: sched:sched_switch: prev_comm=.NET Sockets prev_pid={Server} prev_prio=120 prev_state=R+ ==> next_comm=other next_pid=300 next_prio=120"),
            (65, $"300/300 [002] {{0}}: sched:sched_switch: prev_comm=other prev_pid=300 prev_prio=120 prev_state=S ==> next_comm=.NET Sockets next_pid={Server} next_prio=120"),
        ];

        var parts = LatencyParts.Read(TraceOf(messages: 3, [.. Message, .. interruption]), Server, Client);

        await Assert.That(parts.Dropped).IsEqualTo(0);
        await AssertPartsAsync(parts, clientCode: 11, clientCalls: 18, clientWakeUps: 50, serverCode: 4, serverCalls: 10, serverWakeUps: 30, other: 3);
    }

    [Test]
    public async Task A_message_whose_path_ends_at_an_idle_CPU_is_dropped()
    {
        var lines = TraceOf(messages: 4).ToArray();
        // A timer wakes the server for the first message.
        var wake = Array.FindIndex(lines, line => line.Contains($"sched_waking: comm=.NET Sockets pid={Server}", StringComparison.Ordinal));
        lines[wake] = lines[wake].Replace($"{Client}/{Worker} ", "0/0 ", StringComparison.Ordinal);

        var parts = LatencyParts.Read(lines, Server, Client);

        await Assert.That(parts.Dropped).IsEqualTo(1);
        await Assert.That(parts.Messages.Count).IsEqualTo(2);
        await Assert.That(ValueOf(parts, "messages-dropped-share")).IsEqualTo(100.0 / 3).Within(0.01);
    }

    [Test]
    public async Task An_interrupt_is_not_a_wake_up_by_the_thread_that_it_interrupts()
    {
        // A timer interrupts the busy starter. It wakes another process between two messages, and the server for the first one.
        var lines = TraceOf(messages: 4, [.. Message, (1_000, $"{Client}/{Starter} [000] {{0}}: sched:sched_waking: comm=other pid=300 prio=120 target_cpu=003")]).ToArray();
        var wake = Array.FindIndex(lines, line => line.Contains($"sched_waking: comm=.NET Sockets pid={Server}", StringComparison.Ordinal));
        lines[wake] = lines[wake].Replace($"{Client}/{Worker} ", $"{Client}/{Starter} ", StringComparison.Ordinal);

        var parts = LatencyParts.Read(lines, Server, Client);

        await Assert.That(parts.Dropped).IsEqualTo(1);
        await Assert.That(parts.Messages.Count).IsEqualTo(2);
        await Assert.That(ValueOf(parts, "traced-latency-p50")).IsEqualTo(126).Within(0.01);
    }

    [Test]
    public async Task The_time_until_the_starter_wakes_the_next_thread_is_part_of_the_message()
    {
        // The starter wakes another thread first, and the worker 4 later. It is in calls for 1 + 1 of that time.
        (double At, string Line)[] message =
        [
            (-4, $"{Client}/{Starter} [000] {{0}}: raw_syscalls:sys_enter: NR 98 (aaaadde5f380, 81, 1, 0, 0, 0)"),
            (-4, $"{Client}/{Starter} [000] {{0}}: sched:sched_waking: comm=.NET TP Worker pid=202 prio=120 target_cpu=003"),
            (-3, $"{Client}/{Starter} [000] {{0}}: raw_syscalls:sys_exit: NR 98 = 1"),
            (-1, $"{Client}/{Starter} [000] {{0}}: raw_syscalls:sys_enter: NR 98 (aaaadde5f380, 81, 1, 0, 0, 0)"),
            .. Message[1..],
        ];

        var parts = LatencyParts.Read(TraceOf(messages: 3, message), Server, Client);

        await Assert.That(parts.Dropped).IsEqualTo(0);
        await AssertPartsAsync(parts, clientCode: 11 + 2, clientCalls: 18 + 2, clientWakeUps: 50, serverCode: 7, serverCalls: 10, serverWakeUps: 30, other: 0);
        await Assert.That(ValueOf(parts, "traced-latency-p50")).IsEqualTo(126 + 4).Within(0.01);
    }

    [Test]
    public async Task The_time_in_which_the_starter_loses_its_CPU_is_not_client_work()
    {
        var parts = LatencyParts.Read(TraceOf(messages: 3, InterruptedStarter), Server, Client);

        await Assert.That(parts.Dropped).IsEqualTo(0);
        await AssertPartsAsync(parts, clientCode: 11 + 2, clientCalls: 18 + 3, clientWakeUps: 50, serverCode: 7, serverCalls: 10, serverWakeUps: 30, other: 2 + 1);
        await Assert.That(ValueOf(parts, "traced-latency-p50")).IsEqualTo(126 + 8).Within(0.01);
    }

    [Test]
    public async Task A_message_whose_starter_sleeps_before_the_wake_up_is_dropped()
    {
        var lines = TraceOf(messages: 4, InterruptedStarter).ToArray();
        // The starter of the first message waits for something, and the trace does not say what that is.
        var sleep = Array.FindIndex(lines, line => line.Contains($"prev_pid={Starter} prev_prio=120 prev_state=R+", StringComparison.Ordinal));
        lines[sleep] = lines[sleep].Replace("prev_state=R+", "prev_state=S", StringComparison.Ordinal);

        var parts = LatencyParts.Read(lines, Server, Client);

        await Assert.That(parts.Dropped).IsEqualTo(1);
        await Assert.That(parts.Messages.Count).IsEqualTo(2);
    }

    [Test]
    public async Task A_wake_up_before_a_thread_sleeps_does_not_hide_the_next_one()
    {
        // Another process wakes the server while that still runs, so it does not sleep then. The wake-up for the next message counts.
        (double, string)[] early =
        [
            (68, $"300/300 [003] {{0}}: sched:sched_waking: comm=.NET Sockets pid={Server} prio=120 target_cpu=002"),
        ];

        var parts = LatencyParts.Read(TraceOf(messages: 4, [.. Message, .. early]), Server, Client);

        await Assert.That(parts.Dropped).IsEqualTo(0);
        await AssertPartsAsync(parts, clientCode: 11, clientCalls: 18, clientWakeUps: 50, serverCode: 7, serverCalls: 10, serverWakeUps: 30, other: 0);
    }

    [Test]
    public async Task A_trace_with_lost_events_is_refused()
    {
        string[] lines =
        [
            .. TraceOf(messages: 3),
            "  37572/37572   [000] 71291.931004035: PERF_RECORD_LOST lost 4103",
            "      0/0       [006] 71291.931100576: PERF_RECORD_LOST lost 6",
        ];

        await Assert.That(() => LatencyParts.Read(lines, Server, Client)).Throws<InvalidDataException>().WithMessageContaining("lost 4109 events");
    }

    [Test]
    public async Task A_trace_that_is_shorter_than_the_measurement_is_refused()
    {
        // The last message has no end, so the trace has 3.
        var parts = LatencyParts.Read(TraceOf(messages: 4), Server, Client);

        parts.RequireMeasurement(3);
        await Assert.That(() => parts.RequireMeasurement(4)).Throws<InvalidDataException>().WithMessageContaining("does not cover it");
    }

    [Test]
    [Arguments(2, false)]
    [Arguments(3, true)]
    public async Task A_trace_with_many_dropped_messages_is_refused(int dropped, bool refused)
    {
        // Without the wake-up of the worker by the server, the path of a message cannot be followed.
        var lines = TraceOf(messages: 11).ToList();
        for (var count = 0; count < dropped; count++)
        {
            lines.RemoveAt(lines.FindIndex(line => line.StartsWith($"{Server}/{Server} ", StringComparison.Ordinal) && line.Contains("sched_waking", StringComparison.Ordinal)));
        }

        var parts = LatencyParts.Read(lines, Server, Client);

        await Assert.That(parts.Dropped).IsEqualTo(dropped);
        if (refused)
        {
            await Assert.That(() => parts.RequireMeasurement(10)).Throws<InvalidDataException>().WithMessageContaining("could not be followed");
        }
        else
        {
            parts.RequireMeasurement(10);
        }
    }

    [Test]
    public async Task A_client_that_does_not_wait_busily_is_refused()
    {
        // The starter sleeps for nearly the whole trace.
        string[] lines =
        [
            $"{Client}/{Starter} [000] 0.000001: sched:sched_switch: prev_comm=dotnet prev_pid={Starter} prev_prio=120 prev_state=S ==> next_comm=swapper/0 next_pid=0 next_prio=120",
            .. TraceOf(messages: 3).Where(line => !line.StartsWith($"{Client}/{Starter} ", StringComparison.Ordinal)),
        ];

        await Assert.That(() => LatencyParts.Read(lines, Server, Client)).Throws<InvalidDataException>().WithMessageContaining("No thread of the client runs all the time");
    }

    [Test]
    public async Task Names_the_code_that_wakes_a_thread_of_the_server()
    {
        // The server wakes one of its own threads after 72, and that thread wakes the client instead.
        const int serverWorker = 101;
        (double, string)[] message =
        [
            .. Message[..10],
            (72, $"{Server}/{Server} [002] {{0}}: sched:sched_waking: comm=.NET TP Worker pid={serverWorker} prio=120 target_cpu=003"),
            (72, "\t    ffffa98a42a8 [unknown]"),
            (72, "\t    aaaae58c49a0 S_P_CoreLib_System_Threading_PortableThreadPool_WorkerThread__MaybeAddWorkingWorker"),
            (72, "\t    aaaae580d8e0 S_P_CoreLib_System_Threading_ThreadPoolWorkQueue__Enqueue"),
            (72, "\t    aaaae577f9f8 System_Net_Sockets_System_Net_Sockets_SocketAsyncEngine__HandleAndDispatchSocketEvents"),
            (72, "\t    aaaae5802664 S_P_CoreLib_System_Threading_Thread__StartThread"),
            (73, $"{Server}/{Server} [002] {{0}}: raw_syscalls:sys_exit: NR 206 = 31"),
            (76, $"0/0 [003] {{0}}: sched:sched_switch: prev_comm=swapper/3 prev_pid=0 prev_prio=120 prev_state=R ==> next_comm=.NET TP Worker next_pid={serverWorker} next_prio=120"),
            (76.5, $"{Server}/{serverWorker} [003] {{0}}: raw_syscalls:sys_enter: NR 206 (29, ffbf74400050, 51, 0, 0, 0)"),
            (77, Message[10].Line.Replace($"{Server}/{Server} ", $"{Server}/{serverWorker} ", StringComparison.Ordinal)),
            (78, $"{Server}/{serverWorker} [003] {{0}}: raw_syscalls:sys_exit: NR 206 = 31"),
            .. Message[12..],
        ];

        var parts = LatencyParts.Read(TraceOf(messages: 3, message), Server, Client);

        await Assert.That(parts.Dropped).IsEqualTo(0);
        await Assert.That(ValueOf(parts, "server-threads-woken")).IsEqualTo(2);
        await Assert.That(ValueOf(parts, "woken-by client")).IsEqualTo(1);
        await Assert.That(ValueOf(parts, "wait-after client")).IsEqualTo(30).Within(0.01);
        await Assert.That(ValueOf(parts, "woken-by SocketAsyncEngine.HandleAndDispatchSocketEvents")).IsEqualTo(1);
        await Assert.That(ValueOf(parts, "wait-after SocketAsyncEngine.HandleAndDispatchSocketEvents")).IsEqualTo(4).Within(0.01);
    }

    [Test]
    [Arguments("ConnectionOutbox.TryEnqueue < OutgoingLink.TrySend", new[]
    {
        "S_P_CoreLib_System_Threading_ThreadPoolWorkQueue__Enqueue", "S_P_CoreLib_System_Threading_Tasks_Sources_ManualResetValueTaskSourceCore_1<Bool>__SignalCompletion",
        "Route127_Amqp_Server_Route127_Amqp_Server_ConnectionOutbox__TryEnqueue", "Route127_Amqp_Server_Route127_Amqp_Server_OutgoingLink__TrySend",
        "Route127_Azure_Protocol_Route127_Azure_Protocol_OutgoingEntityLink__Deliver",
    })]
    [Arguments("Pipe.FlushAsync < SocketConnection.DoReceive", new[]
    {
        "System_IO_Pipelines_System_IO_Pipelines_Pipe__FlushAsync",
        "Kestrel_Internal_SocketConnection__<AsyncCallable>Kestrel_Internal_SocketConnection__DoReceive",
        "Module___<Resume>Kestrel_Internal_SocketConnection__<AsyncCallable>Kestrel_Internal_SocketConnection__DoReceive",
    })]
    [Arguments("IOQueue.Schedule < ConnectionOutbox.RunWriterAsync", new[] { "Kestrel_Internal_IOQueue__Schedule", "Server_ConnectionOutbox__RunWriterAsync_d__71__MoveNext" })]
    [Arguments("ThreadPoolWorkQueue.Dispatch", new[]
    {
        "S_P_CoreLib_System_Threading_ThreadPoolWorkQueue__Dispatch", "S_P_CoreLib_System_Threading_PortableThreadPool_WorkerThread__WorkerDoWork",
    })]
    [Arguments(null, new[] { "[unknown]", "argp_parse" })]
    public async Task Shortens_the_functions_that_wake_a_thread(string? reason, string[] stack) =>
        await Assert.That(WakeUpReason.Find(stack)).IsEqualTo(reason);

    [Test]
    public async Task Reads_the_lines_of_perf()
    {
        // With call stacks, a line without one ends with a function.
        await Assert.That(SchedulerEvent.TryParse("   4854/4945    [009] 70469.373063719: raw_syscalls:sys_exit: NR 207 = -11 ffff8000800354d4 syscall_trace_exit"))
            .IsEqualTo(new SchedulerEvent(SchedulerEventKind.CallEnd, 4854, 4945, 70469.373063719, 207, false, -11));
        await Assert.That(WakeUpReason.TryParseFrame("\t    aaaae580d8e0 Some_Type__Method")).IsEqualTo("Some_Type__Method");
        await Assert.That(WakeUpReason.TryParseFrame("")).IsNull();
        await Assert.That(SchedulerEvent.TryParse("   4731/4783    [009] 70469.373079928:     sched:sched_switch: prev_comm=a next_pid=1 b prev_pid=4783 prev_prio=120 prev_state=R+ ==> next_comm=.NET TP Worker next_pid=4779 next_prio=120"))
            .IsEqualTo(new SchedulerEvent(SchedulerEventKind.Switch, 4731, 4783, 70469.373079928, 4779, true, 0));
        await Assert.That(SchedulerEvent.TryParse("   4854/4945    [009] 70469.373063719: raw_syscalls:sys_exit: NR 207 = -11"))
            .IsEqualTo(new SchedulerEvent(SchedulerEventKind.CallEnd, 4854, 4945, 70469.373063719, 207, false, -11));
        await Assert.That(SchedulerEvent.TryParse("Warning:")).IsNull();
        await Assert.That(() => SchedulerEvent.TryParse("1/1 [009] 1.5: sched:sched_waking: something else")).Throws<InvalidDataException>();
    }

    private static async Task AssertPartsAsync(
        LatencyParts parts, double clientCode, double clientCalls, double clientWakeUps, double serverCode, double serverCalls, double serverWakeUps, double other)
    {
        await Assert.That(ValueOf(parts, "client-code")).IsEqualTo(clientCode).Within(0.01);
        await Assert.That(ValueOf(parts, "client-system-calls")).IsEqualTo(clientCalls).Within(0.01);
        await Assert.That(ValueOf(parts, "client-wake-ups")).IsEqualTo(clientWakeUps).Within(0.01);
        await Assert.That(ValueOf(parts, "server-code")).IsEqualTo(serverCode).Within(0.01);
        await Assert.That(ValueOf(parts, "server-system-calls")).IsEqualTo(serverCalls).Within(0.01);
        await Assert.That(ValueOf(parts, "server-wake-ups")).IsEqualTo(serverWakeUps).Within(0.01);
        await Assert.That(ValueOf(parts, "other")).IsEqualTo(other).Within(0.01);
    }

    private static double ValueOf(LatencyParts parts, string metric) => parts.ToMetrics().Single(item => item.Name == metric).Value!.Value;

    /// <summary>A trace with a message every 2 milliseconds, as at 500 messages per second.</summary>
    private static IEnumerable<string> TraceOf(int messages, (double At, string Line)[]? message = null) =>
        // The starter never leaves its CPU, so only its calls show that it runs.
        new[] { $"{Client}/{Starter} [000] 0.000001: raw_syscalls:sys_exit: NR 98 = 0" }.Concat(
            from index in Enumerable.Range(0, messages)
            from item in (message ?? Message).OrderBy(item => item.At)
            select string.Format(System.Globalization.CultureInfo.InvariantCulture, item.Line, $"{0.001 + (index * 0.002) + (item.At / 1_000_000):F9}"));
}
