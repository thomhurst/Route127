using System.Globalization;

namespace Route127.Bench.Load;

/// <summary>Names the code of the server that woke a thread, from the call stack that <c>perf script</c> printed.</summary>
internal static class WakeUpReason
{
    /// <summary>The functions that name a reason. One is often not enough, because many callers share it.</summary>
    private const int MaxFunctions = 2;

    /// <summary>How work gets to the thread pool, and how the pool wakes a thread. They say nothing about the reason.</summary>
    private static readonly string[] Mechanics =
    [
        "LowLevelLifoSemaphore.", "PortableThreadPool.", "WorkerThread.", "ThreadPool.", "ThreadPoolWorkQueue.Enqueue", "ThreadPoolWorkQueue.EnsureThreadRequested",
        "ManualResetValueTaskSourceCore.", "AsyncSignal.",
    ];

    /// <summary>Where every thread starts.</summary>
    private static readonly string[] Starts = ["WorkerThread.", "Thread."];

    /// <summary>Returns the function in a line such as <c>aaaae580d8e0 S_P_CoreLib_System_Threading_ThreadPoolWorkQueue__Enqueue</c>, or null for another line.</summary>
    public static string? TryParseFrame(string line)
    {
        var text = line.AsSpan().Trim();
        var space = text.IndexOf(' ');
        return space > 0 && ulong.TryParse(text[..space], NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out _) ? text[(space + 1)..].ToString() : null;
    }

    /// <summary>Returns the innermost functions of managed code that are not part of the thread pool, or null when there is none.</summary>
    /// <param name="stack">The functions, from the innermost.</param>
    public static string? Find(IEnumerable<string> stack)
    {
        // An async method has two functions with the same name after each other.
        var functions = stack.Select(NameOf).OfType<string>().SkipWhile(name => StartsWithAny(name, Mechanics))
            .TakeWhile(name => !StartsWithAny(name, Starts)).Distinct().Take(MaxFunctions).ToArray();
        return functions.Length == 0 ? null : string.Join(" < ", functions);
    }

    private static bool StartsWithAny(string name, string[] prefixes) => prefixes.Any(prefix => name.StartsWith(prefix, StringComparison.Ordinal));

    /// <summary>
    /// Shortens the name that Native AOT gives a method, <c>Assembly_Namespace_Type__Method</c>, to <c>Type.Method</c>. Returns
    /// null for a function that is not managed code.
    /// </summary>
    private static string? NameOf(string symbol)
    {
        // An async method is Type_<Method>d__1__MoveNext or, when the runtime runs it, <AsyncCallable>Assembly_Namespace_Type__Method.
        var stateMachine = symbol.IndexOf("_d__", StringComparison.Ordinal);
        var name = stateMachine > 0 ? symbol[..stateMachine] : symbol;
        var separator = name.Contains("Async", StringComparison.Ordinal) || name.Contains("<Resume>", StringComparison.Ordinal)
            ? name.LastIndexOf("__", StringComparison.Ordinal)
            : name.IndexOf("__", StringComparison.Ordinal);
        if (separator <= 0)
        {
            return null;
        }

        // The arguments of a generic type follow its name and their number: ManualResetValueTaskSourceCore_1<Bool>.
        var type = name[..separator];
        if (type.EndsWith('>') && type.LastIndexOf("_1<", StringComparison.Ordinal) is > 0 and var arguments)
        {
            type = type[..arguments];
        }

        return $"{type[(type.LastIndexOf('_') + 1)..]}.{name[(separator + 2)..]}";
    }
}
