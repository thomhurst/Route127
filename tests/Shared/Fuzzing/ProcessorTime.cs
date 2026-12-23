using System.Runtime.InteropServices;

namespace Route127.Tests.Shared.Fuzzing;

/// <summary>
/// Reads how long threads have run on a processor. Unlike real time, it does not grow while a thread waits for its turn on a
/// busy machine.
/// </summary>
internal static class ProcessorTime
{
    /// <summary>The time of the current thread. .NET has no API for it.</summary>
    public static TimeSpan OfCurrentThread
    {
        get
        {
            if (OperatingSystem.IsWindows())
            {
                // https://learn.microsoft.com/windows/win32/api/processthreadsapi/nf-processthreadsapi-getthreadtimes
                return GetThreadTimes(GetCurrentThread(), out _, out _, out var kernel, out var user) != 0
                    ? TimeSpan.FromTicks(kernel + user)
                    : throw new InvalidOperationException("GetThreadTimes failed.");
            }

            // CLOCK_THREAD_CPUTIME_ID in time.h of each system. The two fields of timespec have 64 bits on every platform here.
            var clock = OperatingSystem.IsMacOS() ? 16
                : OperatingSystem.IsLinux() ? 3
                : throw new PlatformNotSupportedException("The clock of a thread is known only for Linux, macOS and Windows.");
            return clock_gettime(clock, out var time) == 0
                ? TimeSpan.FromSeconds(time.Seconds) + TimeSpan.FromTicks(time.Nanoseconds / TimeSpan.NanosecondsPerTick)
                : throw new InvalidOperationException("clock_gettime failed.");
        }
    }

    /// <summary>The time of all threads of the process.</summary>
    public static TimeSpan OfProcess => Environment.CpuUsage.TotalTime;

    [DllImport("libc", ExactSpelling = true)]
    private static extern int clock_gettime(int clock, out TimeSpec time);

    [DllImport("kernel32", ExactSpelling = true)]
    private static extern nint GetCurrentThread();

    [DllImport("kernel32", ExactSpelling = true)]
    private static extern int GetThreadTimes(nint thread, out long creation, out long exit, out long kernel, out long user);

    [StructLayout(LayoutKind.Sequential)]
    private struct TimeSpec
    {
        public long Seconds;
        public long Nanoseconds;
    }
}
