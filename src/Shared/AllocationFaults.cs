using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Route127.Memory;

/// <summary>
/// Lets tests make an allocation fail in code whose order of statements matters then. A call to <see cref="BeforeAllocation"/>
/// stands before each allocation there.
/// </summary>
/// <remarks>
/// Off unless the project of the process turns the switch on. The JIT compiler and Native AOT then treat
/// <see cref="IsSupported"/> as a constant and remove the calls, so they cost nothing. This file is compiled into every library that
/// needs it, and one switch is for all of them.
/// </remarks>
internal static class AllocationFaults
{
    /// <summary>The name of the switch.</summary>
    public const string SwitchName = "Route127.AllocationFaults";

    /// <summary>The name of the application data with the <see cref="Action"/> that can throw. Set it before the first call.</summary>
    public const string ActionName = SwitchName + ".Action";

    [FeatureSwitchDefinition(SwitchName)]
    public static bool IsSupported { get; } = AppContext.TryGetSwitch(SwitchName, out var isEnabled) && isEnabled;

    /// <summary>Throws an <see cref="OutOfMemoryException"/> when a test wants the allocation that follows to fail.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void BeforeAllocation()
    {
        if (IsSupported)
        {
            Hook.Action?.Invoke();
        }
    }

    private static class Hook
    {
        public static readonly Action? Action = AppContext.GetData(ActionName) as Action;
    }
}
