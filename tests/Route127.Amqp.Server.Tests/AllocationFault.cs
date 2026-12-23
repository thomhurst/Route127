using System.Runtime.CompilerServices;
using Route127.Memory;

namespace Route127.Amqp.Server.Tests;

/// <summary>
/// Makes allocations of the engine fail, on the thread that asks for it. So no other test notices, and the result does not depend on
/// the memory of the machine. The project file turns the switch for it on.
/// </summary>
internal static class AllocationFault
{
    // The allocations of this thread until the one that fails. Zero when none does.
    [ThreadStatic]
    private static int _remaining;

    [ThreadStatic]
    private static bool _hasNoMemory;

    /// <summary>Runs an action whose allocation with this number, from 1, fails. Returns whether it had so many.</summary>
    public static bool Run(int number, Action action)
    {
        _remaining = number;
        try
        {
            action();
        }
        catch (OutOfMemoryException) when (_remaining == 0)
        {
        }

        var hasFailed = _remaining == 0;
        _remaining = 0;
        return hasFailed;
    }

    /// <summary>Runs an action in which every marked allocation fails.</summary>
    public static void RunWithoutMemory(Action action)
    {
        _hasNoMemory = true;
        try
        {
            action();
        }
        finally
        {
            _hasNoMemory = false;
        }
    }

    [ModuleInitializer]
    internal static void Register() => AppContext.SetData(AllocationFaults.ActionName, (Action)BeforeAllocation);

    private static void BeforeAllocation()
    {
        if (_hasNoMemory || (_remaining > 0 && --_remaining == 0))
        {
            throw new OutOfMemoryException();
        }
    }
}
