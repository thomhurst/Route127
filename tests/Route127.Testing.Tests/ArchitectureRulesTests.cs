using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Runtime.InteropServices;
using Route127.Tests.Shared;

namespace Route127.Testing.Tests;

/// <summary>Checks that the rules find breaches, by reading this test assembly with the breaches below.</summary>
public class ArchitectureRulesTests
{
    [Test]
    public async Task Finds_every_read_of_the_system_time()
    {
        using var assembly = OpenThisAssembly();

        await Assert.That(ArchitectureRules.FindClockReads(assembly)).IsEquivalentTo(
        [
            "System.DateTime.get_UtcNow", "System.DateTime.get_Now", "System.DateTime.get_Today",
            "System.DateTimeOffset.get_UtcNow", "System.DateTimeOffset.get_Now",
        ]);
    }

    [Test]
    public async Task Finds_process_access_and_static_state_in_a_library()
    {
        using var assembly = OpenThisAssemblyAsLibrary();

        var found = ArchitectureRules.FindProcessAccessAndStaticState(assembly);

        await Assert.That(found).Contains("System.Console");
        await Assert.That(found).Contains("System.Runtime.InteropServices.PosixSignalRegistration");
        await Assert.That(found).Contains("System.Environment.GetEnvironmentVariable");
        await Assert.That(found).Contains("System.Environment.Exit");
        await Assert.That(found.Where(item => item.Contains(nameof(Breaches), StringComparison.Ordinal))).IsEquivalentTo(
        [
            "static field Breaches._counter", "static field Breaches.<Property>k__BackingField", "static field Breaches.Event",
            "static field Breaches.ReadOnlyDictionaryField", "static field Breaches.ReadOnlyQueueField",
            "static field Breaches.<ReadOnlyListProperty>k__BackingField",
        ]);
    }

    [Test]
    public async Task Exempts_an_executable_from_the_process_and_static_state_rules()
    {
        using var assembly = OpenThisAssembly();

        await Assert.That(ArchitectureRules.FindProcessAccessAndStaticState(assembly)).IsEmpty();
    }

    private static MemoryStream OpenThisAssembly() => new(File.ReadAllBytes(typeof(ArchitectureRulesTests).Assembly.Location));

    /// <summary>Clears the entry point in the header, which is all that makes this assembly an executable.</summary>
    private static MemoryStream OpenThisAssemblyAsLibrary()
    {
        var bytes = OpenThisAssembly().ToArray();
        using var file = new System.Reflection.PortableExecutable.PEReader(new MemoryStream(bytes));
        const int EntryPointOffsetInCorHeader = 20;
        bytes.AsSpan(file.PEHeaders.CorHeaderStartOffset + EntryPointOffsetInCorHeader, sizeof(int)).Clear();

        return new MemoryStream(bytes);
    }

    /// <summary>Never called. Only its metadata matters.</summary>
    private static class Breaches
    {
        public const int Constant = 1;

        public static readonly int ReadOnlyField = 2;

        public static readonly Dictionary<string, int> ReadOnlyDictionaryField = [];

        public static readonly ConcurrentQueue<int> ReadOnlyQueueField = new();

        public static readonly FrozenSet<string> FrozenField = FrozenSet<string>.Empty;

        public static readonly IReadOnlyList<int> ReadOnlyInterfaceField = [1];

        public static readonly IEqualityComparer<string> ComparerField = StringComparer.Ordinal;

        public static readonly int[] ArrayField = [1];

        private static int _counter;

        public static event Action? Event;

        public static int Property { get; set; }

        public static int ReadOnlyProperty { get; } = 3;

        public static List<int> ReadOnlyListProperty { get; } = [];

        public static Func<int, int> CachedLambda => value => value + 1;

        public static Func<string, string> CachedMethodGroup => string.Intern;

        public static void Use()
        {
            _counter++;
            Event?.Invoke();
            Console.WriteLine(DateTime.UtcNow + DateTime.Now.TimeOfDay + DateTime.Today.TimeOfDay);
            Console.WriteLine(DateTimeOffset.UtcNow - DateTimeOffset.Now);
            Console.WriteLine(Environment.GetEnvironmentVariable("NAME"));
            using var registration = PosixSignalRegistration.Create(PosixSignal.SIGTERM, _ => { });
            Environment.Exit(0);
        }
    }
}
