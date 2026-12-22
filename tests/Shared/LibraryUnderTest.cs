using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;

namespace Route127.Tests.Shared;

/// <summary>Reads the metadata of the library that the test project tests.</summary>
internal static class LibraryUnderTest
{
    /// <summary>
    /// Returns the names of the assemblies that the library's code uses. The compiler leaves out a reference that is
    /// declared in the project file but never used.
    /// </summary>
    public static string[] GetReferencedAssemblyNames()
    {
        using var stream = typeof(LibraryUnderTest).Assembly.GetManifestResourceStream("LibraryUnderTest.dll")
            ?? throw new InvalidOperationException("The library under test is not embedded in the test assembly.");
        using var file = new PEReader(stream);
        var metadata = file.GetMetadataReader();

        return [.. metadata.AssemblyReferences.Select(handle => metadata.GetString(metadata.GetAssemblyReference(handle).Name))];
    }
}
