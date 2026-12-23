using System.Globalization;
using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;

namespace Route127.Tests.Shared;

/// <summary>Finds breaches of the clock, process and static state rules of docs/architecture.md in an assembly file.</summary>
internal static class ArchitectureRules
{
    private static readonly string[] ClockMembers = ["get_UtcNow", "get_Now", "get_Today"];

    private static readonly string[] EnvironmentMembers = ["GetEnvironmentVariable", "GetEnvironmentVariables", "Exit"];

    /// <summary>Returns the static members through which the assembly reads the system time.</summary>
    public static string[] FindClockReads(Stream assembly)
    {
        using var file = new PEReader(assembly);

        return [.. GetReferencedMembers(file.GetMetadataReader())
            .Where(member => member.Type is "System.DateTime" or "System.DateTimeOffset" && ClockMembers.Contains(member.Name))
            .Select(member => $"{member.Type}.{member.Name}")];
    }

    /// <summary>
    /// Returns the uses of the console, environment variables, process exit and signals, and the static fields that can
    /// change or that hold a collection that can change. Returns nothing for an executable, because those belong there.
    /// </summary>
    public static string[] FindProcessAccessAndStaticState(Stream assembly)
    {
        using var file = new PEReader(assembly);
        if (file.PEHeaders.CorHeader!.EntryPointTokenOrRelativeVirtualAddress != 0)
        {
            return [];
        }

        var metadata = file.GetMetadataReader();
        var types = metadata.TypeReferences
            .Select(handle => GetFullName(metadata, handle))
            .Where(name => name is "System.Console" or "System.Runtime.InteropServices.PosixSignalRegistration");
        var members = GetReferencedMembers(metadata)
            .Where(member => member.Type == "System.Environment" && EnvironmentMembers.Contains(member.Name))
            .Select(member => $"{member.Type}.{member.Name}");

        return [.. types, .. members, .. FindMutableStaticFields(metadata)];
    }

    /// <summary>Returns the methods with a <c>LoggerMessage</c> attribute that have no event id, or the id of another one.</summary>
    public static string[] FindLogEventsWithoutOwnId(Stream assembly)
    {
        using var file = new PEReader(assembly);
        var metadata = file.GetMetadataReader();
        var events = from handle in metadata.MethodDefinitions
                     let method = metadata.GetMethodDefinition(handle)
                     from attributeHandle in method.GetCustomAttributes()
                     let attribute = metadata.GetCustomAttribute(attributeHandle)
                     where IsLoggerMessage(metadata, attribute)
                     let type = metadata.GetString(metadata.GetTypeDefinition(method.GetDeclaringType()).Name)
                     select (Name: $"{type}.{metadata.GetString(method.Name)}", Id: GetEventId(attribute));

        return [.. events.GroupBy(item => item.Id).Where(group => group.Key is null || group.Count() > 1)
            .SelectMany(group => group.Select(item => $"{item.Name}: {item.Id?.ToString(CultureInfo.InvariantCulture) ?? "none"}"))];
    }

    private static bool IsLoggerMessage(MetadataReader metadata, CustomAttribute attribute) =>
        attribute.Constructor.Kind == HandleKind.MemberReference
        && metadata.GetMemberReference((MemberReferenceHandle)attribute.Constructor).Parent is { Kind: HandleKind.TypeReference } parent
        && GetFullName(metadata, (TypeReferenceHandle)parent) == "Microsoft.Extensions.Logging.LoggerMessageAttribute";

    private static int? GetEventId(CustomAttribute attribute) =>
        attribute.DecodeValue(new AttributeTypes()).NamedArguments.Where(argument => argument.Name == "EventId").Select(argument => (int?)argument.Value).SingleOrDefault();

    private static IEnumerable<string> FindMutableStaticFields(MetadataReader metadata)
    {
        foreach (var handle in metadata.FieldDefinitions)
        {
            var field = metadata.GetFieldDefinition(handle);
            if (!field.Attributes.HasFlag(FieldAttributes.Static)
                || field.Attributes.HasFlag(FieldAttributes.Literal)
                || (field.Attributes.HasFlag(FieldAttributes.InitOnly) && !HoldsMutableCollection(metadata, field)))
            {
                continue;
            }

            var name = metadata.GetString(field.Name);
            var type = metadata.GetString(metadata.GetTypeDefinition(field.GetDeclaringType()).Name);

            // The compiler puts cached delegates in types with names such as "<>c" and "<>O". The field behind a static
            // property is also generated, but it is state that the source code declares.
            if (!type.StartsWith('<') && (!name.StartsWith('<') || name.EndsWith("k__BackingField", StringComparison.Ordinal)))
            {
                yield return $"static field {type}.{name}";
            }
        }
    }

    /// <summary>
    /// Whether the declared type of the field is a collection that can change. Read-only interfaces and frozen or immutable
    /// collections are allowed. So are arrays, because constant tables use them.
    /// </summary>
    private static bool HoldsMutableCollection(MetadataReader metadata, FieldDefinition field)
    {
        var signature = metadata.GetBlobReader(field.Signature);
        signature.ReadSignatureHeader();
        var code = signature.ReadSignatureTypeCode();
        if (code == SignatureTypeCode.GenericTypeInstance)
        {
            code = signature.ReadSignatureTypeCode();
        }

        if (code != SignatureTypeCode.TypeHandle)
        {
            return false;
        }

        var handle = signature.ReadTypeHandle();
        if (handle.Kind != HandleKind.TypeReference)
        {
            return false;
        }

        var type = metadata.GetTypeReference((TypeReferenceHandle)handle);
        var name = metadata.GetString(type.Name);

        return metadata.GetString(type.Namespace) switch
        {
            "System.Collections.Concurrent" => true,
            "System.Collections" or "System.Collections.Generic" =>
                !name.StartsWith("IReadOnly", StringComparison.Ordinal)
                && !name.StartsWith("IEnumerable", StringComparison.Ordinal)
                && !name.StartsWith("KeyValuePair", StringComparison.Ordinal)
                && !name.Contains("Comparer", StringComparison.Ordinal),
            _ => false,
        };
    }

    private static IEnumerable<(string Type, string Name)> GetReferencedMembers(MetadataReader metadata) =>
        from handle in metadata.MemberReferences
        let member = metadata.GetMemberReference(handle)
        where member.Parent.Kind == HandleKind.TypeReference
        select (GetFullName(metadata, (TypeReferenceHandle)member.Parent), metadata.GetString(member.Name));

    private static string GetFullName(MetadataReader metadata, TypeReferenceHandle handle)
    {
        var type = metadata.GetTypeReference(handle);

        return $"{metadata.GetString(type.Namespace)}.{metadata.GetString(type.Name)}";
    }

    /// <summary>Reads the values of an attribute. The only enum in a <c>LoggerMessage</c> attribute is the level.</summary>
    private sealed class AttributeTypes : ICustomAttributeTypeProvider<string>
    {
        public string GetPrimitiveType(PrimitiveTypeCode typeCode) => typeCode.ToString();

        public string GetSystemType() => "System.Type";

        public string GetSZArrayType(string elementType) => elementType + "[]";

        public string GetTypeFromDefinition(MetadataReader reader, TypeDefinitionHandle handle, byte rawTypeKind) =>
            reader.GetString(reader.GetTypeDefinition(handle).Name);

        public string GetTypeFromReference(MetadataReader reader, TypeReferenceHandle handle, byte rawTypeKind) => GetFullName(reader, handle);

        public string GetTypeFromSerializedName(string name) => name;

        public PrimitiveTypeCode GetUnderlyingEnumType(string type) => PrimitiveTypeCode.Int32;

        public bool IsSystemType(string type) => type == "System.Type";
    }
}
