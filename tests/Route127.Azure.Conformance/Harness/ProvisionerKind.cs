namespace Route127.Azure.Conformance.Harness;

internal enum ProvisionerKind
{
    /// <summary>Entities come from a pool in <c>Config.json</c>.</summary>
    Config,

    /// <summary>Entities are created through the management API.</summary>
    Admin,
}

internal static class ProvisionerSetting
{
    public const string Variable = "ROUTE127_TEST_PROVISIONER";

    /// <summary>Reads the value of <see cref="Variable"/>, and refuses a provisioner that cannot be used.</summary>
    public static ProvisionerKind Parse(string? value) => value switch
    {
        null or "" or nameof(ProvisionerKind.Config) => ProvisionerKind.Config,
        nameof(ProvisionerKind.Admin) => throw new NotSupportedException(
            $"{Variable} is 'Admin', which needs the management API. It is not available until "
            + "https://github.com/thomhurst/Route127/issues/36 (#36) is done. Use 'Config' or leave the variable unset."),
        _ => throw new ArgumentException($"{Variable} must be 'Config' or 'Admin', but it is '{value}'."),
    };
}
