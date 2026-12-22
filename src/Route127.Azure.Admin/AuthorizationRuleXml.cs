using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Reads and writes the authorization rules of a queue or topic.</summary>
internal static class AuthorizationRuleXml
{
    public static void Write(AtomWriter writer, string element, IReadOnlyList<AuthorizationRule>? rules)
    {
        writer.Start(element);
        foreach (var rule in rules ?? [])
        {
            writer.Start("AuthorizationRule", "SharedAccessAuthorizationRule");
            writer.Write("ClaimType", "SharedAccessKey");
            writer.Write("ClaimValue", "None");
            writer.Start("Rights");
            foreach (var right in rule.Rights)
            {
                writer.Write("AccessRights", right);
            }

            writer.End();
            writer.Write("KeyName", rule.KeyName);
            writer.Write("PrimaryKey", rule.PrimaryKey);
            writer.Write("SecondaryKey", rule.SecondaryKey);
            writer.End();
        }

        writer.End();
    }

    public static IReadOnlyList<AuthorizationRule> Read(DescriptionReader reader)
    {
        var rules = new List<AuthorizationRule>();
        for (var inside = reader.Enter(); inside && reader.NextChild();)
        {
            if (reader.Name == "AuthorizationRule")
            {
                rules.Add(ReadRule(reader));
            }
            else
            {
                reader.Skip();
            }
        }

        return rules;
    }

    private static AuthorizationRule ReadRule(DescriptionReader reader)
    {
        string? keyName = null, primaryKey = null, secondaryKey = null;
        var rights = new List<string>();
        for (var inside = reader.Enter(); inside && reader.NextChild();)
        {
            switch (reader.Name)
            {
                case "KeyName":
                    keyName = reader.ReadString();
                    break;
                case "PrimaryKey":
                    primaryKey = reader.ReadString();
                    break;
                case "SecondaryKey":
                    secondaryKey = reader.ReadString();
                    break;
                case "Rights":
                    ReadRights(reader, rights);
                    break;
                default:
                    reader.Skip();
                    break;
            }
        }

        // The validation refuses an empty name. Keys are not checked, because Route127 accepts any.
        return new AuthorizationRule(keyName ?? "", primaryKey ?? "", secondaryKey ?? "", rights);
    }

    private static void ReadRights(DescriptionReader reader, List<string> rights)
    {
        for (var inside = reader.Enter(); inside && reader.NextChild();)
        {
            if (reader.Name == "AccessRights")
            {
                rights.Add(reader.ReadString() ?? "");
            }
            else
            {
                reader.Skip();
            }
        }
    }
}
