using System.Globalization;
using System.Text;
using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>One statement of an action. Immutable.</summary>
internal abstract class ActionStatement
{
    /// <summary>The forms of a time. Each has a whole date.</summary>
    /// <remarks>
    /// <see cref="DateTime.TryParse(string, IFormatProvider, DateTimeStyles, out DateTime)"/> would take a missing date or year from
    /// the system clock, which is not the clock of the broker.
    /// </remarks>
    private static readonly string[] TimeFormats =
    [
        "yyyy-M-d'T'H:m:s.FFFFFFFK", "yyyy-M-d'T'H:mK",
        "yyyy-M-d H:m:s.FFFFFFFK", "yyyy-M-d H:mK", "yyyy-M-d",
        "M/d/yyyy H:m:s.FFFFFFFK", "M/d/yyyy H:mK", "M/d/yyyy h:m:s tt", "M/d/yyyy h:m tt", "M/d/yyyy",
        "r",
    ];

    /// <summary>Records the change. The caller checks <see cref="SqlContext.HasFailed"/> afterwards.</summary>
    public abstract void Run(ActionChanges changes, ref SqlContext context);

    /// <summary>
    /// Evaluates the value of a SET statement. Returns false when there is nothing to set, because evaluation failed or the value
    /// is unknown. The constant <c>NULL</c> is a value, and so is a parameter that is null.
    /// </summary>
    protected static bool TryEvaluate(ValueNode node, ref SqlContext context, out PropertyValue value)
    {
        value = node.Evaluate(ref context);

        return !context.HasFailed && (!SqlOperators.IsUnknown(value) || node is ConstantNode { Value.Kind: PropertyValueKind.Null });
    }

    /// <summary>Converts text to another type. Returns false when the text does not have the form of that type.</summary>
    protected static bool TryConvert(string text, PropertyValueKind kind, out PropertyValue value)
    {
        value = default;
        switch (kind)
        {
            case PropertyValueKind.Guid when Guid.TryParse(text, CultureInfo.InvariantCulture, out var guid):
                value = PropertyValue.FromGuid(guid);
                return true;
            case PropertyValueKind.TimeSpan when TimeSpan.TryParse(text, CultureInfo.InvariantCulture, out var duration):
                value = PropertyValue.FromTimeSpan(duration);
                return true;
            case PropertyValueKind.Uri when Uri.TryCreate(text, UriKind.RelativeOrAbsolute, out var uri):
                value = PropertyValue.FromUri(uri);
                return true;
            case PropertyValueKind.DateTime:
                return TryConvertTime(text, out value);
            default:
                return false;
        }
    }

    private static bool TryConvertTime(string text, out PropertyValue value)
    {
        const DateTimeStyles Styles = DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal | DateTimeStyles.AllowWhiteSpaces;
        value = default;
        if (!DateTime.TryParseExact(text, TimeFormats, CultureInfo.InvariantCulture, Styles, out var time))
        {
            return false;
        }

        value = PropertyValue.FromDateTime(time);

        return true;
    }
}

/// <summary><c>SET name = expression</c> for an application property.</summary>
internal sealed class SetUserStatement(string name, ValueNode expression) : ActionStatement
{
    public override void Run(ActionChanges changes, ref SqlContext context)
    {
        if (!TryEvaluate(expression, ref context, out var value))
        {
            return;
        }

        // A string takes the type of the value that it replaces, for the types that have no constants.
        // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-messaging-sql-rule-action
        if (value is { Kind: PropertyValueKind.String, Reference: string text }
            && changes.TryGetUser(name, out var existing)
            && existing.Kind is PropertyValueKind.Guid or PropertyValueKind.DateTime or PropertyValueKind.TimeSpan or PropertyValueKind.Uri
            && !TryConvert(text, existing.Kind, out value))
        {
            context.Fail($"The new value of '{name}' cannot be converted to the type {existing.Kind} of the property.");

            return;
        }

        changes.Set(name, isSystem: false, value);
    }
}

/// <summary><c>SET sys.name = expression</c>. The property has a fixed type.</summary>
internal sealed class SetSystemStatement(PropertyNode property, ValueNode expression) : ActionStatement
{
    private readonly PropertyValueKind _kind = SystemProperties.GetSettableKind(property.Name);

    public override void Run(ActionChanges changes, ref SqlContext context)
    {
        if (property.Error is not null)
        {
            context.Fail(property.Error);

            return;
        }

        if (!TryEvaluate(expression, ref context, out var value))
        {
            return;
        }

        if (value.Kind != PropertyValueKind.Null)
        {
            if (value is { Kind: PropertyValueKind.String, Reference: string text } && _kind != PropertyValueKind.String)
            {
                TryConvert(text, _kind, out value);
            }

            if (value.Kind != _kind || !Fits(value))
            {
                context.Fail($"The new value of 'sys.{property.Name}' has the wrong type or is out of range.");

                return;
            }
        }

        changes.Set(property.Name, isSystem: true, value);
    }

    /// <summary>Whether the field of the message can hold the value, which has the right type.</summary>
    private bool Fits(PropertyValue value) => property.Name switch
    {
        // An unsigned number of milliseconds with 32 bits. The .NET SDK refuses zero too, and less than 1 ms would become zero.
        // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Primitives/ServiceBusMessage.cs#L308
        SystemProperties.TimeToLive => value.Bits is >= TimeSpan.TicksPerMillisecond and <= uint.MaxValue * TimeSpan.TicksPerMillisecond,

        // An AMQP symbol, which is ASCII.
        SystemProperties.ContentType => Ascii.IsValid((string)value.Reference!),
        _ => true,
    };
}

/// <summary><c>REMOVE name</c>.</summary>
internal sealed class RemoveStatement(string name) : ActionStatement
{
    public override void Run(ActionChanges changes, ref SqlContext context) => changes.Remove(name);
}
