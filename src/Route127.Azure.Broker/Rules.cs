using System.Globalization;

namespace Route127.Azure.Broker;

/// <summary>The types of a <see cref="PropertyValue"/>.</summary>
public enum PropertyValueKind : byte
{
    /// <summary>Null. The default.</summary>
    Null,

    /// <summary>Text. <see cref="PropertyValue.Reference"/> is the string.</summary>
    String,

    /// <summary>True or false. <see cref="PropertyValue.Bits"/> is 1 or 0.</summary>
    Boolean,

    /// <summary>A 32-bit integer in <see cref="PropertyValue.Bits"/>. Kept apart so that a rule returns the type it was sent with.</summary>
    Int32,

    /// <summary>A 64-bit integer in <see cref="PropertyValue.Bits"/>.</summary>
    Int64,

    /// <summary>A double. <see cref="PropertyValue.Bits"/> has its bits.</summary>
    Double,

    /// <summary>A UTC time. <see cref="PropertyValue.Bits"/> is its number of ticks.</summary>
    DateTime,

    /// <summary>A duration. <see cref="PropertyValue.Bits"/> is its number of ticks.</summary>
    TimeSpan,

    /// <summary>A GUID. <see cref="PropertyValue.Reference"/> is its text in the lower-case format <c>D</c>.</summary>
    Guid,

    /// <summary>A URI. <see cref="PropertyValue.Reference"/> is its original text.</summary>
    Uri,

    /// <summary>Bytes. <see cref="PropertyValue.Reference"/> is the array.</summary>
    Binary,

    /// <summary>A value that the broker does not understand. <see cref="PropertyValue.Reference"/> is an array with its encoded form.</summary>
    Encoded,
}

/// <summary>
/// The value of a message property or rule parameter. Numbers and times need no allocation. Immutable: never modify an array
/// in <see cref="Reference"/>. Equality compares such arrays by reference.
/// </summary>
public readonly record struct PropertyValue
{
    /// <summary>The type of the value.</summary>
    public PropertyValueKind Kind { get; init; }

    /// <summary>A boolean, an integer, the bits of a double, or ticks. Otherwise zero.</summary>
    public long Bits { get; init; }

    /// <summary>A string, or a byte array for <see cref="PropertyValueKind.Binary"/> and <see cref="PropertyValueKind.Encoded"/>. Otherwise null.</summary>
    public object? Reference { get; init; }

    /// <summary>Creates a <see cref="PropertyValueKind.String"/>.</summary>
    public static PropertyValue FromString(string value) => new() { Kind = PropertyValueKind.String, Reference = value };

    /// <summary>Creates a <see cref="PropertyValueKind.Boolean"/>.</summary>
    public static PropertyValue FromBoolean(bool value) => new() { Kind = PropertyValueKind.Boolean, Bits = value ? 1 : 0 };

    /// <summary>Creates an <see cref="PropertyValueKind.Int32"/>.</summary>
    public static PropertyValue FromInt32(int value) => new() { Kind = PropertyValueKind.Int32, Bits = value };

    /// <summary>Creates an <see cref="PropertyValueKind.Int64"/>.</summary>
    public static PropertyValue FromInt64(long value) => new() { Kind = PropertyValueKind.Int64, Bits = value };

    /// <summary>Creates a <see cref="PropertyValueKind.Double"/>.</summary>
    public static PropertyValue FromDouble(double value) =>
        new() { Kind = PropertyValueKind.Double, Bits = BitConverter.DoubleToInt64Bits(value) };

    /// <summary>Creates a <see cref="PropertyValueKind.DateTime"/>.</summary>
    public static PropertyValue FromDateTime(DateTimeOffset value) => new() { Kind = PropertyValueKind.DateTime, Bits = value.UtcTicks };

    /// <summary>Creates a <see cref="PropertyValueKind.TimeSpan"/>.</summary>
    public static PropertyValue FromTimeSpan(TimeSpan value) => new() { Kind = PropertyValueKind.TimeSpan, Bits = value.Ticks };

    /// <summary>Creates a <see cref="PropertyValueKind.Guid"/>.</summary>
    public static PropertyValue FromGuid(Guid value) =>
        new() { Kind = PropertyValueKind.Guid, Reference = value.ToString("D", CultureInfo.InvariantCulture) };

    /// <summary>Creates a <see cref="PropertyValueKind.Uri"/>.</summary>
    public static PropertyValue FromUri(Uri value) => new() { Kind = PropertyValueKind.Uri, Reference = value.OriginalString };

    /// <summary>Creates a <see cref="PropertyValueKind.Binary"/>. Does not copy the array.</summary>
    public static PropertyValue FromBinary(byte[] value) => new() { Kind = PropertyValueKind.Binary, Reference = value };

    /// <summary>Creates a <see cref="PropertyValueKind.Encoded"/>. Does not copy the array.</summary>
    public static PropertyValue FromEncoded(byte[] value) => new() { Kind = PropertyValueKind.Encoded, Reference = value };
}

/// <summary>One change to the properties of a message.</summary>
/// <param name="Name">The name of the property, without the prefix <c>sys.</c>.</param>
/// <param name="IsSystem">True for a system property, false for an application property.</param>
/// <param name="IsRemoval">True to remove the property. <paramref name="Value"/> is then ignored.</param>
/// <param name="Value">The new value.</param>
public readonly record struct PropertyChange(string Name, bool IsSystem, bool IsRemoval, PropertyValue Value);

/// <summary>Reads the properties of one message. Implemented by the protocol layer, which knows the encoding.</summary>
/// <remarks>
/// Used by one thread at a time, without a lock. Reads values on demand and does not change the message. Must not block.
/// </remarks>
public interface IMessagePropertyReader
{
    /// <summary>Finds a system property. Returns false when it is unknown or not set.</summary>
    /// <remarks>Called by the thread that evaluates a rule, without a lock.</remarks>
    /// <param name="name">The name without the prefix <c>sys.</c>, without regard to case.</param>
    /// <param name="value">The value, when there is one.</param>
    bool TryGetSystem(string name, out PropertyValue value);

    /// <summary>Finds an application property. Returns true for a property that is present with a null value.</summary>
    /// <remarks>Called by the thread that evaluates a rule, without a lock.</remarks>
    /// <param name="name">The name, without regard to case.</param>
    /// <param name="value">The value, when there is one.</param>
    bool TryGetUser(string name, out PropertyValue value);
}

/// <summary>Creates property readers. Implemented by the protocol layer and called by the broker.</summary>
/// <remarks>Thread-safe. Must not block.</remarks>
public interface IMessagePropertyReaderFactory
{
    /// <summary>Creates a reader for one message.</summary>
    /// <remarks>Called by the thread that sends to a topic, without a lock.</remarks>
    IMessagePropertyReader Create(EncodedMessage message);
}

/// <summary>Changes the properties of messages. Implemented by the protocol layer and called by the broker.</summary>
/// <remarks>Thread-safe. Must not block.</remarks>
public interface IMessageRewriter
{
    /// <summary>
    /// Returns a new message with the changes applied in order. Unchanged sections are copied byte for byte, and
    /// <paramref name="message"/> stays as it was.
    /// </summary>
    /// <remarks>Called by the thread that settles or sends, never while a lock is held.</remarks>
    /// <returns>
    /// The new message, or <see cref="BrokerErrorCode.InvalidArgument"/> when the message would have too many application
    /// properties. A change that the caller should not have made, such as one for an unknown system property, throws.
    /// </returns>
    BrokerResult<EncodedMessage> Apply(EncodedMessage message, IReadOnlyList<PropertyChange> changes);
}

/// <summary>What a rule says about a message.</summary>
public enum RuleOutcome : byte
{
    /// <summary>The filter does not match.</summary>
    NoMatch,

    /// <summary>The filter matches, and the action, if any, succeeded.</summary>
    Match,

    /// <summary>The filter or the action could not be evaluated. This differs from a filter that does not match.</summary>
    Error,
}

/// <summary>The result of evaluating a rule.</summary>
/// <param name="Outcome">What the rule says.</param>
/// <param name="Changes">For <see cref="RuleOutcome.Match"/>: the changes of the action, or null for none.</param>
/// <param name="Error">For <see cref="RuleOutcome.Error"/>: the reason.</param>
/// <param name="ActionFailed">For <see cref="RuleOutcome.Error"/>: true when the action failed, false when the filter did.</param>
public readonly record struct RuleEvaluation(RuleOutcome Outcome, IReadOnlyList<PropertyChange>? Changes, string? Error, bool ActionFailed = false);

/// <summary>A compiled rule. Implemented by the filter library and called by the broker.</summary>
/// <remarks>Immutable and thread-safe.</remarks>
public interface IRuleEvaluator
{
    /// <summary>Evaluates the filter and then the action.</summary>
    /// <remarks>
    /// Called by the threads that send to a topic, also at the same time, and never while a lock is held. Must not block. A
    /// failure to evaluate is a result, not an exception.
    /// </remarks>
    RuleEvaluation Evaluate(IMessagePropertyReader message);
}

/// <summary>Compiles rules. Implemented by the filter library and called by the broker.</summary>
/// <remarks>Thread-safe. Must not block.</remarks>
public interface IRuleCompiler
{
    /// <summary>Compiles a rule, or returns an error with the reason why it is invalid.</summary>
    /// <remarks>Called by the thread that creates or updates a rule, before the broker takes a lock.</remarks>
    BrokerResult<IRuleEvaluator> Compile(RuleDescription rule);
}
