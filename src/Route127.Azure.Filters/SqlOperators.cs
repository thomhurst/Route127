using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>What the operators do with each type of value.</summary>
internal static class SqlOperators
{
    private const string Overflow = "The result of a calculation is out of range.";

    /// <summary>
    /// Whether an operator cannot use the value: it is null, the broker does not understand it, or it does not have the content
    /// that its kind promises.
    /// </summary>
    public static bool IsUnknown(PropertyValue value) => value.Kind switch
    {
        PropertyValueKind.Boolean or PropertyValueKind.Int32 or PropertyValueKind.Int64 or PropertyValueKind.Double
            or PropertyValueKind.DateTime or PropertyValueKind.TimeSpan => false,
        PropertyValueKind.String or PropertyValueKind.Guid or PropertyValueKind.Uri => value.Reference is not string,
        PropertyValueKind.Binary => value.Reference is not byte[],
        _ => true,
    };

    /// <summary>Whether the value is an integer. All integers are calculated and compared as Int64.</summary>
    public static bool IsInteger(PropertyValue value) => value.Kind is PropertyValueKind.Int32 or PropertyValueKind.Int64;

    /// <summary>Returns a <see cref="PropertyValueKind.Double"/> as a number.</summary>
    public static double GetDouble(PropertyValue value) => BitConverter.Int64BitsToDouble(value.Bits);

    /// <summary>Compares two values.</summary>
    public static SqlTruth Compare(SqlTokenKind comparison, PropertyValue left, PropertyValue right)
    {
        if (IsUnknown(left) || IsUnknown(right))
        {
            return SqlTruth.Unknown;
        }

        if (IsNumber(left) && IsNumber(right))
        {
            return IsInteger(left) && IsInteger(right)
                ? ToTruth(comparison, left.Bits.CompareTo(right.Bits))
                : CompareDoubles(comparison, ToDouble(left), ToDouble(right));
        }

        if (left.Kind != right.Kind)
        {
            return CompareDifferentTypes();
        }

        return left.Kind switch
        {
            PropertyValueKind.String => CompareStrings(comparison, (string)left.Reference!, (string)right.Reference!),
            PropertyValueKind.DateTime or PropertyValueKind.TimeSpan => ToTruth(comparison, left.Bits.CompareTo(right.Bits)),
            PropertyValueKind.Boolean => CompareEquality(comparison, left.Bits == right.Bits),
            PropertyValueKind.Guid or PropertyValueKind.Uri =>
                CompareEquality(comparison, string.Equals((string)left.Reference!, (string)right.Reference!, StringComparison.Ordinal)),
            _ => SqlTruth.Unknown, // No source defines a comparison of bytes.
        };
    }

    /// <summary>
    /// The result of comparing types that C# does not convert, such as a string and a number. This is the only place that decides
    /// it, because it is unconfirmed.
    /// </summary>
    public static SqlTruth CompareDifferentTypes() => SqlTruth.Unknown;

    /// <summary>Applies <c>+</c> or <c>-</c> before a value.</summary>
    public static PropertyValue ApplySign(PropertyValue value, bool isMinus, ref SqlContext context)
    {
        if (IsUnknown(value))
        {
            return default;
        }

        if (value.Kind == PropertyValueKind.Double)
        {
            return isMinus ? PropertyValue.FromDouble(-GetDouble(value)) : value;
        }

        if (!IsInteger(value) && value.Kind != PropertyValueKind.TimeSpan)
        {
            return context.Fail("A sign can only be used with a number or a duration.");
        }

        if (isMinus && value.Bits == long.MinValue)
        {
            return context.Fail(Overflow);
        }

        return FromBits(IsInteger(value) ? PropertyValueKind.Int64 : value.Kind, isMinus ? -value.Bits : value.Bits);
    }

    /// <summary>Applies an arithmetic operator to two values.</summary>
    public static PropertyValue Calculate(SqlTokenKind operation, PropertyValue left, PropertyValue right, ref SqlContext context)
    {
        if (IsUnknown(left) || IsUnknown(right))
        {
            return default;
        }

        if (IsNumber(left) && IsNumber(right))
        {
            return IsInteger(left) && IsInteger(right)
                ? CalculateIntegers(operation, left.Bits, right.Bits, ref context)
                : PropertyValue.FromDouble(CalculateDoubles(operation, ToDouble(left), ToDouble(right)));
        }

        return (left.Kind, operation, right.Kind) switch
        {
            (PropertyValueKind.DateTime, SqlTokenKind.Minus, PropertyValueKind.DateTime) =>
                CalculateTicks(PropertyValueKind.TimeSpan, operation, left.Bits, right.Bits, ref context),
            (PropertyValueKind.DateTime or PropertyValueKind.TimeSpan, SqlTokenKind.Plus or SqlTokenKind.Minus, PropertyValueKind.TimeSpan) =>
                CalculateTicks(left.Kind, operation, left.Bits, right.Bits, ref context),
            _ => context.Fail("An arithmetic operator cannot be used with these types of values."),
        };
    }

    private static bool IsNumber(PropertyValue value) => IsInteger(value) || value.Kind == PropertyValueKind.Double;

    private static double ToDouble(PropertyValue value) => IsInteger(value) ? value.Bits : GetDouble(value);

    private static PropertyValue FromBits(PropertyValueKind kind, long bits) => new() { Kind = kind, Bits = bits };

    private static SqlTruth ToTruth(bool value) => value ? SqlTruth.True : SqlTruth.False;

    /// <summary>Applies a comparison operator to the result of a CompareTo method.</summary>
    private static SqlTruth ToTruth(SqlTokenKind comparison, int order) => ToTruth(comparison switch
    {
        SqlTokenKind.Equal => order == 0,
        SqlTokenKind.NotEqual => order != 0,
        SqlTokenKind.Greater => order > 0,
        SqlTokenKind.GreaterOrEqual => order >= 0,
        SqlTokenKind.Less => order < 0,
        _ => order <= 0,
    });

    /// <summary>Uses the operators of C#, because NaN is not equal to itself and has no order.</summary>
    private static SqlTruth CompareDoubles(SqlTokenKind comparison, double left, double right) => ToTruth(comparison switch
    {
        SqlTokenKind.Equal => left == right,
        SqlTokenKind.NotEqual => left != right,
        SqlTokenKind.Greater => left > right,
        SqlTokenKind.GreaterOrEqual => left >= right,
        SqlTokenKind.Less => left < right,
        _ => left <= right,
    });

    private static SqlTruth CompareStrings(SqlTokenKind comparison, string left, string right) =>
        comparison is SqlTokenKind.Equal or SqlTokenKind.NotEqual
            ? CompareEquality(comparison, string.Equals(left, right, StringComparison.Ordinal))
            : ToTruth(comparison, string.CompareOrdinal(left, right));

    /// <summary>For types that have no order. Asking for one is unknown, as for types that cannot be compared.</summary>
    private static SqlTruth CompareEquality(SqlTokenKind comparison, bool areEqual) => comparison switch
    {
        SqlTokenKind.Equal => ToTruth(areEqual),
        SqlTokenKind.NotEqual => ToTruth(!areEqual),
        _ => SqlTruth.Unknown,
    };

    private static PropertyValue CalculateIntegers(SqlTokenKind operation, long left, long right, ref SqlContext context)
    {
        if (operation is SqlTokenKind.Slash or SqlTokenKind.Percent)
        {
            if (right == 0)
            {
                return context.Fail("An integer was divided by zero.");
            }

            if (right == -1)
            {
                // The processor may treat the smallest integer divided by -1 as an overflow, also for the remainder.
                return operation == SqlTokenKind.Percent ? PropertyValue.FromInt64(0)
                    : left == long.MinValue ? context.Fail(Overflow)
                    : PropertyValue.FromInt64(-left);
            }

            return PropertyValue.FromInt64(operation == SqlTokenKind.Slash ? left / right : left % right);
        }

        return TryCalculate(operation, left, right, out var result) ? PropertyValue.FromInt64(result) : context.Fail(Overflow);
    }

    private static double CalculateDoubles(SqlTokenKind operation, double left, double right) => operation switch
    {
        SqlTokenKind.Plus => left + right,
        SqlTokenKind.Minus => left - right,
        SqlTokenKind.Star => left * right,
        SqlTokenKind.Slash => left / right,
        _ => left % right,
    };

    private static PropertyValue CalculateTicks(PropertyValueKind kind, SqlTokenKind operation, long left, long right, ref SqlContext context)
    {
        var isInRange = TryCalculate(operation, left, right, out var result)
            && (kind != PropertyValueKind.DateTime || (result >= DateTime.MinValue.Ticks && result <= DateTime.MaxValue.Ticks));

        return isInRange ? FromBits(kind, result) : context.Fail(Overflow);
    }

    /// <summary>Adds, subtracts or multiplies. Returns false on overflow, without the cost of an exception.</summary>
    private static bool TryCalculate(SqlTokenKind operation, long left, long right, out long result)
    {
        var exact = operation switch
        {
            SqlTokenKind.Plus => (Int128)left + right,
            SqlTokenKind.Minus => (Int128)left - right,
            _ => (Int128)left * right,
        };
        result = unchecked((long)exact);

        return result == exact;
    }
}
