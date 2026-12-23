using System.Buffers;
using System.Buffers.Binary;
using System.Text;

namespace Route127.Amqp;

/// <summary>
/// Writes encoded AMQP values into a span or an <see cref="IBufferWriter{T}"/>. Always pass it by reference.
/// </summary>
/// <remarks>
/// <para>Every value gets its shortest form, except the elements of arrays, which share one constructor.</para>
/// <para>
/// With an <see cref="IBufferWriter{T}"/>, call <see cref="Flush"/> at the end and <see cref="Dispose"/> in every case.
/// Output that was not flushed is dropped. Nothing else may use the buffer writer in between.
/// </para>
/// <para>
/// The writer does not allocate, with one exception: a list, map or array that does not fit into the memory that the
/// <see cref="IBufferWriter{T}"/> gave is collected in a pooled array.
/// </para>
/// <para>
/// To write a performative that refers to stack memory, declare the variable of the writer as <c>scoped</c>.
/// </para>
/// </remarks>
public ref struct AmqpWriter
{
    // Room for the constructor, the size and the count in their short forms. The long forms need 6 bytes more.
    private const int ShortPrefix = 3;
    private const int LongPrefix = 9;
    private const int MinBuffer = 256;

    private readonly IBufferWriter<byte>? _output;
    private Span<byte> _buffer;
    private byte[]? _rented;
    private int _position;
    private int _openContainers;
    private long _flushed;

    // Null until the first external content.
    private List<ExternalContent>? _external;
    private long _externalLength;

    /// <summary>Writes into a span. A value that does not fit gives <see cref="InvalidOperationException"/>.</summary>
    public AmqpWriter(Span<byte> destination)
    {
        _buffer = destination;
    }

    /// <summary>Writes into a buffer writer.</summary>
    public AmqpWriter(IBufferWriter<byte> output)
    {
        ArgumentNullException.ThrowIfNull(output);
        _output = output;
    }

    /// <summary>The number of bytes that have been written, with those of <see cref="External"/>.</summary>
    public readonly long BytesWritten => _flushed + _position + _externalLength;

    /// <summary>
    /// The content that the output does not have, in the order of the positions. The caller puts it there. Read it after
    /// <see cref="Flush"/>. Empty unless <see cref="ReserveBinary(int, in ReadOnlySequence{byte})"/> was used.
    /// </summary>
    public readonly IReadOnlyList<ExternalContent> External => _external ?? (IReadOnlyList<ExternalContent>)[];

    /// <summary>Hands the output to the buffer writer. Does nothing for a span. All containers must be ended.</summary>
    public void Flush()
    {
        if (_openContainers != 0)
        {
            throw new InvalidOperationException("A list, map or array has not been ended.");
        }

        if (_output is null || _position == 0)
        {
            return;
        }

        if (_rented is null)
        {
            _output.Advance(_position);
        }
        else
        {
            _output.Write(_rented.AsSpan(0, _position));
            ReturnRented();
        }

        _flushed += _position;
        _position = 0;
        _buffer = default;
    }

    /// <summary>Releases the pooled memory of the writer.</summary>
    public void Dispose()
    {
        ReturnRented();
        if (_output is not null)
        {
            _buffer = default;
            _position = 0;
        }
    }

    /// <summary>Writes null.</summary>
    public void WriteNull() => WriteByte(FormatCode.Null);

    /// <summary>Writes a boolean.</summary>
    public void WriteBoolean(bool value) => WriteByte(value ? FormatCode.BooleanTrue : FormatCode.BooleanFalse);

    /// <summary>Writes a ubyte.</summary>
    public void WriteUByte(byte value) => WriteFixed8(FormatCode.UByte, value);

    /// <summary>Writes a ushort.</summary>
    public void WriteUInt16(ushort value)
    {
        var span = Reserve(3);
        span[0] = FormatCode.UShort;
        BinaryPrimitives.WriteUInt16BigEndian(span[1..], value);
    }

    /// <summary>Writes a uint.</summary>
    public void WriteUInt32(uint value)
    {
        if (value == 0)
        {
            WriteByte(FormatCode.UInt0);
        }
        else if (value <= byte.MaxValue)
        {
            WriteFixed8(FormatCode.SmallUInt, (byte)value);
        }
        else
        {
            WriteFixed32(FormatCode.UInt, value);
        }
    }

    /// <summary>Writes a ulong.</summary>
    public void WriteUInt64(ulong value)
    {
        if (value == 0)
        {
            WriteByte(FormatCode.ULong0);
        }
        else if (value <= byte.MaxValue)
        {
            WriteFixed8(FormatCode.SmallULong, (byte)value);
        }
        else
        {
            WriteFixed64(FormatCode.ULong, value);
        }
    }

    /// <summary>Writes a byte, which is signed in AMQP.</summary>
    public void WriteSByte(sbyte value) => WriteFixed8(FormatCode.Byte, (byte)value);

    /// <summary>Writes a short.</summary>
    public void WriteInt16(short value)
    {
        var span = Reserve(3);
        span[0] = FormatCode.Short;
        BinaryPrimitives.WriteInt16BigEndian(span[1..], value);
    }

    /// <summary>Writes an int.</summary>
    public void WriteInt32(int value)
    {
        if (value is >= sbyte.MinValue and <= sbyte.MaxValue)
        {
            WriteFixed8(FormatCode.SmallInt, (byte)value);
        }
        else
        {
            WriteFixed32(FormatCode.Int, (uint)value);
        }
    }

    /// <summary>Writes a long.</summary>
    public void WriteInt64(long value)
    {
        if (value is >= sbyte.MinValue and <= sbyte.MaxValue)
        {
            WriteFixed8(FormatCode.SmallLong, (byte)value);
        }
        else
        {
            WriteFixed64(FormatCode.Long, (ulong)value);
        }
    }

    /// <summary>Writes a float.</summary>
    public void WriteSingle(float value) => WriteFixed32(FormatCode.Float, BitConverter.SingleToUInt32Bits(value));

    /// <summary>Writes a double.</summary>
    public void WriteDouble(double value) => WriteFixed64(FormatCode.Double, BitConverter.DoubleToUInt64Bits(value));

    /// <summary>Writes a decimal32, decimal64 or decimal128 from its raw 4, 8 or 16 bytes.</summary>
    public void WriteDecimal(scoped ReadOnlySpan<byte> value)
    {
        var code = value.Length switch
        {
            4 => FormatCode.Decimal32,
            8 => FormatCode.Decimal64,
            16 => FormatCode.Decimal128,
            _ => throw new ArgumentException("A decimal has 4, 8 or 16 bytes.", nameof(value)),
        };
        var span = Reserve(1 + value.Length);
        span[0] = code;
        value.CopyTo(span[1..]);
    }

    /// <summary>Writes a char.</summary>
    public void WriteChar(Rune value) => WriteFixed32(FormatCode.Char, (uint)value.Value);

    /// <summary>
    /// Writes a timestamp in milliseconds since the Unix epoch. <see cref="AmqpTimestamp.FromDateTime"/> converts a time.
    /// </summary>
    public void WriteTimestamp(long milliseconds) => WriteFixed64(FormatCode.Timestamp, (ulong)milliseconds);

    /// <summary>Writes a uuid.</summary>
    public void WriteGuid(Guid value)
    {
        var span = Reserve(17);
        span[0] = FormatCode.Uuid;
        value.TryWriteBytes(span[1..], bigEndian: true, out _);
    }

    /// <summary>Writes a binary.</summary>
    public void WriteBinary(scoped ReadOnlySpan<byte> value) =>
        value.CopyTo(ReserveVariable(FormatCode.Binary8, FormatCode.Binary32, value.Length));

    /// <summary>
    /// Writes the start of a binary and returns the space for its content, for content that is not in one piece. Fill all of
    /// it before the next call to the writer.
    /// </summary>
    /// <param name="length">The exact number of bytes in the binary.</param>
    public Span<byte> ReserveBinary(int length) => ReserveVariable(FormatCode.Binary8, FormatCode.Binary32, length);

    /// <summary>
    /// Writes the start of a binary whose end stays where it is, because it is too large to copy. All sizes include that end, but
    /// the output does not have it: see <see cref="External"/>.
    /// </summary>
    /// <param name="length">The number of bytes before <paramref name="rest"/>.</param>
    /// <param name="rest">The end of the binary.</param>
    /// <returns>The space for the bytes before the end. Fill all of it before the next call to the writer.</returns>
    public Span<byte> ReserveBinary(int length, in ReadOnlySequence<byte> rest)
    {
        // Always the long form, because the short one saves nothing here.
        var span = Reserve(checked(5 + length));
        span[0] = FormatCode.Binary32;
        BinaryPrimitives.WriteInt32BigEndian(span[1..], checked(length + (int)rest.Length));
        (_external ??= []).Add(new ExternalContent(_flushed + _position, rest));
        _externalLength += rest.Length;
        return span[5..];
    }

    /// <summary>Writes a string from valid UTF-8.</summary>
    public void WriteString(scoped ReadOnlySpan<byte> utf8) =>
        utf8.CopyTo(ReserveVariable(FormatCode.String8, FormatCode.String32, utf8.Length));

    /// <summary>Writes a string.</summary>
    public void WriteString(scoped ReadOnlySpan<char> value) =>
        Encoding.UTF8.GetBytes(value, ReserveVariable(FormatCode.String8, FormatCode.String32, Encoding.UTF8.GetByteCount(value)));

    /// <summary>Writes a string, or null.</summary>
    public void WriteString(string? value)
    {
        if (value is null)
        {
            WriteNull();
        }
        else
        {
            WriteString(value.AsSpan());
        }
    }

    /// <summary>Writes a symbol from ASCII.</summary>
    public void WriteSymbol(scoped ReadOnlySpan<byte> ascii)
    {
        if (!Ascii.IsValid(ascii))
        {
            throw NotAscii(nameof(ascii));
        }

        ascii.CopyTo(ReserveVariable(FormatCode.Symbol8, FormatCode.Symbol32, ascii.Length));
    }

    /// <summary>Writes a symbol. The text must be ASCII.</summary>
    public void WriteSymbol(scoped ReadOnlySpan<char> value)
    {
        if (!Ascii.IsValid(value))
        {
            throw NotAscii(nameof(value));
        }

        Encoding.ASCII.GetBytes(value, ReserveVariable(FormatCode.Symbol8, FormatCode.Symbol32, value.Length));
    }

    /// <summary>Copies values that are already encoded.</summary>
    public void WriteEncoded(scoped ReadOnlySpan<byte> encoded) => encoded.CopyTo(Reserve(encoded.Length));

    /// <summary>Writes the start of a described value. Write the value that it describes next.</summary>
    /// <param name="code">The descriptor, for example <see cref="AmqpDescriptor.Properties"/>.</param>
    public void WriteDescriptor(ulong code)
    {
        // The Python SDK finds the code of a performative or section at a fixed position, so it must have this form.
        if (code is > 0 and <= byte.MaxValue)
        {
            var span = Reserve(3);
            span[0] = FormatCode.Described;
            span[1] = FormatCode.SmallULong;
            span[2] = (byte)code;
        }
        else
        {
            WriteByte(FormatCode.Described);
            WriteUInt64(code);
        }
    }

    /// <summary>
    /// Writes the start of a described value with a symbol, for types that the specification does not define.
    /// </summary>
    public void WriteDescriptor(scoped ReadOnlySpan<byte> symbol)
    {
        WriteByte(FormatCode.Described);
        WriteSymbol(symbol);
    }

    /// <summary>Starts a list. Write its elements next, and then call <see cref="EndList"/>.</summary>
    /// <returns>A token for <see cref="EndList"/>.</returns>
    public int BeginList()
    {
        // An empty list is one byte. A span with less room than the prefix can still hold it, but no element after it.
        var prefix = _output is null ? Math.Clamp(_buffer.Length - _position, 1, ShortPrefix) : ShortPrefix;
        return BeginContainer(prefix);
    }

    /// <summary>Ends a list.</summary>
    /// <param name="token">The result of <see cref="BeginList"/>.</param>
    /// <param name="count">The number of elements that were written.</param>
    public void EndList(int token, int count)
    {
        if (count == 0)
        {
            _openContainers--;
            _buffer[token] = FormatCode.List0;
            _position = token + 1;
            return;
        }

        EndContainer(token, count, FormatCode.List8, FormatCode.List32);
    }

    /// <summary>
    /// Starts a map. Write each key followed by its value next, and then call <see cref="EndMap"/>. The keys of annotations,
    /// link properties and filters must be symbols, and those of application properties strings.
    /// </summary>
    /// <returns>A token for <see cref="EndMap"/>.</returns>
    public int BeginMap() => BeginContainer();

    /// <summary>Ends a map.</summary>
    /// <param name="token">The result of <see cref="BeginMap"/>.</param>
    /// <param name="count">The number of pairs that were written.</param>
    public void EndMap(int token, int count) =>
        EndContainer(token, checked(count * 2), FormatCode.Map8, FormatCode.Map32);

    /// <summary>Writes an array of int.</summary>
    public void WriteInt32Array(scoped ReadOnlySpan<int> values)
    {
        var token = BeginArray(FormatCode.Int);
        var span = Reserve(checked(values.Length * 4));
        for (var i = 0; i < values.Length; i++)
        {
            BinaryPrimitives.WriteInt32BigEndian(span[(i * 4)..], values[i]);
        }

        EndArray(token, values.Length);
    }

    /// <summary>Writes an array of long.</summary>
    public void WriteInt64Array(scoped ReadOnlySpan<long> values) => WriteFixed64Array(FormatCode.Long, values);

    /// <summary>Writes an array of timestamps in milliseconds since the Unix epoch.</summary>
    public void WriteTimestampArray(scoped ReadOnlySpan<long> milliseconds) =>
        WriteFixed64Array(FormatCode.Timestamp, milliseconds);

    /// <summary>Writes an array of uuid.</summary>
    public void WriteGuidArray(scoped ReadOnlySpan<Guid> values)
    {
        var token = BeginArray(FormatCode.Uuid);
        var span = Reserve(checked(values.Length * 16));
        for (var i = 0; i < values.Length; i++)
        {
            values[i].TryWriteBytes(span[(i * 16)..], bigEndian: true, out _);
        }

        EndArray(token, values.Length);
    }

    /// <summary>Writes an array of strings.</summary>
    public void WriteStringArray(params scoped ReadOnlySpan<string> values)
    {
        var token = BeginArray(FormatCode.String32);
        foreach (var value in values)
        {
            Encoding.UTF8.GetBytes(value, ReserveElement(Encoding.UTF8.GetByteCount(value)));
        }

        EndArray(token, values.Length);
    }

    /// <summary>Writes an array of symbols. The texts must be ASCII.</summary>
    public void WriteSymbolArray(params scoped ReadOnlySpan<string> values)
    {
        foreach (var value in values)
        {
            if (!Ascii.IsValid(value))
            {
                throw NotAscii(nameof(values));
            }
        }

        var token = BeginArray(FormatCode.Symbol32);
        foreach (var value in values)
        {
            Encoding.ASCII.GetBytes(value, ReserveElement(value.Length));
        }

        EndArray(token, values.Length);
    }

    internal void WriteUInt16(ushort? value)
    {
        if (value is { } number)
        {
            WriteUInt16(number);
        }
        else
        {
            WriteNull();
        }
    }

    internal void WriteUInt32(uint? value)
    {
        if (value is { } number)
        {
            WriteUInt32(number);
        }
        else
        {
            WriteNull();
        }
    }

    internal void WriteUInt64(ulong? value)
    {
        if (value is { } number)
        {
            WriteUInt64(number);
        }
        else
        {
            WriteNull();
        }
    }

    internal void WriteBoolean(bool? value)
    {
        if (value is { } boolean)
        {
            WriteBoolean(boolean);
        }
        else
        {
            WriteNull();
        }
    }

    internal void WriteTimestamp(long? milliseconds)
    {
        if (milliseconds is { } number)
        {
            WriteTimestamp(number);
        }
        else
        {
            WriteNull();
        }
    }

    internal void WriteBinary(scoped AmqpOptionalBytes value)
    {
        if (value.HasValue)
        {
            WriteBinary(value.Value);
        }
        else
        {
            WriteNull();
        }
    }

    internal void WriteString(scoped AmqpOptionalBytes value)
    {
        if (value.HasValue)
        {
            WriteString(value.Value);
        }
        else
        {
            WriteNull();
        }
    }

    internal void WriteSymbol(scoped AmqpOptionalBytes value)
    {
        if (value.HasValue)
        {
            WriteSymbol(value.Value);
        }
        else
        {
            WriteNull();
        }
    }

    /// <summary>Copies an encoded value, or writes null when it is empty.</summary>
    internal void WriteEncodedOrNull(scoped ReadOnlySpan<byte> encoded)
    {
        if (encoded.IsEmpty)
        {
            WriteNull();
        }
        else
        {
            WriteEncoded(encoded);
        }
    }

    /// <summary>
    /// Writes a field that allows several symbols. A single symbol becomes an array with one element, because the Python
    /// SDK always reads an array.
    /// </summary>
    internal void WriteSymbols(scoped ReadOnlySpan<byte> encoded)
    {
        if (encoded.IsEmpty || encoded[0] is FormatCode.Null or FormatCode.Array8 or FormatCode.Array32)
        {
            WriteEncodedOrNull(encoded);
            return;
        }

        var symbol = new AmqpReader(encoded).ReadSymbol();
        var token = BeginArray(FormatCode.Symbol32);
        symbol.CopyTo(ReserveElement(symbol.Length));
        EndArray(token, 1);
    }

    private static ArgumentException NotAscii(string parameter) => new("A symbol must be ASCII.", parameter);

    private void WriteByte(byte value) => Reserve(1)[0] = value;

    private void WriteFixed8(byte code, byte value)
    {
        var span = Reserve(2);
        span[0] = code;
        span[1] = value;
    }

    private void WriteFixed32(byte code, uint value)
    {
        var span = Reserve(5);
        span[0] = code;
        BinaryPrimitives.WriteUInt32BigEndian(span[1..], value);
    }

    private void WriteFixed64(byte code, ulong value)
    {
        var span = Reserve(9);
        span[0] = code;
        BinaryPrimitives.WriteUInt64BigEndian(span[1..], value);
    }

    private void WriteFixed64Array(byte code, scoped ReadOnlySpan<long> values)
    {
        var token = BeginArray(code);
        var span = Reserve(checked(values.Length * 8));
        for (var i = 0; i < values.Length; i++)
        {
            BinaryPrimitives.WriteInt64BigEndian(span[(i * 8)..], values[i]);
        }

        EndArray(token, values.Length);
    }

    private Span<byte> ReserveVariable(byte code8, byte code32, int length)
    {
        if (length <= byte.MaxValue)
        {
            var span = Reserve(2 + length);
            span[0] = code8;
            span[1] = (byte)length;
            return span[2..];
        }
        else
        {
            var span = Reserve(checked(5 + length));
            span[0] = code32;
            BinaryPrimitives.WriteInt32BigEndian(span[1..], length);
            return span[5..];
        }
    }

    /// <summary>Reserves an array element that has a size of four bytes.</summary>
    private Span<byte> ReserveElement(int length)
    {
        var span = Reserve(checked(4 + length));
        BinaryPrimitives.WriteInt32BigEndian(span, length);
        return span[4..];
    }

    private int BeginArray(byte elementCode)
    {
        var token = BeginContainer();
        WriteByte(elementCode);
        return token;
    }

    private void EndArray(int token, int count) => EndContainer(token, count, FormatCode.Array8, FormatCode.Array32);

    private int BeginContainer(int prefix = ShortPrefix)
    {
        Reserve(prefix);

        // From here on, positions in the buffer stay valid until the container ends.
        _openContainers++;
        return _position - prefix;
    }

    private void EndContainer(int token, int count, byte code8, byte code32)
    {
        var length = _position - token - ShortPrefix;
        var external = _external is null ? 0 : GetExternalLength(token);
        if (length + external < byte.MaxValue && count <= byte.MaxValue)
        {
            _buffer[token] = code8;
            _buffer[token + 1] = (byte)(length + external + 1);
            _buffer[token + 2] = (byte)count;
        }
        else
        {
            Reserve(LongPrefix - ShortPrefix);
            var container = _buffer[token.._position];
            container.Slice(ShortPrefix, length).CopyTo(container[LongPrefix..]);
            container[0] = code32;
            BinaryPrimitives.WriteInt32BigEndian(container[1..], checked((int)(length + external + 4)));
            BinaryPrimitives.WriteInt32BigEndian(container[5..], count);
            if (external > 0)
            {
                MoveExternal(token, LongPrefix - ShortPrefix);
            }
        }

        _openContainers--;
    }

    /// <summary>Returns the length of the external content in the container that starts at a position in the buffer.</summary>
    private readonly long GetExternalLength(int token)
    {
        var length = 0L;
        for (var i = _external!.Count - 1; i >= 0 && _external[i].Position > _flushed + token; i--)
        {
            length += _external[i].Content.Length;
        }

        return length;
    }

    private readonly void MoveExternal(int token, int distance)
    {
        for (var i = _external!.Count - 1; i >= 0 && _external[i].Position > _flushed + token; i--)
        {
            _external[i] = _external[i] with { Position = _external[i].Position + distance };
        }
    }

    private Span<byte> Reserve(int length)
    {
        if (length > _buffer.Length - _position)
        {
            Grow(length);
        }

        var span = _buffer.Slice(_position, length);
        _position += length;
        return span;
    }

    private void Grow(int length)
    {
        if (_output is null)
        {
            throw new InvalidOperationException("The destination is too small.");
        }

        if (_openContainers == 0)
        {
            Flush();
            _buffer = _output.GetSpan(Math.Max(length, MinBuffer));
            return;
        }

        // The start of the container must stay writable until its size is known, so it cannot be handed over yet.
        var required = checked(_position + length);
        var rented = ArrayPool<byte>.Shared.Rent((int)Math.Clamp(2L * _buffer.Length, required, Math.Max(required, Array.MaxLength)));
        _buffer[.._position].CopyTo(rented);
        ReturnRented();
        _rented = rented;
        _buffer = rented;
    }

    private void ReturnRented()
    {
        if (_rented is { } rented)
        {
            _rented = null;
            ArrayPool<byte>.Shared.Return(rented);
        }
    }
}

/// <summary>Content that an <see cref="AmqpWriter"/> counted but did not write.</summary>
/// <param name="Position">Where the content belongs: the number of bytes before it in the output of the writer.</param>
/// <param name="Content">The bytes.</param>
public readonly record struct ExternalContent(long Position, ReadOnlySequence<byte> Content);
