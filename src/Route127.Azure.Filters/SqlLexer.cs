using System.Globalization;
using System.Text;
using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

internal enum SqlTokenKind : byte
{
    End,
    Name,
    DelimitedName,
    Constant,

    /// <summary>The digits of the smallest Int64 without its sign. Only valid directly after a minus sign.</summary>
    SmallestInt64Digits,
    Parameter,
    And,
    Or,
    Not,
    Is,
    Null,
    In,
    Like,
    Escape,
    Exists,
    True,
    False,
    Set,
    Remove,
    Equal,
    NotEqual,
    Greater,
    GreaterOrEqual,
    Less,
    LessOrEqual,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    Dot,
    Comma,
    Semicolon,
    LeftParenthesis,
    RightParenthesis,
}

/// <summary>One token of an expression.</summary>
/// <param name="Kind">The kind.</param>
/// <param name="Position">The index of its first character.</param>
/// <param name="Length">The number of characters in the source.</param>
/// <param name="Name">For names and parameters: the name without delimiters, but with the <c>@</c> of a parameter.</param>
/// <param name="Value">For <see cref="SqlTokenKind.Constant"/>: a string or a number.</param>
internal readonly record struct SqlToken(SqlTokenKind Kind, int Position, int Length, string? Name = null, PropertyValue Value = default);

/// <summary>Why an expression is invalid.</summary>
/// <param name="Position">The index of the character at which the error was found.</param>
/// <param name="Reason">What was expected.</param>
internal readonly record struct SqlSyntaxError(int Position, string Reason);

/// <summary>Splits an expression into tokens.</summary>
internal ref struct SqlLexer
{
    /// <summary>The reason for a number that its type cannot hold.</summary>
    public const string OutOfRange = "the number is out of range";

    private const ulong SmallestInt64Magnitude = 1UL << 63;

    private readonly string _text;
    private readonly List<SqlToken> _tokens = [];
    private int _position;
    private SqlSyntaxError? _error;

    private SqlLexer(string text) => _text = text;

    /// <summary>Returns the tokens, of which the last is <see cref="SqlTokenKind.End"/>, or null and the error.</summary>
    public static List<SqlToken>? Tokenize(string text, out SqlSyntaxError error)
    {
        var lexer = new SqlLexer(text);
        while (lexer._error is null && lexer.ReadNext())
        {
        }

        error = lexer._error.GetValueOrDefault();

        return lexer._error is null ? lexer._tokens : null;
    }

    private bool ReadNext()
    {
        while (_position < _text.Length && char.IsWhiteSpace(_text[_position]))
        {
            _position++;
        }

        if (_position == _text.Length)
        {
            _tokens.Add(new SqlToken(SqlTokenKind.End, _position, 0));

            return false;
        }

        var c = _text[_position];
        if (char.IsLetter(c))
        {
            ReadName();
        }
        else if (char.IsAsciiDigit(c))
        {
            ReadNumber();
        }
        else
        {
            switch (c)
            {
                case '\'':
                    ReadDelimited('\'', SqlTokenKind.Constant, "a closing '");
                    break;
                case '"':
                    ReadDelimited('"', SqlTokenKind.DelimitedName, "a closing \"");
                    break;
                case '[':
                    ReadDelimited(']', SqlTokenKind.DelimitedName, "a closing ]");
                    break;
                case '@':
                    ReadParameter();
                    break;
                default:
                    ReadOperator(c);
                    break;
            }
        }

        return true;
    }

    private void ReadName()
    {
        var start = _position;
        SkipNameCharacters();
        var name = _text[start.._position];
        var kind = GetNameKind(name);
        Add(kind, start, kind == SqlTokenKind.Name ? name : null);
    }

    private void ReadParameter()
    {
        var start = _position++;
        if (_position == _text.Length || !char.IsLetter(_text[_position]))
        {
            Fail(_position, "expected the name of a parameter after '@'");

            return;
        }

        SkipNameCharacters();
        Add(SqlTokenKind.Parameter, start, _text[start.._position]);
    }

    private void SkipNameCharacters()
    {
        while (_position < _text.Length && IsNameCharacter(_text[_position]))
        {
            _position++;
        }
    }

    private static bool IsNameCharacter(char c) => c == '_' || char.IsLetter(c) || char.IsDigit(c);

    private void ReadNumber()
    {
        var start = _position;
        var isInteger = true;
        SkipDigits();
        if (Peek() == '.')
        {
            isInteger = false;
            _position++;
            if (!SkipDigits())
            {
                Fail(_position, "expected a digit after the decimal point");

                return;
            }
        }

        if (Peek() is 'e' or 'E')
        {
            isInteger = false;
            _position++;
            if (Peek() is '+' or '-')
            {
                _position++;
            }

            if (!SkipDigits())
            {
                Fail(_position, "expected a digit in the exponent");

                return;
            }
        }

        if (_position < _text.Length && (IsNameCharacter(_text[_position]) || _text[_position] == '.'))
        {
            Fail(_position, "expected the end of the number");

            return;
        }

        var digits = _text.AsSpan(start, _position - start);
        if (isInteger && long.TryParse(digits, NumberStyles.None, CultureInfo.InvariantCulture, out var integer))
        {
            Add(SqlTokenKind.Constant, start, value: PropertyValue.FromInt64(integer));
        }
        else if (isInteger && ulong.TryParse(digits, NumberStyles.None, CultureInfo.InvariantCulture, out var magnitude)
            && magnitude == SmallestInt64Magnitude)
        {
            // In range only with a minus sign, which is a token of its own. The parser decides.
            Add(SqlTokenKind.SmallestInt64Digits, start);
        }
        else if (!isInteger
            && double.TryParse(digits, NumberStyles.Float, CultureInfo.InvariantCulture, out var number) && double.IsFinite(number))
        {
            Add(SqlTokenKind.Constant, start, value: PropertyValue.FromDouble(number));
        }
        else
        {
            Fail(start, OutOfRange);
        }
    }

    private bool SkipDigits()
    {
        var start = _position;
        while (char.IsAsciiDigit(Peek()))
        {
            _position++;
        }

        return _position > start;
    }

    /// <summary>Reads text up to the closing character. Two closing characters stand for one.</summary>
    private void ReadDelimited(char close, SqlTokenKind kind, string expected)
    {
        var start = _position++;
        StringBuilder? unescaped = null;
        while (true)
        {
            var length = _text.AsSpan(_position).IndexOf(close);
            if (length < 0)
            {
                Fail(_text.Length, $"expected {expected} for the text that starts at position {start.ToString(CultureInfo.InvariantCulture)}");

                return;
            }

            var part = _text.AsSpan(_position, length);
            _position += length + 1;
            if (Peek() != close)
            {
                var text = unescaped is null ? part.ToString() : unescaped.Append(part).ToString();
                if (kind == SqlTokenKind.Constant)
                {
                    Add(kind, start, value: PropertyValue.FromString(text));
                }
                else
                {
                    Add(kind, start, text);
                }

                return;
            }

            (unescaped ??= new StringBuilder()).Append(part).Append(close);
            _position++;
        }
    }

    private void ReadOperator(char c)
    {
        var next = _position + 1 < _text.Length ? _text[_position + 1] : '\0';
        var (kind, length) = (c, next) switch
        {
            ('<', '>') => (SqlTokenKind.NotEqual, 2),
            ('!', '=') => (SqlTokenKind.NotEqual, 2),
            ('<', '=') => (SqlTokenKind.LessOrEqual, 2),
            ('>', '=') => (SqlTokenKind.GreaterOrEqual, 2),
            ('<', _) => (SqlTokenKind.Less, 1),
            ('>', _) => (SqlTokenKind.Greater, 1),
            ('=', _) => (SqlTokenKind.Equal, 1),
            ('+', _) => (SqlTokenKind.Plus, 1),
            ('-', _) => (SqlTokenKind.Minus, 1),
            ('*', _) => (SqlTokenKind.Star, 1),
            ('/', _) => (SqlTokenKind.Slash, 1),
            ('%', _) => (SqlTokenKind.Percent, 1),
            ('.', _) => (SqlTokenKind.Dot, 1),
            (',', _) => (SqlTokenKind.Comma, 1),
            (';', _) => (SqlTokenKind.Semicolon, 1),
            ('(', _) => (SqlTokenKind.LeftParenthesis, 1),
            (')', _) => (SqlTokenKind.RightParenthesis, 1),
            _ => (SqlTokenKind.End, 0),
        };

        if (length == 0)
        {
            Fail(_position, "found a character that is not allowed here");

            return;
        }

        var start = _position;
        _position += length;
        Add(kind, start);
    }

    private readonly char Peek() => _position < _text.Length ? _text[_position] : '\0';

    private readonly void Add(SqlTokenKind kind, int start, string? name = null, PropertyValue value = default) =>
        _tokens.Add(new SqlToken(kind, start, _position - start, name, value));

    private void Fail(int position, string reason) => _error = new SqlSyntaxError(position, reason);

    private static SqlTokenKind GetNameKind(string name)
    {
        // Some other letters have an ASCII letter as their upper case, but do not make a reserved word.
        return name.Length > 6 || !Ascii.IsValid(name) ? SqlTokenKind.Name : name.ToUpperInvariant() switch
        {
            "AND" => SqlTokenKind.And,
            "OR" => SqlTokenKind.Or,
            "NOT" => SqlTokenKind.Not,
            "IS" => SqlTokenKind.Is,
            "NULL" => SqlTokenKind.Null,
            "IN" => SqlTokenKind.In,
            "LIKE" => SqlTokenKind.Like,
            "ESCAPE" => SqlTokenKind.Escape,
            "EXISTS" => SqlTokenKind.Exists,
            "TRUE" => SqlTokenKind.True,
            "FALSE" => SqlTokenKind.False,
            "SET" => SqlTokenKind.Set,
            "REMOVE" => SqlTokenKind.Remove,
            _ => SqlTokenKind.Name,
        };
    }
}
