namespace Kuestenlogik.Surgewave.Streams.Sql;

/// <summary>
/// Exception thrown when SQL parsing fails.
/// </summary>
public sealed class SqlParseException : Exception
{
    /// <summary>Creates a new <see cref="SqlParseException"/> with its default message.</summary>
    public SqlParseException() { }

    /// <summary>Creates a new <see cref="SqlParseException"/> with the given message.</summary>
    public SqlParseException(string message) : base(message) { }

    /// <summary>
    /// Creates a new <see cref="SqlParseException"/> with the given message and its cause.
    /// </summary>
    public SqlParseException(string message, Exception inner) : base(message, inner) { }
}
