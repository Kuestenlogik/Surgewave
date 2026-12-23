using System.Linq.Expressions;

namespace Kuestenlogik.Surgewave.Streams.DataFrame;

/// <summary>
/// Represents a column in a DataFrame, similar to Spark's Column class.
/// </summary>
public class Column
{
    private readonly string _name;
    private readonly Expression? _expression;
    private readonly ColumnType _type;

    internal Column(string name, Expression? expression = null, ColumnType type = ColumnType.Field)
    {
        _name = name;
        _expression = expression;
        _type = type;
    }

    /// <summary>
    /// Creates a column reference by name.
    /// </summary>
    public static Column Col(string name) => new(name);

    /// <summary>
    /// Creates a literal value column.
    /// </summary>
    public static Column Lit<T>(T value) => new($"lit({value})", null, ColumnType.Literal);

    /// <summary>
    /// The column name.
    /// </summary>
    public string Name => _name;

    /// <summary>
    /// The column type.
    /// </summary>
    internal ColumnType Type => _type;

    /// <summary>
    /// Alias the column with a new name.
    /// </summary>
    public Column As(string alias) => new(alias, _expression, _type);

    /// <summary>
    /// Alias using alias() method.
    /// </summary>
    public Column Alias(string alias) => As(alias);

    // Comparison operators
    /// <summary>True where both columns are equal.</summary>
    public Column Eq(Column other) => new($"({_name} == {other._name})", null, ColumnType.Comparison);

    /// <summary>True where the column has the value.</summary>
    public Column Eq<T>(T value) => new($"({_name} == {value})", null, ColumnType.Comparison);

    /// <summary>True where the columns differ.</summary>
    public Column NotEq(Column other) => new($"({_name} != {other._name})", null, ColumnType.Comparison);

    /// <summary>True where the column does not have the value.</summary>
    public Column NotEq<T>(T value) => new($"({_name} != {value})", null, ColumnType.Comparison);

    /// <summary>True where this column is greater.</summary>
    public Column Gt(Column other) => new($"({_name} > {other._name})", null, ColumnType.Comparison);

    /// <summary>True where the column is greater than the value.</summary>
    public Column Gt<T>(T value) => new($"({_name} > {value})", null, ColumnType.Comparison);

    /// <summary>True where this column is less.</summary>
    public Column Lt(Column other) => new($"({_name} < {other._name})", null, ColumnType.Comparison);

    /// <summary>True where the column is less than the value.</summary>
    public Column Lt<T>(T value) => new($"({_name} < {value})", null, ColumnType.Comparison);

    /// <summary>True where this column is greater or equal.</summary>
    public Column Gte(Column other) => new($"({_name} >= {other._name})", null, ColumnType.Comparison);

    /// <summary>True where the column is greater than the value or equal.</summary>
    public Column Gte<T>(T value) => new($"({_name} >= {value})", null, ColumnType.Comparison);

    /// <summary>True where this column is less or equal.</summary>
    public Column Lte(Column other) => new($"({_name} <= {other._name})", null, ColumnType.Comparison);

    /// <summary>True where the column is less than the value or equal.</summary>
    public Column Lte<T>(T value) => new($"({_name} <= {value})", null, ColumnType.Comparison);

    // Logical operators
    /// <summary>True where both are true.</summary>
    public Column And(Column other) => new($"({_name} AND {other._name})", null, ColumnType.Logical);

    /// <summary>True where at least one is true.</summary>
    public Column Or(Column other) => new($"({_name} OR {other._name})", null, ColumnType.Logical);

    /// <summary>True where the column is false.</summary>
    public Column Not() => new($"NOT({_name})", null, ColumnType.Logical);

    // Null checks
    /// <summary>True where the column is null.</summary>
    public Column IsNull() => new($"({_name} IS NULL)", null, ColumnType.Comparison);

    /// <summary>True where the column is not null.</summary>
    public Column IsNotNull() => new($"({_name} IS NOT NULL)", null, ColumnType.Comparison);

    // String operations
    /// <summary>True where the text contains another.</summary>
    public Column Contains(string value) => new($"({_name} CONTAINS '{value}')", null, ColumnType.String);

    /// <summary>True where the text begins with another.</summary>
    public Column StartsWith(string value) => new($"({_name} STARTS WITH '{value}')", null, ColumnType.String);

    /// <summary>True where the text ends with another.</summary>
    public Column EndsWith(string value) => new($"({_name} ENDS WITH '{value}')", null, ColumnType.String);

    /// <summary>True where the text matches a pattern with <c>%</c> and <c>_</c>.</summary>
    public Column Like(string pattern) => new($"({_name} LIKE '{pattern}')", null, ColumnType.String);

    /// <summary>A part of the text.</summary>
    public Column Substr(int start, int length) => new($"SUBSTR({_name}, {start}, {length})", null, ColumnType.String);

    /// <summary>The text in upper case.</summary>
    public Column Upper() => new($"UPPER({_name})", null, ColumnType.String);

    /// <summary>The text in lower case.</summary>
    public Column Lower() => new($"LOWER({_name})", null, ColumnType.String);

    /// <summary>The text without spaces at its ends.</summary>
    public Column Trim() => new($"TRIM({_name})", null, ColumnType.String);

    // Arithmetic operators
    /// <summary>The sum of two columns.</summary>
    public static Column operator +(Column left, Column right) => new($"({left._name} + {right._name})", null, ColumnType.Arithmetic);

    /// <summary>The difference of two columns.</summary>
    public static Column operator -(Column left, Column right) => new($"({left._name} - {right._name})", null, ColumnType.Arithmetic);

    /// <summary>The product of two columns.</summary>
    public static Column operator *(Column left, Column right) => new($"({left._name} * {right._name})", null, ColumnType.Arithmetic);

    /// <summary>The quotient of two columns.</summary>
    public static Column operator /(Column left, Column right) => new($"({left._name} / {right._name})", null, ColumnType.Arithmetic);

    /// <summary>The remainder of a division.</summary>
    public static Column operator %(Column left, Column right) => new($"({left._name} % {right._name})", null, ColumnType.Arithmetic);

    // In/Between
    /// <summary>True where the column has one of the values.</summary>
    public Column In<T>(params T[] values) => new($"({_name} IN ({string.Join(", ", values)}))", null, ColumnType.Comparison);

    /// <summary>True where the column lies between the values or equals one.</summary>
    public Column Between<T>(T lower, T upper) => new($"({_name} BETWEEN {lower} AND {upper})", null, ColumnType.Comparison);

    // Aggregate functions (for grouped DataFrames)
    /// <summary>The sum of a column.</summary>
    public static Column Sum(string columnName) => new($"SUM({columnName})", null, ColumnType.Aggregate);

    /// <summary>The mean of a column.</summary>
    public static Column Avg(string columnName) => new($"AVG({columnName})", null, ColumnType.Aggregate);

    /// <summary>The least value of a column.</summary>
    public static Column Min(string columnName) => new($"MIN({columnName})", null, ColumnType.Aggregate);

    /// <summary>The greatest value of a column.</summary>
    public static Column Max(string columnName) => new($"MAX({columnName})", null, ColumnType.Aggregate);

    /// <summary>How many values a column has; <c>*</c> counts the rows.</summary>
    public static Column Count(string columnName = "*") => new($"COUNT({columnName})", null, ColumnType.Aggregate);

    /// <summary>How many different values a column has.</summary>
    public static Column CountDistinct(string columnName) => new($"COUNT(DISTINCT {columnName})", null, ColumnType.Aggregate);

    /// <summary>The first value of a column.</summary>
    public static Column First(string columnName) => new($"FIRST({columnName})", null, ColumnType.Aggregate);

    /// <summary>The last value of a column.</summary>
    public static Column Last(string columnName) => new($"LAST({columnName})", null, ColumnType.Aggregate);

    /// <summary>All values of a column.</summary>
    public static Column CollectList(string columnName) => new($"COLLECT_LIST({columnName})", null, ColumnType.Aggregate);

    /// <summary>The different values of a column.</summary>
    public static Column CollectSet(string columnName) => new($"COLLECT_SET({columnName})", null, ColumnType.Aggregate);

    // Window functions
    /// <summary>Works the column out over a window of rows.</summary>
    public Column Over(WindowSpec window) => new($"{_name} OVER ({window})", null, ColumnType.Window);

    /// <inheritdoc/>
    public override string ToString() => _name;
}

/// <summary>
/// Type of column operation.
/// </summary>
internal enum ColumnType
{
    Field,
    Literal,
    Comparison,
    Logical,
    String,
    Arithmetic,
    Aggregate,
    Window
}

/// <summary>
/// Provides column functions similar to Spark's functions object.
/// </summary>
public static class Functions
{
    /// <summary>A column by its name.</summary>
    public static Column Col(string name) => Column.Col(name);

    /// <summary>A column with the same value in every row.</summary>
    public static Column Lit<T>(T value) => Column.Lit(value);

    /// <summary>The sum of a column.</summary>
    public static Column Sum(string columnName) => Column.Sum(columnName);

    /// <summary>The mean of a column.</summary>
    public static Column Avg(string columnName) => Column.Avg(columnName);

    /// <summary>The least value of a column.</summary>
    public static Column Min(string columnName) => Column.Min(columnName);

    /// <summary>The greatest value of a column.</summary>
    public static Column Max(string columnName) => Column.Max(columnName);

    /// <summary>How many values a column has; <c>*</c> counts the rows.</summary>
    public static Column Count(string columnName = "*") => Column.Count(columnName);

    /// <summary>How many different values a column has.</summary>
    public static Column CountDistinct(string columnName) => Column.CountDistinct(columnName);

    /// <summary>The first value of a column.</summary>
    public static Column First(string columnName) => Column.First(columnName);

    /// <summary>The last value of a column.</summary>
    public static Column Last(string columnName) => Column.Last(columnName);

    // Date/Time functions
    /// <summary>The time now.</summary>
    public static Column CurrentTimestamp() => new Column("CURRENT_TIMESTAMP");

    /// <summary>The date today.</summary>
    public static Column CurrentDate() => new Column("CURRENT_DATE");

    /// <summary>The year of a date.</summary>
    public static Column Year(string columnName) => new Column($"YEAR({columnName})");

    /// <summary>The month of a date.</summary>
    public static Column Month(string columnName) => new Column($"MONTH({columnName})");

    /// <summary>The day of the month of a date.</summary>
    public static Column DayOfMonth(string columnName) => new Column($"DAY({columnName})");

    /// <summary>The hour of a time.</summary>
    public static Column Hour(string columnName) => new Column($"HOUR({columnName})");

    /// <summary>The minute of a time.</summary>
    public static Column Minute(string columnName) => new Column($"MINUTE({columnName})");

    /// <summary>The second of a time.</summary>
    public static Column Second(string columnName) => new Column($"SECOND({columnName})");

    // Math functions
    /// <summary>The absolute value.</summary>
    public static Column Abs(string columnName) => new Column($"ABS({columnName})");

    /// <summary>The next whole number above.</summary>
    public static Column Ceil(string columnName) => new Column($"CEIL({columnName})");

    /// <summary>The next whole number below.</summary>
    public static Column Floor(string columnName) => new Column($"FLOOR({columnName})");

    /// <summary>The value rounded to a number of digits.</summary>
    public static Column Round(string columnName, int scale = 0) => new Column($"ROUND({columnName}, {scale})");

    /// <summary>The square root.</summary>
    public static Column Sqrt(string columnName) => new Column($"SQRT({columnName})");

    /// <summary>The value to a power.</summary>
    public static Column Pow(string columnName, double power) => new Column($"POW({columnName}, {power})");

    // Conditional functions
    /// <summary>The value of a column where a condition is true.</summary>
    public static Column When(Column condition, Column thenValue) => new WhenColumn(condition, thenValue);

    /// <summary>The first column that is not null.</summary>
    public static Column Coalesce(params Column[] columns) => new Column($"COALESCE({string.Join(", ", columns.Select(c => c.Name))})");

    /// <summary>One value where a condition is true and another where it is not.</summary>
    public static Column If(Column condition, Column trueValue, Column falseValue) =>
        new Column($"IF({condition}, {trueValue}, {falseValue})");

    // Array functions
    /// <summary>True where a list contains the value.</summary>
    public static Column ArrayContains(string columnName, object value) =>
        new Column($"ARRAY_CONTAINS({columnName}, {value})");

    /// <summary>How many entries a list has.</summary>
    public static Column Size(string columnName) => new Column($"SIZE({columnName})");

    /// <summary>A row for each entry of a list.</summary>
    public static Column Explode(string columnName) => new Column($"EXPLODE({columnName})");

    // JSON functions
    /// <summary>A value from a JSON text by its path.</summary>
    public static Column GetJsonObject(string columnName, string path) =>
        new Column($"GET_JSON_OBJECT({columnName}, '{path}')");

    /// <summary>The value as a JSON text.</summary>
    public static Column ToJson(string columnName) => new Column($"TO_JSON({columnName})");

    /// <summary>The value of a JSON text.</summary>
    public static Column FromJson(string columnName, string schema) =>
        new Column($"FROM_JSON({columnName}, '{schema}')");
}

/// <summary>
/// Column for CASE WHEN expressions.
/// </summary>
internal sealed class WhenColumn : Column
{
    private readonly List<(Column Condition, Column Value)> _cases = new();
    private Column? _otherwise;

    public WhenColumn(Column condition, Column value) : base($"CASE WHEN {condition} THEN {value}")
    {
        _cases.Add((condition, value));
    }

    public WhenColumn AddWhen(Column condition, Column value)
    {
        _cases.Add((condition, value));
        return this;
    }

    public Column Otherwise(Column value)
    {
        _otherwise = value;
        return this;
    }
}
