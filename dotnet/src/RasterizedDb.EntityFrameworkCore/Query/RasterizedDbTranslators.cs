using System.Reflection;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.SqlExpressions;
using Microsoft.EntityFrameworkCore.Storage;

namespace RasterizedDb.EntityFrameworkCore.Query;

public class RasterizedDbMethodCallTranslatorProvider : RelationalMethodCallTranslatorProvider
{
    public RasterizedDbMethodCallTranslatorProvider(RelationalMethodCallTranslatorProviderDependencies dependencies)
        : base(dependencies)
    {
        var sql = dependencies.SqlExpressionFactory;
        AddTranslators(
        [
            new RasterizedDbStringMethodTranslator(sql),
            new RasterizedDbMathTranslator(sql),
            new RasterizedDbMiscMethodTranslator(sql, dependencies.RelationalTypeMappingSource),
            new RasterizedDbArrayTranslator(sql),
            new RasterizedDbDateTimeMethodTranslator(sql, dependencies.RelationalTypeMappingSource),
            new RasterizedDbVectorTranslator(sql, dependencies.RelationalTypeMappingSource),
        ]);
    }
}

public class RasterizedDbMemberTranslatorProvider : RelationalMemberTranslatorProvider
{
    public RasterizedDbMemberTranslatorProvider(RelationalMemberTranslatorProviderDependencies dependencies)
        : base(dependencies)
    {
        AddTranslators([new RasterizedDbMemberTranslator(dependencies.SqlExpressionFactory), new RasterizedDbArrayTranslator(dependencies.SqlExpressionFactory)]);
    }
}

/// <summary><see cref="RasterizedDbVectorExtensions"/>'s distances as the server's vector functions.</summary>
public class RasterizedDbVectorTranslator(ISqlExpressionFactory sql, IRelationalTypeMappingSource typeMappingSource) : IMethodCallTranslator
{
    public virtual SqlExpression? Translate(
        SqlExpression? instance,
        MethodInfo method,
        IReadOnlyList<SqlExpression> arguments,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
    {
        if (method.DeclaringType != typeof(RasterizedDbVectorExtensions) || arguments.Count != 2)
        {
            return null;
        }

        var function = method.Name switch
        {
            nameof(RasterizedDbVectorExtensions.L2Distance) => "l2_distance",
            nameof(RasterizedDbVectorExtensions.CosineDistance) => "cosine_distance",
            nameof(RasterizedDbVectorExtensions.MaxInnerProduct) => "vector_negative_inner_product",
            nameof(RasterizedDbVectorExtensions.L1Distance) => "l1_distance",
            _ => null,
        };
        if (function is null)
        {
            return null;
        }

        var mapping = ExpressionExtensions.InferTypeMapping(arguments[0], arguments[1]) ?? typeMappingSource.FindMapping(typeof(RasterizedDb.Data.RasterizedDbVector));
        return sql.Function(
            function,
            [sql.ApplyTypeMapping(arguments[0], mapping), sql.ApplyTypeMapping(arguments[1], mapping)],
            nullable: true,
            argumentsPropagateNullability: [true, true],
            typeof(double),
            typeMappingSource.FindMapping(typeof(double)));
    }
}

/// <summary><see cref="string"/> methods as PostgreSQL's string functions.</summary>
public class RasterizedDbStringMethodTranslator(ISqlExpressionFactory sql) : IMethodCallTranslator
{
    private SqlExpression Function(string name, Type type, params SqlExpression[] arguments) =>
        sql.Function(name, arguments, nullable: true, argumentsPropagateNullability: arguments.Select(_ => true).ToArray(), type);

    public virtual SqlExpression? Translate(
        SqlExpression? instance,
        MethodInfo method,
        IReadOnlyList<SqlExpression> arguments,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
    {
        if (method.DeclaringType != typeof(string))
        {
            return null;
        }

        if (instance is null)
        {
            switch (method.Name)
            {
                case nameof(string.IsNullOrEmpty) when arguments.Count == 1:
                    return sql.OrElse(sql.IsNull(arguments[0]), sql.Equal(arguments[0], sql.Constant(string.Empty)));
                case nameof(string.IsNullOrWhiteSpace) when arguments.Count == 1:
                    return sql.OrElse(
                        sql.IsNull(arguments[0]),
                        sql.Equal(Function("btrim", typeof(string), arguments[0]), sql.Constant(string.Empty)));
                case nameof(string.Concat) when arguments.Count is 2 or 3 or 4 && arguments.All(a => a.Type == typeof(string)):
                {
                    var result = arguments[0];
                    for (var i = 1; i < arguments.Count; i++)
                    {
                        result = sql.Add(result, arguments[i]);
                    }

                    return result;
                }
            }

            return null;
        }

        var mapping = instance.TypeMapping;
        switch (method.Name)
        {
            case nameof(string.ToUpper) or nameof(string.ToUpperInvariant) when arguments.Count == 0:
                return sql.Function("upper", [instance], true, [true], typeof(string), mapping);
            case nameof(string.ToLower) or nameof(string.ToLowerInvariant) when arguments.Count == 0:
                return sql.Function("lower", [instance], true, [true], typeof(string), mapping);
            case nameof(string.Trim) when arguments.Count == 0:
                return sql.Function("btrim", [instance], true, [true], typeof(string), mapping);
            case nameof(string.TrimStart) when arguments.Count == 0:
                return sql.Function("ltrim", [instance], true, [true], typeof(string), mapping);
            case nameof(string.TrimEnd) when arguments.Count == 0:
                return sql.Function("rtrim", [instance], true, [true], typeof(string), mapping);
            case nameof(string.PadLeft) or nameof(string.PadRight) when arguments.Count is 1 or 2 && arguments[0].Type == typeof(int):
            {
                var name = method.Name == nameof(string.PadLeft) ? "lpad" : "rpad";
                // Padding never shortens in .NET; lpad cuts a longer value, so a longer one is kept as it is.
                var padded = arguments.Count == 1
                    ? sql.Function(name, [instance, arguments[0]], true, [true, true], typeof(string), mapping)
                    : sql.Function(
                        name,
                        [instance, arguments[0], arguments[1] is SqlConstantExpression { Value: char pad } ? sql.Constant(pad.ToString()) : sql.Convert(arguments[1], typeof(string))],
                        true,
                        [true, true, true],
                        typeof(string),
                        mapping);
                return sql.Case(
                    [new CaseWhenClause(sql.GreaterThanOrEqual(Function("length", typeof(int), instance), arguments[0]), instance)],
                    padded);
            }
            case nameof(string.Replace) when arguments.Count == 2 && arguments[0].Type == typeof(string):
            {
                var from = sql.ApplyTypeMapping(arguments[0], mapping);
                var to = sql.ApplyTypeMapping(arguments[1], mapping);
                return sql.Function("replace", [instance, from, to], true, [true, true, true], typeof(string), mapping);
            }
            case nameof(string.Substring) when arguments.Count == 1:
                return sql.Function("substr", [instance, sql.Add(arguments[0], sql.Constant(1))], true, [true, true], typeof(string), mapping);
            case nameof(string.Substring) when arguments.Count == 2:
                return sql.Function("substr", [instance, sql.Add(arguments[0], sql.Constant(1)), arguments[1]], true, [true, true, true], typeof(string), mapping);
            case nameof(string.IndexOf) when arguments.Count == 1 && arguments[0].Type == typeof(string):
                return sql.Subtract(
                    Function("strpos", typeof(int), instance, sql.ApplyTypeMapping(arguments[0], mapping)),
                    sql.Constant(1));
            case nameof(string.Contains) when arguments.Count == 1 && arguments[0].Type == typeof(string):
            {
                var pattern = sql.ApplyTypeMapping(arguments[0], mapping);
                if (pattern is SqlConstantExpression { Value: string constant })
                {
                    return constant.Length == 0 ? sql.Constant(true) : Like(instance, "%" + Escape(constant) + "%");
                }

                // strpos finds a substring literally; an empty one is found in anything.
                return sql.GreaterThan(Function("strpos", typeof(int), instance, pattern), sql.Constant(0));
            }
            case nameof(string.StartsWith) when arguments.Count == 1 && arguments[0].Type == typeof(string):
            {
                var pattern = sql.ApplyTypeMapping(arguments[0], mapping);
                if (pattern is SqlConstantExpression { Value: string constant })
                {
                    return constant.Length == 0 ? sql.Constant(true) : Like(instance, Escape(constant) + "%");
                }

                return sql.Equal(
                    sql.Function("left", [instance, Function("length", typeof(int), pattern)], true, [true, true], typeof(string), mapping),
                    pattern);
            }
            case nameof(string.EndsWith) when arguments.Count == 1 && arguments[0].Type == typeof(string):
            {
                var pattern = sql.ApplyTypeMapping(arguments[0], mapping);
                if (pattern is SqlConstantExpression { Value: string constant })
                {
                    return constant.Length == 0 ? sql.Constant(true) : Like(instance, "%" + Escape(constant));
                }

                return sql.Equal(
                    sql.Function("right", [instance, Function("length", typeof(int), pattern)], true, [true, true], typeof(string), mapping),
                    pattern);
            }
        }

        return null;
    }

    private SqlExpression Like(SqlExpression match, string pattern) =>
        pattern.Contains('\\') ? sql.Like(match, sql.Constant(pattern), sql.Constant("\\")) : sql.Like(match, sql.Constant(pattern));

    private static string Escape(string literal) => literal.Replace("\\", "\\\\").Replace("%", "\\%").Replace("_", "\\_");
}

public class RasterizedDbMathTranslator(ISqlExpressionFactory sql) : IMethodCallTranslator
{
    private static readonly Dictionary<string, string> Functions = new()
    {
        [nameof(Math.Abs)] = "abs",
        [nameof(Math.Floor)] = "floor",
        [nameof(Math.Ceiling)] = "ceil",
        [nameof(Math.Truncate)] = "trunc",
        [nameof(Math.Sqrt)] = "sqrt",
        [nameof(Math.Pow)] = "power",
        [nameof(Math.Max)] = "greatest",
        [nameof(Math.Min)] = "least",
        [nameof(Math.Round)] = "round",
    };

    public virtual SqlExpression? Translate(
        SqlExpression? instance,
        MethodInfo method,
        IReadOnlyList<SqlExpression> arguments,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
    {
        if ((method.DeclaringType != typeof(Math) && method.DeclaringType != typeof(MathF)) || !Functions.TryGetValue(method.Name, out var name))
        {
            return null;
        }

        if (arguments.Count is 0 or > 2 || (method.Name == nameof(Math.Round) && arguments.Count == 2 && arguments[1].Type != typeof(int)))
        {
            return null;
        }

        var mapping = ExpressionExtensions.InferTypeMapping([.. arguments.Where(a => a.Type == method.ReturnType)]);
        return sql.Function(
            name,
            arguments.Select(a => a.Type == method.ReturnType ? sql.ApplyTypeMapping(a, mapping) : a),
            nullable: true,
            argumentsPropagateNullability: arguments.Select(_ => true),
            method.ReturnType,
            mapping);
    }
}

/// <summary><c>Guid.NewGuid()</c>, <c>ToString()</c>, <c>EF.Functions.ILike</c>, and <c>Regex.IsMatch</c>.</summary>
public class RasterizedDbMiscMethodTranslator(ISqlExpressionFactory sql, IRelationalTypeMappingSource typeMappingSource) : IMethodCallTranslator
{
    public virtual SqlExpression? Translate(
        SqlExpression? instance,
        MethodInfo method,
        IReadOnlyList<SqlExpression> arguments,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
    {
        if (method.DeclaringType == typeof(Guid) && method.Name == nameof(Guid.NewGuid))
        {
            return sql.Function("gen_random_uuid", [], nullable: false, argumentsPropagateNullability: [], typeof(Guid));
        }

        if (method.Name == nameof(ToString) && arguments.Count == 0 && instance is not null && instance.Type != typeof(string)
            && (instance.Type.IsPrimitive || instance.Type == typeof(decimal) || instance.Type == typeof(Guid)))
        {
            return sql.Convert(instance, typeof(string), typeMappingSource.FindMapping(typeof(string)));
        }

        if (method.DeclaringType == typeof(RasterizedDbDbFunctionsExtensions) && method.Name == nameof(RasterizedDbDbFunctionsExtensions.ILike))
        {
            // Case-insensitive LIKE, as lower() on both sides: the same rows as ILIKE.
            var mapping = ExpressionExtensions.InferTypeMapping(arguments[1], arguments[2]);
            var match = sql.Function("lower", [sql.ApplyTypeMapping(arguments[1], mapping)], true, [true], typeof(string), mapping);
            var pattern = sql.Function("lower", [sql.ApplyTypeMapping(arguments[2], mapping)], true, [true], typeof(string), mapping);
            return sql.Like(match, pattern);
        }

        if (method.DeclaringType == typeof(RasterizedDbDbFunctionsExtensions) && method.Name.StartsWith("Search", StringComparison.Ordinal))
        {
            // The server's search functions over `search_text` columns; arguments[0] is EF.Functions.
            var text = typeMappingSource.FindMapping(typeof(string));
            var given = arguments.Skip(1).Select(a => a.Type == typeof(string) ? sql.ApplyTypeMapping(a, text) : sql.ApplyDefaultTypeMapping(a)).ToList();
            switch (method.Name)
            {
                case nameof(RasterizedDbDbFunctionsExtensions.Search):
                case nameof(RasterizedDbDbFunctionsExtensions.SearchKeyword):
                case nameof(RasterizedDbDbFunctionsExtensions.SearchSemantic):
                    if (method.Name == nameof(RasterizedDbDbFunctionsExtensions.SearchKeyword))
                    {
                        given.Add(sql.Fragment("mode => 'keyword'"));
                    }
                    else if (method.Name == nameof(RasterizedDbDbFunctionsExtensions.SearchSemantic))
                    {
                        given.Add(sql.Fragment("mode => 'semantic'"));
                    }

                    return sql.Function("search", given, nullable: true, argumentsPropagateNullability: given.Select(_ => false).ToArray(), typeof(bool));
                case nameof(RasterizedDbDbFunctionsExtensions.SearchScore):
                    return sql.Function("search_score", [], nullable: true, argumentsPropagateNullability: [], typeof(double), typeMappingSource.FindMapping(typeof(double)));
                case nameof(RasterizedDbDbFunctionsExtensions.SearchHighlight):
                    return sql.Function("search_highlight", given, nullable: true, argumentsPropagateNullability: given.Select(_ => false).ToArray(), typeof(string), text);
                case nameof(RasterizedDbDbFunctionsExtensions.SearchSnippet):
                    return sql.Function("search_snippet", given, nullable: true, argumentsPropagateNullability: given.Select(_ => false).ToArray(), typeof(string), text);
            }
        }

        if (method.DeclaringType == typeof(System.Text.RegularExpressions.Regex) && method.Name == nameof(System.Text.RegularExpressions.Regex.IsMatch)
            && instance is null && arguments.Count is 2 or 3 && arguments[0].Type == typeof(string) && arguments[1].Type == typeof(string))
        {
            // `~` and `~*`. The pattern is the server's to read (PostgreSQL's syntax, which .NET's shares
            // for the common constructs); only the options that have an operator are translated.
            var ignoreCase = false;
            if (arguments.Count == 3)
            {
                if (arguments[2] is not SqlConstantExpression { Value: System.Text.RegularExpressions.RegexOptions options }
                    || (options & ~System.Text.RegularExpressions.RegexOptions.IgnoreCase) != 0)
                {
                    return null;
                }

                ignoreCase = options != 0;
            }

            var mapping = ExpressionExtensions.InferTypeMapping(arguments[0], arguments[1]) ?? typeMappingSource.FindMapping(typeof(string));
            return new RasterizedDbRegexMatchExpression(
                sql.ApplyTypeMapping(arguments[0], mapping),
                sql.ApplyTypeMapping(arguments[1], mapping),
                ignoreCase,
                typeMappingSource.FindMapping(typeof(bool)));
        }

        return null;
    }
}

public class RasterizedDbMemberTranslator(ISqlExpressionFactory sql) : IMemberTranslator
{
    private SqlExpression Part(string part, SqlExpression instance) =>
        sql.Convert(sql.Function("date_part", [sql.Constant(part), instance], true, [false, true], typeof(double)), typeof(int));

    public virtual SqlExpression? Translate(
        SqlExpression? instance,
        MemberInfo member,
        Type returnType,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
    {
        var declaring = member.DeclaringType;
        if (declaring == typeof(string) && member.Name == nameof(string.Length) && instance is not null)
        {
            return sql.Convert(sql.Function("length", [instance], true, [true], typeof(long)), typeof(int));
        }

        if (declaring == typeof(DateTime) || declaring == typeof(DateTimeOffset))
        {
            if (instance is null)
            {
                return member.Name switch
                {
                    nameof(DateTime.Now) or nameof(DateTime.UtcNow) => sql.Function("now", [], nullable: false, argumentsPropagateNullability: [], returnType),
                    nameof(DateTime.Today) => sql.Function(
                        "date_trunc", [sql.Constant("day"), sql.Function("now", [], false, [], returnType)], false, [false, false], returnType),
                    _ => null,
                };
            }

            switch (member.Name)
            {
                case nameof(DateTime.Date):
                    return sql.Function("date_trunc", [sql.Constant("day"), instance], true, [false, true], returnType, instance.TypeMapping);
                case nameof(DateTime.DayOfYear):
                    return Part("doy", instance);
                case nameof(DateTime.DayOfWeek):
                    return Part("dow", instance);
            }
        }

        if (instance is not null && (declaring == typeof(DateTime) || declaring == typeof(DateTimeOffset) || declaring == typeof(DateOnly) || declaring == typeof(TimeOnly)))
        {
            var part = member.Name switch
            {
                nameof(DateTime.Year) => "year",
                nameof(DateTime.Month) => "month",
                nameof(DateTime.Day) => "day",
                nameof(DateTime.Hour) => "hour",
                nameof(DateTime.Minute) => "minute",
                nameof(DateTime.Second) => "second",
                nameof(DateOnly.DayOfYear) => "doy",
                _ => null,
            };
            if (part is not null)
            {
                return Part(part, instance);
            }
        }

        if (instance is not null && declaring == typeof(TimeSpan))
        {
            // An interval's length in seconds is its epoch.
            SqlExpression Epoch() => sql.Function("date_part", [sql.Constant("epoch"), instance], true, [false, true], typeof(double));
            return member.Name switch
            {
                nameof(TimeSpan.TotalSeconds) => Epoch(),
                nameof(TimeSpan.TotalMinutes) => sql.Divide(Epoch(), sql.Constant(60.0)),
                nameof(TimeSpan.TotalHours) => sql.Divide(Epoch(), sql.Constant(3600.0)),
                nameof(TimeSpan.TotalDays) => sql.Divide(Epoch(), sql.Constant(86400.0)),
                nameof(TimeSpan.TotalMilliseconds) => sql.Multiply(Epoch(), sql.Constant(1000.0)),
                _ => null,
            };
        }

        return null;
    }
}

/// <summary>
/// <c>AddDays</c> and the rest as interval arithmetic: <c>x + INTERVAL '3 days'</c> for a constant
/// amount, <c>x + n * INTERVAL '1 day'</c> otherwise.
/// </summary>
public class RasterizedDbDateTimeMethodTranslator(ISqlExpressionFactory sql, IRelationalTypeMappingSource typeMappingSource) : IMethodCallTranslator
{
    private static readonly Dictionary<string, string> Units = new()
    {
        [nameof(DateTime.AddYears)] = "year",
        [nameof(DateTime.AddMonths)] = "month",
        [nameof(DateTime.AddDays)] = "day",
        [nameof(DateTime.AddHours)] = "hour",
        [nameof(DateTime.AddMinutes)] = "minute",
        [nameof(DateTime.AddSeconds)] = "second",
        [nameof(DateTime.AddMilliseconds)] = "millisecond",
    };

    public virtual SqlExpression? Translate(
        SqlExpression? instance,
        MethodInfo method,
        IReadOnlyList<SqlExpression> arguments,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
    {
        if (instance is null || arguments.Count != 1
            || (method.DeclaringType != typeof(DateTime) && method.DeclaringType != typeof(DateTimeOffset) && method.DeclaringType != typeof(DateOnly))
            || !Units.TryGetValue(method.Name, out var unit))
        {
            return null;
        }

        var interval = typeMappingSource.FindMapping(typeof(TimeSpan));
        SqlExpression amount;
        if (arguments[0] is SqlConstantExpression { Value: not null } constant)
        {
            var value = Convert.ToDecimal(constant.Value, System.Globalization.CultureInfo.InvariantCulture);
            amount = sql.Fragment($"INTERVAL '{value.ToString(System.Globalization.CultureInfo.InvariantCulture)} {unit}s'");
        }
        else
        {
            amount = new SqlBinaryExpression(
                System.Linq.Expressions.ExpressionType.Multiply, sql.ApplyDefaultTypeMapping(arguments[0])!, sql.Fragment($"INTERVAL '1 {unit}'"), typeof(TimeSpan), interval);
        }

        return new SqlBinaryExpression(System.Linq.Expressions.ExpressionType.Add, instance, amount, instance.Type, instance.TypeMapping);
    }
}
