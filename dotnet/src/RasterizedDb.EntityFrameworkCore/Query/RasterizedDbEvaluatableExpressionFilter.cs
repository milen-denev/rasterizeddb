using System.Linq.Expressions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Query;

namespace RasterizedDb.EntityFrameworkCore.Query;

/// <summary>
/// Keeps <c>EF.Functions.SearchScore()</c> in the query. It takes nothing from the row, so the query
/// compiler would otherwise run it on the client and send its result as a parameter; it is the server's
/// to compute, for each row the statement's search found.
/// </summary>
public class RasterizedDbEvaluatableExpressionFilter : RelationalEvaluatableExpressionFilter
{
    public RasterizedDbEvaluatableExpressionFilter(
        EvaluatableExpressionFilterDependencies dependencies,
        RelationalEvaluatableExpressionFilterDependencies relationalDependencies)
        : base(dependencies, relationalDependencies)
    {
    }

    public override bool IsEvaluatableExpression(Expression expression, IModel model) =>
        !(expression is MethodCallExpression call
            && call.Method.DeclaringType == typeof(RasterizedDbDbFunctionsExtensions)
            && call.Method.Name == nameof(RasterizedDbDbFunctionsExtensions.SearchScore))
        && base.IsEvaluatableExpression(expression, model);
}
