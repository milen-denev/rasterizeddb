using System.Data.Common;
using System.Reflection;
using Microsoft.EntityFrameworkCore.ChangeTracking;
using Microsoft.EntityFrameworkCore.Storage;
using RasterizedDb.Data;

namespace RasterizedDb.EntityFrameworkCore.Storage;

/// <summary>
/// pgvector's <c>vector</c> (or <c>vector(n)</c>, with <c>HasColumnType("vector(1536)")</c>) for a
/// <see cref="RasterizedDbVector"/> property. Distances in queries: <see cref="RasterizedDbVectorExtensions"/>.
/// </summary>
public class RasterizedDbVectorTypeMapping : RelationalTypeMapping
{
    private static readonly MethodInfo GetFieldValueMethod =
        typeof(DbDataReader).GetRuntimeMethod(nameof(DbDataReader.GetFieldValue), [typeof(int)])!.MakeGenericMethod(typeof(RasterizedDbVector));

    private static readonly ValueComparer<RasterizedDbVector> VectorComparer = new(
        (a, b) => a.Equals(b),
        v => v.GetHashCode(),
        v => new RasterizedDbVector(v.ToArray()));

    public RasterizedDbVectorTypeMapping(string storeType = "vector")
        : base(new RelationalTypeMappingParameters(new CoreTypeMappingParameters(typeof(RasterizedDbVector), comparer: VectorComparer), storeType))
    {
    }

    protected RasterizedDbVectorTypeMapping(RelationalTypeMappingParameters parameters)
        : base(parameters)
    {
    }

    protected override RelationalTypeMapping Clone(RelationalTypeMappingParameters parameters) => new RasterizedDbVectorTypeMapping(parameters);

    public override MethodInfo GetDataReaderMethod() => GetFieldValueMethod;

    protected override string GenerateNonNullSqlLiteral(object value) => "'" + ((RasterizedDbVector)value).ToString() + "'::vector";
}
