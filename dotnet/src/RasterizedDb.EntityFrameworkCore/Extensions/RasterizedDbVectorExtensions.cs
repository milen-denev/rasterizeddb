using RasterizedDb.Data;

namespace RasterizedDb.EntityFrameworkCore;

/// <summary>
/// Vector distances for LINQ: <c>db.Items.OrderBy(i =&gt; i.Embedding.CosineDistance(query)).Take(5)</c>. Each is
/// translated to the server's function of the same distance, which an HNSW index built for that distance serves.
/// Outside a query they compute the distance here.
/// </summary>
public static class RasterizedDbVectorExtensions
{
    /// <summary>Euclidean distance: <c>l2_distance(a, b)</c>, the operator <c>&lt;-&gt;</c> (<c>vector_l2_ops</c>).</summary>
    public static double L2Distance(this RasterizedDbVector a, RasterizedDbVector b)
    {
        var (x, y) = Pair(a, b);
        var sum = 0.0;
        for (var i = 0; i < x.Length; i++)
        {
            var d = (double)x[i] - y[i];
            sum += d * d;
        }

        return Math.Sqrt(sum);
    }

    /// <summary>Cosine distance: <c>cosine_distance(a, b)</c>, the operator <c>&lt;=&gt;</c> (<c>vector_cosine_ops</c>).</summary>
    public static double CosineDistance(this RasterizedDbVector a, RasterizedDbVector b)
    {
        var (x, y) = Pair(a, b);
        double dot = 0, nx = 0, ny = 0;
        for (var i = 0; i < x.Length; i++)
        {
            dot += (double)x[i] * y[i];
            nx += (double)x[i] * x[i];
            ny += (double)y[i] * y[i];
        }

        return nx == 0 || ny == 0 ? double.NaN : 1 - dot / Math.Sqrt(nx * ny);
    }

    /// <summary>Negative inner product: <c>vector_negative_inner_product(a, b)</c>, the operator <c>&lt;#&gt;</c> (<c>vector_ip_ops</c>).</summary>
    public static double MaxInnerProduct(this RasterizedDbVector a, RasterizedDbVector b)
    {
        var (x, y) = Pair(a, b);
        var dot = 0.0;
        for (var i = 0; i < x.Length; i++)
        {
            dot += (double)x[i] * y[i];
        }

        return -dot;
    }

    /// <summary>Taxicab distance: <c>l1_distance(a, b)</c>, the operator <c>&lt;+&gt;</c> (<c>vector_l1_ops</c>).</summary>
    public static double L1Distance(this RasterizedDbVector a, RasterizedDbVector b)
    {
        var (x, y) = Pair(a, b);
        var sum = 0.0;
        for (var i = 0; i < x.Length; i++)
        {
            sum += Math.Abs((double)x[i] - y[i]);
        }

        return sum;
    }

    private static (float[] X, float[] Y) Pair(RasterizedDbVector a, RasterizedDbVector b) =>
        a.Dimensions == b.Dimensions
            ? (a.ToArray(), b.ToArray())
            : throw new ArgumentException($"different vector dimensions {a.Dimensions} and {b.Dimensions}");
}
