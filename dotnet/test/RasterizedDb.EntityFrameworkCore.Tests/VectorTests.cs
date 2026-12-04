using Microsoft.EntityFrameworkCore;
using RasterizedDb.Data;

namespace RasterizedDb.EntityFrameworkCore.Tests;

public class Item
{
    public long Id { get; set; }

    public RasterizedDbVector Embedding { get; set; }
}

public class ItemsContext(DbContextOptions<ItemsContext> options) : DbContext(options)
{
    public DbSet<Item> Items => Set<Item>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.Entity<Item>().Property(i => i.Embedding).HasColumnType("vector(3)");
}

/// <summary>Vector columns and distances, checked without a server.</summary>
public class VectorTests
{
    private static ItemsContext Context() =>
        new(new DbContextOptionsBuilder<ItemsContext>().UseRasterizedDb("Socket=/nonexistent/rdb.sock").Options);

    [Fact]
    public void A_vector_property_is_a_vector_column()
    {
        using var context = Context();
        var property = context.Model.FindEntityType(typeof(Item))!.FindProperty(nameof(Item.Embedding))!;
        Assert.Equal("vector(3)", property.GetColumnType());
    }

    [Fact]
    public void Distances_translate_to_the_server_functions()
    {
        using var context = Context();
        var query = new RasterizedDbVector([1f, 2f, 3f]);
        string Sql<T>(IQueryable<T> q) => System.Text.RegularExpressions.Regex.Replace(q.ToQueryString(), "\"([a-z][0-9]*)\"", "$1");
        Assert.Contains("cosine_distance(i.\"Embedding\", @", Sql(context.Items.OrderBy(i => i.Embedding.CosineDistance(query)).Take(5)));
        Assert.Contains("l2_distance(i.\"Embedding\", @", Sql(context.Items.OrderBy(i => i.Embedding.L2Distance(query))));
        Assert.Contains("vector_negative_inner_product(", Sql(context.Items.OrderBy(i => i.Embedding.MaxInnerProduct(query))));
        Assert.Contains("l1_distance(", Sql(context.Items.Where(i => i.Embedding.L1Distance(query) < 1.5)));
        Assert.Contains("'[1,2,3]'::vector", Sql(context.Items.Where(i => i.Embedding.L2Distance(new RasterizedDbVector(new[] { 1f, 2f, 3f })) < 1)));
    }

    [Fact]
    public void Distances_compute_outside_a_query()
    {
        var a = new RasterizedDbVector([1f, 0f]);
        var b = new RasterizedDbVector([0f, 1f]);
        Assert.Equal(Math.Sqrt(2), a.L2Distance(b), 6);
        Assert.Equal(1.0, a.CosineDistance(b), 6);
        Assert.Equal(-0.0, a.MaxInnerProduct(b), 6);
        Assert.Equal(2.0, a.L1Distance(b), 6);
    }
}
