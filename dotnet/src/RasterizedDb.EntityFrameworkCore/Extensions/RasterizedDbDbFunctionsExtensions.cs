namespace Microsoft.EntityFrameworkCore;

/// <summary>Functions for LINQ queries against RasterizedDB.</summary>
public static class RasterizedDbDbFunctionsExtensions
{
    /// <summary>A case-insensitive <c>LIKE</c>.</summary>
    public static bool ILike(this DbFunctions _, string matchExpression, string pattern) =>
        throw new InvalidOperationException("ILike is for LINQ queries; it has no client implementation");

    private static InvalidOperationException SearchOnly(string name) =>
        new($"{name} is for LINQ queries; it has no client implementation");

    /// <summary>
    /// Whether a <c>search_text</c> column (<c>IsSearchText</c> on the property) holds what
    /// <paramref name="query"/> asks for, as a search box reads it: words with a typo or two forgiven, the last one completed,
    /// a <c>"quoted phrase"</c>, a <c>-excluded</c> word. A column declared semantic is also matched by its meaning.
    /// <c>db.Products.Where(p =&gt; EF.Functions.Search(p.Title, text)).OrderByDescending(p =&gt; EF.Functions.SearchScore())</c>.
    /// </summary>
    public static bool Search(this DbFunctions _, string? column, string query) => throw SearchOnly(nameof(Search));

    /// <summary><see cref="Search(DbFunctions, string?, string)"/> over two columns; the first weighs more.</summary>
    public static bool Search(this DbFunctions _, string? column1, string? column2, string query) => throw SearchOnly(nameof(Search));

    /// <summary><see cref="Search(DbFunctions, string?, string)"/> over three columns; an earlier one weighs more.</summary>
    public static bool Search(this DbFunctions _, string? column1, string? column2, string? column3, string query) => throw SearchOnly(nameof(Search));

    /// <summary><see cref="Search(DbFunctions, string?, string)"/> by the words only, whatever the column declares.</summary>
    public static bool SearchKeyword(this DbFunctions _, string? column, string query) => throw SearchOnly(nameof(SearchKeyword));

    /// <summary><see cref="SearchKeyword(DbFunctions, string?, string)"/> over two columns.</summary>
    public static bool SearchKeyword(this DbFunctions _, string? column1, string? column2, string query) => throw SearchOnly(nameof(SearchKeyword));

    /// <summary><see cref="SearchKeyword(DbFunctions, string?, string)"/> over three columns.</summary>
    public static bool SearchKeyword(this DbFunctions _, string? column1, string? column2, string? column3, string query) => throw SearchOnly(nameof(SearchKeyword));

    /// <summary><see cref="Search(DbFunctions, string?, string)"/> by the meaning only: the column is declared semantic.</summary>
    public static bool SearchSemantic(this DbFunctions _, string? column, string query) => throw SearchOnly(nameof(SearchSemantic));

    /// <summary><see cref="SearchSemantic(DbFunctions, string?, string)"/> over two columns.</summary>
    public static bool SearchSemantic(this DbFunctions _, string? column1, string? column2, string query) => throw SearchOnly(nameof(SearchSemantic));

    /// <summary>The score, from 0 to 1, of the row under the query's one <c>Search</c>: order by it descending for the best first.</summary>
    public static double SearchScore(this DbFunctions _) => throw SearchOnly(nameof(SearchScore));

    /// <summary>The column's text with each found word between <c>&lt;mark&gt;</c> and <c>&lt;/mark&gt;</c>.</summary>
    public static string? SearchHighlight(this DbFunctions _, string? column) => throw SearchOnly(nameof(SearchHighlight));

    /// <summary>The column's text with each found word between <paramref name="start"/> and <paramref name="stop"/>.</summary>
    public static string? SearchHighlight(this DbFunctions _, string? column, string start, string stop) => throw SearchOnly(nameof(SearchHighlight));

    /// <summary>About <paramref name="words"/> words of the column's text around what was found, the found words marked.</summary>
    public static string? SearchSnippet(this DbFunctions _, string? column, int words) => throw SearchOnly(nameof(SearchSnippet));

    /// <summary><see cref="SearchSnippet(DbFunctions, string?, int)"/> with the texts put before and after a found word.</summary>
    public static string? SearchSnippet(this DbFunctions _, string? column, int words, string start, string stop) => throw SearchOnly(nameof(SearchSnippet));
}
