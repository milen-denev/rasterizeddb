using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace RasterizedDb.EntityFrameworkCore;

/// <summary>How a <c>search_text</c> column reads words.</summary>
public enum RasterizedDbSearchLanguage
{
    /// <summary>English: stop words dropped, words reduced to their stems.</summary>
    English,

    /// <summary>Any language: words as written, lowercased.</summary>
    Simple,
}

/// <summary>When a semantic <c>search_text</c> column's text is read by the model.</summary>
public enum RasterizedDbSearchEmbed
{
    /// <summary>Just after the statement: the row is found by its words at once and by its meaning a moment later.</summary>
    Background,

    /// <summary>By the statement that writes it, which waits for it.</summary>
    Immediate,
}

/// <summary>
/// Declares a text property a <c>search_text</c> column: text the server searches as a search engine does
/// (<see cref="RasterizedDbDbFunctionsExtensions.Search(DbFunctions, string?, string)"/>).
/// <c>builder.Property(p =&gt; p.Body).IsSearchText(semantic: true)</c>.
/// </summary>
public static class RasterizedDbSearchExtensions
{
    /// <summary>The column type <see cref="IsSearchText{TProperty}"/> declares.</summary>
    public static string SearchTextType(
        RasterizedDbSearchLanguage language = RasterizedDbSearchLanguage.English,
        bool semantic = false,
        RasterizedDbSearchEmbed embed = RasterizedDbSearchEmbed.Background)
    {
        var name = language == RasterizedDbSearchLanguage.Simple ? "simple" : "english";
        if (!semantic)
        {
            return language == RasterizedDbSearchLanguage.English ? "search_text" : $"search_text('{name}')";
        }

        return embed == RasterizedDbSearchEmbed.Immediate
            ? $"search_text('{name}', semantic, embed => 'immediate')"
            : $"search_text('{name}', semantic)";
    }

    /// <summary>
    /// The property is a <c>search_text</c> column. <paramref name="semantic"/> also finds a row by what its text means,
    /// which needs the table to have a primary key and the server to have its model's files.
    /// </summary>
    public static PropertyBuilder<TProperty> IsSearchText<TProperty>(
        this PropertyBuilder<TProperty> property,
        RasterizedDbSearchLanguage language = RasterizedDbSearchLanguage.English,
        bool semantic = false,
        RasterizedDbSearchEmbed embed = RasterizedDbSearchEmbed.Background) =>
        property.HasColumnType(SearchTextType(language, semantic, embed));
}
