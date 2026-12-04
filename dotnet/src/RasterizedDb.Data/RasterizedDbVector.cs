using System.Globalization;
using System.Text;

namespace RasterizedDb.Data;

/// <summary>
/// pgvector's <c>vector</c>: an embedding, a list of <see cref="float"/>. As a parameter it is written
/// <c>'[1,2.5]'::vector</c>, so it serves as a <c>vector</c> column's value and as the query side of a distance
/// (<c>embedding &lt;-&gt; @q</c>) alike. Read a <c>vector</c> column with
/// <c>reader.GetFieldValue&lt;RasterizedDbVector&gt;(i)</c>.
/// </summary>
public readonly struct RasterizedDbVector : IEquatable<RasterizedDbVector>
{
    /// <summary>The most elements a <c>vector</c> holds.</summary>
    public const int MaxDimensions = 16_000;

    private readonly ReadOnlyMemory<float> _elements;

    public RasterizedDbVector(ReadOnlyMemory<float> elements) => _elements = elements;

    public RasterizedDbVector(float[] elements) => _elements = elements;

    /// <summary>Its elements.</summary>
    public ReadOnlyMemory<float> Memory => _elements;

    /// <summary>How many elements it has.</summary>
    public int Dimensions => _elements.Length;

    public float[] ToArray() => _elements.ToArray();

    public static implicit operator RasterizedDbVector(float[] elements) => new(elements);

    /// <summary>pgvector's text, <c>[1,2.5,-3]</c>; each element in the shortest form that reads back as the same float.</summary>
    public override string ToString()
    {
        var text = new StringBuilder(_elements.Length * 8 + 2).Append('[');
        var span = _elements.Span;
        for (var i = 0; i < span.Length; i++)
        {
            if (i > 0)
            {
                text.Append(',');
            }

            text.Append(span[i].ToString("R", CultureInfo.InvariantCulture));
        }

        return text.Append(']').ToString();
    }

    /// <summary><c>[1,2.5,-3]</c> (pgvector's text) or <c>{1,2.5,-3}</c> (an array's).</summary>
    public static RasterizedDbVector Parse(ReadOnlySpan<char> text)
    {
        var t = text.Trim();
        if (t.Length < 2 || !((t[0] == '[' && t[^1] == ']') || (t[0] == '{' && t[^1] == '}')))
        {
            throw new FormatException($"\"{t}\" is not a vector");
        }

        var inner = t[1..^1];
        if (inner.Trim().IsEmpty)
        {
            throw new FormatException("a vector needs at least one element");
        }

        var list = new List<float>(inner.Length / 4 + 1);
        var rest = inner;
        while (true)
        {
            var comma = rest.IndexOf(',');
            var piece = (comma < 0 ? rest : rest[..comma]).Trim().Trim('"');
            if (!float.TryParse(piece, NumberStyles.Float, CultureInfo.InvariantCulture, out var x) || !float.IsFinite(x))
            {
                throw new FormatException($"\"{t}\" is not a vector");
            }

            list.Add(x);
            if (comma < 0)
            {
                break;
            }

            rest = rest[(comma + 1)..];
        }

        return new RasterizedDbVector(list.ToArray());
    }

    /// <summary>Checks what the server would refuse, before anything is sent.</summary>
    internal void Validate()
    {
        if (_elements.Length == 0)
        {
            throw new ArgumentException("a vector needs at least one element");
        }

        if (_elements.Length > MaxDimensions)
        {
            throw new ArgumentException($"a vector has at most {MaxDimensions} elements, not {_elements.Length}");
        }

        var span = _elements.Span;
        for (var i = 0; i < span.Length; i++)
        {
            if (!float.IsFinite(span[i]))
            {
                throw new ArgumentException($"element {i} of a vector is {span[i]}: a vector holds finite numbers only");
            }
        }
    }

    public bool Equals(RasterizedDbVector other) => _elements.Span.SequenceEqual(other._elements.Span);

    public override bool Equals(object? obj) => obj is RasterizedDbVector other && Equals(other);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        foreach (var x in _elements.Span)
        {
            hash.Add(x);
        }

        return hash.ToHashCode();
    }

    public static bool operator ==(RasterizedDbVector left, RasterizedDbVector right) => left.Equals(right);

    public static bool operator !=(RasterizedDbVector left, RasterizedDbVector right) => !left.Equals(right);
}
