using System.Text;
using System.Text.RegularExpressions;

namespace RasterizedDb.Data.Internal;

/// <summary>How much of its type a value keeps at a placeholder.</summary>
internal enum Keeps : byte
{
    /// <summary>A column, an <c>IN</c> list or an <c>INSERT</c>'s row reads the value and says its type.</summary>
    Bare,
    /// <summary>In an <c>ARRAY[...]</c> or a <c>SUM</c>: a decimal alone keeps its type.</summary>
    Decimal,
    /// <summary>
    /// Alone in a condition's or an assignment's call or <c>CASE</c>: as <see cref="Decimal"/>, and
    /// <see cref="Typed"/> once arithmetic takes the call.
    /// </summary>
    InCall,
    /// <summary>In arithmetic, or in a select list: a <c>bigint</c> keeps its type too.</summary>
    Typed,
    /// <summary>Beside a bit operator, which takes no decimal: a <c>bigint</c> alone does.</summary>
    Wide,
}

/// <summary>
/// Which placeholders keep a value's type. A value is written as a literal, and <c>5 / 2</c> is the integer
/// 2 where <c>5::numeric / 2</c> is 2.5: beside a column the bare literal is what a key lookup and a learned
/// plan know, and in arithmetic nothing else says the type.
/// </summary>
/// <remarks>The Rust client's rule (<c>places</c> in <c>rasterizeddb_client/src/params.rs</c>).</remarks>
internal static class Places
{
    /// <summary>What the text just read is to what follows it.</summary>
    private enum Before : byte
    {
        Start,
        Open,
        Comma,
        /// <summary><c>SELECT</c>, <c>THEN</c> and the like: a value after it is the whole of an item.</summary>
        Lead,
        Arithmetic,
        /// <summary><c>&amp;</c>, <c>|</c>, <c>#</c>, or a <c>~</c> before a value.</summary>
        Bits,
        /// <summary>A comparison, or any other operator.</summary>
        Operator,
        /// <summary>A <c>.</c> or a <c>::</c>: the word after it is no keyword.</summary>
        Name,
        Word,
        Value,
    }

    /// <summary>What an open parenthesis, bracket or <c>CASE</c> makes of the values in it.</summary>
    private struct Around
    {
        /// <summary>What a value alone in it keeps.</summary>
        public Keeps Alone;
        /// <summary>What a value alone in a call or a <c>CASE</c> in it keeps.</summary>
        public Keeps InCall;
        /// <summary>In a <c>LIMIT</c> or an <c>OFFSET</c>, which take plain constants.</summary>
        public bool Count;
        public bool IsCase;
        /// <summary>
        /// In a <c>SUM</c>: over a <c>bigint</c> it is a <c>numeric</c>, which a program that reads the sum of an
        /// <c>integer</c> column as a <c>long</c> does not expect.
        /// </summary>
        public bool Sum;
        /// <summary>In a <c>ROUND</c> or a <c>TRUNC</c>, whose places are a plain constant.</summary>
        public bool Rounds;
        /// <summary>In a condition, where <c>&lt;&lt;</c> is a shift only beside a number.</summary>
        public bool Condition;
        /// <summary>How many placeholders came before it.</summary>
        public int First;
    }

    private const RegexOptions Options = RegexOptions.IgnoreCase | RegexOptions.CultureInvariant;
    private static readonly Regex Token = new(@"[a-z_\x80-\xff][a-z0-9_$\x80-\xff]*|\$[0-9]+|[0-9][a-z0-9_.$]*|'+|""+|::|[=<>!~+\-*/%^|&#@?]+|\S", Options);
    /// <summary>An arithmetic operator, and a sign written against it.</summary>
    private static readonly Regex Arithmetic = new(@"^[+\-*/%^][+-]*\z", Options);
    private static readonly Regex Shift = new(@"^(?:<<|>>)[+-]*\z", Options);
    /// <summary>Of these the operands' width is the result's. (<c>#-</c> is a JSON operator.)</summary>
    private static readonly Regex Bits = new(@"^(?:[&|][+-]*|#)\z", Options);
    private static readonly Regex Not = new(@"^~[+-]*\z", Options);
    private static readonly Regex Operator = new(@"^[=<>!~+\-*/%^|&#@?]", Options);
    /// <summary>A word that reads the value before it as its own type.</summary>
    private static readonly Regex Reads = new(@"^(?:is|in|between|not|like|ilike|and|or|preceding|following)\z", Options);
    private static readonly Regex Last = new(@"^(?:|,|;|where|from|returning)\z", Options);
    /// <summary>
    /// A date or an interval written out beside the value: <c>'...'::date + </c>, <c>interval '1 day' * </c>. The
    /// server computes such a bound once from bare numbers alone, and a date takes no decimal.
    /// </summary>
    private static readonly Regex AfterADate = new(
        @"(?:(?:^|[^\w.:$])(?:date|time|timestamp|timestamptz|interval)\s*'+|'\s*::\s*(?:date|time|timestamp|timestamptz|interval))\s*[-+*/][-+*/\s]*\z",
        Options);
    private static readonly Regex BeforeADate = new(
        @"^\s*[*+]\s*(?:(?:date|time|timestamp|timestamptz|interval)\s*'|'+\s*::\s*(?:date|time|timestamp|timestamptz|interval)\b)",
        Options);
    /// <summary>
    /// <c>SET n = n + </c>: what is added to the column an assignment writes is of the column's type whatever
    /// the number's, and the write path knows the bare form.
    /// </summary>
    private static readonly Regex ToItsColumn = new(@"(?:\bset|,)\s*""?([^\s""=,]+)""?\s*=\s*""?\1""?\s*[-+*]\s*\z", Options);

    /// <summary>A parenthesis after one of these is no call's.</summary>
    private static readonly HashSet<string> NoCall = new(
        "IN ANY SOME AS OVER FILTER FROM JOIN LATERAL EXISTS USING INTO BETWEEN LIKE ILIKE AND OR NOT IS WHERE BY HAVING SET ON WHEN CASE LIMIT OFFSET CAST".Split(' '),
        StringComparer.Ordinal);

    /// <summary>These take a plain constant.</summary>
    private static readonly HashSet<string> Counts = new(["LAG", "LEAD", "NTILE", "NTH_VALUE", "PERCENTILE_CONT", "PERCENTILE_DISC"], StringComparer.Ordinal);

    /// <summary>What a value keeps at each of the placeholders that start at <paramref name="starts"/>.</summary>
    /// <param name="bytes">The statement.</param>
    /// <param name="starts">Where its placeholders start, in order.</param>
    /// <param name="skipped">Its strings, quoted names, comments and placeholders, and what each is blanked with.</param>
    public static Keeps[] Of(ReadOnlySpan<byte> bytes, List<int> starts, List<(int From, int To, byte Fill)> skipped)
    {
        var blanked = bytes.ToArray();
        foreach (var (from, to, fill) in skipped)
        {
            blanked.AsSpan(from, Math.Min(to, blanked.Length) - from).Fill(fill);
        }

        foreach (var start in starts)
        {
            blanked[start] = (byte)'$';
        }

        // A character per byte: an index is a byte offset.
        var masked = Encoding.Latin1.GetString(blanked);
        var tokens = Token.Matches(masked);
        string At(int k) => k < tokens.Count ? tokens[k].Value : string.Empty;
        var keeps = new Keeps[starts.Count];
        var around = new List<Around> { new() { InCall = Keeps.InCall } };
        var before = Before.Start;
        // The last word, upper case, and whether it is an operand of arithmetic (`9 * abs($1)`).
        var word = string.Empty;
        var operand = false;
        var n = 0;

        // `coalesce($1, 0) * 9`: what stands alone in the call is in arithmetic.
        void Closed(int first, int k)
        {
            var next = At(k + 1);
            if (!Arithmetic.IsMatch(next) && !Shift.IsMatch(next) && !Bits.IsMatch(next))
            {
                return;
            }

            foreach (ref var kept in keeps.AsSpan(first, n - first))
            {
                if (kept == Keeps.InCall)
                {
                    kept = Keeps.Typed;
                }
            }
        }

        void Clause(Keeps alone, Keeps inCall, bool count = false) =>
            around[^1] = new Around { Alone = alone, InCall = inCall, Count = count, IsCase = around[^1].IsCase, First = around[^1].First };

        for (var k = 0; k < tokens.Count; k++)
        {
            var t = tokens[k].Value;
            var top = around[^1];
            if (n < starts.Count && tokens[k].Index == starts[n])
            {
                var next = At(k + 1);
                var past = k + 1;
                // `($1) / 2`
                while (before == Before.Open && At(past) == ")")
                {
                    past++;
                }

                var after = At(past);
                var arithmetic = Arithmetic.IsMatch(after);
                var shifted = Shift.IsMatch(after) && (!top.Condition || At(past + 1) is ['$' or (>= '0' and <= '9'), ..]);
                var end = Math.Min(masked.Length, starts[n] + t.Length);
                var dated = before == Before.Arithmetic
                    ? !arithmetic && AfterADate.IsMatch(masked[Math.Max(0, starts[n] - 300)..starts[n]])
                    : BeforeADate.IsMatch(masked[end..Math.Min(masked.Length, end + 300)]);
                if (top.Count || next == "::" || dated)
                {
                    keeps[n] = Keeps.Bare;
                }
                else if (before == Before.Arithmetic || arithmetic)
                {
                    var from = Math.Max(0, starts[n] - 300);
                    keeps[n] = Last.IsMatch(next) && ToItsColumn.IsMatch(Encoding.Latin1.GetString(bytes[from..starts[n]])) ? Keeps.Bare : Keeps.Typed;
                }
                else if (shifted)
                {
                    keeps[n] = Keeps.Wide;
                }
                else if (before == Before.Bits || Bits.IsMatch(after))
                {
                    keeps[n] = top.Sum ? Keeps.Bare : Keeps.Wide;
                }
                else if (before is Before.Open or Before.Comma or Before.Lead && next != "[" && !Operator.IsMatch(next) && !Reads.IsMatch(next))
                {
                    keeps[n] = top.Alone;
                }

                if (top.Sum && !shifted && keeps[n] is (Keeps.InCall or Keeps.Typed))
                {
                    keeps[n] = Keeps.Decimal;
                }

                n++;
                before = Before.Value;
                continue;
            }

            switch (t[0])
            {
                case '(' or '[':
                {
                    var (alone, inCall) = (top.Alone, top.InCall);
                    var called = before == Before.Word && t == "(" ? word : string.Empty;
                    if (before == Before.Arithmetic)
                    {
                        (alone, inCall) = (Keeps.Typed, Keeps.Typed);
                    }
                    else if (before == Before.Bits)
                    {
                        alone = top.Sum ? Keeps.Bare : Keeps.Wide;
                    }
                    else if (before == Before.Operator)
                    {
                        alone = Keeps.Bare;
                    }
                    else if (t == "[" && before == Before.Word && word == "ARRAY")
                    {
                        alone = alone == Keeps.Bare ? Keeps.Bare : Keeps.Decimal;
                    }
                    else if (t == "[" && before is Before.Word or Before.Value)
                    {
                        // A subscript.
                        (alone, inCall) = (Keeps.Bare, Keeps.Bare);
                    }
                    else if (before == Before.Word)
                    {
                        if (Counts.Contains(word))
                        {
                            (alone, inCall) = (Keeps.Bare, Keeps.Bare);
                        }
                        else if (NoCall.Contains(word))
                        {
                            alone = Keeps.Bare;
                        }
                        else
                        {
                            inCall = operand ? Keeps.Typed : inCall;
                            alone = inCall;
                        }
                    }

                    around.Add(new Around
                    {
                        Alone = alone,
                        InCall = inCall,
                        Count = top.Count,
                        Sum = top.Sum || called == "SUM",
                        Rounds = called is "ROUND" or "TRUNC",
                        First = n,
                    });
                    before = Before.Open;
                    continue;
                }
                case ')' or ']':
                    while (around.Count > 1)
                    {
                        var ended = around[^1];
                        around.RemoveAt(around.Count - 1);
                        if (!ended.IsCase)
                        {
                            Closed(ended.First, k);
                            break;
                        }
                    }

                    before = Before.Value;
                    continue;
                case ',':
                    if (top.Rounds)
                    {
                        around[^1] = top with { Count = true };
                    }

                    before = Before.Comma;
                    continue;
                case ';':
                    around.Clear();
                    around.Add(new Around { InCall = Keeps.InCall, First = n });
                    before = Before.Start;
                    continue;
                case '.':
                    before = Before.Name;
                    continue;
                case ':' when t == "::":
                    before = Before.Name;
                    continue;
                case '\'' or '$' or (>= '0' and <= '9') when before != Before.Name:
                    before = Before.Value;
                    continue;
            }

            if (Operator.IsMatch(t))
            {
                // A sign leaves the value where it was: `= -$1`, `(-$1`.
                var prefix = before is not (Before.Word or Before.Value or Before.Name);
                if (t is not ("-" or "+") || !prefix)
                {
                    before = Arithmetic.IsMatch(t) ? Before.Arithmetic
                        : Bits.IsMatch(t) || (prefix && Not.IsMatch(t)) ? Before.Bits
                        : Before.Operator;
                }

                continue;
            }

            if (t[0] != '"' && t[0] != '_' && !char.IsAsciiLetterOrDigit(t[0]) && t[0] < 0x80)
            {
                continue;
            }

            var came = before;
            var previous = word;
            before = Before.Word;
            if (came == Before.Name)
            {
                word = string.Empty;
                continue;
            }

            operand = came == Before.Arithmetic;
            word = t[0] == '"' ? string.Empty : t.ToUpperInvariant();
            if (came == Before.Word && previous == "AS" && word is not ("SELECT" or "VALUES"))
            {
                // `n AS offset`: a name, but where a query follows.
                word = string.Empty;
                continue;
            }

            switch (word)
            {
                case "CASE":
                    around.Add(new Around { InCall = operand ? Keeps.Typed : top.InCall, Count = top.Count, IsCase = true, Sum = top.Sum, First = n });
                    break;
                case "END" when top.IsCase:
                    around.RemoveAt(around.Count - 1);
                    Closed(top.First, k);
                    before = Before.Value;
                    break;
                case "WHEN" when top.IsCase:
                    around[^1] = top with { Alone = Keeps.Bare };
                    break;
                case "THEN" or "ELSE" when top.IsCase:
                    around[^1] = top with { Alone = top.InCall };
                    before = Before.Lead;
                    break;
                case "SELECT" or "RETURNING":
                    Clause(Keeps.Typed, Keeps.Typed);
                    before = Before.Lead;
                    break;
                case "DISTINCT" or "ALL":
                    before = Before.Lead;
                    break;
                case "HAVING" or "BY":
                    // Matched with the select list by their text: a call has one there.
                    Clause(Keeps.Bare, Keeps.Typed);
                    break;
                case "WHERE" or "ON" or "WHEN":
                    Clause(Keeps.Bare, Keeps.InCall);
                    around[^1] = around[^1] with { Condition = true };
                    break;
                case "SET":
                    Clause(Keeps.Bare, Keeps.InCall);
                    break;
                case "VALUES" when At(k + 1) == "(":
                    // The rows of a query (`FROM (VALUES ($1))`), or an `INSERT`'s.
                    var query = came is Before.Open or Before.Lead || (came == Before.Word && previous is "UNION" or "EXCEPT" or "INTERSECT");
                    Clause(query ? Keeps.Typed : Keeps.Bare, query ? Keeps.Typed : Keeps.InCall);
                    before = Before.Lead;
                    break;
                case "FROM" when came == Before.Lead:
                    // IS DISTINCT FROM
                    break;
                case "FROM" or "JOIN" or "INTO" or "UPDATE":
                    Clause(Keeps.Bare, Keeps.Bare);
                    break;
                case "CALL" or "EXECUTE" when came == Before.Start:
                    Clause(Keeps.Bare, Keeps.Bare);
                    break;
                case "LIMIT" or "OFFSET":
                    Clause(Keeps.Bare, Keeps.Bare, count: true);
                    break;
            }
        }

        return keeps;
    }
}
