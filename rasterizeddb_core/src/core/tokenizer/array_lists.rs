//! `k = ANY (ARRAY[5, 7])` and `k <> ALL (ARRAY[5, 7])` as `k IN (5, 7)` and
//! `k NOT IN (5, 7)`, which the scan reads by a key or an index: over an
//! `ARRAY[…]` the comparison was computed for every row, element by element.

use std::borrow::Cow;

use smallvec::SmallVec;

use super::predicate_rewrite::{LIFTED_OPEN, resolve_column, text_array_elements};
use crate::core::db_type::DbType;
use crate::core::row::schema::SchemaField;
use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned};
use crate::core::rql::type_modifier::TextTypmod;
use crate::core::sql_scan::{contains_ignore_ascii_case, matching_close, quoted_end, split_top_level, starts_with_keyword};

/// `clause`, a `WHERE`, with those of its terms that compare a whole number
/// or a text column with an array of plain constants of its kind as lists.
/// Any other is left: a NULL or a computed element, one that the column's
/// type does not hold, a term within a `CASE` or beside another operator.
pub(super) fn rewrite<'a>(clause: &'a str, schema: &SmallVec<[SchemaField; 20]>) -> Cow<'a, str> {
    // Each form has a bracket: `ARRAY[…]`, or a cast to `int[]`.
    if !clause.contains('[')
        || ![&b"any"[..], b"some", b"all"].iter().any(|word| contains_ignore_ascii_case(clause, word))
        || clause.as_bytes().contains(&LIFTED_OPEN)
    {
        return Cow::Borrowed(clause);
    }
    let (toks, spans) = tokens_spanned(clause);
    if toks.iter().any(|t| is_kw(t, "CASE")) {
        return Cow::Borrowed(clause);
    }
    let mut partner: Vec<Option<usize>> = vec![None; toks.len()];
    let mut open = Vec::new();
    for (i, tok) in toks.iter().enumerate() {
        match tok {
            Tok::Punct('(') => open.push(i),
            Tok::Punct(')') => {
                if let Some(at) = open.pop() {
                    partner[at] = Some(i);
                }
            }
            _ => {}
        }
    }
    let ends = |i: usize| toks.get(i).is_none_or(|t| *t == Tok::Punct(')') || is_kw(t, "AND") || is_kw(t, "OR"));
    // Of each group being read: whether it is a condition of its own, and
    // whether a `BETWEEN` in it has its `AND` to come.
    let mut groups = vec![(true, false)];
    // Whether a term may begin at the next token.
    let mut begins = true;
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let condition = groups.last().is_some_and(|(condition, _)| *condition);
        match &toks[i] {
            Tok::Punct('(') => {
                groups.push((condition && begins && partner[i].is_some_and(|close| ends(close + 1)), false));
                begins = true;
            }
            Tok::Punct(')') => {
                if groups.len() > 1 {
                    groups.pop();
                }
                begins = false;
            }
            t if is_kw(t, "BETWEEN") => {
                if let Some(group) = groups.last_mut() {
                    group.1 = true;
                }
                begins = false;
            }
            t if is_kw(t, "AND") => begins = !groups.last_mut().is_some_and(|group| std::mem::replace(&mut group.1, false)),
            t if is_kw(t, "OR") => begins = true,
            t if is_kw(t, "NOT") => {}
            Tok::Word { .. } if condition && begins => {
                begins = false;
                if let Some((close, list)) = term(clause, schema, &toks, &spans, &partner, i).filter(|(close, _)| ends(close + 1)) {
                    edits.push((spans[i].start..spans[close].end, list));
                    i = close;
                }
            }
            _ => begins = false,
        }
        i += 1;
    }
    if edits.is_empty() {
        return Cow::Borrowed(clause);
    }
    Cow::Owned(crate::core::sql_scan::put_in(clause, edits))
}

/// The comparison that begins at token `at`, as a list, and its last token.
fn term(
    clause: &str,
    schema: &SmallVec<[SchemaField; 20]>,
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    partner: &[Option<usize>],
    at: usize,
) -> Option<(usize, String)> {
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    let word = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let mut last = at;
    while punct(last + 1, '.') && matches!(toks.get(last + 2), Some(Tok::Word { .. })) {
        last += 2;
    }
    let (quantifier, not) = if punct(last + 1, '=') && (word(last + 2, "ANY") || word(last + 2, "SOME")) {
        (last + 2, "")
    } else if (punct(last + 1, '<') && punct(last + 2, '>') || punct(last + 1, '!') && punct(last + 2, '=')) && word(last + 3, "ALL") {
        (last + 3, "NOT ")
    } else {
        return None;
    };
    let open = quantifier + 1;
    if !punct(open, '(') {
        return None;
    }
    let close = (*partner.get(open)?)?;
    let column = clause.get(spans[at].start..spans[last].end)?;
    let name = resolve_column(column, schema)?;
    let field = schema.iter().find(|f| !f.is_deleted && f.name == name)?;
    let elements = elements(clause.get(spans[open].end..spans[close].start)?, field)?;
    Some((close, format!("{column} {not}IN ({})", elements.join(", "))))
}

/// The constants of `array` as a list of `field`'s has them; `None` unless
/// every one is of its kind.
fn elements(array: &str, field: &SchemaField) -> Option<Vec<String>> {
    let most = match (&field.db_type, field.text_typmod()) {
        (DbType::I16, None) => Some(i64::from(i16::MAX)),
        (DbType::I32, None) => Some(i64::from(i32::MAX)),
        (DbType::I64, None) => Some(i64::MAX),
        (DbType::STRING, None | Some(TextTypmod::Varchar(_))) if !field.json_text => None,
        _ => return None,
    };
    let array = array.trim();
    // `CAST(… AS int[])`, as an EXECUTE gives a parameter, or `…::int[]`.
    let (value, cast) = if starts_with_keyword(array, "CAST") {
        let open = array.find('(')?;
        if !array[4..open].trim().is_empty() || matching_close(array, open)? != array.len() - 1 {
            return None;
        }
        let inner = &array[open + 1..array.len() - 1];
        let at = crate::core::rql::join::find_keyword(inner, "AS", 0)?;
        (inner[..at].trim(), Some(&inner[at + 2..]))
    } else {
        let end = match array.starts_with('\'') {
            true => quoted_end(array.as_bytes(), 0, b'\''),
            false => matching_close(array, array.find('[')?)? + 1,
        };
        let rest = array.get(end..)?.trim();
        (&array[..end], if rest.is_empty() { None } else { Some(rest.strip_prefix("::")?) })
    };
    // What the cast itself refuses stays refused.
    let most = match (cast, most) {
        (None, most) => most,
        (Some(cast), most) => {
            let ty = cast.trim().strip_suffix("[]")?.trim().to_ascii_lowercase();
            match (ty.strip_prefix("pg_catalog.").unwrap_or(&ty), most) {
                ("smallint" | "int2", Some(most)) => Some(most.min(i64::from(i16::MAX))),
                ("integer" | "int" | "int4", Some(most)) => Some(most.min(i64::from(i32::MAX))),
                ("bigint" | "int8", Some(most)) => Some(most),
                ("text" | "varchar" | "character varying", None) => None,
                _ => return None,
            }
        }
    };
    let number = |text: &str| {
        let text = text.trim();
        let digits = text.strip_prefix('-').unwrap_or(text);
        let plain = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
        let number = text.parse::<i64>().ok().filter(|n| plain && most.is_some_and(|most| (-most..=most).contains(n)))?;
        Some(number.to_string())
    };
    let list: Vec<String> = if value.starts_with('\'') {
        if quoted_end(value.as_bytes(), 0, b'\'') != value.len() {
            return None;
        }
        let quoted = |text: String| format!("'{}'", text.replace('\'', "''"));
        text_array_elements(&value[1..value.len() - 1].replace("''", "'"))?
            .into_iter()
            .map(|element| if most.is_some() { number(&element?) } else { element.map(quoted) })
            .collect::<Option<_>>()?
    } else {
        let open = value.find('[')?;
        if !value[..open].trim().eq_ignore_ascii_case("ARRAY") || matching_close(value, open)? != value.len() - 1 {
            return None;
        }
        let quoted = |text: &str| {
            (text.starts_with('\'') && text.len() > 1 && quoted_end(text.as_bytes(), 0, b'\'') == text.len()).then(|| text.to_string())
        };
        split_top_level(&value[open + 1..value.len() - 1], b',')
            .into_iter()
            .map(|element| if most.is_some() { number(element) } else { quoted(element.trim()) })
            .collect::<Option<_>>()?
    };
    (!list.is_empty()).then_some(list)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> SmallVec<[SchemaField; 20]> {
        let mut fields = SmallVec::new();
        for (i, (name, ty)) in [("id", DbType::I32), ("s", DbType::STRING), ("i2", DbType::I16), ("n", DbType::DECIMAL)].into_iter().enumerate() {
            let size = ty.get_size();
            fields.push(SchemaField::new(name.to_string(), ty, size, 0, i as u64, false));
        }
        fields
    }

    #[test]
    fn an_array_of_constants_is_a_list() {
        for (clause, list) in [
            ("id = ANY (ARRAY[5, 7,-9])", "id IN (5, 7, -9)"),
            ("t.id = some(array[5]::bigint[]) AND n > 1", "t.id IN (5) AND n > 1"),
            ("n > 1 OR (s = ANY(ARRAY['a', 'it''s, b']))", "n > 1 OR (s IN ('a', 'it''s, b'))"),
            ("NOT \"id\" <> ALL (ARRAY[1, 2])", "NOT \"id\" NOT IN (1, 2)"),
            ("id != ALL (ARRAY[1, 2])", "id NOT IN (1, 2)"),
            ("id = any(CAST('{5,7}' AS int[]))", "id IN (5, 7)"),
            ("id = any(CAST(ARRAY[5,7] AS int[]))", "id IN (5, 7)"),
            ("s = any(CAST('{a,\"b c\",it''s}' AS text[]))", "s IN ('a', 'b c', 'it''s')"),
            ("id BETWEEN 1 AND 9 AND id = ANY(ARRAY[1,2])", "id BETWEEN 1 AND 9 AND id IN (1, 2)"),
        ] {
            assert_eq!(rewrite(clause, &schema()), list);
        }
    }

    #[test]
    fn any_other_array_is_left() {
        for clause in [
            "id = ANY('{5,7}')",
            "id = ANY(ARRAY[5, NULL])",
            "id = ANY(ARRAY[5, 3000000000])",
            "id = ANY(ARRAY[5, 1.5])",
            "id = ANY(ARRAY['5'])",
            "id = ANY(ARRAY[id, 5])",
            "id = ANY(ARRAY[]::int[])",
            "id = ANY(CAST('{}' AS int[]))",
            "id = ANY(CAST('{5,x}' AS int[]))",
            "id = ANY(CAST('{5,40000}' AS smallint[]))",
            "s = ANY(ARRAY[5])",
            "s = ANY(ARRAY['a'::text, 'b'])",
            "s = ANY(CAST('{a,NULL}' AS text[]))",
            "s = ANY(CAST('{a}' AS varchar(1)[]))",
            "n = ANY(ARRAY[1, 2])",
            "i2 = ANY(ARRAY[1, 100000])",
            "id <> ANY(ARRAY[1, 2])",
            "id = ALL(ARRAY[1, 2])",
            "id >= ANY(ARRAY[1, 2])",
            "id + 1 = ANY(ARRAY[1, 2])",
            "1 + id = ANY(ARRAY[1, 2])",
            "id = ANY(ARRAY[1, 2]) = true",
            "id = ANY(ARRAY[1, 2]) IS NULL",
            "(id = ANY(ARRAY[1, 2])) IS NULL",
            "true = (id = ANY(ARRAY[1, 2]))",
            "CASE WHEN n > 1 AND id = ANY(ARRAY[1, 2]) THEN true END",
            "id BETWEEN 0 AND id = ANY(ARRAY[1, 2])",
            "s = 'id = ANY(ARRAY[1, 2])'",
            "missing = ANY(ARRAY[1, 2])",
            "id = ANY(ARRAY[ARRAY[1, 2]])",
        ] {
            assert_eq!(rewrite(clause, &schema()), clause);
        }
    }
}
