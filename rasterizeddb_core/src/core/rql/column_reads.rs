//! Which columns of a table a statement reads, as PostgreSQL asks SELECT for
//! them: in its list, its conditions, a `SET` value, `ON CONFLICT`,
//! `RETURNING`, a subquery that names an outer row, and a row named whole
//! (`to_jsonb(t)`, `count(t)`, `t.*`).
//!
//! Each name is looked up where it stands, by the relations that query sees
//! ([`super::whole_rows::Reader`]). What cannot be told is taken for a read
//! of the table.

use super::whole_rows::{ColumnsOf, Kind, Reader, Relation, Text};
use std::collections::{BTreeSet, HashSet};

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Reads {
    /// These, by the table's own names.
    Columns(BTreeSet<String>),
    /// A whole row, or what this cannot tell.
    All,
}

/// The columns `sql` reads of the table or view `table`. `columns_of` tells
/// the columns of the relations it names.
pub(crate) fn reads(sql: &str, table: &str, columns_of: ColumnsOf<'_>) -> Reads {
    let Some(text) = Text::new(sql) else { return Reads::All };
    let statement = Statement { reader: Reader::new(text, columns_of), table };
    statement.reads(columns_of).map_or(Reads::All, Reads::Columns)
}

/// What a name stands for.
enum Named {
    Nothing,
    Columns(Vec<String>),
    Row,
}

struct Statement<'a> {
    reader: Reader<'a>,
    table: &'a str,
}

impl Statement<'_> {
    fn is_table(&self, r: &Relation) -> bool {
        r.table.as_deref() == Some(self.table)
    }

    /// `None`: all of them.
    fn reads(&self, columns_of: ColumnsOf<'_>) -> Option<BTreeSet<String>> {
        let r = &self.reader;
        let own: Vec<String> = columns_of(self.table)?.into_iter().map(|c| c.name).collect();
        // The words that may be a read: its columns, under the names a list
        // gives them too, and what it is called.
        let mut words: HashSet<String> = own.iter().cloned().collect();
        words.insert(self.table.to_string());
        for i in 0..r.t.len() {
            if !r.is_any(i, &["SELECT", "INSERT", "UPDATE", "DELETE"]) {
                continue;
            }
            let mut met = Vec::new();
            if r.is(i, "INSERT") && r.is(i + 1, "INTO") {
                met.extend(r.insert_target(i + 2));
            }
            let (lo, hi, here) = r.levels(i)[0];
            met.extend(r.relations(lo, hi, here).unwrap_or_default());
            for relation in met.into_iter().filter(|m| self.is_table(m)) {
                words.extend(relation.columns.into_iter().flatten().map(|c| c.name));
                words.insert(relation.alias);
            }
        }
        // Every reference to the table is one of those met.
        let met = r.names.borrow().clone();
        for reference in crate::core::rql::lock_set::relation_references(r.sql) {
            let token = r.t.iter().position(|t| (t.start..t.end).contains(&(reference.span.end - 1)));
            if reference.name == self.table && !token.is_some_and(|t| met.contains(&t)) {
                return None;
            }
        }
        let mut out = BTreeSet::new();
        let mut i = 0;
        while i < r.t.len() {
            let at = i;
            i += 1;
            match r.t[at].kind {
                Kind::Star if self.is_list_star(at) => {
                    if self.sees_table(at)? {
                        return None;
                    }
                }
                Kind::Word if r.is(at, "NATURAL") => out.extend(self.merged(at)?),
                Kind::Word | Kind::Quoted => {
                    // `a.b.c`, `a.*`.
                    let mut last = at;
                    while r.kind(last + 1) == Some(Kind::Dot) && matches!(r.kind(last + 2), Some(Kind::Word | Kind::Quoted | Kind::Star)) {
                        last += 2;
                    }
                    i = last + 1;
                    if met.contains(&at) || (at > 0 && r.kind(at - 1) == Some(Kind::Dot)) {
                        continue;
                    }
                    let star = r.kind(last) == Some(Kind::Star);
                    // A function, unless what the parenthesis opens is a list
                    // after a word that is no name (`IN (`).
                    if !star && r.paren(last + 1) {
                        continue;
                    }
                    if last == at {
                        if !r.name(at).is_some_and(|n| words.contains(&n)) || self.names_no_value(at) || self.is_assigned(at, last) {
                            continue;
                        }
                        match self.bare(at)? {
                            Named::Nothing => {}
                            Named::Columns(columns) => out.extend(columns),
                            Named::Row => return None,
                        }
                        continue;
                    }
                    if self.is_assigned(at, last) {
                        continue;
                    }
                    match self.qualified(at, last, star)? {
                        Named::Nothing => {}
                        Named::Columns(columns) => out.extend(columns),
                        Named::Row => return None,
                    }
                }
                _ => {}
            }
        }
        Some(out)
    }

    /// The table's own name for its column `name` in `relation`.
    fn column(&self, relation: &Relation, name: &str) -> Option<String> {
        let at = relation.columns.as_ref()?.iter().position(|c| c.name == name)?;
        Some(match relation.own.as_ref().and_then(|own| own.get(at)) {
            Some(own) => own.clone(),
            None => name.to_string(),
        })
    }

    /// What the name at `at`, with no qualifier, stands for: the innermost
    /// column of it, and only otherwise a relation's row.
    fn bare(&self, at: usize) -> Option<Named> {
        let r = &self.reader;
        let name = r.name(at)?;
        let mut row: Option<bool> = None;
        for (lo, hi, here) in r.levels(at) {
            let Some(relations) = r.relations(lo, hi, here) else {
                // A query whose relations cannot be read.
                if r.main(lo, hi).is_some() {
                    return None;
                }
                continue;
            };
            let mut found = false;
            let mut columns = Vec::new();
            for relation in &relations {
                if relation.columns.as_ref().is_some_and(|c| c.iter().any(|c| c.name == name)) {
                    found = true;
                    if self.is_table(relation) {
                        columns.extend(self.column(relation, &name));
                    }
                }
            }
            if found {
                return Some(if columns.is_empty() { Named::Nothing } else { Named::Columns(columns) });
            }
            if row.is_none() {
                row = relations.iter().find(|m| m.alias == name).map(|m| self.is_table(m));
            }
        }
        Some(if row == Some(true) { Named::Row } else { Named::Nothing })
    }

    /// What `a.b`, `s.a.b` or `a.*` (`star`), the tokens `at..=last`, stands
    /// for.
    fn qualified(&self, at: usize, last: usize, star: bool) -> Option<Named> {
        let r = &self.reader;
        let label = r.name(last - 2)?;
        // `excluded` is a row as proposed, `old` and `new` are the row's.
        let written = matches!(label.as_str(), "excluded" | "old" | "new");
        let mut found = None;
        for (lo, hi, here) in r.levels(at) {
            let Some(relations) = r.relations(lo, hi, here) else {
                if r.main(lo, hi).is_some() {
                    return None;
                }
                continue;
            };
            found = relations.iter().find(|m| m.alias == label).cloned();
            if found.is_none() && written {
                found = relations.into_iter().find(|m| self.is_table(m));
            }
            if found.is_some() {
                break;
            }
        }
        let Some(relation) = found else {
            // Of nothing met: a read of the table where it has the column.
            if star {
                return None;
            }
            let name = r.name(last)?;
            let known = self.columns_of_table().contains(&name);
            return Some(if known { Named::Columns(vec![name]) } else { Named::Nothing });
        };
        if !self.is_table(&relation) {
            return Some(Named::Nothing);
        }
        if star {
            return Some(Named::Row);
        }
        // A name that is no column of it (`ctid`): the whole of it.
        Some(self.column(&relation, &r.name(last)?).map_or(Named::Row, |c| Named::Columns(vec![c])))
    }

    fn columns_of_table(&self) -> Vec<String> {
        self.reader.columns_of(self.table).into_iter().flatten().map(|c| c.name).collect()
    }

    /// Whether the `*` at `at` stands for the columns of a `FROM` list.
    fn is_list_star(&self, at: usize) -> bool {
        let r = &self.reader;
        let Some(before) = at.checked_sub(1) else { return false };
        match r.t[before].kind {
            Kind::Comma => true,
            Kind::Word => r.is_any(before, &["SELECT", "DISTINCT", "ALL", "RETURNING"]),
            Kind::Close => self.closes_distinct_on(before),
            _ => false,
        }
    }

    fn closes_distinct_on(&self, close: usize) -> bool {
        let r = &self.reader;
        let open = r.t[close].mate;
        open >= 2 && r.is(open - 1, "ON") && r.is(open - 2, "DISTINCT")
    }

    /// Whether the query around `at` reads the table itself.
    fn sees_table(&self, at: usize) -> Option<bool> {
        let r = &self.reader;
        for (lo, hi, here) in r.levels(at) {
            if r.main(lo, hi).is_some() {
                return Some(r.relations(lo, hi, here)?.iter().any(|m| self.is_table(m)));
            }
        }
        Some(false)
    }

    /// The table's columns the `NATURAL JOIN` at `at` may merge.
    fn merged(&self, at: usize) -> Option<Vec<String>> {
        let r = &self.reader;
        for (lo, hi, here) in r.levels(at) {
            if r.main(lo, hi).is_none() {
                continue;
            }
            // The list as its own SELECT sees it.
            let mut select = here;
            while select > lo && !(r.is(select, "SELECT") && r.t[select].up == r.t[here].up) {
                select -= 1;
            }
            let all = r.relations(lo, hi, select)?;
            let mut out = Vec::new();
            for (n, relation) in all.iter().enumerate().filter(|(_, m)| self.is_table(m)) {
                for c in relation.columns.as_ref()? {
                    let shared = all.iter().enumerate().any(|(m, other)| {
                        m != n && other.columns.as_ref().is_none_or(|columns| columns.iter().any(|o| o.name == c.name))
                    });
                    if shared {
                        out.extend(self.column(relation, &c.name));
                    }
                }
            }
            return Some(out);
        }
        Some(Vec::new())
    }

    /// Whether the word at `at` names an alias, a type or a constraint, or is
    /// a field `extract` takes.
    fn names_no_value(&self, at: usize) -> bool {
        let r = &self.reader;
        let Some(before) = at.checked_sub(1) else { return true };
        // `AS x`, `x::date`, `CAST(x AS date)`, `date '2024-01-01'`.
        if r.is_any(before, &["AS", "CONSTRAINT"])
            || (r.text(before) == ":" && at >= 2 && r.text(at - 2) == ":")
            || r.text(at + 1).starts_with('\'')
        {
            return true;
        }
        if r.is(at + 1, "FROM") && r.paren(before) && before > 0 && r.is(before - 1, "EXTRACT") {
            return true;
        }
        self.is_bare_alias(at) || self.orders_by_alias(at)
    }

    /// `count(*) n`, `1 n`, `t.id n`: an alias without its `AS`. A name that
    /// is a value never comes after a value.
    fn is_bare_alias(&self, at: usize) -> bool {
        let r = &self.reader;
        const AFTER: &[&str] = &["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"];
        // Words a column may be named that a value comes after.
        const NOT_AFTER: &[&str] = &[
            "ZONE", "BY", "ESCAPE", "BETWEEN", "ROWS", "RANGE", "GROUPS", "OPERATOR", "VALUES", "VALUE", "SET", "EXCLUDE", "FILTER",
            "OVER", "OF", "RETURNING", "FIRST", "NEXT", "TO", "IN", "IS", "PLACING", "LIKE", "ILIKE", "SIMILAR",
        ];
        let next = at + 1;
        let ends = next >= r.t.len() || matches!(r.t[next].kind, Kind::Comma | Kind::Close) || r.text(next) == ";" || r.is_any(next, AFTER);
        let before = at - 1;
        ends && match r.t[before].kind {
            Kind::Quoted => true,
            Kind::Close => !self.closes_distinct_on(before) && !(r.t[before].mate > 0 && r.is(r.t[before].mate - 1, "OPERATOR")),
            Kind::Other => {
                let text = r.text(before);
                text.ends_with('\'') || text.as_bytes()[0].is_ascii_digit()
            }
            Kind::Word => {
                r.is_any(before, &["END", "NULL", "TRUE", "FALSE"])
                    || (before >= 2 && r.kind(before - 1) == Some(Kind::Dot))
                    || (!r.is_any(before, NOT_AFTER) && r.name(before).is_some_and(|n| self.columns_of_table().contains(&n)))
            }
            _ => false,
        }
    }

    /// `SELECT id AS n … ORDER BY n`: the item, not a column of the name.
    fn orders_by_alias(&self, at: usize) -> bool {
        let r = &self.reader;
        const TERM_ENDS: &[&str] = &["ASC", "DESC", "NULLS", "LIMIT", "OFFSET", "FETCH", "FOR"];
        let next = at + 1;
        let whole = (r.is(at - 1, "BY") || r.kind(at - 1) == Some(Kind::Comma))
            && (next >= r.t.len() || matches!(r.t[next].kind, Kind::Comma | Kind::Close) || r.text(next) == ";" || r.is_any(next, TERM_ENDS));
        if !whole {
            return false;
        }
        let (lo, hi, _) = r.levels(at)[0];
        let Some((_, main)) = r.main(lo, hi) else { return false };
        let Some(order) = r.find(main, at, &["ORDER"]) else { return false };
        let Some(from) = r.find(main, order, &["FROM"]).filter(|_| r.is(main, "SELECT")) else { return false };
        if r.find(order, at, &["LIMIT", "OFFSET", "FETCH", "FOR"]).is_some() || r.find(main, order, &["UNION", "INTERSECT", "EXCEPT"]).is_some() {
            return false;
        }
        let name = r.name(at);
        r.split(super::whole_rows::after_quantifier(r, main + 1), from).into_iter().any(|(l, h)| {
            h > l + 1 && r.name(h - 1) == name && (r.is(h - 2, "AS") || self.is_bare_alias(h - 1))
        })
    }

    /// Whether the tokens `at..=last` are what a `SET` assigns.
    fn is_assigned(&self, at: usize, last: usize) -> bool {
        let r = &self.reader;
        let starts_item = |i: usize| i > 0 && (r.is(i - 1, "SET") || r.kind(i - 1) == Some(Kind::Comma));
        if starts_item(at) && matches!(r.text(last + 1), "=" | "[") && self.in_set(at) {
            return true;
        }
        // `(a, b) = (…)`.
        let item = r.t[at].up;
        item < r.t.len() && r.paren(item) && starts_item(item) && r.text(r.t[item].mate + 1) == "=" && self.in_set(item)
    }

    /// Whether the token `at` is in a `SET` list, at its depth.
    fn in_set(&self, at: usize) -> bool {
        let r = &self.reader;
        let (lo, _, _) = r.levels(at)[0];
        let mut clause = None;
        let mut i = lo;
        while i < at {
            if r.is_any(i, &["SET", "SELECT", "FROM", "WHERE", "RETURNING", "VALUES", "ORDER", "GROUP"]) && !(i > 0 && r.is(i - 1, "DISTINCT")) {
                clause = Some(i);
            }
            i = r.next(i);
        }
        clause.is_some_and(|c| r.is(c, "SET"))
    }
}

#[cfg(test)]
mod tests {
    use super::super::whole_rows::Column;
    use super::{Reads, reads};

    fn columns(name: &str) -> Option<Vec<Column>> {
        let names: &[&str] = match name {
            "emp" => &["id", "name", "salary"],
            "oth" => &["id", "salary", "e"],
            "v" => &["id"],
            _ => return None,
        };
        Some(names.iter().map(|n| Column::new(n, false)).collect())
    }

    #[track_caller]
    fn check(sql: &str, expected: &str) {
        let got = match reads(sql, "emp", &columns) {
            Reads::All => "*".to_string(),
            Reads::Columns(c) => c.into_iter().collect::<Vec<_>>().join(" "),
        };
        assert_eq!(got, expected, "{sql}");
    }

    #[test]
    fn names_are_looked_up_where_they_stand() {
        check("SELECT count(*) FROM emp", "");
        check("SELECT e.id, o.salary FROM emp e JOIN oth o ON o.id = e.id", "id");
        check("SELECT id FROM oth WHERE EXISTS (SELECT 1 FROM emp WHERE emp.id = oth.salary)", "id");
        check("SELECT id FROM oth WHERE EXISTS (SELECT 1 FROM emp WHERE id = salary)", "id salary");
        check("SELECT id FROM oth o WHERE EXISTS (SELECT 1 FROM emp WHERE name = o.e)", "name");
        check("SELECT * FROM (SELECT id, name FROM emp) x", "id name");
        check("WITH w (salary) AS (SELECT id FROM emp) SELECT salary FROM w", "id");
        check("SELECT o.* FROM oth o JOIN emp e ON e.id = o.id", "id");
        check("SELECT c FROM emp AS x(a, b, c)", "salary");
        check("SELECT count(*) FROM emp NATURAL JOIN oth", "id salary");
        check("SELECT count(*) FROM emp JOIN oth USING (id)", "id");
        check("(SELECT id FROM emp) UNION SELECT salary FROM emp", "id salary");
        check("SELECT id FROM oth UNION SELECT name FROM emp", "name");
        check("SELECT v.id FROM v, LATERAL (SELECT salary FROM emp WHERE emp.id = v.id) l", "id salary");
        check("SELECT public.emp.salary FROM public.emp", "salary");
        check("SELECT id * salary FROM emp", "id salary");
    }

    #[test]
    fn a_row_named_whole_is_every_column() {
        check("SELECT * FROM emp", "*");
        check("SELECT DISTINCT ON (id) * FROM emp", "*");
        check("SELECT count(e) FROM emp e", "*");
        check("SELECT row_to_json(e) FROM v JOIN emp e ON e.id = v.id", "*");
        check("SELECT json_agg(e.*) FROM emp e", "*");
        check("SELECT (SELECT to_jsonb(e) FROM emp e WHERE e.id = v.id) FROM v", "*");
        // A column of the name is the column.
        check("SELECT e FROM oth, emp e", "");
        check("SELECT ctid FROM emp", "");
        check("SELECT emp.ctid FROM emp", "*");
    }

    #[test]
    fn aliases_and_types_are_no_reads() {
        check("SELECT id AS salary FROM emp ORDER BY salary", "id");
        check("SELECT emp.id salary FROM emp", "id");
        check("SELECT id salary FROM emp", "id");
        check("SELECT id AS n, row_number() OVER (ORDER BY salary) FROM emp", "id salary");
        check("SELECT DISTINCT ON (id) salary FROM emp", "id salary");
        check("SELECT id OPERATOR(pg_catalog.+) salary FROM emp", "id salary");
        check("SELECT id::name FROM emp", "id");
        check("SELECT CASE WHEN id = 1 THEN 1 END salary FROM emp", "id");
        check("SELECT id FROM emp ORDER BY salary", "id salary");
    }

    #[test]
    fn writes() {
        check("INSERT INTO emp (id, salary) VALUES (1, 2)", "");
        check("INSERT INTO emp SELECT id, 'x', salary FROM oth RETURNING id", "id");
        check("INSERT INTO emp (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET name = excluded.name, salary = 5", "id name");
        check("INSERT INTO emp (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET name = 'a' WHERE emp.salary > 0", "id salary");
        check("INSERT INTO emp (id) VALUES (1) ON CONFLICT DO NOTHING RETURNING *", "*");
        check("UPDATE emp SET salary = 5", "");
        check("UPDATE emp SET salary = salary + 1", "salary");
        check("UPDATE emp SET (name, salary) = ('a', 5) WHERE id = 1", "id");
        check("UPDATE emp SET salary = o.salary FROM oth o WHERE o.id = emp.id", "id");
        check("UPDATE emp SET name = (SELECT max(salary) FROM oth) WHERE id = 1", "id");
        check("UPDATE emp SET name = 'x' RETURNING old.salary", "salary");
        check("UPDATE emp SET name = 'x' RETURNING to_jsonb(emp)", "*");
        check("DELETE FROM emp e USING oth o WHERE o.salary = e.id", "id");
        check("WITH d AS (DELETE FROM emp WHERE id = 1 RETURNING salary) SELECT * FROM d", "id salary");
        check("CREATE TABLE z AS SELECT id FROM emp", "id");
        check("EXPLAIN UPDATE emp SET name = 'x' WHERE salary = 1", "salary");
    }
}
