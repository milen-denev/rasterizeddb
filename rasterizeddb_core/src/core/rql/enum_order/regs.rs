//! What a stored `regclass`, or another such type, is read as in a statement,
//! for `reg_columns`: the column holds the oid, and its value is a name
//! wherever a text is made of it.

use std::ops::Range;
use std::rc::Rc;

use super::*;
use crate::core::rql::wire_types::{is_stored, reg_of};

/// Where the rows of a query go.
#[derive(Clone, Default)]
pub(super) enum Out {
    /// To what is around it, as the oids they are.
    #[default]
    Inner,
    /// To a client, who is shown the names.
    Shown,
    /// Into a table made of them.
    Numbers,
    /// To the query around it, as a relation of its `FROM` or its `WITH`.
    Relation,
    /// Into columns of these types.
    Into(Rc<Vec<Option<usize>>>),
}

/// The columns a `*` at the tokens `span` stands for: the place of each in the
/// list, or what is written for a relation whose columns are not known.
#[derive(Debug, Clone)]
pub(super) struct Star {
    span: (usize, usize),
    /// `None` where it cannot be written out.
    pieces: Option<Vec<Result<usize, String>>>,
}

/// How a query that shows a set operation's columns ends.
pub(crate) const AROUND: &str = ") AS reg_parts";

/// The refusal of a `*` that puts out fewer columns than its tables have.
pub(crate) const JOINED: &str = "a * over a join with USING or NATURAL of a table with a column of regclass or another such type is not supported: name the columns";

/// The functions that make a text or a document of any value.
const SHOWS: &[&str] = &[
    "concat", "concat_ws", "format", "to_json", "to_jsonb", "json_build_object", "jsonb_build_object", "json_build_array", "jsonb_build_array",
    "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg", "array_agg", "quote_literal", "quote_nullable",
];

/// `sql` with the stored values that are shown or read as a text as their
/// names, and what is assigned to such a column as its oid. `shown`: the
/// rows go to a client. `Err(None)`: a statement this does not read.
pub(crate) fn with_names(sql: &str, table: &dyn Fn(&str) -> Option<Columns>, shown: bool) -> Result<Option<String>, Option<Refusal>> {
    let Some(mut pass) = Pass::new(sql, &[], table) else { return Err(None) };
    pass.domains = true;
    pass.wire = true;
    pass.regs = true;
    let Some((lo, hi)) = pass.body() else { return Err(None) };
    let lo = if pass.is(0, "create") { 0 } else { lo };
    pass.out = if shown { Out::Shown } else { Out::Inner };
    match pass.statement(lo, hi, &Scope { rels: &[], outer: None, ctes: &[] }) {
        Ok(_) if pass.edits.is_empty() => Ok(None),
        Ok(_) => {
            let edits = std::mem::take(&mut pass.edits);
            Ok(Some(apply(sql, 0..sql.len(), edits)))
        }
        Err(Stop::Unread) => Err(None),
        Err(Stop::Refused(refusal)) => Err(Some(refusal)),
    }
}

fn refuse<T>(code: &'static str, message: String) -> Read<T> {
    Err(Stop::Refused(refusal(code, message)))
}

fn stored(prim: &Prim) -> bool {
    prim.ty.is_some_and(is_stored)
}

/// Whether `prim` is a constant in quotes of no type yet.
fn untyped(prim: &Prim) -> bool {
    matches!(prim.kind, Kind::Literal(_)) && prim.ty == Some(wire_types::UNKNOWN)
}

fn shown_type(ty: Option<usize>) -> String {
    ty.and_then(wire_types::shown).unwrap_or_else(|| "unknown".to_string())
}

impl Pass<'_> {
    /// The stored value in `span` as its name.
    fn name_of(&mut self, span: &Range<usize>, ty: usize) {
        let Some(name) = reg_of(ty) else { return };
        self.edits.push(Edit::Before(span.start, format!("__{name}_name(")));
        self.edits.push(Edit::After(span.end, ")".to_string()));
    }

    fn as_name(&mut self, prim: &mut Prim) {
        if let Some(ty) = prim.ty.filter(|ty| is_stored(*ty)) {
            self.name_of(&prim.span.clone(), ty);
            prim.ty = None;
        }
    }

    /// The constant `prim`, of no type yet, as the oid of what it names.
    fn as_oid(&mut self, prim: &Prim, ty: usize) {
        let Some(name) = reg_of(ty) else { return };
        self.edits.push(match &prim.kind {
            // (It names nothing.)
            Kind::Literal(text) if text.trim() == "-" => Edit::Replace(prim.span.clone(), "0".to_string()),
            _ => Edit::After(prim.span.end, format!("::{name}::oid")),
        });
    }

    /// Whether the value in `span` is written as a cast to one of the types,
    /// or a call that gives one.
    fn is_a_cast(&self, span: &Range<usize>) -> bool {
        let text = self.sql.get(span.clone()).unwrap_or_default().trim().to_ascii_lowercase();
        text.starts_with("to_reg")
            || text.rsplit_once("::").is_some_and(|(_, ty)| ty.trim_start().starts_with("reg") && !ty.contains([')', ' ']))
            || (text.starts_with("cast") && text.rsplit_once(" as ").is_some_and(|(_, ty)| ty.trim_start().starts_with("reg")))
    }

    /// A stored value under a cast to `ty`.
    pub(super) fn reg_cast(&mut self, prim: &mut Prim, ty: Option<usize>) -> Read<()> {
        let (Some(from), Some(to)) = (prim.ty.filter(|ty| is_stored(*ty)), ty) else { return Ok(()) };
        if wire_types::of_text(to) {
            self.as_name(prim);
        } else if reg_of(to).is_none() && !wire_types::is_number_of_an_oid(to) {
            return refuse("42846", format!("cannot cast type {} to {}", shown_type(Some(from)), shown_type(ty)));
        }
        Ok(())
    }

    /// The arguments of a call of `name`, whose name is at `start` and whose
    /// parenthesis closes at `close`.
    pub(super) fn reg_call(&mut self, name: &str, start: usize, close: usize, arguments: &mut [Vec<Item>]) -> Read<()> {
        if !arguments.iter().any(|a| single(a).is_some_and(stored)) {
            return Ok(());
        }
        let mut each: Vec<&mut Prim> = arguments
            .iter_mut()
            .filter_map(|a| match a.as_mut_slice() {
                [Item::Prim(p)] => Some(p),
                _ => None,
            })
            .collect();
        if matches!(name, "coalesce" | "greatest" | "least") {
            self.one_kind(&mut each);
            return Ok(());
        }
        if SHOWS.contains(&name) || (name == "row" && !self.is_compared(start, close)) {
            for prim in each {
                self.as_name(prim);
            }
            return Ok(());
        }
        let of = each.iter().find_map(|p| p.ty.filter(|ty| is_stored(*ty)));
        if let Some(ty) = of
            && name != "row"
            && name != "nullif"
            && !crate::core::rql::catalog_model::takes_an_oid(name, wire_types::number_of(ty))
        {
            let types: Vec<String> = arguments.iter().map(|a| shown_type(single(a).and_then(|p| p.ty))).collect();
            return refuse("42883", format!("function {name}({}) does not exist", types.join(", ")));
        }
        Ok(())
    }

    /// Whether what stands at the tokens `start..=close` is compared, or
    /// searched by `ANY`.
    fn is_compared(&self, start: usize, close: usize) -> bool {
        let sign = |i: usize| ['=', '<', '>', '@', '&'].iter().any(|c| self.punct(i, *c));
        let before = start.checked_sub(1);
        before.is_some_and(|b| sign(b) || self.is(b, "in"))
            || sign(close + 1)
            || self.is(close + 1, "in")
            || before.is_some_and(|b| self.punct(b, '(') && b > 0 && ["any", "all", "some"].iter().any(|w| self.is(b - 1, w)))
    }

    /// The elements of the `ARRAY[…]` at the tokens `start..=close`.
    pub(super) fn reg_elements(&mut self, start: usize, close: usize, items: &mut [Item]) {
        let has = items.iter().any(|item| matches!(item, Item::Prim(p) if stored(p)));
        if !has || self.is_compared(start, close) {
            return;
        }
        for item in items {
            if let Item::Prim(p) = item {
                self.as_name(p);
            }
        }
    }

    /// The only column of the query in `ARRAY(…)`, or in a text's place.
    pub(super) fn reg_gathered(&mut self, start: usize, close: usize, only: &mut Output) -> Read<()> {
        let Some(ty) = only.ty.filter(|ty| is_stored(*ty)) else { return Ok(()) };
        if self.is_compared(start, close) {
            return Ok(());
        }
        let Source::Expr(a, b) = only.source else {
            return refuse("0A000", format!("ARRAY of this query's {} is not supported: cast it to text in each part", shown_type(Some(ty))));
        };
        self.name_of(&self.bytes(a, b), ty);
        only.ty = None;
        Ok(())
    }

    /// The results of a `CASE`, or the arguments of a `coalesce`: with a
    /// stored value among them, a constant is what it names.
    fn one_kind(&mut self, each: &mut [&mut Prim]) {
        let Some(ty) = each.iter().find_map(|p| p.ty.filter(|ty| is_stored(*ty))) else { return };
        for prim in each {
            if untyped(prim) {
                self.as_oid(prim, ty);
                prim.ty = Some(ty);
            }
        }
    }

    pub(super) fn reg_results(&mut self, items: &mut [Item]) {
        let word = |item: Option<&Item>| matches!(item, None | Some(Item::Word(_)));
        let at: Vec<usize> = (1..items.len())
            .filter(|&k| matches!(&items[k - 1], Item::Word(w) if w == "then" || w == "else") && word(items.get(k + 1)))
            .collect();
        let mut each: Vec<&mut Prim> = items
            .iter_mut()
            .enumerate()
            .filter(|(k, _)| at.contains(k))
            .filter_map(|(_, item)| match item {
                Item::Prim(p) => Some(p),
                _ => None,
            })
            .collect();
        self.one_kind(&mut each);
    }

    /// The operators among `items` that read a stored value as a text, or
    /// that PostgreSQL does not have.
    pub(super) fn reg_operators(&mut self, items: &mut [Item]) -> Read<()> {
        let is = |items: &[Item], k: usize| matches!(items.get(k), Some(Item::Prim(p)) if stored(p));
        let ty = |items: &[Item], k: usize| match items.get(k) {
            Some(Item::Prim(p)) => shown_type(p.ty),
            _ => "unknown".to_string(),
        };
        for k in 1..items.len() {
            match &items[k] {
                Item::Op(op) => {
                    if !is(items, k - 1) && !is(items, k + 1) {
                        continue;
                    }
                    match op.as_str() {
                        "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=" => {}
                        "||" => {
                            for at in [k - 1, k + 1] {
                                if let Some(Item::Prim(p)) = items.get_mut(at) {
                                    self.as_name(p);
                                }
                            }
                        }
                        op => {
                            let message = format!("operator does not exist: {} {op} {}", ty(items, k - 1), ty(items, k + 1));
                            return refuse("42883", message);
                        }
                    }
                }
                Item::Word(w) if matches!(w.as_str(), "like" | "ilike" | "similar") => {
                    let negated = usize::from(matches!(&items[k - 1], Item::Word(n) if n == "not"));
                    if let Some(at) = k.checked_sub(1 + negated).filter(|at| is(items, *at)) {
                        let op = if w == "ilike" { "~~*" } else { "~~" };
                        return refuse("42883", format!("operator does not exist: {} {}{op} unknown", ty(items, at), if negated > 0 { "!" } else { "" }));
                    }
                }
                Item::Word(w) if w == "in" => {
                    let negated = usize::from(matches!(&items[k - 1], Item::Word(n) if n == "not"));
                    let Some(Item::Prim(value)) = k.checked_sub(1 + negated).and_then(|at| items.get(at)) else { continue };
                    let (Some(ty), Some(Item::Prim(list))) = (value.ty.filter(|ty| is_stored(*ty)), items.get(k + 1)) else { continue };
                    // (`IN ('a')` is `= 'a'`, which reads an `oid`.)
                    let names: Vec<Prim> = list.row.iter().filter(|p| untyped(p)).cloned().collect();
                    for prim in &names {
                        self.as_oid(prim, ty);
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// `prim`, assigned to a column of the type `target`.
    fn assigned(&mut self, target: Option<usize>, prim: &Prim) {
        let Some(target) = target else { return };
        let end = prim.span.end;
        let cast = || prim.ty.is_some_and(|ty| reg_of(ty).is_some()) && self.is_a_cast(&prim.span);
        if is_stored(target) {
            if untyped(prim) {
                self.as_oid(prim, target);
            } else if cast() {
                self.edits.push(Edit::After(end, "::oid".to_string()));
            }
        } else if wire_types::of_text(target) {
            if stored(prim) {
                self.as_name(&mut prim.clone());
            } else if cast() {
                self.edits.push(Edit::After(end, "::text".to_string()));
            }
        } else if wire_types::is_number_of_an_oid(target) && cast() {
            self.edits.push(Edit::After(end, "::oid".to_string()));
        }
    }

    /// The types of the columns `names` of a table that has `columns`.
    fn types_of(columns: Option<&Columns>, names: &[String]) -> Vec<Option<usize>> {
        let of = |name: &String| columns?.iter().find(|(column, _)| column == name)?.1;
        names.iter().map(of).collect()
    }

    /// The list `(a, b)` at `i` of an `INSERT` into a table of `columns`:
    /// the types of what is given.
    pub(super) fn reg_given(&self, i: usize, hi: usize, columns: Option<&Columns>) -> Out {
        let types = match self.punct(i, '(') && !self.is_query(i, hi) {
            true => Self::types_of(columns, &self.name_list(i)),
            false => columns.map(|columns| columns.iter().map(|(_, ty)| *ty).collect()).unwrap_or_default(),
        };
        Out::Into(Rc::new(types))
    }

    /// One row, `lo..hi`, of values for columns of `types`.
    pub(super) fn reg_row(&mut self, lo: usize, hi: usize, types: &[Option<usize>], scope: &Scope<'_>) -> Read<()> {
        let items = self.items(lo, hi, scope)?;
        let values = match single(&items) {
            Some(one) => vec![one.clone()],
            None => values_of(&items),
        };
        for (ty, value) in types.iter().zip(&values) {
            self.assigned(*ty, value);
        }
        self.finish(items);
        Ok(())
    }

    /// The assignments `lo..hi` of a `SET` to a table of `columns`.
    pub(super) fn reg_set(&mut self, lo: usize, hi: usize, columns: Option<&Columns>, scope: &Scope<'_>) -> Read<()> {
        for (a, b) in self.commas(lo, hi) {
            let list = self.punct(a, '(');
            let names = if list { self.name_list(a) } else { self.ident(a).into_iter().collect() };
            let mut i = self.after(a);
            if a >= b || names.is_empty() || !self.punct(i, '=') {
                self.expressions(a, b, scope)?;
                continue;
            }
            let types = Self::types_of(columns, &names);
            i += 1;
            if !list {
                self.reg_row(i, b, &types, scope)?;
                continue;
            }
            if self.is(i, "row") {
                i += 1;
            }
            if !self.punct(i, '(') || self.close[i] + 1 != b {
                self.expressions(i, b, scope)?;
            } else if self.is_query(i + 1, b - 1) {
                self.out = Out::Into(Rc::new(types));
                self.statement(i + 1, b - 1, scope)?;
            } else {
                self.reg_row(i + 1, b - 1, &types, scope)?;
            }
        }
        Ok(())
    }

    /// The branches `lo..hi` of a `MERGE` into a table of `columns`, with
    /// what they are joined on.
    pub(super) fn reg_merge(&mut self, lo: usize, hi: usize, columns: Option<&Columns>, scope: &Scope<'_>) -> Read<()> {
        let (mut from, mut i) = (lo, lo);
        while i < hi {
            if self.is(i, "set") && i > lo && self.is(i - 1, "update") {
                self.expressions(from, i - 1, scope)?;
                let (mut end, mut cases) = (i + 1, 0usize);
                while end < hi && !(cases == 0 && self.is(end, "when")) {
                    cases += usize::from(self.is(end, "case"));
                    cases = cases.saturating_sub(usize::from(self.is(end, "end")));
                    end = self.after(end);
                }
                self.reg_set(i + 1, end, columns, scope)?;
                (from, i) = (end, end);
            } else if self.is(i, "insert") {
                self.expressions(from, i, scope)?;
                let Out::Into(types) = self.reg_given(i + 1, hi, columns) else { return Err(Stop::Unread) };
                let values = self.find(i + 1, hi, "values", None).ok_or(Stop::Unread)? + 1;
                if !self.punct(values, '(') {
                    return Err(Stop::Unread);
                }
                self.reg_row(values + 1, self.close[values], &types, scope)?;
                i = self.close[values] + 1;
                from = i;
            } else {
                i = self.after(i);
            }
        }
        self.expressions(from, hi, scope)
    }

    /// Where the columns of the `*` at `span` are written. `rel`: of one
    /// relation, else of all of `rels`; `first` is the place of the first.
    pub(super) fn reg_star(span: (usize, usize), rels: &[Rel], rel: Option<&Rel>, first: usize) -> Star {
        let mut at = first;
        let mut pieces = Some(Vec::new());
        for rel in rel.map_or(rels, std::slice::from_ref) {
            match (&rel.columns, &rel.name) {
                (Some(columns), _) => {
                    if let Some(pieces) = &mut pieces {
                        pieces.extend((at..at + columns.len()).map(Ok));
                    }
                    at += columns.len();
                }
                (None, Some(name)) => {
                    if let Some(pieces) = &mut pieces {
                        pieces.push(Err(format!("{}.*", quote_ident(name))));
                    }
                }
                (None, None) => pieces = None,
            }
        }
        Star { span, pieces }
    }

    /// The items `outputs` of a list, whose query is sorted at `order..hi`.
    pub(super) fn reg_outputs(&mut self, list: (usize, usize), order: usize, hi: usize, outputs: &mut Outputs, out: &Out) -> Read<()> {
        match out {
            Out::Inner => Ok(()),
            Out::Relation => {
                // A key of its groups, or of a `DISTINCT`, is written as the item is.
                let grouped = self.find(list.1, order, "group", Some("by")).is_some();
                let keyed = self.punct(list.0 - 1, ')') || (self.is(list.0 - 1, "distinct") && order < hi);
                if !grouped && !keyed {
                    for output in &mut outputs.list {
                        self.reg_carried(output);
                    }
                }
                Ok(())
            }
            Out::Into(types) => {
                for (k, ty) in types.iter().enumerate() {
                    let Some(output) = outputs.list.get(k) else { break };
                    let Source::Expr(a, b) = output.source else {
                        if output.ty.is_some_and(is_stored) && ty.is_some_and(wire_types::of_text) {
                            let message = "a * that puts a column of regclass or another such type into a text column is not supported: name the columns";
                            return refuse("0A000", message.to_string());
                        }
                        continue;
                    };
                    let span = self.bytes(a, b);
                    let text = &self.sql[span.clone()];
                    let mut prim = Prim::other(span);
                    prim.ty = output.ty;
                    if output.ty == Some(wire_types::UNKNOWN) && text.starts_with('\'') && text.ends_with('\'') {
                        prim.kind = Kind::Literal(text[1..text.len() - 1].replace("''", "'"));
                    }
                    self.assigned(*ty, &prim);
                }
                Ok(())
            }
            Out::Numbers => {
                for k in 0..outputs.list.len() {
                    self.reg_number(&outputs.list[k]);
                }
                // Its groups are by the oids then, too.
                if let Some(group) = self.find(list.1, order, "group", Some("by")) {
                    let end = self.first_of(group + 2, order, &[("having", None), ("window", None)]);
                    for (a, b) in self.commas(group + 2, end) {
                        let key = self.bytes(a, b);
                        if self.is_a_cast(&key) {
                            self.edits.push(Edit::After(key.end, "::oid".to_string()));
                        }
                    }
                }
                Ok(())
            }
            Out::Shown => self.reg_shown(list, order, hi, outputs),
        }
    }

    /// An item cast to one of the types, as the oid it is.
    fn reg_number(&mut self, output: &Output) {
        let Source::Expr(a, b) = output.source else { return };
        let span = self.bytes(a, b);
        if output.ty.is_some_and(|ty| reg_of(ty).is_some() && !is_stored(ty)) && self.is_a_cast(&span) {
            let name = self.reg_label(output, &span);
            self.edits.push(Edit::After(span.end, format!("::oid{name}")));
        }
    }

    /// An item cast to one of the types, as the oid the query around it
    /// compares, sorts by and shows the name of.
    fn reg_carried(&mut self, output: &mut Output) {
        let Source::Expr(a, b) = output.source else { return };
        let Some(ty) = output.ty.filter(|ty| reg_of(*ty).is_some() && !is_stored(*ty)) else { return };
        // (`catalog_views` reads the others of a statement on the catalogue.)
        let left = reg_of(ty) != Some("regtype") && crate::core::rql::catalog_views::may_name_a_view(self.sql);
        if !left && self.is_a_cast(&self.bytes(a, b)) {
            self.reg_number(output);
            output.ty = wire_types::as_stored(ty);
        }
    }

    /// The name an item keeps when it is written another way.
    fn reg_label(&self, output: &Output, span: &Range<usize>) -> String {
        if output.aliased {
            return String::new();
        }
        let name = output.name.clone().unwrap_or_else(|| crate::core::rql::distinct_on::figure_name(&self.sql[span.clone()]));
        format!(" AS {}", quote_ident(&name))
    }

    fn reg_shown(&mut self, list: (usize, usize), order: usize, hi: usize, outputs: &mut Outputs) -> Read<()> {
        if !outputs.list.iter().any(|o| o.ty.is_some_and(is_stored)) {
            return Ok(());
        }
        let mut sorted = Vec::new();
        if order < hi && self.is(order, "order") {
            for (a, b) in self.commas(order + 2, self.order_end(order, hi)) {
                let stop = self.sort_tail(a, b);
                sorted.extend((a < stop).then(|| self.output_named(a, stop, outputs)).flatten());
            }
        }
        // Sorted by it, it is cast to its own type: `reg_casts` shows the
        // name of that and sorts by the oid.
        let written = |k: usize, text: &str, plain: bool, ty: usize| {
            let name = reg_of(ty).unwrap_or("regclass");
            match (sorted.contains(&k), plain) {
                (true, true) => format!("{text}::{name}"),
                (true, false) => format!("({text})::{name}"),
                _ => format!("__{name}_name({text})"),
            }
        };
        for star in std::mem::take(&mut outputs.stars) {
            let Some(pieces) = &star.pieces else {
                return refuse("0A000", "a * over this FROM list with a column of regclass or another such type is not supported: name the columns".to_string());
            };
            if !pieces.iter().any(|p| matches!(p, Ok(k) if outputs.list[*k].ty.is_some_and(is_stored))) {
                continue;
            }
            let until = if order < hi { order } else { hi };
            if (list.1..until).any(|i| self.is(i, "using") || self.is(i, "natural")) {
                return refuse("0A000", JOINED.to_string());
            }
            let mut items = Vec::with_capacity(pieces.len());
            for piece in pieces {
                items.push(match piece {
                    Err(all) => all.clone(),
                    Ok(k) => {
                        let output = &outputs.list[*k];
                        let Source::Column(text) = &output.source else { return Err(Stop::Unread) };
                        match output.ty.filter(|ty| is_stored(*ty)) {
                            Some(ty) => format!("{} AS {}", written(*k, text, true, ty), quote_ident(output.name.as_deref().unwrap_or_default())),
                            None => text.clone(),
                        }
                    }
                });
            }
            self.edits.push(Edit::Replace(self.bytes(star.span.0, star.span.1), items.join(", ")));
        }
        let mut edits = Vec::new();
        for (k, output) in outputs.list.iter().enumerate() {
            let (Some(ty), Source::Expr(a, b)) = (output.ty.filter(|ty| is_stored(*ty)), &output.source) else { continue };
            let span = self.bytes(*a, *b);
            let plain = self.sql[span.clone()].bytes().all(|b| crate::core::sql_scan::is_identifier_byte(b) || matches!(b, b'.' | b'"'));
            let text = written(k, "\u{0}", plain, ty);
            let (before, after) = text.split_once('\u{0}').unwrap_or_default();
            let label = self.reg_label(output, &span);
            edits.push(Edit::Before(span.start, before.to_string()));
            edits.push(Edit::After(span.end, format!("{after}{label}")));
        }
        self.edits.extend(edits);
        Ok(())
    }

    /// `TABLE t`, its name's tokens at `lo..hi`, as the query it is.
    pub(super) fn reg_table(&mut self, lo: usize, order: usize, hi: usize, rel: &Rel, outputs: &mut Outputs, out: &Out) -> Read<()> {
        if !matches!(out, Out::Shown) || !outputs.list.iter().any(|o| o.ty.is_some_and(is_stored)) {
            return Ok(());
        }
        outputs.stars = vec![Self::reg_star((lo, lo + 1), std::slice::from_ref(rel), None, 0)];
        self.reg_shown((lo, lo + 1), order, hi, outputs)?;
        // (The list is written in the place of the word `TABLE`.)
        if let Some(Edit::Replace(_, list)) = self.edits.last_mut() {
            *list = format!("SELECT {list} FROM");
        }
        Ok(())
    }

    /// The columns of a set operation with a stored value in one of its
    /// parts: the others' as oids too. `branches` are the parts' outputs.
    pub(super) fn reg_branches(&mut self, branches: &[Vec<Output>], outputs: &mut Outputs, out: &Out) {
        for (k, output) in outputs.list.iter_mut().enumerate() {
            let column = || branches.iter().filter_map(|b| b.get(k));
            let Some(ty) = column().find_map(|o| o.ty.filter(|ty| is_stored(*ty))) else { continue };
            for (n, other) in branches.iter().enumerate() {
                let Some(other) = other.get(k) else { continue };
                let Source::Expr(a, b) = other.source else { continue };
                let span = self.bytes(a, b);
                let text = &self.sql[span.clone()];
                let label = if n == 0 { self.reg_label(other, &span) } else { String::new() };
                if other.ty == Some(wire_types::UNKNOWN) && text.starts_with('\'') && !matches!(out, Out::Into(_)) {
                    let name = reg_of(ty).unwrap_or("regclass");
                    self.edits.push(Edit::After(span.end, format!("::{name}::oid{label}")));
                } else if matches!(out, Out::Inner | Out::Shown | Out::Relation)
                    && other.ty.is_some_and(|ty| reg_of(ty).is_some() && !is_stored(ty))
                    && self.is_a_cast(&span)
                {
                    self.edits.push(Edit::After(span.end, format!("::oid{label}")));
                }
            }
            output.ty = wire_types::common(column().map(|o| o.ty));
        }
    }

    /// A set operation `lo..tail`, sorted at `tail..hi`, around which its
    /// stored values are shown.
    pub(super) fn reg_around(&mut self, lo: usize, tail: usize, hi: usize, outputs: &Outputs) -> Read<()> {
        if !outputs.list.iter().any(|o| o.ty.is_some_and(is_stored)) {
            return Ok(());
        }
        let names: Vec<&str> = outputs.list.iter().filter_map(|o| o.name.as_deref()).collect();
        let repeated = names.iter().enumerate().any(|(k, name)| names[..k].contains(name));
        if outputs.partial || repeated || names.len() != outputs.list.len() {
            let message = "a set operation over a column of regclass or another such type needs its columns named, each once";
            return refuse("0A000", message.to_string());
        }
        let sorts = tail < hi && self.is(tail, "order");
        let items: Vec<String> = outputs
            .list
            .iter()
            .zip(&names)
            .map(|(output, name)| {
                let quoted = quote_ident(name);
                match output.ty.filter(|ty| is_stored(*ty)).and_then(reg_of) {
                    Some(ty) if sorts => format!("{quoted}::{ty} AS {quoted}"),
                    Some(ty) => format!("__{ty}_name({quoted}) AS {quoted}"),
                    None => quoted,
                }
            })
            .collect();
        let span = self.bytes(lo, tail);
        self.edits.push(Edit::Before(span.start, format!("SELECT {} FROM (", items.join(", "))));
        self.edits.push(Edit::After(span.end, AROUND.to_string()));
        Ok(())
    }

    /// The word `name`, which may be a whole row: refused when that has a
    /// stored value, which would be shown as its oid.
    pub(super) fn reg_row_named(&self, scope: &Scope<'_>, name: &str) -> Read<()> {
        let mut at = Some(scope);
        while let Some(here) = at {
            if here.rels.iter().any(|r| r.columns.as_ref().is_some_and(|columns| columns.iter().any(|(c, _)| c == name))) {
                return Ok(());
            }
            if let Some(rel) = here.rels.iter().find(|r| r.name.as_deref() == Some(name)) {
                let has = rel.columns.as_ref().and_then(|columns| columns.iter().find(|(_, ty)| ty.is_some_and(is_stored)));
                return match has {
                    Some((column, ty)) => refuse(
                        "0A000",
                        format!("the whole row \"{name}\" is not supported here, for its column \"{column}\" of {}: name its columns", shown_type(*ty)),
                    ),
                    None => Ok(()),
                };
            }
            at = here.outer;
        }
        Ok(())
    }
}
