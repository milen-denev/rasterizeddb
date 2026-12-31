//! `INNER`, `LEFT`, `RIGHT`, `FULL` and `CROSS` join planning and execution.
//!
//! Joins get their own path end to end, because the single-table plan is built
//! from one schema and one `RowFetch`, and a join needs one of each per
//! relation. Splitting them keeps the single-table path — which is every hot
//! query — untouched.
//!
//! The strategy is a hash join over materialised rows: each relation is scanned
//! once, with whatever part of the `WHERE` clause belongs to it pushed down, and
//! the results are combined by hashing the right-hand side on its join key. The
//! per-relation scan is the ordinary scan, so filter pruning and predicate
//! evaluation still apply exactly as they do without a join.
//!
//! # What is deliberately refused
//!
//! A `WHERE` conjunct that references two relations at once is rejected rather
//! than evaluated after the join. Accepting it would mean re-implementing the
//! predicate evaluator over combined rows, and quietly evaluating it *before*
//! the join — which is what a naive push-down would do — changes the answer.

use smallvec::SmallVec;

use crate::core::cancel::{A_ROW, must_turn, turn};
use crate::core::db_type::DbType;
use crate::core::row::row::{Column, ColumnFetchingData, Row, RowFetch};
use crate::core::row::schema::{SchemaCalculator, SchemaField};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    /// `FROM a, b` and `a CROSS JOIN b`: every left row paired with every right
    /// row. It has no join key, so it is the one kind `combine` handles without
    /// building a hash index.
    Cross,
    /// `RIGHT [OUTER] JOIN`: every row of the joined relation survives; the
    /// relations before it are NULL where it matched nothing.
    Right,
    /// `FULL [OUTER] JOIN`: both sides survive, each NULL-padded where it
    /// matched nothing.
    Full,
}

impl JoinKind {
    /// True when the relations joined *before* this one may come out absent.
    fn nulls_earlier(self) -> bool {
        matches!(self, JoinKind::Right | JoinKind::Full)
    }

    /// True when the relation this join attaches may come out absent.
    fn nulls_this(self) -> bool {
        matches!(self, JoinKind::Left | JoinKind::Full)
    }
}

/// Whether relation `rel` may contribute no row to a joined tuple: it is the
/// null-supplying side of an outer join. A `RIGHT` or `FULL` join makes every
/// relation before it nullable, not just the one it names, because the join
/// runs left-deep over everything combined so far.
fn may_be_unmatched(kinds: &[Option<JoinKind>], rel: usize) -> bool {
    kinds.get(rel).copied().flatten().is_some_and(JoinKind::nulls_this)
        || kinds
            .iter()
            .skip(rel + 1)
            .flatten()
            .any(|kind| kind.nulls_earlier())
}

/// The `ON` terms of a `RIGHT` or `FULL` join that read only the joined
/// relation, evaluated against each of its rows before hashing.
///
/// Not a scan predicate, as they are for `INNER` and `LEFT`: there a row the
/// term rejects simply cannot match, which filtering the scan reproduces. Here
/// the joined relation is the *preserved* side, so a rejected row must still
/// come out — NULL-padded — and filtering the scan would delete it.
#[derive(Debug, Clone)]
pub struct MatchCondition {
    pub cond: crate::core::rql::expr::Cond,
    /// The relation's own schema, which the scanned rows are laid out to.
    pub schema: Vec<SchemaField>,
}

/// One relation in the `FROM` clause, after the first.
#[derive(Debug, Clone)]
pub struct JoinedRelation {
    pub kind: JoinKind,
    /// Index into [`JoinPlan::relations`] of the side this one is joined to.
    pub left_rel: usize,
    /// The equality pairs making up the join key, as canonical column names —
    /// `(column on the left relation, column on this one)`.
    ///
    /// A `Vec` rather than one pair because a composite key is ordinary SQL:
    /// every junction table is joined on both of its columns. Matching on one
    /// and filtering on the other is not the same join — it would fan out on the
    /// first column and then discard, which gives the right rows only when the
    /// first column is already unique.
    pub keys: Vec<(String, String)>,
}

/// A relation participating in the join, with the name it is addressed by.
#[derive(Debug, Clone)]
pub struct Relation {
    pub table: String,
    /// The alias, if one was given; otherwise the table name.
    pub label: String,
    /// How this relation attaches to the ones before it. `None` for the first.
    pub join: Option<JoinedRelation>,
    /// The part of the `WHERE` clause that references only this relation,
    /// already desugared. Empty when there is none.
    pub predicate: String,
    /// Columns this relation must fetch: join keys, selected columns and any
    /// sort key.
    pub fetch_columns: Vec<SchemaField>,
    /// Keep only the combined rows where this relation found **no** match —
    /// the anti-join `LEFT JOIN r ON … WHERE r.key IS NULL`.
    ///
    /// Applied after the join, never as a scan predicate. Pushed down it would
    /// filter the right side to rows whose key is null (none), leaving the
    /// index empty so *every* left row survives as unmatched — which is how
    /// this returned all rows instead of the unmatched ones.
    pub require_unmatched: bool,
    /// `ON` terms deciding which of this relation's rows may match, for a
    /// `RIGHT`/`FULL` join. See [`MatchCondition`].
    pub match_condition: Option<MatchCondition>,
    /// `ON` terms that read only the relations joined *before* this one —
    /// `LEFT JOIN b ON b.k = a.k AND a.active` — evaluated against each tuple
    /// so far: a tuple they reject matches nothing here. For an INNER join
    /// that drops it, as a `WHERE` would; for LEFT and FULL it survives
    /// NULL-padded, and for RIGHT and FULL the rows it would have matched come
    /// out unmatched — PostgreSQL's meaning in every case.
    pub left_condition: Option<PostJoinFilter>,
    /// `ON` terms over this relation and those joined before it that no key
    /// or single-relation filter carries — `ON a.x = b.x OR a.y = b.z`, `ON
    /// a.id = b.id AND a.n < b.m` — evaluated on each candidate pair as it is
    /// made (`combine`'s pairing step). A pair it rejects is no match, so an
    /// outer join's preserved row whose every pair it rejects still comes
    /// out, NULL-padded: what PostgreSQL's join filter does. A filter after
    /// the join would drop that row instead, which is why these were refused.
    pub pair_condition: Option<PostJoinFilter>,
}

/// A predicate evaluated over combined rows, after the join.
///
/// The combined tuple is flattened into one synthetic row whose schema holds
/// every fetched column of every relation, named `<label>__<column>` so two
/// relations with a column of the same name stay distinct. The ordinary
/// per-row evaluator then runs against it, so cross-relation predicates mean
/// exactly what they mean in a single-table `WHERE`.
#[derive(Debug, Clone)]
pub struct PostJoinFilter {
    /// The synthetic schema, in write order.
    pub schema: Vec<SchemaField>,
    /// The predicate, rewritten against `schema`.
    pub where_clause: String,
    /// `columns[relation][i]` is the synthetic write order of that relation's
    /// `fetch_columns[i]`.
    pub columns: Vec<Vec<u64>>,
    /// Terms the predicate tokenizer cannot read — a comparison against `||`,
    /// `replace()` or a cast — evaluated by the expression evaluator instead.
    ///
    /// Kept apart rather than folded into `where_clause` because the two are
    /// evaluated by different machinery; both must hold for a row to survive.
    pub expr_terms: Vec<crate::core::rql::expr::Cond>,
}

/// One output column: which relation it comes from, and what it is called.
#[derive(Debug, Clone)]
pub struct JoinSelectItem {
    pub rel: usize,
    pub field: SchemaField,
    pub label: String,
    /// A nullary scalar function — `now()`, `gen_random_uuid()` — occupying this
    /// output position instead of a column. Evaluated per row, so a UUID
    /// differs in every one; `rel` and `field` are placeholders when set.
    pub scalar: Option<crate::core::rql::aggregate::ScalarFunc>,
    /// A constant occupying this output position: `SELECT a.id, 0, NULL FROM …`.
    /// Like `scalar`, it reads no column.
    pub literal: Option<Vec<u8>>,
    /// An expression over the *combined* row — `COALESCE(s.a, t.b) AS eff`.
    ///
    /// Evaluated per joined tuple, the way the post-join predicate is, because
    /// that is the first thing that has columns from both sides. `rel` is a
    /// placeholder when set, and `field.db_type` carries the type the row
    /// description advertises, so the value and its declared type come from one
    /// place — a description that disagrees with the payload corrupts the value
    /// rather than merely mislabelling it.
    pub expr: Option<crate::core::rql::expr::Expr>,
    /// This item is a select-list call whose expression has not been parsed
    /// yet — it cannot be, until the relations' fetch lists are settled.
    ///
    /// Marked rather than tracked by position: the aggregate stage rewrites
    /// `items`, so an index recorded before it runs no longer names the same
    /// item afterwards. Removing by a stale index deleted a real column and
    /// returned it as NULL.
    pub pending_expression: bool,
}

impl JoinSelectItem {
    /// Whether this item reads a relation's column, rather than computing its
    /// value. A computed item's `rel` and `field` are placeholders — relation
    /// 0, write order 0 — so anything that finds an item by relation and write
    /// order has to skip it, or it takes the computed value for that
    /// relation's first column.
    pub fn reads_column(&self) -> bool {
        self.expr.is_none()
            && self.literal.is_none()
            && self.scalar.is_none()
            && !self.pending_expression
    }
}

#[derive(Debug, Clone)]
pub struct JoinPlan {
    pub relations: Vec<Relation>,
    pub items: Vec<JoinSelectItem>,
    /// Sort keys as `(relation, column, descending)`, in the order written.
    /// Later keys only break the ties the earlier ones left.
    ///
    /// Empty when `order_exprs` is used instead.
    pub order_by: Vec<(usize, SchemaField, bool)>,
    /// `ORDER BY` evaluated over the combined row: `(expression, descending,
    /// nulls_first)`.
    ///
    /// Used when *any* term is more than a projected column — an expression
    /// like `COALESCE(s.a, t.b)`, or a key that is not in the SELECT list. When
    /// it is used it carries **every** term, including the plain columns:
    /// splitting an ORDER BY across two comparators is how the two come to
    /// disagree about NULL placement and produce wrong rows.
    pub order_exprs: Vec<(crate::core::rql::expr::Expr, bool, Option<bool>)>,
    /// How to build the combined row that `order_exprs` **and** any select-list
    /// expression are evaluated against. Present when either needs one.
    pub order_layout: Option<CombinedLayout>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    /// `WHERE` terms that reference more than one relation, evaluated after the
    /// join against the combined row.
    ///
    /// These cannot be pushed into a relation's own scan: that happens *before*
    /// the join, and a predicate spanning two relations has no meaning there —
    /// pushing it would change which rows pair up rather than which pairs
    /// survive.
    pub post_join: Option<PostJoinFilter>,
    /// `SELECT DISTINCT`: identical projected rows collapse to one.
    ///
    /// Applied to the *projected* columns, which is what the select list
    /// produces, and before `OFFSET`/`LIMIT` — SQL evaluates DISTINCT first, so
    /// a `LIMIT 10` over a distinct set means ten distinct rows rather than
    /// however many of the first ten happened to differ.
    pub distinct: bool,
    /// Set when the SELECT list aggregates over the joined rows.
    ///
    /// The join projects first, then this folds. Its `SelectItem`s address the
    /// projected rows positionally, because a joined row has no single schema
    /// for `write_order` to refer to — `items[i]` becomes `write_order == i`.
    /// When present, `order_by`, `limit` and `offset` belong to the fold and are
    /// left unset on the join itself.
    pub aggregate: Option<crate::core::rql::aggregate::AggregatePlan>,
}

impl JoinPlan {
    /// Whether each joined tuple is a row of the result, in no order.
    pub(crate) fn gives_its_tuples(&self) -> bool {
        self.aggregate.is_none() && self.limit.is_none() && self.offset.is_none() && !reorders(self)
    }

    /// Output column names and types, in select order.
    pub fn output_columns(&self) -> Vec<(String, DbType)> {
        if let Some(agg) = &self.aggregate {
            return agg
                .items
                .iter()
                .map(|i| (i.label().to_string(), i.result_type()))
                .collect();
        }
        self.items
            .iter()
            .map(|i| (i.label.clone(), i.field.db_type.clone()))
            .collect()
    }

    /// The scale each output column's `DECIMAL` bytes are stored at, slot for
    /// slot with [`JoinPlan::output_columns`] — what pgwire must render them at.
    ///
    /// A column read straight through a join is at its own declared scale, and
    /// so are `SUM`/`MIN`/`MAX` of one; `AVG` is at
    /// `AggFunc::decimal_output_scale`; anything computed is at the engine
    /// scale, as `expr::eval` produces it. Without this a join was rendered at
    /// the engine scale throughout, so a `NUMERIC(10,2)` holding 1.25 read
    /// back through any join as 0.000000125.
    /// The type of each output column, slot for slot: what the row
    /// description advertises (`JoinSelectItem::field`), or an aggregate's
    /// result type. A constant is flagged, as its type is the float it is
    /// carried as (`executor::query_output_types`).
    pub fn output_types(&self) -> Vec<(DbType, bool)> {
        if let Some(agg) = &self.aggregate {
            return agg
                .items
                .iter()
                .map(|item| (item.declared_type(), matches!(item, crate::core::rql::aggregate::SelectItem::Literal { .. })))
                .collect();
        }
        self.items
            .iter()
            .map(|i| {
                let ty = match &i.expr {
                    Some(expr) if crate::core::rql::expr::yields_timestamp(expr) => DbType::TIMESTAMP,
                    Some(expr) if crate::core::rql::expr::yields_json_text(expr) => DbType::JSONTEXT,
                    _ if i.reads_column() => i.field.declared_type(),
                    _ => i.field.db_type.clone(),
                };
                (ty, i.literal.is_some())
            })
            .collect()
    }

    pub fn output_scales(&self) -> Vec<u32> {
        use crate::core::rql::aggregate::SelectItem;
        let engine = crate::core::value_codec::DECIMAL_SCALE;
        if let Some(agg) = &self.aggregate {
            return agg
                .items
                .iter()
                .map(|item| match item {
                    SelectItem::Column { field, .. } => field.scale.unwrap_or(engine),
                    SelectItem::Aggregate {
                        func,
                        arg,
                        arg_expr: None,
                        ..
                    } if item.result_type() == DbType::DECIMAL => {
                        func.decimal_output_scale(arg.as_ref())
                    }
                    _ => engine,
                })
                .collect();
        }
        self.items
            .iter()
            .map(|i| {
                if let Some(expr) = i.expr.as_ref() {
                    // At the scale PostgreSQL displays it at, as a single
                    // table's select list sends it: `gross - qty * price` over
                    // NUMERIC(14,2) and NUMERIC(12,2) is 0.00, not 0.000000000.
                    // The projector rounds the value to the same scale.
                    crate::core::rql::expr::display_scale(expr).unwrap_or(engine)
                } else if i.literal.is_some() || i.scalar.is_some() {
                    engine
                } else {
                    i.field.scale.unwrap_or(engine)
                }
            })
            .collect()
    }
}

/// Builds a `RowFetch` for a set of schema fields.
pub fn fetch_for(fields: &[SchemaField], schema: &SmallVec<[SchemaField; 20]>) -> RowFetch {
    let calc = SchemaCalculator::default();
    let mut columns_fetching_data = SmallVec::new();
    for field in fields {
        let (offset, schema_id) = calc.calculate_schema_offset(&field.name, schema);
        columns_fetching_data.push(ColumnFetchingData {
            column_offset: offset,
            column_type: field.db_type.physical(),
            size: field.size,
            schema_id,
        });
    }
    RowFetch {
        columns_fetching_data,
    }
}

/// A tuple slot whose relation contributed no row — an outer join that matched
/// nothing.
const NO_ROW: u32 = u32::MAX;

#[cfg(feature = "enable_long_row")]
const ROW_HEADER: usize = 8;
#[cfg(not(feature = "enable_long_row"))]
const ROW_HEADER: usize = 4;

/// One relation's scanned rows.
///
/// The join reads its relations in the scan's serialized form: one contiguous
/// buffer plus a `u32` start offset per row. A materialised `Row` is ~1.5 KB
/// whatever it holds — its columns are an inline `SmallVec` of 32 — so a
/// million-row relation was 1.56 GB of `Row` holding a few dozen bytes each;
/// serialized it is the bytes plus 4 per row. Cells are read in place by
/// [`RowRef::column`].
pub enum RowSet {
    /// Decoded rows: what a caller that already has them hands over.
    Rows(Vec<Row>),
    /// A scan's serialized rows (`Row::extend_serialized`'s format), and where
    /// each starts.
    Serialized { bytes: Vec<u8>, starts: Vec<u32> },
}

impl RowSet {
    /// About the memory it takes.
    pub fn bytes(&self) -> u64 {
        match self {
            RowSet::Rows(rows) => rows.first().map_or(0, |r| r.approx_bytes() as u64 * rows.len() as u64),
            RowSet::Serialized { bytes, starts } => (bytes.capacity() + 4 * starts.capacity()) as u64,
        }
    }

    /// Indexes a scan's serialized rows. Refused when the buffer is past what a
    /// `u32` offset can address, or ends partway through a row.
    pub fn from_serialized(bytes: Vec<u8>) -> Result<Self, String> {
        if bytes.len() > u32::MAX as usize {
            return Err("a relation is too large to join".to_string());
        }
        let mut starts = Vec::new();
        let mut at = 0usize;
        for row in crate::core::row::row::serialized_rows(&bytes) {
            let row = row.map_err(|e| format!("a scanned row could not be read: {}", e))?;
            starts.push(at as u32);
            at += row.len();
        }
        Ok(RowSet::Serialized { bytes, starts })
    }

    /// Serializes decoded rows — for tests, and for comparing the two forms.
    pub fn serialize(rows: &[Row]) -> Result<Self, String> {
        let mut bytes = Vec::new();
        for row in rows {
            row.extend_serialized(&mut bytes);
        }
        Self::from_serialized(bytes)
    }

    pub fn len(&self) -> usize {
        match self {
            RowSet::Rows(rows) => rows.len(),
            RowSet::Serialized { starts, .. } => starts.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn get(&self, i: usize) -> Option<RowRef<'_>> {
        match self {
            RowSet::Rows(rows) => rows.get(i).map(RowRef::Row),
            RowSet::Serialized { bytes, starts } => {
                let start = *starts.get(i)? as usize;
                let end = starts.get(i + 1).map_or(bytes.len(), |e| *e as usize);
                Some(RowRef::Bytes(&bytes[start..end]))
            }
        }
    }
}

/// One scanned row, decoded or serialized.
#[derive(Clone, Copy)]
pub enum RowRef<'a> {
    Row(&'a Row),
    /// One serialized row, length header included.
    Bytes(&'a [u8]),
}

impl<'a> RowRef<'a> {
    /// The first cell carrying `schema_id`, as `find` on a `Row` would pick
    /// it: its bytes and its type.
    #[inline]
    pub fn column(self, schema_id: u64) -> Option<(&'a [u8], DbType)> {
        match self {
            RowRef::Row(row) => row
                .columns
                .iter()
                .find(|c| u64::from(c.schema_id) == schema_id)
                .map(|c| (c.data.into_slice(), c.column_type.clone())),
            RowRef::Bytes(bytes) => {
                // Per cell: an 8-byte size, an 8-byte schema id, the data, and
                // a 1-byte type tag. Every length is checked against the
                // buffer, as `Row::decode` checks it.
                let mut p = ROW_HEADER;
                while p + 17 <= bytes.len() {
                    let size = u64::from_le_bytes(bytes[p..p + 8].try_into().unwrap());
                    let id = u64::from_le_bytes(bytes[p + 8..p + 16].try_into().unwrap());
                    let data_at = p + 16;
                    let end = usize::try_from(size).ok()?.checked_add(data_at)?;
                    if end >= bytes.len() {
                        return None;
                    }
                    if id == schema_id {
                        return Some((&bytes[data_at..end], DbType::from_byte(bytes[end])));
                    }
                    p = end + 1;
                }
                None
            }
        }
    }

    /// Every cell, in order: its schema id and its bytes. What [`column`]
    /// finds for an id is the first of these carrying it; a serialized row
    /// that ends partway through a cell gives the cells before it, as
    /// [`column`] finds nothing past them.
    ///
    /// [`column`]: RowRef::column
    #[inline]
    pub fn cells(self, out: &mut SmallVec<[(u64, &'a [u8]); 24]>) {
        match self {
            RowRef::Row(row) => out.extend(row.columns.iter().map(|c| (u64::from(c.schema_id), c.data.into_slice()))),
            RowRef::Bytes(bytes) => {
                let mut p = ROW_HEADER;
                while p + 17 <= bytes.len() {
                    let size = u64::from_le_bytes(bytes[p..p + 8].try_into().unwrap());
                    let id = u64::from_le_bytes(bytes[p + 8..p + 16].try_into().unwrap());
                    let data_at = p + 16;
                    let Some(end) = usize::try_from(size).ok().and_then(|s| s.checked_add(data_at)) else { return };
                    if end >= bytes.len() {
                        return;
                    }
                    out.push((id, &bytes[data_at..end]));
                    p = end + 1;
                }
            }
        }
    }

    /// Runs `f` over the row as a `Row`, decoding a serialized one for the
    /// call. For the evaluator, which reads `Row`s.
    pub fn with_row<T>(self, f: impl FnOnce(&Row) -> T) -> Result<T, String> {
        match self {
            RowRef::Row(row) => Ok(f(row)),
            RowRef::Bytes(bytes) => Row::decode(bytes)
                .map(|row| f(&row))
                .map_err(|e| format!("a scanned row could not be read: {}", e)),
        }
    }
}

/// The joined tuples, as row indices into the scanned relations.
///
/// A tuple used to be a `Vec<Option<Row>>` filled with deep copies of every
/// row it held — and a `Row` is ~1.5 KB whatever it carries, with
/// `MemoryBlock::clone` a real copy — so every join step cloned every row of
/// every tuple again. Here a tuple is `width` `u32`s in one flat buffer, and
/// the rows are read in place; the output columns are copied exactly once, by
/// [`project`].
pub struct Joined<'a> {
    scanned: &'a [RowSet],
    width: usize,
    slots: Vec<u32>,
    /// The memory `slots` take, asked for by [`combine`].
    _room: crate::core::large_memory::Growth,
}

/// One joined tuple: the row each relation contributed, or none.
#[derive(Clone, Copy)]
pub struct Tuple<'a> {
    scanned: &'a [RowSet],
    slots: &'a [u32],
}

impl<'a> Tuple<'a> {
    /// The row relation `rel` contributed, or `None` where an outer join
    /// matched nothing.
    #[inline]
    pub fn get(&self, rel: usize) -> Option<RowRef<'a>> {
        let at = *self.slots.get(rel)?;
        if at == NO_ROW {
            return None;
        }
        self.scanned.get(rel)?.get(at as usize)
    }
}

impl<'a> Joined<'a> {
    fn empty(scanned: &'a [RowSet]) -> Self {
        Joined {
            scanned,
            width: 1,
            slots: Vec::new(),
            _room: crate::core::large_memory::Growth::in_engine(),
        }
    }

    pub fn len(&self) -> usize {
        self.slots.len() / self.width
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn tuple(&self, i: usize) -> Tuple<'_> {
        Tuple {
            scanned: self.scanned,
            slots: &self.slots[i * self.width..(i + 1) * self.width],
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = Tuple<'_>> + '_ {
        let scanned = self.scanned;
        self.slots
            .chunks_exact(self.width)
            .map(move |slots| Tuple { scanned, slots })
    }

    /// Keeps the tuples `keep` answers true for, in order.
    fn retain(&mut self, mut keep: impl FnMut(usize, Tuple<'_>) -> bool) {
        // In place: a copy would be memory nobody asked for.
        let mut kept = 0;
        for i in 0..self.len() {
            let at = i * self.width..(i + 1) * self.width;
            if keep(i, Tuple { scanned: self.scanned, slots: &self.slots[at.clone()] }) {
                self.slots.copy_within(at, kept);
                kept += self.width;
            }
        }
        self.slots.truncate(kept);
    }
}

/// Test relations, serialized as a scan hands them over — the production form —
/// except every third one, kept decoded so both forms stay exercised.
#[cfg(test)]
fn sets(rels: Vec<Vec<Row>>) -> Vec<RowSet> {
    rels.into_iter()
        .enumerate()
        .map(|(i, rows)| {
            if i % 3 == 2 {
                RowSet::Rows(rows)
            } else {
                RowSet::serialize(&rows).expect("serializable")
            }
        })
        .collect()
}

/// How a text join-key column compares with `character(n)`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TextKind {
    /// `character(n)`, stored without trailing spaces.
    Padded,
    /// `character varying`, compared blank-padded against `character(n)`.
    Varying,
    /// Anything else, text included, compared exactly.
    Other,
}

fn text_kind(f: &SchemaField) -> TextKind {
    use crate::core::rql::type_modifier::TextTypmod;
    // A legacy `CHAR` is `character(1)`, read without trailing spaces.
    if f.db_type == DbType::CHAR {
        return TextKind::Padded;
    }
    match (f.db_type == DbType::STRING, f.text_typmod()) {
        (true, Some(TextTypmod::Bpchar(_))) => TextKind::Padded,
        (true, Some(TextTypmod::Varchar(_))) => TextKind::Varying,
        _ => TextKind::Other,
    }
}

/// One column of a join key, and the companion that says whether it is NULL.
#[derive(Clone, Copy)]
struct KeyColumn {
    write_order: u64,
    flag: Option<u64>,
    /// Both sides are documents, so the key matches by value.
    document: bool,
    /// This side is `character varying` and the other `character(n)`, which
    /// PostgreSQL compares blank-padded (`bpchar` = `varchar` resolves to
    /// `bpchar`): this side's trailing spaces are not part of the key, as the
    /// other's are not stored (`type_modifier::TextTypmod`).
    blank_padded: bool,
    /// This side is a legacy `CHAR`, matched by its text
    /// (`value_codec::legacy_char_text`). Its four zero-padded bytes met no
    /// text and no `character(n)` value: `lc JOIN jt ON lc.c = jt.k` joined
    /// nothing.
    legacy_char: bool,
    /// The two sides are numbers of different types or scales, which
    /// PostgreSQL compares in a common type: the key is read as that number
    /// rather than matched by bytes (a NUMERIC(10,2) 1.50 is 150 units, an
    /// unconstrained 1.5 is 1500000000, and a float 1.5 is neither).
    number: Option<KeyNumber>,
    /// Both sides are of one type whose equal values may be stored as
    /// different bytes (`pg_types::has_group_key`), by its
    /// [`DbType::to_byte`] code: matched by `pg_types::group_key`, read once
    /// a row ([`valued_step`]).
    valued: Option<u8>,
}

/// The type two key columns are matched in by `pg_types::group_key`, when
/// both are of it. Every array is one type here: its bytes name its
/// elements'.
fn valued_key(l: &SchemaField, r: &SchemaField) -> Option<u8> {
    let one = |f: &SchemaField| match &f.db_type {
        DbType::ARRAY | DbType::ARRAYOF(_) => Some(DbType::ARRAY.to_byte()),
        t if crate::core::pg_types::has_group_key(t) => Some(t.to_byte()),
        _ => None,
    };
    one(l).filter(|t| one(r) == Some(*t))
}

/// How a numeric join key is read when the two sides' types differ
/// ([`KeyColumn::number`]).
#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyNumber {
    /// Integers and NUMERICs: by exact value, a sixteen-byte NUMERIC at this
    /// side's declared scale (a cell carrying its own scale at that).
    Exact { scale: u32 },
    /// Against a float, in double precision, as PostgreSQL resolves `numeric
    /// = float8` (and `int = float8`, `real = float8`).
    Float { scale: u32 },
    /// A `date` against a timestamp: both as the instant, the date at its
    /// midnight, as PostgreSQL's `date = timestamp` compares them. Matched by
    /// bytes, four of a date met eight of a timestamp and `a.d = b.ts` joined
    /// nothing, without a word. `wall`: this side is a wall clock (a date, a
    /// `timestamp`) and the other a `timestamptz`; it is the instant it names
    /// in the session's zone.
    Instant { wall: crate::core::session_zone::SessionZone },
}

/// A numeric key's value in the common type ([`KeyNumber`]): an exact
/// `m × 10^-s` with the zeros of `m` moved into `s`, or a float's bits with
/// `-0` as `0`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum KeyNumberValue {
    Exact(i128, u32),
    Float(u64),
    /// A NUMERIC past what `Exact` holds: 192 bits of the SHA-256 of its one
    /// canonical cell, so a key stays a small copied value.
    Wide([u8; 24]),
}

impl KeyNumberValue {
    /// Appends the value, as bytes that differ for two values that do.
    fn push(self, out: &mut Vec<u8>) {
        match self {
            KeyNumberValue::Exact(m, s) => {
                out.push(0);
                out.extend_from_slice(&m.to_le_bytes());
                out.extend_from_slice(&s.to_le_bytes());
            }
            KeyNumberValue::Float(bits) => {
                out.push(1);
                out.extend_from_slice(&bits.to_le_bytes());
            }
            KeyNumberValue::Wide(digest) => {
                out.push(2);
                out.extend_from_slice(&digest);
            }
        }
    }
}

impl KeyNumber {
    /// The key of a NUMERIC past 38 digits (`wide_numeric`). Read as no
    /// number at all it met nothing, itself included, and the join answered
    /// without its rows.
    #[cold]
    fn read_wide(self, bytes: &[u8]) -> Option<KeyNumberValue> {
        use crate::core::rql::wide_numeric::{canonical_wide_cell, read_cell};
        match self {
            KeyNumber::Instant { .. } => None,
            KeyNumber::Exact { .. } => {
                let cell = canonical_wide_cell(bytes)?;
                // Short once the zeros at its end are gone: as a short one.
                if let Some((m, Some(s))) = crate::core::value_codec::split_decimal_cell(&cell) {
                    return Some(KeyNumberValue::Exact(m, s));
                }
                let mut key = [0u8; 24];
                key.copy_from_slice(&crate::core::fips::sha256(&cell)[..24]);
                Some(KeyNumberValue::Wide(key))
            }
            KeyNumber::Float { .. } => {
                let f = read_cell(bytes, None)?.to_f64();
                Some(KeyNumberValue::Float((if f == 0.0 { 0.0 } else { f }).to_bits()))
            }
        }
    }

    fn read(self, bytes: &[u8], ty: &DbType) -> Option<KeyNumberValue> {
        use crate::core::rql::pg_numeric::PgNum;
        if *ty == DbType::DECIMAL && crate::core::rql::wide_numeric::is_wide_cell(bytes) {
            return self.read_wide(bytes);
        }
        let exact = |scale: u32| -> Option<PgNum> {
            match ty {
                DbType::DECIMAL => match crate::core::value_codec::split_decimal_cell(bytes)? {
                    (m, Some(own)) => Some(PgNum::trimmed(m, own)),
                    (m, None) => Some(PgNum::trimmed(m, scale)),
                },
                DbType::I8 => Some(PgNum::int(i8::from_le_bytes(bytes.try_into().ok()?) as i128)),
                DbType::I16 => Some(PgNum::int(i16::from_le_bytes(bytes.try_into().ok()?) as i128)),
                DbType::I32 => Some(PgNum::int(i32::from_le_bytes(bytes.try_into().ok()?) as i128)),
                DbType::I64 => Some(PgNum::int(i64::from_le_bytes(bytes.try_into().ok()?) as i128)),
                DbType::U8 => Some(PgNum::int(u8::from_le_bytes(bytes.try_into().ok()?) as i128)),
                DbType::U16 => Some(PgNum::int(u16::from_le_bytes(bytes.try_into().ok()?) as i128)),
                DbType::U32 => Some(PgNum::int(u32::from_le_bytes(bytes.try_into().ok()?) as i128)),
                DbType::U64 => Some(PgNum::int(u64::from_le_bytes(bytes.try_into().ok()?) as i128)),
                _ => None,
            }
        };
        match self {
            KeyNumber::Instant { wall } => {
                let us = match ty {
                    DbType::DATE => crate::core::date_input::day_start_us(i32::from_be_bytes(bytes.try_into().ok()?)),
                    DbType::DATETIME | DbType::TIMESTAMP => i64::from_le_bytes(bytes.try_into().ok()?),
                    _ => return None,
                };
                Some(KeyNumberValue::Exact(i128::from(if wall.is_utc() { us } else { wall.to_utc(us) }), 0))
            }
            KeyNumber::Exact { scale } => exact(scale).map(|v| KeyNumberValue::Exact(v.m, v.s)),
            KeyNumber::Float { scale } => {
                let f = match ty {
                    DbType::F64 => f64::from_le_bytes(bytes.try_into().ok()?),
                    DbType::F32 => f64::from(f32::from_le_bytes(bytes.try_into().ok()?)),
                    // A NUMERIC to float8 as PostgreSQL converts it, through
                    // its text: the nearest float.
                    _ => exact(scale)?.to_text().parse::<f64>().ok()?,
                };
                let f = if f == 0.0 { 0.0 } else if f.is_nan() { f64::NAN } else { f };
                Some(KeyNumberValue::Float(f.to_bits()))
            }
        }
    }
}

/// PostgreSQL's 42883 for a join key pairing a text column with a column of
/// any other type but a legacy `CHAR`, or `None`. Text has no implicit cast
/// to a number, a boolean, a date or a uuid, so `a.g = b.id` with `g` text
/// and `id` an integer has no operator. Matched by bytes, the two never met
/// and the join answered no rows.
fn key_type_mismatch(l: &SchemaField, r: &SchemaField) -> Option<String> {
    use crate::core::rql::type_modifier::TextTypmod;
    let text_name = |f: &SchemaField| -> Option<&'static str> {
        match (&f.db_type, f.text_typmod()) {
            (DbType::STRING, Some(TextTypmod::Varchar(_))) => Some("character varying"),
            (DbType::STRING, Some(TextTypmod::Bpchar(_))) | (DbType::BPCHAR(_), _) => Some("character"),
            (DbType::STRING, _) => Some("text"),
            _ => None,
        }
    };
    let other = |f: &SchemaField| match f.db_type {
        DbType::STRING | DbType::BPCHAR(_) | DbType::CHAR | DbType::NULL | DbType::UNKNOWN => None,
        _ => Some(crate::core::value_codec::pg_input_type_name(&f.literal_type())),
    };
    match (text_name(l), text_name(r)) {
        (Some(t), None) => other(r).map(|o| format!("operator does not exist: {t} = {o}")),
        (None, Some(t)) => other(l).map(|o| format!("operator does not exist: {o} = {t}")),
        _ => None,
    }
}

/// The numeric reading two key columns need, when they need one: numbers of
/// different types or scales (an unconstrained NUMERIC is at nine places).
fn key_numbers(l: &SchemaField, r: &SchemaField) -> Option<(KeyNumber, KeyNumber)> {
    let integer = |t: &DbType| {
        matches!(t, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64)
    };
    let float = |t: &DbType| matches!(t, DbType::F32 | DbType::F64);
    let number = |t: &DbType| integer(t) || float(t) || *t == DbType::DECIMAL;
    let stamp = |t: &DbType| matches!(t, DbType::DATETIME | DbType::TIMESTAMP);
    let dated = |t: &DbType| *t == DbType::DATE || stamp(t);
    if dated(&l.db_type) && dated(&r.db_type) {
        let zone = crate::core::session_zone::current();
        let instant = |f: &SchemaField| f.literal_type() == DbType::DATETIME;
        let moved = !zone.is_utc() && instant(l) != instant(r);
        if moved || (l.db_type == DbType::DATE) != (r.db_type == DbType::DATE) {
            let read = |f: &SchemaField| KeyNumber::Instant { wall: if moved && !instant(f) { zone } else { Default::default() } };
            return Some((read(l), read(r)));
        }
    }
    if !number(&l.db_type) || !number(&r.db_type) {
        return None;
    }
    let scale = |f: &SchemaField| f.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
    // A column that keeps each value's own scale has one value in many byte
    // forms (1.5, 1.50): always read as a number.
    let own_scale = crate::core::value_codec::keeps_own_scale(l) || crate::core::value_codec::keeps_own_scale(r);
    // Floats of one type too: -0 and 0 (and two NaNs) are one value with two
    // byte forms, and matched by bytes -0 met no 0.
    if l.db_type == r.db_type && !float(&l.db_type) && (l.db_type != DbType::DECIMAL || scale(l) == scale(r)) && !own_scale {
        return None;
    }
    // Integers of two widths have bytes of two widths: read as numbers too.
    Some(if float(&l.db_type) || float(&r.db_type) {
        (KeyNumber::Float { scale: scale(l) }, KeyNumber::Float { scale: scale(r) })
    } else {
        (KeyNumber::Exact { scale: scale(l) }, KeyNumber::Exact { scale: scale(r) })
    })
}

/// One key column's value as the join matches it: by bytes, or for two
/// documents by value, so `{"a":1}` meets `{"a":1.0}` as `a.doc = b.doc`
/// says it does. The hash agrees with the equality, since a document hashes
/// by the key [`crate::core::jsonb::push_group_key`] gives it, which is equal
/// exactly when the two are.
#[derive(Clone, Copy)]
struct KeyValue<'r> {
    bytes: &'r [u8],
    document: bool,
    /// The key read as a number in the two sides' common type, when they
    /// differ ([`KeyColumn::number`]); matched and hashed by this instead.
    number: Option<KeyNumberValue>,
}

impl PartialEq for KeyValue<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        if let (Some(a), Some(b)) = (self.number, other.number) {
            return a == b;
        }
        if self.document && other.document {
            crate::core::jsonb::values_equal(self.bytes, other.bytes)
                .unwrap_or_else(|| self.bytes == other.bytes)
        } else {
            self.bytes == other.bytes
        }
    }
}

impl Eq for KeyValue<'_> {}

impl std::hash::Hash for KeyValue<'_> {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(n) = self.number {
            n.hash(state);
        } else if self.document {
            let mut key = Vec::with_capacity(self.bytes.len() + 8);
            crate::core::jsonb::push_group_key(self.bytes, &mut key);
            key.hash(state);
        } else {
            self.bytes.hash(state);
        }
    }
}

/// A key column's bytes, or `None` when the row holds no value there — the
/// column is absent, typed NULL, or its companion flag is set.
///
/// NULL equals nothing in SQL, so a NULL key must never match. A NULL is
/// stored as its type's zeroes, so comparing the bytes alone matched a NULL
/// integer key against a real `0` (and a NULL text against `''`).
#[inline]
fn key_bytes<'r>(row: RowRef<'r>, key: KeyColumn) -> Option<KeyValue<'r>> {
    let (bytes, ty) = row.column(key.write_order)?;
    if ty == DbType::NULL {
        return None;
    }
    if let Some(flag) = key.flag {
        if row
            .column(flag)
            .is_some_and(|(b, _)| crate::core::rql::nullable::flag_is_set(b))
        {
            return None;
        }
    }
    let bytes = if key.legacy_char {
        crate::core::value_codec::legacy_char_text(bytes).as_bytes()
    } else if key.blank_padded {
        let end = bytes.iter().rposition(|b| *b != b' ').map_or(0, |at| at + 1);
        &bytes[..end]
    } else {
        bytes
    };
    // A number this side cannot be read as (bytes of another width) matches
    // nothing, as a value of no common type would not.
    let number = match key.number {
        Some(mode) => Some(mode.read(bytes, &ty)?),
        None => None,
    };
    Some(KeyValue {
        bytes,
        document: key.document,
        number,
    })
}

/// Every key column of a row, or `None` if any is absent or NULL.
///
/// Kept as separate slices rather than a concatenation: joining the bytes would
/// make `("ab", "c")` and `("a", "bc")` the same key, which is a wrong match
/// rather than a missed one. Inline for up to four columns, so a composite key
/// allocates nothing per row.
#[inline]
fn composite_key<'r>(row: RowRef<'r>, keys: &[KeyColumn]) -> Option<SmallVec<[KeyValue<'r>; 4]>> {
    keys.iter().map(|k| key_bytes(row, *k)).collect()
}

/// Appends a row's key columns as one run of bytes, equal for two rows
/// exactly when every column's values are, each part after its length.
/// `None` as [`key_bytes`] answers it, with part of a key left in `out`.
fn push_row_value_key(row: RowRef<'_>, keys: &[KeyColumn], out: &mut Vec<u8>) -> Option<()> {
    for key in keys {
        let value = key_bytes(row, *key)?;
        let at = out.len();
        out.extend_from_slice(&[0; 4]);
        if let Some(number) = value.number {
            number.push(out);
        } else if value.document {
            crate::core::jsonb::push_group_key(value.bytes, out);
        } else if let Some(ty) = key.valued {
            out.extend_from_slice(&crate::core::pg_types::group_key(&DbType::from_byte(ty), value.bytes));
        } else {
            out.extend_from_slice(value.bytes);
        }
        let len = (out.len() - at - 4) as u32;
        out[at..at + 4].copy_from_slice(&len.to_le_bytes());
    }
    Some(())
}

/// Rows' keys made from their values, end to end in one buffer.
struct ValueKeys {
    bytes: Vec<u8>,
    /// Each row's key as its start and end; an end of 0 is no key (one is
    /// never empty: each part has its length before it).
    spans: Vec<(usize, usize)>,
    /// The memory the two take.
    _room: crate::core::large_memory::Growth,
}

impl ValueKeys {
    /// The keys of the rows `wanted`, by row index.
    fn of(rows: &RowSet, keys: &[KeyColumn], wanted: impl Iterator<Item = usize>) -> Result<Self, String> {
        let spans_bytes = (rows.len() * std::mem::size_of::<(usize, usize)>()) as u64;
        let mut room = crate::core::large_memory::Growth::in_engine();
        room.reach(spans_bytes)?;
        let mut made = ValueKeys { bytes: Vec::new(), spans: vec![(0, 0); rows.len()], _room: room };
        for at in wanted {
            turn(A_ROW)?;
            if made.spans[at].1 != 0 {
                continue;
            }
            let start = made.bytes.len();
            match rows.get(at).and_then(|row| push_row_value_key(row, keys, &mut made.bytes)) {
                Some(()) => {
                    made.spans[at] = (start, made.bytes.len());
                    turn(made.bytes.len() - start)?;
                    made._room.reach(spans_bytes + made.bytes.capacity() as u64)?;
                }
                None => made.bytes.truncate(start),
            }
        }
        Ok(made)
    }

    #[inline]
    fn get(&self, row: u32) -> Option<&[u8]> {
        let (start, end) = self.spans[row as usize];
        (end != 0).then(|| &self.bytes[start..end])
    }
}

/// One hash-join step: joins relation `idx` onto the tuples so far.
///
/// The build side is a `HashTable<u32>` of chain heads — row indices only, the
/// key read back from the row whenever two hashes collide — with the chains
/// threaded through `next`. The `HashMap<K, (head, tail)>` this replaces held
/// a 16-byte slice (or a `SmallVec` of them) and two `u32`s per bucket, about
/// 52 MB for a million build rows against ~10 MB here. Chains are built back to
/// front, so a key's matches still come out in scan order.
///
/// `eligible` is the right rows the `ON` clause's own terms admit; `None`
/// admits all. A row it rejects can match nothing, but a `RIGHT`/`FULL` join
/// still returns it, NULL-padded — which is why those terms cannot be pushed
/// into the scan the way they are for `INNER` and `LEFT`.
///
/// `anti` is a presence-only probe for a `LEFT` join whose relation must end
/// up unmatched (`WHERE r.k IS NULL`): a tuple that matches is dropped here
/// rather than fanned out into one tuple per match and discarded afterwards,
/// and only the unmatched ones are kept, with this side absent.
#[allow(clippy::too_many_arguments)]
/// The most a join may hold of its tuples (row indexes, four bytes a
/// relation): `RDB_JOIN_MEMORY_MB`, read once, default 1024. At the default a
/// two-relation join stops at 134 million rows.
///
/// Every step of a join builds its whole result before the next, so a cross
/// join, a join with no usable key or a many-to-many key multiplied in
/// memory with nothing to stop it. `SELECT … FROM a, b, c LIMIT 1000000`
/// over a few hundred thousand rows asked for the full product at once, the
/// allocation failed, and the process aborted, taking every session with
/// it. Past this it is a statement error instead.
fn join_slots_limit() -> usize {
    *JOIN_SLOTS_LIMIT.get_or_init(|| {
        let mb = std::env::var("RDB_JOIN_MEMORY_MB")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|mb| *mb > 0)
            .unwrap_or(1024);
        join_slots_for(mb)
    })
}

/// [`join_slots_limit`], once a join has read it or [`set_join_memory_mb`]
/// has set it.
static JOIN_SLOTS_LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();

fn join_slots_for(mb: usize) -> usize {
    mb.saturating_mul(1 << 20) / std::mem::size_of::<u32>()
}

/// Sets what `RDB_JOIN_MEMORY_MB` sets, for a process that configures the
/// engine in code (an embedding application). Process-wide and read once:
/// `false` when a join has already run under another limit, or another
/// value was set, and this one therefore cannot take effect. 0 is refused
/// too: there is no unlimited setting.
pub fn set_join_memory_mb(mb: usize) -> bool {
    if mb == 0 {
        return false;
    }
    let slots = join_slots_for(mb);
    JOIN_SLOTS_LIMIT.set(slots).is_ok() || JOIN_SLOTS_LIMIT.get() == Some(&slots)
}

/// The limit in effect, in MiB. Reading it fixes it, as a join does.
pub fn join_memory_mb() -> usize {
    join_slots_limit() / ((1 << 20) / std::mem::size_of::<u32>())
}

/// The refusal for a join that grew past [`join_slots_limit`]: SQLSTATE
/// 53200 (`out_of_memory`) through `sqlstate_for`.
fn join_too_large(width: usize) -> String {
    format!(
        "out of memory: the join would hold more than {} rows; add a join condition or narrow the WHERE clause",
        join_slots_limit() / width.max(1)
    )
}

/// Whether `out` has outgrown the join's budget.
#[inline]
fn over_budget(out: &[u32]) -> bool {
    out.len() > join_slots_limit()
}

/// Asks whether the statement was cancelled or ran out of time, once every
/// 4096 values of `n`, a loop's counter: a join that produced its rows from
/// scans long finished ran to its end whatever `statement_timeout` said.
#[inline]
pub(crate) fn stop_if_cancelled(n: usize) -> Result<(), String> {
    if n & 4095 == 4095 { cancel_reason() } else { Ok(()) }
}

#[cold]
#[inline(never)]
pub(crate) fn cancel_reason() -> Result<(), String> {
    match crate::core::cancel::tripped() {
        Some(reason) => Err(reason.eval_error().as_str().to_string()),
        None => Ok(()),
    }
}

/// A hash join's build side: each key's first row.
trait Heads<K> {
    fn with_capacity(rows: usize) -> Self;

    /// `key`'s first row to change, when it has one; otherwise `row`
    /// becomes it and the answer is `None`. `key_of` gives a row's key.
    fn head_or_insert(&mut self, key: K, row: u32, key_of: &impl Fn(u32) -> Option<K>) -> Option<&mut u32>;

    /// `key`'s first row.
    fn head(&self, key: &K, key_of: &impl Fn(u32) -> Option<K>) -> Option<u32>;

    /// Whether [`Self::ahead`] does anything: asking for a key early is
    /// worth reading it twice only then.
    const LOOKS_AHEAD: bool = false;

    /// Told the key of a probe a few rows from now.
    #[inline(always)]
    fn ahead(&self, _key: &K) {}
}

/// Row numbers hashed by their keys, each key read from its row to be
/// compared: for a key of any type.
struct HeadsByRow {
    table: hashbrown::HashTable<u32>,
    state: ahash::RandomState,
}

impl<K: std::hash::Hash + Eq> Heads<K> for HeadsByRow {
    fn with_capacity(rows: usize) -> Self {
        HeadsByRow { table: hashbrown::HashTable::with_capacity(rows), state: ahash::RandomState::new() }
    }

    #[inline]
    fn head_or_insert(&mut self, key: K, row: u32, key_of: &impl Fn(u32) -> Option<K>) -> Option<&mut u32> {
        let state = &self.state;
        let hash = state.hash_one(&key);
        match self.table.entry(
            hash,
            |at| key_of(*at).is_some_and(|k| k == key),
            // Only rows that produced a key are ever inserted.
            |at| key_of(*at).map_or(0, |k| state.hash_one(&k)),
        ) {
            hashbrown::hash_table::Entry::Occupied(head) => Some(head.into_mut()),
            hashbrown::hash_table::Entry::Vacant(free) => {
                free.insert(row);
                None
            }
        }
    }

    #[inline]
    fn head(&self, key: &K, key_of: &impl Fn(u32) -> Option<K>) -> Option<u32> {
        let hash = self.state.hash_one(key);
        self.table.find(hash, |at| key_of(*at).is_some_and(|k| k == *key)).copied()
    }
}

/// A packed key beside its first row (`rasterizeddb_asm::table`): a probe
/// reads one slot and no row's key.
struct HeadsByKey<K>(rasterizeddb_asm::table::KeyTable<K>);

impl<K: rasterizeddb_asm::table::Key> Heads<K> for HeadsByKey<K> {
    fn with_capacity(rows: usize) -> Self {
        HeadsByKey(rasterizeddb_asm::table::KeyTable::with_capacity(rows))
    }

    #[inline]
    fn head_or_insert(&mut self, key: K, row: u32, _: &impl Fn(u32) -> Option<K>) -> Option<&mut u32> {
        self.0.entry(key, row)
    }

    #[inline]
    fn head(&self, key: &K, _: &impl Fn(u32) -> Option<K>) -> Option<u32> {
        self.0.get(*key)
    }

    const LOOKS_AHEAD: bool = true;

    #[inline(always)]
    fn ahead(&self, key: &K) {
        self.0.prefetch(*key);
    }
}

/// How many probes ahead a build side is told of a key
/// ([`Heads::ahead`]): far enough for the line to arrive, near enough
/// that it is still there.
const PROBE_AHEAD: usize = 12;

/// What one pair of rows adds to the count of a join's turns
/// (`cancel::turn`).
const A_PAIR: usize = 16;

/// About what a row of the build side takes: its place in the table and the
/// row after it.
const BUILD_ROW: usize = 24;

fn hash_step<'r, K: Eq, H: Heads<K>>(
    kind: JoinKind,
    idx: usize,
    left_rel: usize,
    width: usize,
    scanned: &'r [RowSet],
    combined: &[u32],
    eligible: Option<&[bool]>,
    left_ok: Option<&[bool]>,
    anti: bool,
    left_key: impl Fn(u32) -> Option<K>,
    right_key: impl Fn(u32) -> Option<K>,
) -> Result<Vec<u32>, String> {
    let right = &scanned[idx];
    // The build side and the tuples made; those so far are [`combine`]'s.
    let mut room = crate::core::large_memory::Growth::in_engine();
    let held = |out: &Vec<u32>, hashed: usize| (4 * out.capacity() + BUILD_ROW * hashed) as u64;

    // An INNER join is symmetric, so the hash goes on whichever side is
    // smaller: a hundred tuples joined to a million rows built a
    // million-entry table to probe a hundred times. Output then comes out
    // grouped by the right row rather than by the tuple — a join without
    // ORDER BY has no defined order.
    if kind == JoinKind::Inner
        && !anti
        && eligible.is_none()
        && combined.len() / width < right.len()
        && !always_build_right()
    {
        let tuples = combined.len() / width;
        let tuple_key = |t: usize| -> Option<K> {
            if left_ok.is_some_and(|ok| !ok[t]) {
                return None;
            }
            let left = combined[t * width + left_rel];
            if left == NO_ROW {
                return None;
            }
            left_key(left)
        };
        let key_of = |at: u32| tuple_key(at as usize);
        room.reach((tuples * BUILD_ROW) as u64)?;
        let mut heads = H::with_capacity(tuples);
        let mut next: Vec<u32> = vec![NO_ROW; tuples];
        for t in (0..tuples).rev() {
            turn(A_ROW)?;
            let Some(key) = tuple_key(t) else { continue };
            if let Some(head) = heads.head_or_insert(key, t as u32, &key_of) {
                next[t] = *head;
                *head = t as u32;
            }
        }
        let mut out: Vec<u32> = Vec::new();
        for r in 0..right.len() {
            turn(A_ROW)?;
            if H::LOOKS_AHEAD && r + PROBE_AHEAD < right.len() {
                if let Some(key) = right_key((r + PROBE_AHEAD) as u32) {
                    heads.ahead(&key);
                }
            }
            let Some(key) = right_key(r as u32) else { continue };
            let Some(mut t) = heads.head(&key, &key_of) else {
                continue;
            };
            while t != NO_ROW {
                turn(A_PAIR)?;
                let at = out.len();
                out.extend_from_slice(&combined[t as usize * width..(t as usize + 1) * width]);
                out[at + idx] = r as u32;
                t = next[t as usize];
            }
            if over_budget(&out) {
                return Err(join_too_large(width));
            }
            room.reach(held(&out, tuples))?;
        }
        return Ok(out);
    }

    room.reach((right.len() * BUILD_ROW) as u64)?;
    let mut heads = H::with_capacity(right.len());
    let mut next: Vec<u32> = if anti { Vec::new() } else { vec![NO_ROW; right.len()] };
    for r in (0..right.len()).rev() {
        turn(A_ROW)?;
        if eligible.is_some_and(|e| !e[r]) {
            continue;
        }
        let Some(key) = right_key(r as u32) else { continue };
        if let Some(head) = heads.head_or_insert(key, r as u32, &right_key) {
            if !anti {
                next[r] = *head;
                *head = r as u32;
            }
        }
    }

    let keep_left = matches!(kind, JoinKind::Left | JoinKind::Full);
    let keep_right = matches!(kind, JoinKind::Right | JoinKind::Full);
    debug_assert!(!anti || kind == JoinKind::Left, "the presence probe is a LEFT join's");
    let mut matched: Vec<bool> = if keep_right {
        vec![false; right.len()]
    } else {
        Vec::new()
    };

    let mut out: Vec<u32> = Vec::with_capacity(combined.len());
    room.reach(held(&out, right.len()))?;
    let tuples = combined.len() / width;
    for (t, tuple) in combined.chunks_exact(width).enumerate() {
        turn(A_ROW)?;
        if H::LOOKS_AHEAD && t + PROBE_AHEAD < tuples {
            let left = combined[(t + PROBE_AHEAD) * width + left_rel];
            if left != NO_ROW {
                if let Some(key) = left_key(left) {
                    heads.ahead(&key);
                }
            }
        }
        let left = tuple[left_rel];
        let head = if left == NO_ROW || left_ok.is_some_and(|ok| !ok[t]) {
            // An earlier outer join left this side empty: a NULL key.
            None
        } else {
            left_key(left).and_then(|k| heads.head(&k, &right_key))
        };
        match head {
            // Matched: the anti-join's predicate rejects every such tuple.
            Some(_) if anti => {}
            Some(mut r) => {
                while r != NO_ROW {
                    turn(A_PAIR)?;
                    let at = out.len();
                    out.extend_from_slice(tuple);
                    out[at + idx] = r;
                    if keep_right {
                        matched[r as usize] = true;
                    }
                    r = next[r as usize];
                }
                if over_budget(&out) {
                    return Err(join_too_large(width));
                }
                room.reach(held(&out, right.len()))?;
            }
            // An inner or right join drops the tuple; a left or full join
            // keeps it with this side absent.
            None => {
                if keep_left {
                    out.extend_from_slice(tuple);
                    room.reach(held(&out, right.len()))?;
                }
            }
        }
    }

    // Every right row nothing matched — including one with a NULL key, and
    // one the `ON` terms rejected — survives with every earlier relation
    // absent.
    if keep_right {
        for (r, hit) in matched.iter().enumerate() {
            if !*hit {
                let at = out.len();
                out.resize(at + width, NO_ROW);
                out[at + idx] = r as u32;
                room.reach(held(&out, right.len()))?;
            }
        }
    }
    if over_budget(&out) {
        return Err(join_too_large(width));
    }
    Ok(out)
}

/// Whether a join whose keys are fixed-width reads them once into integers
/// ([`keyed_step`]). On, unless the server was started with
/// `RDB_JOIN_PACKED_KEYS=0`: every key is then read from its row each time
/// it is hashed or compared, as before. Read once.
pub fn packed_keys() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("RDB_JOIN_PACKED_KEYS").is_none_or(|v| v != "0"))
}

/// A join key of at most sixteen bytes as one integer: its columns' bytes
/// end to end, zero-filled. Two keys of the same column widths are the same
/// integer exactly when every column's bytes are the same.
trait PackedKey: Copy + Eq + std::hash::Hash + Default + rasterizeddb_asm::table::Key {
    fn from_padded(bytes: [u8; 16]) -> Self;
}

impl PackedKey for u64 {
    #[inline]
    fn from_padded(bytes: [u8; 16]) -> Self {
        u64::from_le_bytes(bytes[..8].try_into().expect("eight bytes"))
    }
}

impl PackedKey for u128 {
    #[inline]
    fn from_padded(bytes: [u8; 16]) -> Self {
        u128::from_le_bytes(bytes)
    }
}

/// What one row's key packs to ([`pack_row`]).
enum Packing<T> {
    Key(T),
    /// No value: a column absent, typed NULL, or flagged NULL. As
    /// [`key_bytes`] answers `None`.
    Null,
    /// A value whose bytes are not of the width the key was packed at.
    Odd,
}

/// One relation's packed keys, by row index.
struct PackedKeys<T> {
    keys: Vec<T>,
    /// One bit a row: whether it has a key.
    has: Vec<u64>,
}

impl<T: PackedKey> PackedKeys<T> {
    #[inline]
    fn get(&self, row: u32) -> Option<T> {
        let row = row as usize;
        (self.has[row >> 6] >> (row & 63) & 1 == 1).then(|| self.keys[row])
    }
}

/// Whether the key columns match by bytes of one width: as stored, or an
/// interval by its length, which is as wide ([`pack_row`]). No number read in
/// a common type, no array or range, no document, no legacy `CHAR`, no
/// trailing blanks to drop.
fn matched_by_fixed_bytes(keys: &[KeyColumn]) -> bool {
    let interval = DbType::INTERVAL.to_byte();
    keys.iter().all(|k| {
        k.number.is_none() && k.valued.is_none_or(|t| t == interval) && !k.document && !k.legacy_char && !k.blank_padded
    })
}

/// The byte width of each key column in the relation's first row that has
/// the whole key, when the key fits sixteen bytes.
fn packed_widths(rows: &RowSet, keys: &[KeyColumn]) -> Option<SmallVec<[usize; 4]>> {
    'rows: for at in 0..rows.len() {
        let row = rows.get(at)?;
        let mut widths = SmallVec::new();
        for key in keys {
            match key_bytes(row, *key) {
                Some(value) => widths.push(value.bytes.len()),
                None => continue 'rows,
            }
        }
        return (widths.iter().sum::<usize>() <= 16).then_some(widths);
    }
    None
}

/// One row's key as an integer, the columns at `widths`.
#[inline]
fn pack_row<T: PackedKey>(row: RowRef<'_>, keys: &[KeyColumn], widths: &[usize]) -> Packing<T> {
    let mut padded = [0u8; 16];
    let mut at = 0usize;
    for (key, width) in keys.iter().zip(widths) {
        let Some(value) = key_bytes(row, *key) else {
            return Packing::Null;
        };
        if value.bytes.len() != *width {
            return Packing::Odd;
        }
        if key.valued.is_some() {
            // An interval, the one such type packed: `1 day` is `24:00:00`.
            let Some(interval) = crate::core::pg_types::decode_interval(value.bytes) else {
                return Packing::Odd;
            };
            padded[at..at + width].copy_from_slice(&crate::core::pg_types::interval_sort_key(interval).to_le_bytes());
        } else {
            padded[at..at + width].copy_from_slice(value.bytes);
        }
        at += width;
    }
    Packing::Key(T::from_padded(padded))
}

/// Every row's key as an integer. `None` when a row holds a value of another
/// width and `strict`; such a row has no key otherwise.
fn pack_rows<T: PackedKey>(
    rows: &RowSet,
    keys: &[KeyColumn],
    widths: &[usize],
    strict: bool,
) -> Option<PackedKeys<T>> {
    let n = rows.len();
    let mut packed = PackedKeys { keys: vec![T::default(); n], has: vec![0u64; n.div_ceil(64)] };
    for at in 0..n {
        must_turn(A_PAIR);
        match pack_row::<T>(rows.get(at)?, keys, widths) {
            Packing::Key(key) => {
                packed.keys[at] = key;
                packed.has[at >> 6] |= 1 << (at & 63);
            }
            Packing::Null => {}
            Packing::Odd if strict => return None,
            Packing::Odd => {}
        }
    }
    Some(packed)
}

/// One keyed join step ([`hash_step`]), with the keys read the cheapest way
/// that matches the same pairs.
///
/// A key is read from its row by walking the row's cells to the key column,
/// and `hash_step` asks for a row's key each time it hashes it and each time
/// it compares it with another: a probe that meets one candidate reads three
/// keys from three rows, wherever in memory those rows are. When the key
/// columns match by bytes ([`matched_by_fixed_bytes`]) and every key of the
/// joined relation has the same column widths, sixteen bytes or fewer in all,
/// each row's key is read once into an integer (`packed`), and the step
/// hashes and compares integers. The pairs are the same: keys of the same
/// widths are equal as integers exactly when each column's bytes are equal,
/// and a key of any other width on the other side equals none of them, so it
/// is read as no key.
#[allow(clippy::too_many_arguments)]
fn keyed_step(
    kind: JoinKind,
    idx: usize,
    left_rel: usize,
    width: usize,
    scanned: &[RowSet],
    combined: &[u32],
    eligible: Option<&[bool]>,
    left_ok: Option<&[bool]>,
    anti: bool,
    left_keys: &[KeyColumn],
    right_keys: &[KeyColumn],
    packed: bool,
) -> Result<Vec<u32>, String> {
    if packed && matched_by_fixed_bytes(left_keys) && matched_by_fixed_bytes(right_keys) {
        if let Some(widths) = packed_widths(&scanned[idx], right_keys) {
            let step = if widths.iter().sum::<usize>() <= 8 {
                packed_step::<u64>(kind, idx, left_rel, width, scanned, combined, eligible, left_ok, anti, left_keys, right_keys, &widths)
            } else {
                packed_step::<u128>(kind, idx, left_rel, width, scanned, combined, eligible, left_ok, anti, left_keys, right_keys, &widths)
            };
            if let Some(step) = step {
                return step;
            }
        }
    }
    if left_keys.iter().chain(right_keys).any(|k| k.valued.is_some()) {
        return valued_step(kind, idx, left_rel, width, scanned, combined, eligible, left_ok, anti, left_keys, right_keys);
    }
    let (left_rows, right_rows) = (&scanned[left_rel], &scanned[idx]);
    if left_keys.len() == 1 {
        // One key column, hashed as a bare slice.
        let (l, r) = (left_keys[0], right_keys[0]);
        hash_step::<_, HeadsByRow>(
            kind,
            idx,
            left_rel,
            width,
            scanned,
            combined,
            eligible,
            left_ok,
            anti,
            |at| left_rows.get(at as usize).and_then(|row| key_bytes(row, l)),
            |at| right_rows.get(at as usize).and_then(|row| key_bytes(row, r)),
        )
    } else {
        hash_step::<_, HeadsByRow>(
            kind,
            idx,
            left_rel,
            width,
            scanned,
            combined,
            eligible,
            left_ok,
            anti,
            |at| left_rows.get(at as usize).and_then(|row| composite_key(row, left_keys)),
            |at| right_rows.get(at as usize).and_then(|row| composite_key(row, right_keys)),
        )
    }
}

/// [`keyed_step`] where a key column is matched by a key made from its value
/// ([`KeyColumn::valued`]): each row's is made once, not each time the row is
/// hashed or compared.
#[allow(clippy::too_many_arguments)]
fn valued_step(
    kind: JoinKind,
    idx: usize,
    left_rel: usize,
    width: usize,
    scanned: &[RowSet],
    combined: &[u32],
    eligible: Option<&[bool]>,
    left_ok: Option<&[bool]>,
    anti: bool,
    left_keys: &[KeyColumn],
    right_keys: &[KeyColumn],
) -> Result<Vec<u32>, String> {
    // Only the rows `hash_step` asks for: of the earlier relation, those the
    // tuples so far hold.
    let held = combined
        .chunks_exact(width)
        .enumerate()
        .filter(|(t, tuple)| tuple[left_rel] != NO_ROW && left_ok.is_none_or(|ok| ok[*t]))
        .map(|(_, tuple)| tuple[left_rel] as usize);
    let left = ValueKeys::of(&scanned[left_rel], left_keys, held)?;
    let admitted = (0..scanned[idx].len()).filter(|r| eligible.is_none_or(|e| e[*r]));
    let right = ValueKeys::of(&scanned[idx], right_keys, admitted)?;
    hash_step::<&[u8], HeadsByRow>(
        kind,
        idx,
        left_rel,
        width,
        scanned,
        combined,
        eligible,
        left_ok,
        anti,
        |at: u32| left.get(at),
        |at: u32| right.get(at),
    )
}

/// [`keyed_step`] over packed keys, or `None` when a key of the joined
/// relation is of another width than `widths`.
#[allow(clippy::too_many_arguments)]
fn packed_step<T: PackedKey>(
    kind: JoinKind,
    idx: usize,
    left_rel: usize,
    width: usize,
    scanned: &[RowSet],
    combined: &[u32],
    eligible: Option<&[bool]>,
    left_ok: Option<&[bool]>,
    anti: bool,
    left_keys: &[KeyColumn],
    right_keys: &[KeyColumn],
    widths: &[usize],
) -> Option<Result<Vec<u32>, String>> {
    let mut room = crate::core::large_memory::Growth::in_engine();
    let mut rows = scanned[idx].len();
    if let Err(e) = room.reach((rows * std::mem::size_of::<T>()) as u64) {
        return Some(Err(e));
    }
    let right = pack_rows::<T>(&scanned[idx], right_keys, widths, true)?;
    // The earlier relation's keys are read ahead too, unless the tuples so
    // far are few beside it: a hundred tuples out of a million rows read a
    // hundred keys, not a million.
    let left_rows = &scanned[left_rel];
    let tuples = combined.len() / width.max(1);
    let left = if left_rows.len() / 4 <= tuples {
        rows += left_rows.len();
        if let Err(e) = room.reach((rows * std::mem::size_of::<T>()) as u64) {
            return Some(Err(e));
        }
        pack_rows::<T>(left_rows, left_keys, widths, false)
    } else {
        None
    };
    let left_key = |at: u32| match &left {
        Some(left) => left.get(at),
        None => match pack_row::<T>(left_rows.get(at as usize)?, left_keys, widths) {
            Packing::Key(key) => Some(key),
            Packing::Null | Packing::Odd => None,
        },
    };
    let right_key = |at: u32| right.get(at);
    // The keys beside their rows in the table, and the probes ahead asked
    // for early, unless the kernels are off or a probe's key would have to
    // be packed from its row twice to be asked for.
    Some(if crate::simds::cpu::kernels_enabled() && left.is_some() {
        hash_step::<T, HeadsByKey<T>>(kind, idx, left_rel, width, scanned, combined, eligible, left_ok, anti, left_key, right_key)
    } else {
        hash_step::<T, HeadsByRow>(kind, idx, left_rel, width, scanned, combined, eligible, left_ok, anti, left_key, right_key)
    })
}

/// `RDB_JOIN_BUILD_RIGHT=1`: always hash the joined relation, as before the
/// smaller side was chosen. Read once. For A/B measurement only.
fn always_build_right() -> bool {
    static RIGHT: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *RIGHT.get_or_init(|| std::env::var_os("RDB_JOIN_BUILD_RIGHT").is_some_and(|v| v == "1"))
}

/// The most distinct key values one scanned relation hands a neighbour's scan.
/// Past it the neighbour is scanned by its own predicate alone, as before.
pub const KEY_PUSHDOWN_MAX: usize = 128;

/// 0: not decided yet (the environment is asked), 1: on, 2: off.
static KEY_PUSHDOWN: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
/// Scans that ran restricted to a neighbour's keys, since the process began.
static KEY_PUSHDOWNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Whether a scanned relation's join keys restrict its neighbours' scans
/// ([`key_restriction`]). On, unless the server was started with
/// `RDB_JOIN_KEY_PUSHDOWN=0`: every relation is then scanned in the order
/// written, by its own predicate, as it was before.
pub fn key_pushdown() -> bool {
    use std::sync::atomic::Ordering;
    match KEY_PUSHDOWN.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            let on = std::env::var_os("RDB_JOIN_KEY_PUSHDOWN").is_none_or(|v| v != "0");
            KEY_PUSHDOWN.store(if on { 1 } else { 2 }, Ordering::Relaxed);
            on
        }
    }
}

/// Turns [`key_pushdown`] on or off for the whole process: for a test that
/// runs one join both ways and compares.
#[doc(hidden)]
pub fn set_key_pushdown(on: bool) {
    KEY_PUSHDOWN.store(if on { 1 } else { 2 }, std::sync::atomic::Ordering::Relaxed);
}

/// How many relation scans have run restricted to a neighbour's keys.
#[doc(hidden)]
pub fn key_pushdowns() -> u64 {
    KEY_PUSHDOWNS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Counts one restricted scan.
pub(crate) fn note_key_pushdown() {
    KEY_PUSHDOWNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// A scan term restricting relation `target` to the join keys its
/// already-scanned neighbours hold — `id = 7`, `cust IN (3, 9, 12)` — or
/// `None` when no neighbour is both scanned and small enough.
///
/// A point lookup joined to its parent scanned the parent whole: each relation
/// was read by its own share of the `WHERE` and nothing else, so `orders o JOIN
/// cust c ON c.id = o.cust WHERE o.id = $1` read one order and every customer.
/// With the order in hand its `cust` names the only customer that can pair.
///
/// The term may only remove rows that reach no output tuple, which is the
/// rule `plan` already follows when it drops NULL keys at the scan:
///
/// * `target` is attached by an INNER or LEFT join and its left relation is
///   scanned: a row of `target` enters a tuple only by matching a key there;
/// * a scanned relation is attached to `target` by an INNER join: every tuple
///   whose `target` row has no partner in it is dropped at that step, and a
///   row removed from the scan yields no tuple, or one with that side absent,
///   which the step drops alike.
///
/// Never the preserved side of an outer join. Only integer keys: the join
/// matches integers of any two widths by value (`key_numbers`), which is what
/// an integer literal in the scan's comparison means too. A key the reader
/// cannot decode abandons its term rather than being skipped — a skipped key
/// would be a partner the scan never returns. NULL keys are skipped: they
/// match nothing.
///
/// Composite keys give one term per column, a superset of the pairs that
/// match on all of them. A neighbour with no key at all gives `1 = 0`: nothing
/// in `target` can pair with it.
pub fn key_restriction(plan: &JoinPlan, target: usize, scanned: &[Option<RowSet>]) -> Option<String> {
    let terms: Vec<String> = edge_keys(plan, target, scanned, KEY_PUSHDOWN_MAX * 8, KEY_PUSHDOWN_MAX)
        .into_iter()
        .map(|(column, values, _)| match values.as_slice() {
            [] => "1 = 0".to_string(),
            [one] => format!("{} = {}", column, one),
            many => format!("{} IN ({})", column, many.iter().map(|v| v.to_string()).collect::<Vec<_>>().join(", ")),
        })
        .collect();
    if terms.is_empty() {
        return None;
    }
    // One `1 = 0` decides the whole restriction.
    if terms.iter().any(|t| t == "1 = 0") {
        return Some("1 = 0".to_string());
    }
    let mut terms = terms;
    terms.dedup();
    Some(terms.join(" AND "))
}

/// The most distinct key values one scanned relation hands a neighbour's scan
/// as a list of keys to look up in an index ([`key_list`]), where a term in
/// the scan's clause ([`key_restriction`]) would be too long to parse and to
/// test on every row.
pub const KEY_LIST_MAX: usize = 16_384;

/// Scans that read only the rows an index lists under a neighbour's keys.
static KEY_LISTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many relation scans have run from a key list.
#[doc(hidden)]
pub fn key_lists() -> u64 {
    KEY_LISTS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Counts one scan from a key list.
pub(crate) fn note_key_list() {
    KEY_LISTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// Relation `target`'s key column and the distinct values of it its scanned
/// neighbours hold, for a scan that reads only the rows an index lists under
/// them: the same restriction as [`key_restriction`], under the same rule,
/// for more keys than a term in the clause is worth. Of several edges, the
/// one with the fewest values; each alone is a superset of the rows that
/// can pair. `None` when no neighbour is scanned, or none is small enough.
pub fn key_list(plan: &JoinPlan, target: usize, scanned: &[Option<RowSet>]) -> Option<(String, Vec<i128>)> {
    if !key_pushdown() {
        return None;
    }
    edge_keys(plan, target, scanned, KEY_LIST_MAX * 8, KEY_LIST_MAX)
        .into_iter()
        .min_by_key(|(_, values, _)| values.len())
        .map(|(column, values, _)| (column, values))
}

/// The most distinct keys a scanned neighbour hands a relation's scan as a
/// key set ([`key_set_edge`]).
pub const KEY_SET_MAX: usize = 4_000_000;

/// Relation `target`'s key column and the distinct values its scanned
/// neighbours hold, for a scan with no index to look them up in: tested
/// on every row as a key set (`__rdb_in_keys`), under [`key_restriction`]'s
/// rule. Of several edges, the one with the fewest values. TPC-H Q5 read
/// all six million lineitems to join the 227 thousand orders of one year;
/// an index on `l_orderkey` was the only way a neighbour's keys narrowed a
/// scan. Also returned: the neighbour the keys came from. `RDB_JOIN_KEY_SET=0`
/// turns it off.
pub fn key_set_edge(plan: &JoinPlan, target: usize, scanned: &[Option<RowSet>]) -> Option<(String, Vec<i128>, usize)> {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if !key_pushdown() || !*ON.get_or_init(|| std::env::var("RDB_JOIN_KEY_SET").map_or(true, |v| v != "0")) {
        return None;
    }
    edge_keys(plan, target, scanned, KEY_SET_MAX * 8, KEY_SET_MAX).into_iter().min_by_key(|(_, values, _)| values.len())
}

/// For each join edge between `target` and a scanned relation that may
/// restrict it (the rule is [`key_restriction`]'s): `target`'s key column and
/// the distinct key values the scanned relation holds, sorted. An edge whose
/// relation holds more than `max_rows` rows or `max_values` distinct keys, or
/// a key that cannot be read, is left out.
fn edge_keys(
    plan: &JoinPlan,
    target: usize,
    scanned: &[Option<RowSet>],
    max_rows: usize,
    max_values: usize,
) -> Vec<(String, Vec<i128>, usize)> {
    let Some(relation) = plan.relations.get(target) else { return Vec::new() };
    // (the scanned relation, its key column, `target`'s key column)
    let mut edges: Vec<(usize, &str, &str)> = Vec::new();
    if let Some(join) = relation.join.as_ref() {
        if matches!(join.kind, JoinKind::Inner | JoinKind::Left)
            && scanned.get(join.left_rel).is_some_and(Option::is_some)
        {
            for (left, right) in &join.keys {
                edges.push((join.left_rel, left, right));
            }
        }
    }
    for (other, attached) in plan.relations.iter().enumerate() {
        let Some(join) = attached.join.as_ref() else { continue };
        if join.left_rel == target
            && join.kind == JoinKind::Inner
            && other != target
            && scanned.get(other).is_some_and(Option::is_some)
        {
            for (left, right) in &join.keys {
                edges.push((other, right, left));
            }
        }
    }

    let integer = |t: &DbType| {
        matches!(t, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64)
    };
    let key_field = |rel: &'_ Relation, name: &str| -> Option<SchemaField> {
        rel.fetch_columns
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(name) && !f.is_deleted)
            .cloned()
    };
    let mut found: Vec<(String, Vec<i128>, usize)> = Vec::new();
    for (source, source_column, target_column) in edges {
        let source_relation = &plan.relations[source];
        let Some(set) = scanned[source].as_ref() else { continue };
        // Bounded before any row is read: more rows than this could still
        // hold few distinct keys, but reading them all to find out is the
        // cost this exists to avoid paying on a large relation.
        if set.len() > max_rows {
            continue;
        }
        let (Some(from), Some(to)) = (key_field(source_relation, source_column), key_field(relation, target_column)) else {
            continue;
        };
        if !integer(&from.db_type) || !integer(&to.db_type) {
            continue;
        }
        // Written bare into the scan's clause, so only a name that reads as
        // one identifier there.
        if to.name.is_empty()
            || !to.name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || to.name.as_bytes()[0].is_ascii_digit()
        {
            continue;
        }
        let flag = source_relation
            .fetch_columns
            .iter()
            .find(|f| !f.is_deleted && crate::core::rql::nullable::is_flag_name_of(&f.name, &from.name))
            .map(|f| f.write_order);
        let mut values: Vec<i128> = Vec::with_capacity(set.len());
        let mut readable = true;
        for r in 0..set.len() {
            must_turn(A_PAIR);
            let Some(row) = set.get(r) else {
                readable = false;
                break;
            };
            let Some((bytes, ty)) = row.column(from.write_order) else {
                readable = false;
                break;
            };
            if ty == DbType::NULL
                || flag.is_some_and(|flag| {
                    row.column(flag).is_some_and(|(b, _)| crate::core::rql::nullable::flag_is_set(b))
                })
            {
                continue;
            }
            let value: Option<i128> = match (&from.db_type, bytes.len()) {
                (DbType::I8, 1) => Some(bytes[0] as i8 as i128),
                (DbType::I16, 2) => Some(i16::from_le_bytes([bytes[0], bytes[1]]) as i128),
                (DbType::I32, 4) => bytes.try_into().ok().map(|b| i32::from_le_bytes(b) as i128),
                (DbType::I64, 8) => bytes.try_into().ok().map(|b| i64::from_le_bytes(b) as i128),
                (DbType::U8, 1) => Some(bytes[0] as i128),
                (DbType::U16, 2) => Some(u16::from_le_bytes([bytes[0], bytes[1]]) as i128),
                (DbType::U32, 4) => bytes.try_into().ok().map(|b| u32::from_le_bytes(b) as i128),
                (DbType::U64, 8) => bytes.try_into().ok().map(|b| u64::from_le_bytes(b) as i128),
                _ => None,
            };
            match value {
                Some(v) => values.push(v),
                None => {
                    readable = false;
                    break;
                }
            }
        }
        if !readable {
            continue;
        }
        values.sort_unstable();
        values.dedup();
        if values.len() > max_values {
            continue;
        }
        found.push((to.name.clone(), values, source));
    }
    found
}

/// Which relation of a join to scan next, and the key term to scan it with.
///
/// A relation a scanned neighbour can restrict goes first, then one with a
/// `WHERE` share of its own — the likeliest to come back small enough to
/// restrict the rest — then declaration order. A predicate that is only the
/// planner's own NULL-key terms (`__null_k = 0`) is no share of the `WHERE`.
/// `None` when every relation is scanned.
pub fn next_to_scan(plan: &JoinPlan, scanned: &[Option<RowSet>]) -> Option<(usize, Option<String>)> {
    next_to_scan_but(plan, scanned, None)
}

/// [`next_to_scan`] of the relations other than `but`.
pub(crate) fn next_to_scan_but(plan: &JoinPlan, scanned: &[Option<RowSet>], but: Option<usize>) -> Option<(usize, Option<String>)> {
    let pending = || (0..plan.relations.len()).filter(|i| but != Some(*i) && scanned.get(*i).is_some_and(Option::is_none));
    if !key_pushdown() {
        return pending().next().map(|i| (i, None));
    }
    for idx in pending() {
        if let Some(term) = key_restriction(plan, idx, scanned) {
            return Some((idx, Some(term)));
        }
    }
    // Then one a neighbour's keys can be looked up for, however many.
    if let Some(idx) = pending().find(|idx| key_list(plan, *idx, scanned).is_some()) {
        return Some((idx, None));
    }
    pending()
        .find(|i| has_own_share(&plan.relations[*i].predicate))
        .or_else(|| pending().next())
        .map(|i| (i, None))
}

/// Whether a relation's predicate has a share of the `WHERE` in it
/// ([`next_to_scan`]).
pub(crate) fn has_own_share(predicate: &str) -> bool {
    predicate.split(" AND ").any(|term| {
        let term = term.trim();
        !term.is_empty() && !term.starts_with(crate::core::rql::nullable::NULL_FLAG_PREFIX)
    })
}

/// The order [`combine`] joins the relations in: their own order, except
/// that a relation joined by a cross join (`a CROSS JOIN b`, `FROM a, b`
/// with no equality between them) waits until the inner joins that do not
/// need it are done, and joins then, as late as a join keyed on it allows.
///
/// `FROM brands b CROSS JOIN featurevalues m JOIN features mt ON mt.id =
/// m.featureid JOIN eligible e ON e.id = m.productid` built brands × every
/// feature value first and only then dropped the values the two joins
/// reject: a statement that ran for ever at 100% CPU. Every product is the
/// same set of tuples in whatever order it is built, so only its size
/// changes: the cross join now multiplies what the inner joins kept. When
/// the first relation is the one cross-joined, the plan starts from the
/// second.
///
/// Only where every join is inner or cross and no relation's `ON` reads
/// the tuples built so far (`left_condition`, `pair_condition`, a `RIGHT`
/// or `FULL` join's `match_condition`, an anti-join): those depend on what
/// is joined before them. The tuple layout never changes, only the order
/// the slots are filled in.
fn execution_order(plan: &JoinPlan) -> Vec<usize> {
    let n = plan.relations.len();
    let natural = || (0..n).collect::<Vec<usize>>();
    if n < 3 {
        return natural();
    }
    // The leading run of plain inner and cross joins is what may be
    // reordered; a relation after it (an outer join, a `LATERAL` item, an
    // `ON` reading the tuples so far) joins after the whole run, in its own
    // place. `FROM a, b, c LEFT JOIN LATERAL (…) x ON true` (a correlated
    // scalar subquery in the WHERE, `correlated`) reorders `a, b, c`.
    let reorderable_at = |i: usize| {
        let r = &plan.relations[i];
        let plain = r.left_condition.is_none()
            && r.pair_condition.is_none()
            && r.match_condition.is_none()
            && !r.require_unmatched;
        let kind_ok = match &r.join {
            None => i == 0,
            Some(j) => matches!(j.kind, JoinKind::Inner | JoinKind::Cross) && (j.kind == JoinKind::Cross || j.left_rel != i),
        };
        plain && kind_ok
    };
    let m = (0..n).find(|i| !reorderable_at(*i)).unwrap_or(n);
    // Every keyed join inside the run must stay inside it.
    let closed = (0..m).all(|i| match &plan.relations[i].join {
        Some(j) if j.kind == JoinKind::Inner => j.left_rel < m,
        _ => true,
    });
    if m < 3 || !closed {
        return natural();
    }
    let is_cross = |i: usize| plan.relations[i].join.as_ref().is_some_and(|j| j.kind == JoinKind::Cross);
    let needed_by_later = |i: usize| {
        plan.relations[i + 1..m]
            .iter()
            .any(|r| r.join.as_ref().is_some_and(|j| j.kind == JoinKind::Inner && j.left_rel == i))
    };
    // Start from the second relation when the first is only cross-joined to
    // it and the joins after are keyed on the second.
    // The first relation keyed to a later one starts nothing: the plan
    // starts from the relation its keys lead back to.
    let root = |mut i: usize| {
        for _ in 0..n {
            match &plan.relations[i].join {
                Some(j) if j.kind == JoinKind::Inner => i = j.left_rel,
                _ => break,
            }
        }
        i
    };
    let seed = if plan.relations[0].join.as_ref().is_some_and(|j| j.kind == JoinKind::Inner) {
        root(0)
    } else if is_cross(1) && needed_by_later(1) && !needed_by_later(0) {
        1
    } else {
        0
    };
    let deferred = |i: usize| i != seed && (is_cross(i) || i == 0);
    let mut order = Vec::with_capacity(n);
    let mut done = vec![false; n];
    order.push(seed);
    done[seed] = true;
    // A relation joins after the one it is keyed on: a deferred one joins
    // just before it, and one keyed on a later relation
    // (`lift_where_equalities`) after that relation and what it is keyed on.
    fn place(plan: &JoinPlan, i: usize, done: &mut [bool], order: &mut Vec<usize>, depth: usize) {
        if done[i] || depth > plan.relations.len() {
            return;
        }
        done[i] = true;
        if let Some(j) = &plan.relations[i].join
            && j.kind == JoinKind::Inner
        {
            place(plan, j.left_rel, done, order, depth + 1);
        }
        order.push(i);
    }
    for i in 0..m {
        if done[i] || deferred(i) {
            continue;
        }
        place(plan, i, &mut done, &mut order, 0);
    }
    for (i, d) in done.iter_mut().enumerate() {
        if !*d {
            order.push(i);
            *d = true;
        }
    }
    if order != natural() {
        log::debug!("join order {order:?}: cross joins after the inner joins that do not need them");
    }
    order
}

/// The memory of the tuples a step left, whose own room ended with it.
fn room_for_tuples(slots: &Vec<u32>) -> Result<crate::core::large_memory::Growth, String> {
    let mut room = crate::core::large_memory::Growth::in_engine();
    room.reach(4 * slots.capacity() as u64)?;
    Ok(room)
}

/// Executes the join over already-scanned per-relation rows.
///
/// `scanned[i]` holds the rows of `plan.relations[i]`. Relations must be joined
/// in declaration order, each to one that precedes it, which is what the `FROM`
/// clause guarantees.
///
/// The error is returned rather than swallowed: a post-join predicate that
/// fails to compile used to produce an empty result, which reads as a query
/// that matched nothing rather than one that never ran.
pub fn combine<'a>(plan: &JoinPlan, scanned: &'a [RowSet]) -> Result<Joined<'a>, String> {
    if plan.relations.is_empty() || scanned.is_empty() {
        return Ok(Joined::empty(scanned));
    }
    if scanned.len() < plan.relations.len() {
        return Err(format!(
            "the join has {} relations but {} were scanned",
            plan.relations.len(),
            scanned.len()
        ));
    }
    // `NO_ROW` is `u32::MAX`, so a row index must stay below it. A relation
    // that large could not be materialised anyway — a `Row` is ~1.5 KB.
    if scanned.iter().any(|rows| rows.len() >= NO_ROW as usize) {
        return Err("a relation is too large to join".to_string());
    }

    let width = plan.relations.len();
    let order = execution_order(plan);
    let seed = order[0];
    // The tuples so far, which each step has beside those it makes.
    let mut tuples_room = crate::core::large_memory::Growth::in_engine();
    tuples_room.reach(4 * (scanned[seed].len() * width) as u64)?;
    let mut combined: Vec<u32> = Vec::with_capacity(scanned[seed].len() * width);
    for r in 0..scanned[seed].len() {
        let at = combined.len();
        combined.extend(std::iter::repeat_n(NO_ROW, width));
        combined[at + seed] = r as u32;
    }
    // The relation the reordered plan no longer starts from is joined as
    // the cross join its successor made it (`execution_order`).
    let crossed = JoinedRelation {
        kind: JoinKind::Cross,
        left_rel: seed,
        keys: Vec::new(),
    };

    for &idx in &order[1..] {
        let relation = &plan.relations[idx];
        let join = match relation.join.as_ref() {
            // The first relation keyed to a later one
            // (`lift_where_equalities`) joins on its key like any other.
            Some(join) if idx != 0 || join.kind == JoinKind::Inner => join,
            _ if idx == 0 => &crossed,
            _ => continue,
        };

        // A cross join pairs every combined row with every row of this
        // relation. No key, no hash index — just the product.
        if join.kind == JoinKind::Cross {
            // But for an equality of two expressions in the `WHERE`, which a
            // `RIGHT` or `FULL` join after this one may put a NULL under.
            let padded_later = plan.relations.iter().any(|r| r.join.as_ref().is_some_and(|j| j.kind.nulls_earlier()));
            if let (false, Some(filter)) = (padded_later, plan.post_join.as_ref())
                && let Some(partners) = expression_partners(plan, filter, idx, scanned, width, &mut combined)?
            {
                combined = partners.pairs(idx, width, &combined, None, None)?;
                tuples_room = room_for_tuples(&combined)?;
                continue;
            }
            let right_n = scanned[idx].len();
            let slots = combined.len().checked_mul(right_n).filter(|n| *n <= join_slots_limit());
            let Some(slots) = slots else {
                return Err(join_too_large(width));
            };
            let mut room = crate::core::large_memory::Growth::in_engine();
            room.reach(4 * slots as u64)?;
            let mut next: Vec<u32> = Vec::new();
            next.try_reserve_exact(slots).map_err(|_| join_too_large(width))?;
            for tuple in combined.chunks_exact(width) {
                turn(A_PAIR)?;
                for r in 0..right_n {
                    if r % 1024 == 1023 {
                        turn(1024 * A_PAIR)?;
                    }
                    let at = next.len();
                    next.extend_from_slice(tuple);
                    next[at + idx] = r as u32;
                }
            }
            combined = next;
            tuples_room = room;
            continue;
        }

        // Resolve every key column to the write order the scanned rows carry,
        // and to its NULL companion when the column is nullable.
        let companion = |rel: &Relation, name: &str| -> Option<u64> {
            rel.fetch_columns
                .iter()
                .find(|f| {
                    crate::core::rql::nullable::is_flag(&f.name)
                        && f.name.len() > crate::core::rql::nullable::NULL_FLAG_PREFIX.len()
                        && f.name[crate::core::rql::nullable::NULL_FLAG_PREFIX.len()..]
                            .eq_ignore_ascii_case(name)
                        && !f.is_deleted
                })
                .map(|f| f.write_order)
        };
        let left_relation = &plan.relations[join.left_rel];
        let mut left_keys: Vec<KeyColumn> = Vec::with_capacity(join.keys.len());
        let mut right_keys: Vec<KeyColumn> = Vec::with_capacity(join.keys.len());
        let mut resolved = !join.keys.is_empty();
        for (left_name, right_name) in &join.keys {
            let l = left_relation
                .fetch_columns
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(left_name) && !f.is_deleted)
                .map(|f| {
                    let key = KeyColumn {
                        write_order: f.write_order,
                        flag: companion(left_relation, left_name),
                        document: false,
                        blank_padded: false,
                        legacy_char: f.db_type == DbType::CHAR,
                        number: None,
                        valued: None,
                    };
                    (key, f.db_type == DbType::JSONB, text_kind(f), f.clone())
                });
            let r = relation
                .fetch_columns
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(right_name) && !f.is_deleted)
                .map(|f| {
                    let key = KeyColumn {
                        write_order: f.write_order,
                        flag: companion(relation, right_name),
                        document: false,
                        blank_padded: false,
                        legacy_char: f.db_type == DbType::CHAR,
                        number: None,
                        valued: None,
                    };
                    (key, f.db_type == DbType::JSONB, text_kind(f), f.clone())
                });
            match (l, r) {
                (Some((mut l, l_doc, l_kind, l_field)), Some((mut r, r_doc, r_kind, r_field))) => {
                    if let Some(message) = key_type_mismatch(&l_field, &r_field) {
                        return Err(message);
                    }
                    // Numbers of different types or scales meet by value.
                    if let Some((ln, rn)) = key_numbers(&l_field, &r_field) {
                        l.number = Some(ln);
                        r.number = Some(rn);
                    }
                    // `1 day` meets `24:00:00`, `{1.0}` meets `{1}`.
                    let valued = valued_key(&l_field, &r_field);
                    l.valued = valued;
                    r.valued = valued;
                    // Matched as documents only when both sides are.
                    l.document = l_doc && r_doc;
                    r.document = l_doc && r_doc;
                    // `character(n)` against `character varying`: the
                    // varying side is read without its trailing spaces.
                    l.blank_padded = l_kind == TextKind::Varying && r_kind == TextKind::Padded;
                    r.blank_padded = r_kind == TextKind::Varying && l_kind == TextKind::Padded;
                    left_keys.push(l);
                    right_keys.push(r);
                }
                _ => {
                    resolved = false;
                    break;
                }
            }
        }

        // The `ON` clause's own terms on this relation, for the joins that
        // must still return the rows those terms reject.
        let eligible: Option<Vec<bool>> = match relation.match_condition.as_ref() {
            Some(condition) => Some(
                (0..scanned[idx].len())
                    .map(|r| {
                        scanned[idx]
                            .get(r)
                            .expect("in range")
                            .with_row(|row| {
                                crate::core::rql::expr::eval_cond(
                                    &condition.cond,
                                    row,
                                    &condition.schema,
                                )
                            })?
                    })
                    .collect::<Result<_, _>>()?,
            ),
            None => None,
        };

        // A presence-only probe is exact for a LEFT join whose relation must
        // end up unmatched, as long as nothing after it can resurrect a tuple
        // the anti-join would drop: a later RIGHT/FULL join marks its rows
        // matched by the tuples it sees, so dropping one early would turn its
        // partner into a NULL-padded row that then *passes* `r.k IS NULL`.
        let anti = relation.require_unmatched
            && join.kind == JoinKind::Left
            && plan.relations[idx + 1..]
                .iter()
                .all(|r| r.join.as_ref().is_none_or(|j| !j.kind.nulls_earlier()));

        // `ON` terms over the earlier relations: which tuples so far may match.
        let left_ok: Option<Vec<bool>> = match relation.left_condition.as_ref() {
            Some(filter) => {
                let so_far = Joined {
                    scanned,
                    width,
                    slots: std::mem::take(&mut combined),
                    _room: crate::core::large_memory::Growth::in_engine(),
                };
                let ok = apply_post_join(plan, filter, &so_far)?;
                combined = so_far.slots;
                Some(ok)
            }
            None => None,
        };

        // `ON` terms only a candidate pair can answer: the pairs are made as
        // an inner join would make them, the condition keeps or rejects each,
        // and then the preserved side's tuples or rows left with no pair come
        // out NULL-padded (`Relation::pair_condition`).
        if let Some(pair) = relation.pair_condition.as_ref() {
            let mut room = crate::core::large_memory::Growth::in_engine();
            let partners = match join.keys.is_empty() {
                true => expression_partners(plan, pair, idx, scanned, width, &mut combined)?,
                false => None,
            };
            let candidates: Vec<u32> = if let Some(partners) = partners {
                partners.pairs(idx, width, &combined, eligible.as_deref(), left_ok.as_deref())?
            } else if join.keys.is_empty() {
                let right_n = scanned[idx].len();
                let mut out = Vec::new();
                for (t, tuple) in combined.chunks_exact(width).enumerate() {
                    turn(A_PAIR)?;
                    if left_ok.as_deref().is_some_and(|ok| !ok[t]) {
                        continue;
                    }
                    for r in 0..right_n {
                        if r % 1024 == 1023 {
                            turn(1024 * A_PAIR)?;
                        }
                        if eligible.as_deref().is_some_and(|ok| !ok[r]) {
                            continue;
                        }
                        let at = out.len();
                        out.extend_from_slice(tuple);
                        out[at + idx] = r as u32;
                    }
                    if over_budget(&out) {
                        return Err(join_too_large(width));
                    }
                    room.reach(4 * out.capacity() as u64)?;
                }
                out
            } else if !resolved {
                Vec::new()
            } else {
                keyed_step(
                    JoinKind::Inner,
                    idx,
                    join.left_rel,
                    width,
                    scanned,
                    &combined,
                    eligible.as_deref(),
                    left_ok.as_deref(),
                    false,
                    &left_keys,
                    &right_keys,
                    packed_keys(),
                )?
            };
            // The pairs, once more for the condition, and those it keeps.
            room.reach(12 * candidates.len() as u64)?;
            let pairs = Joined { scanned, width, slots: candidates.clone(), _room: crate::core::large_memory::Growth::in_engine() };
            let keep = apply_post_join(plan, pair, &pairs)?;
            drop(pairs);
            let mut next: Vec<u32> = Vec::with_capacity(candidates.len());
            let mut matched_tuples: ahash::HashSet<&[u32]> = ahash::HashSet::default();
            let mut matched_rows: ahash::HashSet<u32> = ahash::HashSet::default();
            for (t, tuple) in candidates.chunks_exact(width).enumerate() {
                turn(A_ROW)?;
                if keep.get(t).copied().unwrap_or(false) {
                    next.extend_from_slice(tuple);
                    matched_tuples.insert(&tuple[..idx]);
                    matched_rows.insert(tuple[idx]);
                }
            }
            if matches!(join.kind, JoinKind::Left | JoinKind::Full) {
                for tuple in combined.chunks_exact(width) {
                    turn(A_ROW)?;
                    if !matched_tuples.contains(&tuple[..idx]) {
                        next.extend_from_slice(tuple);
                    }
                }
            }
            if matches!(join.kind, JoinKind::Right | JoinKind::Full) {
                for r in 0..scanned[idx].len() as u32 {
                    if !matched_rows.contains(&r) {
                        let at = next.len();
                        next.extend(std::iter::repeat_n(NO_ROW, width));
                        next[at + idx] = r;
                    }
                }
            }
            combined = next;
            drop(room);
            tuples_room = room_for_tuples(&combined)?;
            continue;
        }

        combined = if !resolved {
            // A join key that was not fetched cannot match anything: an inner
            // join is then empty, a left join keeps its left rows, a right
            // join keeps its right rows, and a full join keeps both.
            hash_step::<&[u8], HeadsByRow>(
                join.kind,
                idx,
                join.left_rel,
                width,
                scanned,
                &combined,
                eligible.as_deref(),
                left_ok.as_deref(),
                anti,
                |_: u32| None,
                |_: u32| None,
            )?
        } else {
            keyed_step(
                join.kind,
                idx,
                join.left_rel,
                width,
                scanned,
                &combined,
                eligible.as_deref(),
                left_ok.as_deref(),
                anti,
                &left_keys,
                &right_keys,
                packed_keys(),
            )?
        };
        tuples_room = room_for_tuples(&combined)?;
    }

    let mut joined = Joined {
        scanned,
        width,
        slots: combined,
        _room: tuples_room,
    };

    // Cross-relation `WHERE` terms are answered here, for the same reason: the
    // combined row is the first thing that has columns from both sides.
    if let Some(filter) = plan.post_join.as_ref() {
        match apply_post_join(plan, filter, &joined) {
            Ok(keep) => joined.retain(|i, _| keep.get(i).copied().unwrap_or(false)),
            Err(e) => {
                // Returning no rows here made a failed predicate look like a
                // query that simply matched nothing — the caller sees success.
                log::error!("post-join predicate failed: {}", e);
                return Err(e);
            }
        }
    }

    // Anti-joins are applied here, after every relation has been matched: the
    // question "did this relation find a row" only has an answer now.
    if plan.relations.iter().any(|r| r.require_unmatched) {
        joined.retain(|_, tuple| {
            plan.relations
                .iter()
                .enumerate()
                .all(|(i, r)| !r.require_unmatched || tuple.get(i).is_none())
        });
    }

    Ok(joined)
}

/// The value an equality of two expressions is met by. Two are `=` exactly
/// where these are the same.
#[derive(PartialEq, Eq, Hash)]
enum Met {
    Text(Vec<u8>),
    Whole(i64),
}

/// Which rows of a relation each tuple so far may pair with
/// ([`expression_partners`]).
struct Partners {
    /// The rows of each value, ascending.
    rows: ahash::HashMap<Met, Vec<u32>>,
    /// Each tuple's value; `None` for a NULL, which meets nothing.
    tuples: Vec<Option<Met>>,
    _room: crate::core::large_memory::Growth,
}

impl Partners {
    /// The pairs, as the product of the two sides would have them in order.
    fn pairs(
        &self,
        idx: usize,
        width: usize,
        combined: &[u32],
        eligible: Option<&[bool]>,
        left_ok: Option<&[bool]>,
    ) -> Result<Vec<u32>, String> {
        let mut room = crate::core::large_memory::Growth::in_engine();
        let mut out: Vec<u32> = Vec::new();
        for (t, (tuple, met)) in combined.chunks_exact(width).zip(&self.tuples).enumerate() {
            turn(A_PAIR)?;
            if left_ok.is_some_and(|ok| !ok[t]) {
                continue;
            }
            let Some(rows) = met.as_ref().and_then(|met| self.rows.get(met)) else { continue };
            turn(rows.len() * A_PAIR)?;
            for &r in rows.iter().filter(|r| eligible.is_none_or(|ok| ok[**r as usize])) {
                let at = out.len();
                out.extend_from_slice(tuple);
                out[at + idx] = r;
            }
            if over_budget(&out) {
                return Err(join_too_large(width));
            }
            room.reach(4 * out.capacity() as u64)?;
        }
        Ok(out)
    }
}

/// The rows of relation `idx` that each tuple of `combined` may pair with, by
/// an equality `filter` requires between an expression over the tuple and one
/// over the row: `ON a.x || '1' = b.y`. Every pair was made and asked, which
/// for the rows of a table without a key, met by the text of the whole row
/// (`correlated::RowKey`), is their number squared. `None` where there is no
/// such equality, or a value is of another type than text or a whole number.
fn expression_partners(
    plan: &JoinPlan,
    filter: &PostJoinFilter,
    idx: usize,
    scanned: &[RowSet],
    width: usize,
    combined: &mut Vec<u32>,
) -> Result<Option<Partners>, String> {
    use crate::core::rql::expr::{self, Cmp, Cond, Expr, Value};
    let (tuples_n, rows_n) = (combined.len() / width, scanned[idx].len());
    if tuples_n.saturating_mul(rows_n) <= 8 * (tuples_n + rows_n) {
        return Ok(None);
    }
    // (All tuples have the same relations but for one an outer join padded.)
    let joined = |rel: usize| combined.chunks_exact(width).any(|tuple| tuple[rel] != NO_ROW);
    let relation_of = |field: &SchemaField| filter.columns.iter().position(|c| c.contains(&field.write_order));
    let reads = |e: &Expr, this: bool| {
        let columns = expr::columns_of(e);
        !columns.is_empty()
            && repeats(e)
            && columns.iter().all(|c| relation_of(c).is_some_and(|rel| if this { rel == idx } else { rel != idx && joined(rel) }))
    };
    let of_terms = filter.expr_terms.iter().flat_map(|term| match term {
        Cond::And(parts) => parts.as_slice(),
        term => std::slice::from_ref(term),
    });
    let found = of_terms.into_iter().find_map(|term| match term {
        Cond::Cmp(c) if c.cmp == Cmp::Eq => {
            let (left, right) = (&*c.left, c.right.as_deref()?);
            if reads(left, false) && reads(right, true) {
                Some((left, right))
            } else if reads(right, false) && reads(left, true) {
                Some((right, left))
            } else {
                None
            }
        }
        _ => None,
    });
    let Some((of_tuple, of_row)) = found else { return Ok(None) };
    let companions = Companions::new(plan, &filter.columns);
    let mut room = crate::core::large_memory::Growth::in_engine();
    let mut held = 0u64;
    let mut met_by = |e: &Expr, of: &Joined<'_>| -> Result<Option<Vec<Option<Met>>>, String> {
        let mut out = Vec::with_capacity(of.len());
        for tuple in of.iter() {
            let row = combined_row_with(plan, &filter.columns, &companions, tuple);
            out.push(match expr::eval(e, &row, &filter.schema) {
                Ok(Value::Null) => None,
                Ok(Value::Data { bytes, db_type: DbType::STRING }) => {
                    held += bytes.len() as u64;
                    Some(Met::Text(bytes))
                }
                Ok(value @ Value::Data { db_type: DbType::I16 | DbType::I32 | DbType::I64, .. }) => match expr::as_i64(&value) {
                    Some(n) => Some(Met::Whole(n)),
                    None => return Ok(None),
                },
                // One it fails for is told where its pair is asked.
                _ => return Ok(None),
            });
            held += 48;
            room.reach(held)?;
        }
        Ok(Some(out))
    };
    let mut slots = vec![NO_ROW; rows_n * width];
    for r in 0..rows_n {
        slots[r * width + idx] = r as u32;
    }
    let of_rows = Joined { scanned, width, slots, _room: crate::core::large_memory::Growth::in_engine() };
    let Some(row_values) = met_by(of_row, &of_rows)? else { return Ok(None) };
    let so_far =
        Joined { scanned, width, slots: std::mem::take(combined), _room: crate::core::large_memory::Growth::in_engine() };
    let tuples = met_by(of_tuple, &so_far);
    *combined = so_far.slots;
    let Some(tuples) = tuples? else { return Ok(None) };
    // Text meets a number as the comparison reads it.
    let kinds = |of: &[Option<Met>]| {
        let text = of.iter().flatten().any(|m| matches!(m, Met::Text(_)));
        (text, of.iter().flatten().any(|m| matches!(m, Met::Whole(_))))
    };
    let (of_rows, of_tuples) = (kinds(&row_values), kinds(&tuples));
    if (of_rows.0 || of_tuples.0) && (of_rows.1 || of_tuples.1) {
        return Ok(None);
    }
    let mut rows: ahash::HashMap<Met, Vec<u32>> = ahash::HashMap::default();
    for (r, met) in row_values.into_iter().enumerate() {
        if let Some(met) = met {
            rows.entry(met).or_default().push(r as u32);
        }
    }
    Ok(Some(Partners { rows, tuples, _room: room }))
}

/// Whether `e` is made of what gives a row the same value each time it is
/// asked, and does nothing else.
fn repeats(e: &crate::core::rql::expr::Expr) -> bool {
    use crate::core::rql::expr::{Expr, TextFunc};
    use crate::core::rql::pg_functions::{PgFunc, more};
    match e {
        Expr::Column(_) | Expr::Literal { .. } | Expr::Null | Expr::JsonPath { .. } => true,
        Expr::Cast(value, _) | Expr::NumericCast { value, .. } | Expr::TypmodCast { value, .. } => repeats(value),
        Expr::Concat(a, b) | Expr::Arith(a, _, b) | Expr::Mod(a, b) | Expr::NullIf(a, b) => repeats(a) && repeats(b),
        Expr::Coalesce(args) => args.iter().all(repeats),
        Expr::Call(func, args) => {
            let known = match func {
                TextFunc::Replace | TextFunc::Lower | TextFunc::Upper | TextFunc::CiKey | TextFunc::CiAiKey | TextFunc::Length => true,
                TextFunc::Pg(PgFunc::More(index)) => more::name(*index) == crate::core::rql::records::TYPE_NAME,
                _ => false,
            };
            known && args.iter().all(repeats)
        }
        _ => false,
    }
}

/// Evaluates the post-join predicate over each combined tuple.
///
/// The tuple is flattened into one synthetic row laid out to `filter.schema`,
/// then run through the ordinary per-row evaluator — the same one a
/// single-table `WHERE` uses, so a cross-relation predicate means exactly what
/// it would mean there. A relation left unmatched by an outer join contributes
/// empty values, which is how a NULL is stored.
fn apply_post_join(
    plan: &JoinPlan,
    filter: &PostJoinFilter,
    combined: &Joined<'_>,
) -> Result<Vec<bool>, String> {
    use crate::core::processor::concurrent_processor::ConcurrentProcessor;
    use crate::core::processor::concurrent_processor::RowView;
    use crate::core::processor::transformer::TransformerProcessor;

    if combined.is_empty() {
        return Ok(Vec::new());
    }

    let schema_sv: SmallVec<[SchemaField; 20]> = filter.schema.iter().cloned().collect();
    let schema_arc = rclite::Arc::new(schema_sv);
    let (no_filter, tokens) =
        ConcurrentProcessor::prepare_query(&filter.where_clause, &schema_arc)?;
    if no_filter && filter.expr_terms.is_empty() {
        return Ok(vec![true; combined.len()]);
    }

    // Only when there is something for it to compile. Every term may have gone
    // to the expression evaluator, leaving an empty clause — and compiling an
    // empty plan fails, which `combine` used to turn into zero rows.
    let mut transformers = SmallVec::new();
    let mut intermediates = SmallVec::new();
    let mut processor = TransformerProcessor::new(&mut transformers, &mut intermediates);
    let compiled;
    if !no_filter {
        compiled = ConcurrentProcessor::compile_query_plan(&schema_arc, &tokens)?;
        processor.load_plan(&compiled);
    }

    let mut out = Vec::with_capacity(combined.len());
    let mut bool_buffer: SmallVec<[(bool, Option<crate::core::processor::transformer::Next>); 20]> =
        SmallVec::new();

    let companions = Companions::new(plan, &filter.columns);
    for (t, tuple) in combined.iter().enumerate() {
        stop_if_cancelled(t)?;
        let row = combined_row_with(plan, &filter.columns, &companions, tuple);
        let mut map: SmallVec<[u8; 32]> = SmallVec::new();
        map.resize(filter.schema.len(), u8::MAX);
        for (pos, column) in row.columns.iter().enumerate() {
            let wo = column.schema_id as usize;
            // `u8::MAX` is the absent sentinel, so a position at or past it
            // cannot be stored — truncating it read another column's bytes.
            // `build_post_join_filter` sends every term of a row that wide to
            // the expression evaluator, so the tokenizer never sees one; this
            // refuses rather than answers if that ever stops being true.
            if pos >= u8::MAX as usize {
                if !no_filter {
                    return Err(format!(
                        "a post-join predicate over {} combined columns cannot be evaluated by \
                         the predicate engine, which addresses at most {}",
                        row.columns.len(),
                        u8::MAX - 1
                    ));
                }
                break;
            }
            if wo < map.len() {
                map[wo] = pos as u8;
            }
        }

        let mut matched = if no_filter {
            true
        } else {
            processor
                .execute_row(&RowView::new(&row, &map), &mut bool_buffer)
                // In words the wire maps (`InexactNumeric` reached the client
                // as the XX000 "InexactNumeric").
                .map_err(|e| e.to_string())?
        };

        // Both halves must hold. The synthetic row is addressed by write order,
        // which is exactly how the evaluator looks a column up.
        if matched {
            for condition in &filter.expr_terms {
                if !crate::core::rql::expr::eval_cond(condition, &row, &filter.schema)? {
                    matched = false;
                    break;
                }
            }
        }
        out.push(matched);
    }

    Ok(out)
}

/// What projecting one tuple needs that is the same for every tuple, resolved
/// once per statement.
pub struct Projector<'p> {
    plan: &'p JoinPlan,
    /// Each fetched item's NULL companion, found once rather than by a name
    /// search per output cell.
    item_flags: Vec<Option<u64>>,
    /// An expression in the select list is evaluated against the combined row,
    /// which is the first thing that has columns from both sides — built per
    /// tuple only when something needs it.
    wants_combined: bool,
    /// Each expression item's display scale ([`JoinPlan::output_scales`]),
    /// which its NUMERIC value is rounded to, found once per statement.
    display_scales: Vec<Option<u32>>,
    /// Each expression item read exactly ([`crate::core::rql::expr::output_is_wide`]),
    /// decided once per statement.
    wide: Vec<bool>,
    layout_companions: Option<Companions>,
    /// The first expression failure, reported once by [`Projector::report`].
    expression_failure: Option<String>,
}

impl<'p> Projector<'p> {
    pub fn new(plan: &'p JoinPlan) -> Self {
        let item_flags: Vec<Option<u64>> = plan
            .items
            .iter()
            .map(|item| {
                if item.literal.is_some() || item.scalar.is_some() || item.expr.is_some() {
                    return None;
                }
                plan.relations.get(item.rel).and_then(|relation| {
                    relation
                        .fetch_columns
                        .iter()
                        .find(|f| {
                            crate::core::rql::nullable::is_flag(&f.name)
                                && f.name.len() > crate::core::rql::nullable::NULL_FLAG_PREFIX.len()
                                && f.name[crate::core::rql::nullable::NULL_FLAG_PREFIX.len()..]
                                    .eq_ignore_ascii_case(&item.field.name)
                        })
                        .map(|flag| flag.write_order)
                })
            })
            .collect();
        Projector {
            plan,
            item_flags,
            wants_combined: plan.items.iter().any(|i| i.expr.is_some()),
            display_scales: plan
                .items
                .iter()
                .map(|i| i.expr.as_ref().and_then(crate::core::rql::expr::display_scale))
                .collect(),
            wide: plan
                .items
                .iter()
                .map(|i| i.expr.as_ref().is_some_and(crate::core::rql::expr::output_is_wide))
                .collect(),
            layout_companions: plan
                .order_layout
                .as_ref()
                .map(|layout| Companions::new(plan, &layout.columns)),
            expression_failure: None,
        }
    }

    /// One output row for one tuple. Output columns are positional: column `i`
    /// is `plan.items[i]`, with `schema_id == i`.
    pub fn row(&mut self, tuple: Tuple<'_>) -> Row {
        let plan = self.plan;
        must_turn(A_ROW * (1 + plan.items.len()));
        let synthetic = match (
            self.wants_combined,
            plan.order_layout.as_ref(),
            self.layout_companions.as_ref(),
        ) {
            (true, Some(layout), Some(companions)) => {
                Some(combined_row_with(plan, &layout.columns, companions, tuple))
            }
            _ => None,
        };
        let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
        for (i, item) in plan.items.iter().enumerate() {
            // An expression fills the position it was written in, and carries
            // its own type: a NULL result has to leave as a NULL rather than as
            // the declared type's zeroes.
            if let Some(expr) = item.expr.as_ref() {
                let (bytes, column_type) = match (synthetic.as_ref(), plan.order_layout.as_ref()) {
                    (Some(row), Some(layout)) => {
                        match crate::core::rql::expr::eval_output_planned(expr, self.wide[i], row, &layout.schema) {
                            // Coerced to the type this item was *described* as.
                            // The row description is sent before any row, and a
                            // payload of a different width than the type it was
                            // announced under is read as NULL — the value is
                            // not mislabelled, it is lost. `t.b + 1` widened to
                            // `int8` while the description still said `int4`,
                            // and the column arrived empty.
                            Ok(value) => {
                                let declared = item.field.db_type.clone();
                                let coerced = if value.db_type() == Some(&declared) {
                                    Ok(value)
                                } else {
                                    crate::core::rql::expr::cast(value, &declared)
                                }
                                .and_then(|value| {
                                    crate::core::rql::expr::at_display_scale(
                                        value,
                                        self.display_scales[i],
                                    )
                                });
                                match coerced {
                                    Ok(crate::core::rql::expr::Value::Data { bytes, db_type }) => {
                                        (bytes, db_type)
                                    }
                                    Ok(crate::core::rql::expr::Value::Null) => {
                                        (Vec::new(), DbType::NULL)
                                    }
                                    Err(e) => {
                                        self.expression_failure.get_or_insert(e);
                                        (Vec::new(), DbType::NULL)
                                    }
                                }
                            }
                            Err(e) => {
                                self.expression_failure.get_or_insert(e);
                                (Vec::new(), DbType::NULL)
                            }
                        }
                    }
                    _ => (Vec::new(), DbType::NULL),
                };
                columns.push(Column {
                    schema_id: crate::core::row::row::schema_id_of(i as u64),
                    data: mb_from(&bytes),
                    column_type,
                });
                continue;
            }
            let data = if let Some(bytes) = item.literal.as_ref() {
                mb_from(bytes)
            } else if let Some(func) = item.scalar {
                // Evaluated here, inside the per-row loop, for the same reason
                // the single-table path does: a value computed once would be
                // repeated in every row.
                mb_from(&func.evaluate())
            } else {
                tuple
                    .get(item.rel)
                    .and_then(|r| r.column(item.field.write_order))
                    .map(|(bytes, _)| mb_from(bytes))
                    .unwrap_or_default()
            };

            // A NULL leaves the join as a NULL.
            //
            // The output row was built with each column's *declared* type
            // whatever the value, and a NULL is recorded by a companion column
            // rather than by the bytes — a NULL fixed-width column holds its
            // type's zeroes. So a NULL integer left the join as `0` and a NULL
            // text as `''`: not a formatting slip, a different value, with
            // nothing reporting it. `LEFT JOIN` was the worse case, because the
            // whole unmatched side arrived as zeroes rather than as NULLs, so
            // "no matching row" and "a matching row full of defaults" became
            // indistinguishable.
            //
            // Only the fetched-column branch: a literal and a scalar function
            // both produce a value by construction.
            let is_null = !(item.literal.is_some() || item.scalar.is_some()) && self.is_null(i, tuple);

            columns.push(Column {
                // Output columns are positional: a joined row has no single
                // schema for its ids to refer to.
                schema_id: crate::core::row::row::schema_id_of(i as u64),
                // Without the zeroes a stored NULL holds: to DISTINCT it is
                // the NULL of a row that matched nothing.
                data: if is_null { Default::default() } else { data },
                column_type: if is_null {
                    DbType::NULL
                } else {
                    item.field.db_type.clone()
                },
            });
        }
        Row {
            position: 0,
            columns,
            length: 0,
        }
    }

    /// Whether item `i`, a fetched column, is NULL in `tuple`.
    fn is_null(&self, i: usize, tuple: Tuple<'_>) -> bool {
        match tuple.get(self.plan.items[i].rel) {
            // The relation contributed no row at all — an outer join
            // that matched nothing. Every column of it is NULL.
            None => true,
            Some(r) => self.item_flags[i]
                .and_then(|flag| {
                    r.column(flag)
                        .map(|(b, _)| crate::core::rql::nullable::flag_is_set(b))
                })
                .unwrap_or(false),
        }
    }

    /// The cell [`Projector::row`] makes of item `i`, a fetched column, read
    /// in place: its bytes and its type.
    fn cell<'t>(&self, i: usize, tuple: Tuple<'t>) -> (&'t [u8], DbType) {
        let item = &self.plan.items[i];
        let bytes = tuple.get(item.rel).and_then(|r| r.column(item.field.write_order)).map_or(&[][..], |(bytes, _)| bytes);
        let ty = if self.is_null(i, tuple) { DbType::NULL } else { item.field.db_type.clone() };
        (bytes, ty)
    }

    /// Whether projecting a tuple does no more than copy its cells: nothing
    /// is computed that could fail, or give another value the next time.
    fn only_copies(&self) -> bool {
        self.plan.items.iter().all(|i| i.expr.is_none() && i.scalar.is_none())
    }

    /// The first expression failure, as the statement's error.
    ///
    /// It used to be logged while the column went out NULL in every row it
    /// failed for, and the statement succeeded: `UPDATE … SET s = w.a + 1
    /// FROM w …` stored that NULL, a join SELECT returned it as data. A
    /// failing expression fails the statement, as it does on one table and as
    /// an aggregate's argument does.
    pub fn finish(&self) -> Result<(), String> {
        match self.expression_failure.as_ref() {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }
}

fn mb_from(bytes: &[u8]) -> crate::memory_pool::MemoryBlock {
    let mut mb = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
    if !bytes.is_empty() {
        mb.into_slice_mut().copy_from_slice(bytes);
    }
    mb
}

/// Projects combined tuples into output rows, then sorts and pages them.
///
/// [`project_serialized`], decoded. For the paths that must still edit rows
/// after projecting — hydrating a shredded JSON column — and for tests.
pub fn project(plan: &JoinPlan, combined: Joined<'_>) -> Result<Vec<Row>, String> {
    let mut bytes = Vec::new();
    project_serialized(plan, &combined, &mut bytes)?;
    Ok(crate::core::row::row::vec_into_rows(&bytes).expect("rows this function serialized"))
}

/// Projects combined tuples into serialized output rows appended to `out`,
/// sorted, de-duplicated and paged.
///
/// Each output row is built, serialized and dropped, so what is resident is
/// the compact serialized rows and a `u32` per row — never a `Vec<Row>` of
/// 1.5 KB elements. `ORDER BY` sorts row indices, not rows (an expression sort
/// used to move a 1584-byte `(keys, Row)` element per swap), and `DISTINCT`
/// keeps a hash table of row indices rather than a byte copy of every row.
///
/// Where nothing sorts or merges the rows, an error leaves in `out` the rows
/// before the one it was met at.
pub fn project_serialized(plan: &JoinPlan, combined: &Joined<'_>, out: &mut Vec<u8>) -> Result<(), String> {
    let mut pieces = Pieces::of(plan, combined)?;
    let mut room = crate::core::large_memory::Growth::in_engine();
    while pieces.fill(combined, out, usize::MAX, &mut room)? {}
    Ok(())
}

/// The rows of [`project_serialized`], some at a time, for who hands them on
/// (`row::row_stream`): joined tuples are a few bytes each, their rows are
/// not.
pub(crate) enum Pieces<'p> {
    /// Nothing reorders or merges rows: each tuple is projected as it is
    /// asked for, from `next` to `end`.
    Projected { projector: Projector<'p>, next: usize, end: usize },
    /// Every row, and those of the answer in its order. `_room` is for the
    /// rows and what was made of them.
    Ordered { rows: Vec<u8>, starts: Vec<usize>, order: std::vec::IntoIter<u32>, _room: crate::core::large_memory::Growth },
}

impl<'p> Pieces<'p> {
    pub(crate) fn of(plan: &'p JoinPlan, combined: &Joined<'_>) -> Result<Pieces<'p>, String> {
        let skip = plan.offset.map_or(0, |o| o as usize);
        let take = plan.limit.map_or(usize::MAX, |l| l as usize);
        // Only the page `OFFSET`/`LIMIT` keep is projected.
        if !reorders(plan) {
            let next = skip.min(combined.len());
            return Ok(Pieces::Projected {
                projector: Projector::new(plan),
                next,
                end: next.saturating_add(take).min(combined.len()),
            });
        }
        let (rows, starts, mut order, room) = ordered_rows(plan, combined)?;
        order.truncate(skip.saturating_add(take));
        order.drain(..skip.min(order.len()));
        Ok(Pieces::Ordered { rows, starts, order: order.into_iter(), _room: room })
    }

    /// Adds rows to `out` until it holds `size` bytes; `false` once there are
    /// no more. At a row that fails, those before it are in `out`. `room` is
    /// asked for what `out` takes, and is its owner's: `out` may outlive this.
    pub(crate) fn fill(&mut self, combined: &Joined<'_>, out: &mut Vec<u8>, size: usize, room: &mut crate::core::large_memory::Growth) -> Result<bool, String> {
        match self {
            Pieces::Projected { projector, next, end } => {
                while *next < *end {
                    if out.len() >= size {
                        return Ok(true);
                    }
                    stop_if_cancelled(*next)?;
                    let row = projector.row(combined.tuple(*next));
                    projector.finish()?;
                    row.extend_serialized(out);
                    *next += 1;
                    room.reach(out.capacity() as u64)?;
                }
            }
            Pieces::Ordered { rows, starts, order, .. } => {
                while out.len() < size {
                    let Some(i) = order.next() else { return Ok(false) };
                    let i = i as usize;
                    let end = starts.get(i + 1).copied().unwrap_or(rows.len());
                    let row = &rows[starts[i]..end];
                    turn(A_ROW + row.len())?;
                    out.extend_from_slice(row);
                    room.reach(out.capacity() as u64)?;
                }
                return Ok(order.len() > 0);
            }
        }
        Ok(false)
    }
}

/// The columns a joined result is sorted by, by their positions in it.
fn projected_sort_keys(plan: &JoinPlan) -> Vec<(usize, bool, DbType)> {
    // A key addresses a projected column by position, so it is resolved once
    // here rather than per comparison.
    plan.order_by
        .iter()
        .filter_map(|(rel, field, descending)| {
            let idx = plan.items.iter().position(|i| {
                i.reads_column() && i.rel == *rel && i.field.write_order == field.write_order
            })?;
            Some((idx, *descending, field.db_type.clone()))
        })
        .collect()
}

/// Whether the rows of a joined result are not its tuples' in their order.
fn reorders(plan: &JoinPlan) -> bool {
    if plan.order_exprs.is_empty() {
        plan.distinct || !projected_sort_keys(plan).is_empty()
    } else {
        plan.distinct || plan.order_layout.is_some()
    }
}

/// The rows of a joined result that are sorted or merged, where each starts,
/// which are its answer in which order, before `OFFSET` and `LIMIT`, and the
/// memory they take.
#[allow(clippy::type_complexity)]
fn ordered_rows(
    plan: &JoinPlan,
    combined: &Joined<'_>,
) -> Result<(Vec<u8>, Vec<usize>, Vec<u32>, crate::core::large_memory::Growth), String> {
    // What the rows made here take, asked for as they grow.
    let mut room = crate::core::large_memory::Growth::in_engine();
    let mut projector = Projector::new(plan);
    let sort_keys = projected_sort_keys(plan);
    // A page of the ordered rows: the rest is not built, or not kept.
    let keep = plan.limit.map_or(u64::MAX, |limit| limit.saturating_add(plan.offset.unwrap_or(0)));
    let keep = usize::try_from(keep).unwrap_or(usize::MAX);
    if !plan.distinct && keep < combined.len() {
        let (rows, starts) = project_page(plan, combined, projector, &sort_keys, keep, &mut room)?;
        let order = (0..starts.len() as u32).collect();
        return Ok((rows, starts, order, room));
    }
    let mut rows: Vec<u8> = Vec::with_capacity(combined.len() * 32);
    let mut starts: Vec<usize> = Vec::with_capacity(combined.len());
    for (t, tuple) in combined.iter().enumerate() {
        stop_if_cancelled(t)?;
        starts.push(rows.len());
        projector.row(tuple).extend_serialized(&mut rows);
        room.reach((rows.capacity() + 12 * starts.len()) as u64)?;
    }
    let mut held = (rows.capacity() + 12 * starts.len()) as u64;
    projector.finish()?;
    let row_at = |i: u32| -> &[u8] {
        let i = i as usize;
        let end = starts.get(i + 1).copied().unwrap_or(rows.len());
        &rows[starts[i]..end]
    };

    // Sorting runs here rather than in the scan, because the order is over the
    // combined rows and a per-relation sort would not survive the join. Both
    // sorts are stable over the scan order, as the row sorts they replace were.
    let mut order: Vec<u32> = (0..starts.len() as u32).collect();
    if !plan.order_exprs.is_empty() {
        if let Some(layout) = plan.order_layout.as_ref() {
            let directions: Vec<(bool, Option<bool>)> = plan
                .order_exprs
                .iter()
                .map(|(_, descending, nulls)| (*descending, *nulls))
                .collect();
            // Evaluated once per row up front: a comparator must not fail, and
            // re-evaluating inside one would be quadratic anyway.
            let companions = Companions::new(plan, &layout.columns);
            let mut failure: Option<String> = None;
            let mut keys: Vec<Vec<crate::core::rql::expr::Value>> = Vec::with_capacity(order.len());
            let wide: Vec<bool> =
                plan.order_exprs.iter().map(|(e, _, _)| crate::core::rql::expr::output_is_wide(e)).collect();
            for index in 0..combined.len() {
                stop_if_cancelled(index)?;
                let synthetic =
                    combined_row_with(plan, &layout.columns, &companions, combined.tuple(index));
                let mut values = Vec::with_capacity(plan.order_exprs.len());
                for ((expr, _, _), wide) in plan.order_exprs.iter().zip(&wide) {
                    match crate::core::rql::expr::eval_output_planned(expr, *wide, &synthetic, &layout.schema) {
                        Ok(value) => values.push(value),
                        Err(e) => {
                            // A key that cannot be computed fails the
                            // statement. It sorted as NULL and was logged, so
                            // the rows came back in an order nobody asked for.
                            failure.get_or_insert(e);
                            values.push(crate::core::rql::expr::Value::Null);
                        }
                    }
                }
                held += 24 + values.iter().map(crate::core::rql::expr::Value::held).sum::<u64>();
                room.reach(held)?;
                keys.push(values);
            }
            if let Some(e) = failure {
                return Err(e);
            }
            sort_or_select(&mut order, plan, |a, b| {
                crate::core::rql::expr::compare_key_values(
                    &keys[a as usize],
                    &keys[b as usize],
                    &directions,
                )
            });
        }
    } else if !sort_keys.is_empty() {
        sort_or_select(&mut order, plan, |a, b| {
            let (ra, rb) = (RowRef::Bytes(row_at(a)), RowRef::Bytes(row_at(b)));
            for (idx, descending, ty) in sort_keys.iter() {
                let ord = compare_projected_cells(
                    ra.column(*idx as u64),
                    rb.column(*idx as u64),
                    ty,
                    *descending,
                );
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
    }

    // `SELECT DISTINCT`, applied to the projected columns and *before*
    // `OFFSET`/`LIMIT`: SQL evaluates it first, so `LIMIT 10` over a distinct
    // set means ten distinct rows, not however many of the first ten differed.
    //
    // Two rows are the same when their serialized forms are: every column
    // holds the same bytes and the same type (the schema ids are positions,
    // equal in every row). The type is part of it because a NULL arrives as
    // empty bytes typed `NULL`, and an empty string is empty bytes typed
    // `STRING` — telling those apart is what keeps a NULL from collapsing into
    // an empty value. The first of each group is kept, so an `ORDER BY` that
    // has already run is not disturbed.
    //
    // A column whose equal values may be stored as different bytes is the
    // exception (`{"a":1}` and `{"a":1.0}`, 1.0 and 1.00, 0 and -0, `1 day`
    // and `24:00:00`): with one in the select list each row is keyed by
    // `value_key` instead, built once per row.
    if plan.distinct {
        let state = ahash::RandomState::new();
        let document = |position: usize| {
            plan.items
                .get(position)
                .is_some_and(|item| item.field.db_type == DbType::JSONB)
        };
        // A NUMERIC column with a declared scale has one form per value.
        let declared_scale = |position: usize| {
            plan.items.get(position).is_some_and(|item| {
                item.field.db_type == DbType::DECIMAL
                    && item.reads_column()
                    && !crate::core::value_codec::keeps_own_scale(&item.field)
            })
        };
        let by_value = plan.items.iter().enumerate().any(|(position, item)| {
            crate::core::value_codec::needs_equality_key(&item.field.db_type) && !declared_scale(position)
        });
        // The keys end to end, and where each ends.
        let value_keys: Option<(Vec<u8>, Vec<usize>)> = by_value
            .then(|| -> Result<_, String> {
                let mut keys: Vec<u8> = Vec::with_capacity(rows.len());
                let mut ends: Vec<usize> = Vec::with_capacity(starts.len());
                for i in 0..starts.len() as u32 {
                    let row = row_at(i);
                    turn(A_ROW + row.len())?;
                    if !crate::core::row::row::push_value_key(row, document, declared_scale, &mut keys) {
                        keys.extend_from_slice(row);
                    }
                    ends.push(keys.len());
                    room.reach(held + (keys.capacity() + 8 * ends.capacity()) as u64)?;
                }
                Ok((keys, ends))
            })
            .transpose()?;
        let key_at = |i: u32| -> &[u8] {
            match value_keys.as_ref() {
                Some((keys, ends)) => {
                    let i = i as usize;
                    let start = if i == 0 { 0 } else { ends[i - 1] };
                    &keys[start..ends[i]]
                }
                None => row_at(i),
            }
        };
        let mut seen: hashbrown::HashTable<u32> = hashbrown::HashTable::with_capacity(order.len());
        order.retain(|i| {
            let row = key_at(*i);
            must_turn(A_ROW + row.len());
            let hash = state.hash_one(row);
            if seen.find(hash, |j| key_at(*j) == row).is_some() {
                return false;
            }
            seen.insert_unique(hash, *i, |j| state.hash_one(key_at(*j)));
            true
        });
    }

    Ok((rows, starts, order, room))
}

/// A joined tuple that may be on the page [`project_page`] makes.
struct Candidate {
    /// Its place in scan order, which ties are left in.
    at: usize,
    /// Its values of `order_exprs`; empty where a column orders the rows,
    /// which is read from the tuple.
    keys: Vec<crate::core::rql::expr::Value>,
    /// Its output row, when that had to be made to be judged; else empty.
    row: Vec<u8>,
}

/// The rows of [`ordered_rows`], and where each starts, of a statement whose
/// page is its first `keep` rows in order, fewer than there are, `OFFSET`
/// counted in: only so many are
/// held at a time (twice as many, so that each round of dropping the rest
/// pays for itself), with their keys. The page is the one a stable sort of
/// every row begins with.
///
/// Every key is still computed, and every output row whose items compute
/// something: one that fails fails the statement wherever its row sorts, and
/// a volatile function is called as often as before.
fn project_page(
    plan: &JoinPlan,
    combined: &Joined<'_>,
    mut projector: Projector<'_>,
    sort_keys: &[(usize, bool, DbType)],
    keep: usize,
    room: &mut crate::core::large_memory::Growth,
) -> Result<(Vec<u8>, Vec<usize>), String> {
    use crate::core::rql::expr;
    let copies = projector.only_copies();
    let directions: Vec<(bool, Option<bool>)> =
        plan.order_exprs.iter().map(|(_, descending, nulls)| (*descending, *nulls)).collect();
    // (Terms with no layout to compute them over leave the scan's order.)
    let by_expression = if plan.order_exprs.is_empty() { None } else { plan.order_layout.as_ref() };
    let computed = by_expression.map(|layout| {
        let wide: Vec<bool> = plan.order_exprs.iter().map(|(e, _, _)| expr::output_is_wide(e)).collect();
        (layout, Companions::new(plan, &layout.columns), wide)
    });
    let by_column = plan.order_exprs.is_empty();

    let mut held: Vec<Candidate> = Vec::new();
    let weight = |c: &Candidate| {
        let key = |k: &expr::Value| {
            std::mem::size_of::<expr::Value>() + if let expr::Value::Data { bytes, .. } = k { bytes.len() } else { 0 }
        };
        (std::mem::size_of::<Candidate>() + c.row.len() + c.keys.iter().map(key).sum::<usize>()) as u64
    };
    let mut bytes = 0u64;
    let mut key_failure: Option<String> = None;
    // The last row that would be on the page if there were no more: one that
    // does not sort before it is dropped at once.
    let mut last: Option<usize> = None;
    {
        let compare = |projector: &Projector<'_>, a: &Candidate, b: &Candidate| {
            let ord = if by_column {
                let (ta, tb) = (combined.tuple(a.at), combined.tuple(b.at));
                sort_keys
                    .iter()
                    .map(|(idx, descending, ty)| {
                        compare_projected_cells(Some(projector.cell(*idx, ta)), Some(projector.cell(*idx, tb)), ty, *descending)
                    })
                    .find(|ord| *ord != std::cmp::Ordering::Equal)
                    .unwrap_or(std::cmp::Ordering::Equal)
            } else {
                expr::compare_key_values(&a.keys, &b.keys, &directions)
            };
            ord.then(a.at.cmp(&b.at))
        };
        for (at, tuple) in combined.iter().enumerate() {
            stop_if_cancelled(at)?;
            let made = if copies { None } else { Some(projector.row(tuple)) };
            let mut keys = Vec::new();
            if let Some((layout, companions, wide)) = &computed {
                let synthetic = combined_row_with(plan, &layout.columns, companions, tuple);
                keys.reserve_exact(plan.order_exprs.len());
                for ((term, _, _), wide) in plan.order_exprs.iter().zip(wide) {
                    match expr::eval_output_planned(term, *wide, &synthetic, &layout.schema) {
                        Ok(value) => keys.push(value),
                        Err(e) => {
                            key_failure.get_or_insert(e);
                            keys.push(expr::Value::Null);
                        }
                    }
                }
            }
            if keep == 0 || key_failure.is_some() || projector.expression_failure.is_some() {
                continue;
            }
            let mut candidate = Candidate { at, keys, row: Vec::new() };
            if last.is_some_and(|last| compare(&projector, &candidate, &held[last]).is_ge()) {
                continue;
            }
            if let Some(row) = made {
                row.extend_serialized(&mut candidate.row);
            }
            bytes += weight(&candidate);
            room.reach(bytes)?;
            held.push(candidate);
            if held.len() >= keep.saturating_mul(2).max(64) {
                held.select_nth_unstable_by(keep - 1, |a, b| compare(&projector, a, b));
                held.truncate(keep);
                bytes = held.iter().map(weight).sum();
                last = Some(keep - 1);
            }
        }
        // As the whole sort did: the select list's failure before a key's.
        projector.finish()?;
        if let Some(e) = key_failure {
            return Err(e);
        }
        held.sort_unstable_by(|a, b| compare(&projector, a, b));
    }

    let (mut rows, mut starts) = (Vec::new(), Vec::with_capacity(held.len().min(keep)));
    for candidate in held.into_iter().take(keep) {
        starts.push(rows.len());
        if copies {
            projector.row(combined.tuple(candidate.at)).extend_serialized(&mut rows);
        } else {
            rows.extend_from_slice(&candidate.row);
        }
        room.reach(bytes + rows.capacity() as u64)?;
    }
    projector.finish()?;
    Ok((rows, starts))
}

/// Orders `order` by `cmp`, ties left in scan order — or, when a page without
/// DISTINCT needs only its first `OFFSET + LIMIT` rows, selects those and
/// sorts just them. Breaking ties on the row index makes the comparison total,
/// so the selection returns exactly the stable sort's prefix.
fn sort_or_select(
    order: &mut Vec<u32>,
    plan: &JoinPlan,
    cmp: impl Fn(u32, u32) -> std::cmp::Ordering,
) {
    let total = |a: &u32, b: &u32| {
        must_turn(2 * A_PAIR);
        cmp(*a, *b).then(a.cmp(b))
    };
    let keep = match (plan.distinct, plan.limit) {
        (false, Some(limit)) => plan.offset.unwrap_or(0).saturating_add(limit) as usize,
        _ => usize::MAX,
    };
    if keep == 0 {
        order.clear();
    } else if keep < order.len() {
        order.select_nth_unstable_by(keep - 1, total);
        order.truncate(keep);
        order.sort_unstable_by(total);
    } else {
        order.sort_unstable_by(total);
    }
}

/// Folds the joined tuples straight into the aggregate, one projected row at a
/// time — no `Vec<Row>` of the projection is built first.
pub fn fold_joined(
    plan: &JoinPlan,
    agg: &crate::core::rql::aggregate::AggregatePlan,
    combined: &Joined<'_>,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    let mut projector = Projector::new(plan);
    let mut folder = crate::core::rql::aggregate::Folder::new(agg);
    for (t, tuple) in combined.iter().enumerate() {
        stop_if_cancelled(t)?;
        folder.push(&projector.row(tuple))?;
    }
    projector.finish()?;
    folder.finish_into(out)
}

/// [`fold_joined`] where relation `fold.fact` was folded ahead of the join
/// ([`crate::core::rql::join_fold`]): its rows here are its groups, and each
/// tuple brings its group's accumulators.
pub fn fold_joined_groups(
    plan: &JoinPlan,
    agg: &crate::core::rql::aggregate::AggregatePlan,
    combined: &Joined<'_>,
    fold: &crate::core::rql::join_fold::FactFold,
    groups: &crate::core::rql::aggregate::Folder<'_>,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    let mut projector = Projector::new(plan);
    let mut folder = crate::core::rql::aggregate::Folder::new(agg);
    for (t, tuple) in combined.iter().enumerate() {
        stop_if_cancelled(t)?;
        let Some(group) = tuple.slots.get(fold.fact).filter(|at| **at != NO_ROW) else { continue };
        folder.absorb(&projector.row(tuple), groups, *group as usize)?;
    }
    // What the projection could not compute is an argument the fact's fold
    // has computed already, so nothing it says counts here.
    folder.finish_into(out)
}

/// Whether relation `rel` may be absent from a tuple ([`may_be_unmatched`]).
pub(crate) fn may_be_unmatched_in(plan: &JoinPlan, rel: usize) -> bool {
    let kinds: Vec<Option<JoinKind>> = plan.relations.iter().map(|r| r.join.as_ref().map(|j| j.kind)).collect();
    may_be_unmatched(&kinds, rel)
}

/// Orders two projected cells for one `ORDER BY` key, PostgreSQL's way: a
/// NULL is larger than every value, so it sorts last under `ASC` and first
/// under `DESC`. (An explicit `NULLS FIRST`/`LAST` never reaches here — the
/// planner sends any such term down the expression sort, which honours it.)
///
/// NULL-ness is read from the cell's **type**, which `project` sets from the
/// companion column or from an outer join that matched nothing. Never from
/// the bytes: a matched row's NULL integer holds `0`'s bytes, and reading
/// those sorted it as zero — tied with a real `0` — while an unmatched side,
/// holding no bytes at all, sorted *first* under `ASC`.
#[cfg(test)]
fn compare_projected(
    a: Option<&Column>,
    b: Option<&Column>,
    ty: &DbType,
    descending: bool,
) -> std::cmp::Ordering {
    compare_projected_cells(
        a.map(|c| (c.data.into_slice(), c.column_type.clone())),
        b.map(|c| (c.data.into_slice(), c.column_type.clone())),
        ty,
        descending,
    )
}

/// [`compare_projected`] over cells read in place: bytes and type.
fn compare_projected_cells(
    a: Option<(&[u8], DbType)>,
    b: Option<(&[u8], DbType)>,
    ty: &DbType,
    descending: bool,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let is_null = |c: &Option<(&[u8], DbType)>| c.as_ref().is_none_or(|(_, t)| *t == DbType::NULL);
    let ord = match (is_null(&a), is_null(&b)) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => compare_by_type(
            a.map(|(bytes, _)| bytes).unwrap_or(&[]),
            b.map(|(bytes, _)| bytes).unwrap_or(&[]),
            ty,
        ),
    };
    if descending { ord.reverse() } else { ord }
}

fn compare_by_type(a: &[u8], b: &[u8], ty: &DbType) -> std::cmp::Ordering {
    if a.is_empty() || b.is_empty() {
        // Not a NULL — `compare_projected` has already taken those out — but
        // an empty value, which only text has: `''` sorts before any other
        // string, as its bytes do.
        return a.len().cmp(&b.len());
    }
    // The same comparator the single-table sort uses, so `ORDER BY` means the
    // same thing with and without a join. Note the evaluator's `Less` panics on
    // STRING, so it cannot be used here.
    crate::core::processor::concurrent_processor::compare_bytes_as_type(ty.clone(), a, b)
}

/// A relation reference as written in the `FROM` clause, before its schema is
/// known.
#[derive(Debug, Clone)]
pub struct RelationRef {
    pub table: String,
    pub label: String,
    pub join: Option<RawJoin>,
    /// Its place in the `FROM` clause as written, which `*` follows
    /// ([`planning_order`] may join the relations in another).
    pub written: usize,
}

/// The relation that `name` before a column's dot means: the one called so,
/// and only then one whose table is. In `d x JOIN d ON x.a = d.id`, `d` is
/// the second: matched to the first by its table, the join was every pair of
/// rows under a condition on one of them.
fn relation_named(relations: &[RelationRef], name: &str) -> Option<usize> {
    relations
        .iter()
        .position(|r| r.label.eq_ignore_ascii_case(name))
        .or_else(|| relations.iter().position(|r| r.table.eq_ignore_ascii_case(name)))
}

#[derive(Debug, Clone)]
pub struct RawJoin {
    pub kind: JoinKind,
    /// `ON` terms beyond the join equality, as written.
    ///
    /// Each must reference only the relation being joined, and is applied as a
    /// filter on its scan. That is exact for both join kinds — an `ON` term is
    /// part of what "matches", so a left row whose partner fails it is simply
    /// unmatched and still survives with NULLs. A `WHERE` term is *not* the
    /// same thing and must not be pushed down this way; see `anti_join_column`.
    pub extra: Vec<String>,
    /// `left.column = right.column`, as written, each side qualified.
    pub left_qualified: String,
    pub right_qualified: String,
}

/// Parses the `FROM` clause into its relations and join conditions.
///
/// `text` with its last `n` whitespace-separated words removed.
fn trim_last_words(text: &str, n: usize) -> &str {
    let mut end = text.trim_end().len();
    for _ in 0..n {
        let head = text[..end].trim_end();
        match head.rfind(char::is_whitespace) {
            Some(at) => end = at,
            None => return "",
        }
    }
    text[..end].trim_end()
}

/// Position of the first top-level comma in a `FROM` clause, if any.
fn find_top_level_comma(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    for (i, c) in bytes.iter().enumerate() {
        match quote {
            Some(q) => {
                if *c == q {
                    quote = None;
                }
            }
            None => match *c {
                b'\'' | b'"' => quote = Some(*c),
                // `ARRAY[a, b]` is one item, as `f(a, b)` is.
                b'(' | b'[' => depth += 1,
                b')' | b']' => depth = depth.saturating_sub(1),
                b',' if depth == 0 => return Some(i),
                _ => {}
            },
        }
    }
    None
}

/// Splits a `FROM` clause on top-level commas.
pub(crate) fn split_top_level_commas(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut rest = text;
    while let Some(at) = find_top_level_comma(rest) {
        parts.push(rest[..at].trim().to_string());
        rest = &rest[at + 1..];
    }
    parts.push(rest.trim().to_string());
    parts
}

/// Accepts `FROM a [AS] x JOIN b [AS] y ON x.c = y.d [JOIN …]`, with `INNER`,
/// `LEFT [OUTER]`, `RIGHT [OUTER]`, `FULL [OUTER]` and `CROSS` joins.
pub fn parse_from_clause(from_clause: &str) -> Result<Vec<RelationRef>, String> {
    crate::core::stack_limit::check()?;

    // `FROM a, b` is a cross join written the old way. Each top-level comma
    // starts a new relation that pairs with everything before it; the parts
    // themselves may still contain explicit JOINs, so each is parsed normally
    // and only the *first* relation of each part carries the cross.
    if find_top_level_comma(from_clause).is_some() {
        let mut out: Vec<RelationRef> = Vec::new();
        for (index, part) in split_top_level_commas(from_clause).into_iter().enumerate() {
            let mut refs = parse_from_clause(&part)?;
            if index > 0 {
                if let Some(first) = refs.first_mut() {
                    first.join = Some(RawJoin {
                        kind: JoinKind::Cross,
                        extra: Vec::new(),
                        left_qualified: String::new(),
                        right_qualified: String::new(),
                    });
                }
            }
            out.extend(refs);
        }
        number_as_written(&mut out);
        return Ok(out);
    }

    // Split on the JOIN keywords, keeping which kind introduced each segment.
    let mut segments: Vec<(Option<JoinKind>, String)> = Vec::new();
    let mut cursor = 0usize;
    let mut pending_kind: Option<JoinKind> = None;

    while cursor < from_clause.len() {
        // Whole-word, so `users u\nJOIN domain d` splits like the single-line
        // form. Matching `" JOIN "` literally left the whole clause as one
        // relation, which then reported "the first relation cannot have an ON
        // clause".
        let next = find_keyword(&from_clause[cursor..], "JOIN", 0);
        match next {
            None => {
                segments.push((pending_kind, from_clause[cursor..].trim().to_string()));
                break;
            }
            Some(rel) => {
                let at = cursor + rel;
                // The words immediately before JOIN say what kind it is, and
                // belong to the keyword rather than to the relation.
                let head = from_clause[cursor..at].trim_end();
                let head_upper = head.to_ascii_uppercase();
                // The trailing word says what kind of join it is; it may be
                // separated by any whitespace, including a newline.
                let last_word = head_upper.split_whitespace().last().unwrap_or("");
                let second_last = {
                    let mut it = head_upper.split_whitespace().rev();
                    it.next();
                    it.next().unwrap_or("")
                };
                let (relation_text, kind) = if last_word == "OUTER" && second_last == "LEFT" {
                    (trim_last_words(head, 2), JoinKind::Left)
                } else if last_word == "LEFT" {
                    (trim_last_words(head, 1), JoinKind::Left)
                } else if last_word == "OUTER" && second_last == "RIGHT" {
                    (trim_last_words(head, 2), JoinKind::Right)
                } else if last_word == "RIGHT" {
                    (trim_last_words(head, 1), JoinKind::Right)
                } else if last_word == "OUTER" && second_last == "FULL" {
                    (trim_last_words(head, 2), JoinKind::Full)
                } else if last_word == "FULL" {
                    (trim_last_words(head, 1), JoinKind::Full)
                } else if last_word == "INNER" {
                    (trim_last_words(head, 1), JoinKind::Inner)
                } else if last_word == "CROSS" {
                    (trim_last_words(head, 1), JoinKind::Cross)
                } else {
                    (head, JoinKind::Inner)
                };

                segments.push((pending_kind, relation_text.trim().to_string()));
                pending_kind = Some(kind);
                cursor = at + "JOIN".len();
            }
        }
    }

    let mut out: Vec<RelationRef> = Vec::new();
    for (kind, segment) in segments {
        let (relation_text, on_text) = match find_keyword(&segment, "ON", 0) {
            Some(i) => (
                &segment[..i],
                Some(segment[i + "ON".len()..].trim().to_string()),
            ),
            None => (segment.as_str(), None),
        };

        let (table, label) = split_relation_alias(relation_text)?;

        let join = match (kind, on_text) {
            (None, None) => None,
            (None, Some(_)) => {
                return Err("the first relation cannot have an ON clause".to_string());
            }
            (Some(JoinKind::Cross), None) => Some(RawJoin {
                kind: JoinKind::Cross,
                extra: Vec::new(),
                left_qualified: String::new(),
                right_qualified: String::new(),
            }),
            (Some(_), None) => {
                return Err(format!("JOIN of '{}' is missing its ON condition", table));
            }
            (Some(kind), Some(on)) => {
                // `(a.x, a.y) = (b.x, b.y)`: a condition for each pair.
                let on = crate::core::tokenizer::predicate_rewrite::expand_row_value_comparisons(&on)?;
                let (l, r, extra) = split_on_condition(&on)?;
                Some(RawJoin {
                    kind,
                    extra,
                    left_qualified: l,
                    right_qualified: r,
                })
            }
        };

        let written = out.len();
        out.push(RelationRef { table, label, join, written });
    }

    if out.is_empty() {
        return Err("FROM clause names no relation".to_string());
    }
    Ok(out)
}

fn number_as_written(relations: &mut [RelationRef]) {
    for (at, relation) in relations.iter_mut().enumerate() {
        relation.written = at;
    }
}

fn cross_join() -> RawJoin {
    RawJoin { kind: JoinKind::Cross, extra: Vec::new(), left_qualified: String::new(), right_qualified: String::new() }
}

/// The relations of a `FROM` clause in an order that joining them one after
/// the other answers as SQL reads it.
///
/// A comma binds more loosely than JOIN: `a, b RIGHT JOIN c ON …` is `a`
/// with every row of `(b RIGHT JOIN c)`. Joined left to right it was `(a, b)
/// RIGHT JOIN c`, and a row of `c` with no match came out once, without `a`,
/// not once for each row of `a`. A comma's sides may change places, so an
/// item holding a `RIGHT` or `FULL` join goes first. One place is first: of
/// several such items the others are turned round (`x RIGHT JOIN y` is `y
/// LEFT JOIN x`), and refused where that cannot be done.
pub(crate) fn planning_order(from_clause: &str) -> Result<Vec<RelationRef>, String> {
    let relations = parse_from_clause(from_clause)?;
    let nulls_earlier = |r: &RelationRef| r.join.as_ref().is_some_and(|j| j.kind.nulls_earlier());
    if !relations.iter().any(nulls_earlier) || find_top_level_comma(from_clause).is_none() {
        return Ok(relations);
    }
    let mut items: Vec<Vec<RelationRef>> = Vec::new();
    let mut written = 0;
    for part in split_top_level_commas(from_clause) {
        let mut item = parse_from_clause(&part)?;
        for relation in &mut item {
            relation.written = written;
            written += 1;
        }
        items.push(item);
    }
    let outer: Vec<usize> = (0..items.len()).filter(|&i| items[i].iter().any(nulls_earlier)).collect();
    if outer == [0] {
        return Ok(relations);
    }
    // `x RIGHT JOIN y …` with no other RIGHT or FULL join after it.
    let turns = |item: &[RelationRef]| {
        item.get(1).is_some_and(|r| r.join.as_ref().is_some_and(|j| j.kind == JoinKind::Right))
            && !item[2..].iter().any(nulls_earlier)
    };
    let first = outer.iter().copied().find(|&i| !turns(&items[i])).unwrap_or(outer[0]);
    for &i in outer.iter().filter(|&&i| i != first) {
        let item = &mut items[i];
        if !turns(item) {
            return Err("more than one comma-separated FROM item with a FULL JOIN, or a RIGHT JOIN after another \
                        join, is not supported: write one of them as a subquery"
                .to_string());
        }
        item.swap(0, 1);
        item[1].join = item[0].join.take().map(|j| RawJoin { kind: JoinKind::Left, ..j });
    }
    let head = items.remove(first);
    let mut out = head;
    for mut item in items {
        if let Some(relation) = item.first_mut() {
            relation.join = Some(cross_join());
        }
        out.append(&mut item);
    }
    Ok(out)
}

fn split_relation_alias(text: &str) -> Result<(String, String), String> {
    let mut parts = text.split_whitespace();
    // The last segment outside double quotes, as a one-table read names its
    // relation (`lexer_s1::normalize_table_name`): the catalogue has one
    // namespace. Trimming the quotes off the whole of `"public"."t"` left
    // `public"."t`, and `public.t` was looked up under that name, so a join
    // over schema-qualified tables (an ORM with a default schema writes every
    // one so) failed "relation does not exist" where the same tables, read
    // one at a time, were found.
    let written = parts
        .next()
        .ok_or_else(|| "FROM clause names no relation".to_string())?;
    let last = crate::core::sql_scan::last_name_segment(written);
    let table = match last.strip_prefix('"').and_then(|l| l.strip_suffix('"')) {
        Some(inner) if !inner.is_empty() => inner.replace("\"\"", "\""),
        _ => last.trim_matches('"').to_string(),
    };

    let alias = match parts.next() {
        None => None,
        Some(w) if w.eq_ignore_ascii_case("AS") => parts.next().map(|a| a.trim_matches('"')),
        Some(w) => Some(w.trim_matches('"')),
    };

    let label = alias.map(str::to_string).unwrap_or_else(|| table.clone());
    match word_past_alias(text) {
        Some(word) => Err(format!("syntax error at or near \"{word}\"")),
        None => Ok((table, label)),
    }
}

/// The word behind a relation's name and alias when it begins no clause: in
/// `FROM a, b WHER a.id = b.id` the condition was dropped with it, and every
/// pair answered.
fn word_past_alias(text: &str) -> Option<&str> {
    use crate::core::rql::lock_set::{Tok, is_kw, reserved, tokens_spanned};
    // (A name and an alias are at most three words.)
    text.split_whitespace().nth(2)?;
    let (toks, spans) = tokens_spanned(text);
    let word = |i: usize| matches!(toks.get(i), Some(Tok::Word { .. }));
    let clause = |i: usize| {
        toks.get(i)
            .is_some_and(|t| reserved(t) || ["INTO", "FROM", "TO", "OF", "AT", "SEMI", "ANTI"].iter().any(|w| is_kw(t, w)))
    };
    if !word(0) || clause(0) {
        return None;
    }
    let mut i = 1;
    while toks.get(i) == Some(&Tok::Punct('.')) && word(i + 1) {
        i += 2;
    }
    if toks.get(i) == Some(&Tok::Punct('*')) {
        i += 1;
    }
    let named = toks.get(i).is_some_and(|t| is_kw(t, "AS"));
    if named {
        i += 1;
    }
    if !word(i) || (!named && clause(i)) {
        return None;
    }
    (word(i + 1) && !clause(i + 1)).then(|| &text[spans[i + 1].clone()])
}

/// Each `ON` clause with its bare column names qualified by the one relation
/// in its scope that has the column (the relations joined so far and the one
/// being joined, as PostgreSQL scopes it), and split again into its key and
/// filter terms. `a JOIN b ON id = aid` was refused ("'id' is neither a column
/// nor a value"), though it is the key `a.id = b.aid`; a name two relations
/// in scope have stays bare, and is refused as ambiguous as before.
fn qualify_on_clauses(mut relations: Vec<RelationRef>, schemas: &[SmallVec<[SchemaField; 20]>]) -> Vec<RelationRef> {
    for i in 0..relations.len() {
        let Some(raw) = relations[i].join.as_ref() else { continue };
        if raw.kind == JoinKind::Cross {
            continue;
        }
        let mut terms: Vec<String> = Vec::new();
        if !raw.left_qualified.is_empty() {
            terms.push(format!("{} = {}", raw.left_qualified, raw.right_qualified));
        }
        terms.extend(raw.extra.iter().cloned());
        let qualified: Vec<String> = terms.iter().map(|t| qualify_bare(t, &relations[..=i], &schemas[..=i])).collect();
        if qualified == terms {
            continue;
        }
        // Term by term, so an `OR` inside one keeps its grouping.
        let mut key: Option<(String, String)> = None;
        let mut extra: Vec<String> = Vec::new();
        for term in qualified {
            match split_on_condition(&term) {
                Ok((l, r, _)) if !l.is_empty() && key.is_none() => key = Some((l, r)),
                _ => extra.push(term),
            }
        }
        let raw = relations[i].join.as_mut().expect("checked above");
        let (l, r) = key.unwrap_or_default();
        raw.left_qualified = l;
        raw.right_qualified = r;
        raw.extra = extra;
    }
    relations
}

/// The column names, in lower case, that two of `schemas` have in spellings
/// that differ only by case.
fn names_apart_by_case(schemas: &[SmallVec<[SchemaField; 20]>]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (i, schema) in schemas.iter().enumerate() {
        for field in schema.iter().filter(|f| !f.is_deleted && f.name.bytes().any(|b| b.is_ascii_uppercase())) {
            let apart = schemas.iter().enumerate().any(|(j, other)| {
                j != i && other.iter().any(|f| !f.is_deleted && f.name != field.name && f.name.eq_ignore_ascii_case(&field.name))
            });
            if apart {
                out.push(field.name.to_ascii_lowercase());
            }
        }
    }
    out
}

/// `text` with each bare name of `names` qualified by the one relation that
/// has a column spelled so; `None` when there is none. A name written with a
/// capital and no quotes is left: whether it lost its quotes on the way here
/// is not known.
fn qualify_by_case(
    text: &str,
    relations: &[RelationRef],
    schemas: &[SmallVec<[SchemaField; 20]>],
    names: &[String],
) -> Option<String> {
    use crate::core::rql::whole_rows::{Kind, Text};
    if crate::core::sql_scan::contains_ignore_ascii_case(text, b"select") {
        return None;
    }
    let t = Text::new(text)?;
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    for i in 0..t.t.len() {
        let name = match t.kind(i) {
            Some(Kind::Word) => t.text(i).to_string(),
            Some(Kind::Quoted) => t.name(i)?,
            _ => continue,
        };
        let start = t.t[i].start;
        let beside = (i > 0 && t.text(i - 1) == ".") || t.text(i + 1) == "." || t.paren(i + 1);
        if beside
            || !names.iter().any(|n| n.eq_ignore_ascii_case(&name))
            || (i > 1 && t.text(i - 1) == ":" && t.text(i - 2) == ":")
            || follows_as(&text[..start])
            || crate::core::rql::outer_columns::is_bare_alias(text, start)
        {
            continue;
        }
        let mut owners = (0..relations.len()).filter(|&r| schemas[r].iter().any(|f| !f.is_deleted && f.name == name));
        if let (Some(owner), None) = (owners.next(), owners.next()) {
            edits.push((start, start, format!("{}.", relations[owner].label)));
        }
    }
    (!edits.is_empty()).then(|| crate::core::rql::whole_rows::with_edits(text, edits))
}

/// Whether the text before a word ends in the keyword `AS`: the word is then
/// a type (`CAST(x AS text)`) or an alias, never a column.
fn follows_as(before: &str) -> bool {
    // By bytes: the text may end in a multibyte character (`… = 'ЩЕ'`),
    // inside which a `str` slice two bytes from the end panicked.
    let t = before.trim_end().as_bytes();
    t.len() >= 2
        && t[t.len() - 2..].eq_ignore_ascii_case(b"AS")
        && !t[..t.len() - 2].last().is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')
}

/// A bare name in an `ON` clause that more than one relation in its scope
/// has: PostgreSQL's 42702, where it was reported as no column at all.
fn ambiguous_on(relations: &[RelationRef], schemas: &[SmallVec<[SchemaField; 20]>]) -> Option<String> {
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    for (i, r) in relations.iter().enumerate() {
        let Some(raw) = r.join.as_ref() else { continue };
        let key = format!("{} {}", raw.left_qualified, raw.right_qualified);
        for term in std::iter::once(key.as_str()).chain(raw.extra.iter().map(String::as_str)) {
            let bytes = term.as_bytes();
            let mut at = 0usize;
            while at < bytes.len() {
                let c = bytes[at];
                if c == b'\'' || c == b'"' {
                    at = crate::core::sql_scan::quoted_end(bytes, at, c).min(bytes.len()).max(at + 1);
                    continue;
                }
                if !is_word(c) {
                    at += 1;
                    continue;
                }
                let start = at;
                while at < bytes.len() && is_word(bytes[at]) {
                    at += 1;
                }
                let word = &term[start..at];
                let qualified = start > 0 && bytes[start - 1] == b'.';
                let qualifier = bytes.get(at) == Some(&b'.');
                let call = term[at..].trim_start().starts_with('(');
                if qualified || qualifier || call || c.is_ascii_digit() || follows_as(&term[..start]) {
                    continue;
                }
                let owners = schemas[..=i]
                    .iter()
                    .filter(|s| s.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(word)))
                    .count();
                if owners > 1 {
                    return Some(word.to_string());
                }
            }
        }
    }
    None
}

/// Splits `a.x = b.y` into its two qualified sides.
/// Splits an `ON` clause into the join equality and any extra filter terms.
///
/// `ON a.x = b.y AND b.z = 5` is the shape an ORM emits for a conditional join.
/// The equality between two relations is the hash key; every other term becomes
/// a filter on the relation being joined.
fn split_on_condition(on: &str) -> Result<(String, String, Vec<String>), String> {

    let mut equality: Option<(String, String)> = None;
    let mut extra: Vec<String> = Vec::new();

    // `ON (o.w = n.w AND o.id = n.id)` and `ON (a.x = b.y)`: parentheses
    // around the whole condition, or around one conjunct, hide nothing. Read
    // as one term, the parenthesised equality was never taken for the key,
    // and the join was planned as a cross join under a filter and refused
    // for its size (go-tpc's TPC-C consistency check 3.3.2.5). A group whose
    // parentheses enclose a single term that is not a conjunction (an `OR`)
    // keeps them, as before.
    let mut terms: Vec<String> = Vec::new();
    let mut pending: Vec<String> = required_terms(on);
    pending.reverse();
    while let Some(term) = pending.pop() {
        let trimmed = term.trim();
        let wrapped = trimmed.starts_with('(')
            && crate::core::rql::expr::matching_paren(trimmed, 0) == Some(trimmed.len() - 1);
        if wrapped {
            let inner = &trimmed[1..trimmed.len() - 1];
            let parts = required_terms(inner);
            let single_group = parts.len() == 1 && parts[0].trim().starts_with('(');
            // Shorter than it was written: a branch or a repeated term left.
            let reduced = parts.len() == 1 && squashed(&parts[0]).len() < squashed(inner).len();
            if parts.len() > 1 || single_group || reduced || is_column_equality(inner) {
                for part in parts.into_iter().rev() {
                    pending.push(part);
                }
                continue;
            }
        }
        terms.push(trimmed.to_string());
    }

    for term in terms {
        let term = term.trim().to_string();
        if term.is_empty() {
            continue;
        }
        // The join key is the one equality whose sides are both qualified
        // column references; anything else filters a single relation.
        let is_key = match term.find('=') {
            Some(eq) => {
                let (lq, _) = split_qualified(term[..eq].trim());
                let rhs = term[eq + 1..].trim();
                let (rq, _) = split_qualified(rhs);
                // A *string* literal, not merely a quoted thing. In PostgreSQL
                // single quotes delimit strings and double quotes delimit
                // identifiers, so `"domain"."id"` is a qualified column and
                // treating it as a literal broke every sea-orm join — the ORM
                // quotes every identifier it emits. An unqualified `"Alice"`
                // still fails the `rq.is_some()` test below and lands in
                // `extra`, so dropping the double quote here costs nothing.
                let rhs_is_literal =
                    rhs.starts_with('\'') || rhs.chars().next().is_some_and(|c| c.is_ascii_digit());
                // Both sides a column itself, not an expression over one:
                // `a.doc->>'k' = b.doc->>'k'` splits as the qualifier `a` and
                // the "column" `doc->>'k'`, which the key resolver then
                // looked up by that name and refused. As a filter, an inner
                // join on it is the cross join it is.
                lq.is_some()
                    && rq.is_some()
                    && !rhs_is_literal
                    && is_column_reference(term[..eq].trim())
                    && is_column_reference(rhs)
            }
            None => false,
        };

        if is_key && equality.is_none() {
            let eq = term.find('=').expect("checked above");
            let left = term[..eq].trim().to_string();
            let right = term[eq + 1..].trim().to_string();
            if left.is_empty() || right.is_empty() {
                return Err(format!("join condition '{}' is incomplete", term));
            }
            equality = Some((left, right));
        } else {
            extra.push(term);
        }
    }

    // No column-to-column equality is not fatal. `ON c.relname = 'x' || f(t.id)`
    // is a perfectly good inner join; it simply has no hash key, and an inner
    // join on a predicate is exactly a cross join filtered by that predicate.
    // The caller decides — for an outer join the two are *not* equivalent, so
    // it refuses there.
    let Some((left, right)) = equality else {
        return Ok((String::new(), String::new(), extra));
    };
    Ok((left, right, extra))
}

/// Whether `term` is `x = y` with a column reference on each side: the shape
/// a join key takes, inside parentheses or not.
fn is_column_equality(term: &str) -> bool {
    let Some(eq) = term.find('=') else { return false };
    let (lhs, rhs) = (term[..eq].trim(), term[eq + 1..].trim());
    !matches!(term.as_bytes().get(eq.wrapping_sub(1)), Some(b'<' | b'>' | b'!'))
        && !rhs.starts_with('=')
        && is_column_reference(lhs)
        && is_column_reference(rhs)
}

/// `x BETWEEN 1 AND 2 IS NULL` with what is tested in parentheses, as SQL
/// reads it: `IS` binds looser than every operator before it but `NOT`. As
/// written, the evaluator over joined rows tested the `2`. `None` for a term
/// that needs none, or is no such test. A row, `(a, b) IS NULL`, is null when
/// each of its values is.
fn null_test_of_all(term: &str) -> Option<String> {
    let trimmed = term.trim();
    let head = trimmed.to_ascii_uppercase().strip_suffix("IS NULL")?.trim_end().len();
    let tested = trimmed.get(..head)?;
    let first = tested.get(..3).is_some_and(|w| w.eq_ignore_ascii_case("NOT"));
    if first || is_column_reference(tested) || is_disjunction(tested) {
        return None;
    }
    let inner = strip_enclosing_parens(tested);
    if inner.len() < tested.len() {
        let values = split_top_level_commas(inner);
        return (values.len() > 1).then(|| values.iter().map(|v| format!("({}) IS NULL", v.trim())).collect::<Vec<_>>().join(" AND "));
    }
    Some(format!("({tested}) IS NULL"))
}

/// What a `WHERE` conjunct on the null-supplying side of an outer join means.
enum AntiJoin {
    /// `r.col IS NULL` where `col` cannot be null in a matched row, so the
    /// test is exactly "this relation found no match".
    Unmatched,
    /// Anything else — refused, because evaluating it before the join gives a
    /// different answer and there is no evaluator over combined rows.
    NotApplicable,
}

/// Classifies a conjunct that references only relation `rel`, which sits on the
/// null-supplying side of an outer join.
fn anti_join_column(
    conjunct: &str,
    rel: usize,
    schemas: &[SmallVec<[SchemaField; 20]>],
    join: Option<&JoinedRelation>,
) -> AntiJoin {
    let trimmed = conjunct.trim();
    let upper = trimmed.to_ascii_uppercase();
    let Some(head) = upper.strip_suffix("IS NULL") else {
        // Only `<column> IS NULL` reads "found no match" on the
        // null-supplying side; anything else applied before the join would
        // change which rows count as unmatched.
        return AntiJoin::NotApplicable;
    };
    let column_text = trimmed[..head.trim_end().len()].trim();
    // `a = 1 OR r.id IS NULL` and `NOT r.id IS NULL` end in it too, and say
    // something else: judged after the join.
    if !is_column_reference(column_text) {
        return AntiJoin::NotApplicable;
    }
    let (_, column) = split_qualified(column_text);

    // A nullable column is sound too when it is one of this relation's own
    // equi-join keys and the relation is attached by an INNER or LEFT join:
    // its rows then enter a tuple only by matching, a NULL key never matches
    // (`key_bytes`), so a present row's key is never NULL and `IS NULL` is
    // exactly "found no match". Not for RIGHT/FULL, which keep this relation's
    // unmatched rows — NULL keys included — present in the tuple.
    let own_key = join.is_some_and(|j| {
        matches!(j.kind, JoinKind::Left | JoinKind::Inner)
            && j.keys.iter().any(|(_, right)| right.eq_ignore_ascii_case(&column))
    });
    if own_key {
        return AntiJoin::Unmatched;
    }

    // Otherwise only sound when a matched row cannot itself hold NULL there. A
    // nullable column would make `IS NULL` true for a row that *did* match,
    // which is not the same question.
    match crate::core::rql::nullable::flag_field(&column, &schemas[rel]) {
        // A nullable column: IS NULL cannot tell "no matching row" from
        // "matched with a NULL value".
        Some(_) => AntiJoin::NotApplicable,
        None => AntiJoin::Unmatched,
    }
}

/// True when a term is built only from literals and operators, naming nothing.
///
/// Used to tell `1 = 1` — which is meaningful and constant — from `nmae = 1`,
/// where the identifier is a typo that must still be reported.
fn is_constant_term(term: &str) -> bool {
    // Words that are operators or literals rather than references. A term made
    // only of literals and these is constant: `'' ILIKE '%x%'` is false for
    // every row, exactly as `1 = 0` is.
    //
    // Checked against a list rather than by "does it look like a column",
    // because the point of this function is that a *misspelled* column must not
    // be waved through as a constant — the error it raises is what tells an
    // operator they typed a name wrong.
    const OPERATOR_WORDS: &[&str] = &[
        "and",
        "or",
        "not",
        "is",
        "null",
        "true",
        "false",
        "unknown",
        "like",
        "ilike",
        "similar",
        "to",
        "between",
        "in",
        "escape",
        "collate",
        "distinct",
        "from",
        "contains",
        "icontains",
        "startswith",
        "istartswith",
        "endswith",
        "iendswith",
        "iequals",
        "any",
        "all",
        // A CASE over literals is one value for every row.
        "case",
        "when",
        "then",
        "else",
        "end",
    ];

    let mut quote: Option<char> = None;
    let mut word = String::new();
    let mut ok = true;

    // `next` is the character that ended the word. A word just before `(`
    // that names a function this engine knows is a call, constant when its
    // arguments are (they are scanned as words too): psql's `\d` footer asks
    // `pg_relation_is_publishable('<oid>')` beside a join. `pg_catalog.`
    // qualifies such a call; a relation qualifier is followed by a column
    // name, which still fails.
    let finish_word = |word: &mut String, ok: &mut bool, next: char| {
        if !word.is_empty() {
            // A numeric literal is a value, not a reference —  is the
            // constant this function was originally written for.
            let is_number = word.parse::<f64>().is_ok();
            // `ABS(3) IN (-7, 3)`: a call the expression evaluator answers
            // is as constant as one `pg_functions` knows.
            let is_call = next == '('
                && (crate::core::rql::pg_functions::lookup(&word.to_ascii_uppercase(), 0).is_some()
                    || crate::core::rql::expr::FUNCTIONS.iter().any(|f| f.eq_ignore_ascii_case(word)));
            let is_schema = next == '.' && word.eq_ignore_ascii_case("pg_catalog");
            if !is_number && !is_call && !is_schema && !OPERATOR_WORDS.iter().any(|k| k.eq_ignore_ascii_case(word)) {
                *ok = false;
            }
            word.clear();
        }
    };

    for c in term.chars() {
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
            }
            None => {
                if c == '\'' || c == '"' {
                    finish_word(&mut word, &mut ok, c);
                    quote = Some(c);
                } else if c.is_alphanumeric() || c == '_' {
                    word.push(c);
                } else {
                    finish_word(&mut word, &mut ok, c);
                }
            }
        }
        if !ok {
            return false;
        }
    }
    finish_word(&mut word, &mut ok, ' ');
    ok
}

/// Index of `keyword` as a whole word at or after `start`, ignoring occurrences
/// inside string literals.
///
/// Only matches at **top level**: a keyword inside parentheses belongs to a
/// subquery, so `SELECT x WHERE NOT EXISTS (SELECT 1 FROM t)` has no top-level
/// `FROM` — which is exactly the question a caller asking "does this SELECT name
/// a relation" needs answered.
///
/// Whitespace-agnostic on purpose: a newline separates as well as a space. The
/// literal `" FROM "` searches this replaces silently failed on the multi-line
/// SQL every ORM emits — `…\nFROM users u` — and a scan that finds no `FROM`
/// does not report a problem, it reports *no relations*, which surfaces
/// somewhere else entirely as "EXISTS must correlate…".
/// Whether the word before `at` is `DISTINCT`: the `FROM` of `a IS [NOT]
/// DISTINCT FROM b` is part of a comparison, never a clause. A select list
/// holding one split there, and its right operand was taken for the
/// relation ("relation does not exist").
pub(crate) fn follows_distinct(bytes: &[u8], at: usize) -> bool {
    let before = bytes[..at].trim_ascii_end();
    before.len() >= 8
        && before[before.len() - 8..].eq_ignore_ascii_case(b"DISTINCT")
        && before.len().checked_sub(9).is_none_or(|p| !(before[p].is_ascii_alphanumeric() || before[p] == b'_'))
}

/// Whether the `GROUP` at `at` is that of `WITHIN GROUP (…)`, part of a call
/// and never a clause: a derived table's list was cut there, and its column
/// named `within`. (`FROM within GROUP BY k` is one: `BY` follows.)
fn of_an_ordered_call(bytes: &[u8], at: usize) -> bool {
    let before = bytes[..at].trim_ascii_end();
    before.len() >= 6
        && before.len() < at
        && before[before.len() - 6..].eq_ignore_ascii_case(b"WITHIN")
        && before.len().checked_sub(7).is_none_or(|p| !(before[p].is_ascii_alphanumeric() || before[p] == b'_'))
        && bytes[at + "GROUP".len()..].trim_ascii_start().first() == Some(&b'(')
}

pub fn find_keyword(sql: &str, keyword: &str, start: usize) -> Option<usize> {
    // The text as uppercase, compared byte by byte in place: the same bytes
    // at the same positions (only ASCII letters change), without a copy of
    // the statement and a `memcmp` at every position. A statement's dispatch
    // calls this a dozen times or more.
    crate::core::cancel::text_read(sql.len().saturating_sub(start));
    let bytes = sql.as_bytes();
    let kw = keyword.as_bytes();
    // Most calls ask for a clause the statement does not have. The scan can
    // only answer where the keyword's bytes match ignoring case, so if no such
    // place exists at all, found by `memchr` rather than byte by byte, there
    // is nothing for it to find.
    // Not for a long text: what makes one long is a literal, full of near
    // matches, which the scan steps over whole.
    if let Some(&k0) = kw.first().filter(|_| bytes.len() < 4096) {
        let rest = bytes.get(start..).unwrap_or_default();
        let anywhere = memchr::memchr2_iter(k0.to_ascii_uppercase(), k0.to_ascii_lowercase(), rest)
            .any(|p| rest.len() - p >= kw.len() && rest[p..p + kw.len()].eq_ignore_ascii_case(kw));
        if !anywhere {
            return None;
        }
    }
    let is_kw_at = |i: usize| {
        kw.first().is_none_or(|k| bytes[i].to_ascii_uppercase() == *k)
            && bytes[i..i + kw.len()].iter().zip(kw).all(|(b, k)| b.to_ascii_uppercase() == *k)
            && !(kw.eq_ignore_ascii_case(b"FROM") && follows_distinct(bytes, i))
            && !(kw.eq_ignore_ascii_case(b"GROUP") && of_an_ordered_call(bytes, i))
    };
    let mut quote: Option<u8> = None;
    let mut depth = 0usize;
    let mut i = start;
    while i + kw.len() <= bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) => {
                let Some(close) = memchr::memchr(q, &bytes[i..]) else { return None };
                quote = None;
                i += close;
            }
            None => {
                if c == b'\'' || c == b'"' {
                    quote = Some(c);
                } else if c == b'(' {
                    depth += 1;
                } else if c == b')' {
                    depth = depth.saturating_sub(1);
                } else if depth == 0
                    && is_kw_at(i)
                    && (i == 0
                        || bytes[i - 1].is_ascii_whitespace()
                        || bytes[i - 1] == b')'
                        || bytes[i - 1] == b',')
                    && bytes
                        .get(i + kw.len())
                        .is_none_or(|n| n.is_ascii_whitespace() || *n == b'(')
                {
                    return Some(i);
                }
            }
        }
        i += 1;
    }
    None
}

/// Finds a multi-word clause keyword, allowing any whitespace between the
/// words.
///
/// `find_keyword` takes its needle literally, so `"ORDER BY"` only matches when
/// exactly one space separates the two words. An ORM that wraps a line between
/// them would slip past it.
pub fn find_phrase(sql: &str, words: &[&str], start: usize) -> Option<usize> {
    let mut from = start;
    loop {
        let at = find_keyword(sql, words[0], from)?;
        let mut cursor = at + words[0].len();
        let mut matched = true;
        for word in &words[1..] {
            let rest = &sql[cursor..];
            let trimmed = rest.trim_start();
            if trimmed.len() == rest.len() {
                // No whitespace between the words, so this is not the phrase.
                matched = false;
                break;
            }
            if !trimmed
                .get(..word.len())
                .is_some_and(|w| w.eq_ignore_ascii_case(word))
            {
                matched = false;
                break;
            }
            cursor += (rest.len() - trimmed.len()) + word.len();
        }
        if matched {
            return Some(at);
        }
        from = at + words[0].len();
    }
}

/// Which set operation joins two branches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetKind {
    Union,
    Intersect,
    Except,
}

/// A set operator between two branches, with or without `ALL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetOp {
    pub kind: SetKind,
    pub all: bool,
}

/// A `SELECT … UNION [ALL] SELECT …` taken apart: its branches, which of them
/// are combined without duplicates, and the clauses that apply to the
/// combined rows. `INTERSECT` and `EXCEPT` too, with the operator between
/// each pair of branches in [`UnionParts::ops`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnionParts {
    /// The operator between branch `i` and `i + 1`.
    pub ops: Vec<SetOp>,
    /// Each branch as a plain `SELECT`, the parentheses around it removed.
    pub branches: Vec<String>,
    /// How many leading branches are combined with duplicates removed.
    ///
    /// Set operators group from the left, so `A UNION B UNION ALL C` removes
    /// duplicates from `A` and `B` together and keeps every row of `C`, while
    /// `A UNION ALL B UNION C` removes them from all three. Either way the
    /// distinct part is a prefix: everything up to the branch after the last
    /// bare `UNION`. Zero when every operator is `UNION ALL`.
    pub distinct_prefix: usize,
    /// The text after a trailing `ORDER BY`, which sorts the combined rows.
    pub order_by: Option<String>,
    pub limit: Option<u64>,
    pub offset: u64,
}

/// Splits `SELECT … UNION [ALL] SELECT …` into its branches, with any trailing
/// top-level `ORDER BY`, `LIMIT` and `OFFSET` lifted off the last branch,
/// because PostgreSQL applies them to the combined result. A branch that sorts
/// or limits its own rows has to be parenthesised, and its clauses stay inside
/// it.
///
/// Returns `None` when there is no top-level `UNION`, and `Some(Err)` when the
/// trailing clauses cannot be read: leaving an unreadable `LIMIT` on the last
/// branch would limit that branch alone, an answer rather than an error.
///
/// Before this existed the parser simply stopped at `UNION` and answered with
/// the first branch alone — a well-formed query silently returning a subset.
/// And until the trailing `ORDER BY` was lifted off too, it sorted only the
/// last branch, and the `LIMIT` behind it was not found.
pub fn split_union(sql: &str) -> Option<Result<UnionParts, String>> {
    let (branches, distinct_prefix, tail, ops) = union_pieces(sql)?;
    // A row lock on any branch, or on the whole, locks rows a union's output
    // does not name: PostgreSQL refuses it, and so does this. The last
    // branch's clause used to lock that branch's rows alone.
    for text in branches.iter().map(String::as_str).chain(std::iter::once(tail.as_str())) {
        if let Ok((_, Some(lock))) = crate::core::rql::row_lock::split_locking_clause(text) {
            return Some(Err(lock.not_allowed_with(crate::core::rql::row_lock::SET_OPERATIONS)));
        }
    }
    let mut parts = UnionParts {
        ops,
        branches,
        distinct_prefix,
        order_by: None,
        limit: None,
        offset: 0,
    };
    if let Err(e) = read_union_tail(&tail, &mut parts) {
        return Some(Err(e));
    }
    Some(Ok(parts))
}

/// The branches of a `UNION`, as [`split_union`] takes them apart, whether or
/// not its trailing clauses can be read.
///
/// What a column's type depends on. A prepared `… LIMIT $1` is described with
/// a stand-in, `LIMIT NULL`, that `split_union` refuses, and then executed
/// with a whole number that it accepts; a description that read the branches
/// only from a split that succeeded said `int` for a column the rows were
/// sent as `bigint`.
pub fn union_branches(sql: &str) -> Option<Vec<String>> {
    union_operands(sql).map(|(branches, _)| branches)
}

/// [`union_branches`] with the operator between each two: an `INTERSECT` is
/// taken first, so which branches a constant takes its type from depends on
/// them.
pub fn union_operands(sql: &str) -> Option<(Vec<String>, Vec<SetOp>)> {
    union_pieces(sql).map(|(branches, _, _, ops)| (branches, ops))
}

/// The first branch of a set operation, which describes its columns as in
/// PostgreSQL, or the whole statement when it is not one. A join planned
/// whole read the next branch as part of its own clauses.
pub fn first_branch(sql: &str) -> std::borrow::Cow<'_, str> {
    match split_union(sql) {
        Some(Ok(parts)) => parts
            .branches
            .into_iter()
            .next()
            .map_or(std::borrow::Cow::Borrowed(sql), std::borrow::Cow::Owned),
        _ => std::borrow::Cow::Borrowed(sql),
    }
}

impl UnionParts {
    /// Every operator is a `UNION`, which the distinct prefix describes.
    pub fn is_plain_union(&self) -> bool {
        self.ops.iter().all(|op| op.kind == SetKind::Union)
    }
}

/// The branches, the length of the distinct prefix, and the trailing clauses
/// lifted off the last branch, still unread.
fn union_pieces(sql: &str) -> Option<(Vec<String>, usize, String, Vec<SetOp>)> {
    let mut branches: Vec<String> = Vec::new();
    let mut ops: Vec<SetOp> = Vec::new();
    let mut last_distinct: Option<usize> = None;
    let mut rest = sql;
    // Where each operator stands next, kept until it is passed: looked for
    // again at every branch, the one that is nowhere was looked for to the
    // end of the statement each time.
    let mut words = [("UNION", SetKind::Union), ("INTERSECT", SetKind::Intersect), ("EXCEPT", SetKind::Except)]
        .map(|(word, kind)| (find_keyword(sql, word, 0), word, kind));

    loop {
        let from = sql.len() - rest.len();
        for (at, word, _) in &mut words {
            if at.is_some_and(|at| at < from) {
                *at = find_keyword(rest, word, 0).map(|at| from + at);
            }
        }
        // The first top-level set operator of any kind.
        let next = words
            .iter()
            .filter_map(|(at, word, kind)| at.map(|at| (at - from, *word, *kind)))
            .min_by_key(|(at, _, _)| *at);
        let Some((at, word, kind)) = next else {
            branches.push(rest.trim().to_string());
            break;
        };
        branches.push(rest[..at].trim().to_string());
        let after = rest[at + word.len()..].trim_start();
        // `ALL` keeps duplicates; its absence means distinct. (`DISTINCT`
        // says so explicitly.)
        let opens = |word: &str| {
            after.get(..word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word))
                && after.as_bytes().get(word.len()).is_none_or(|n| n.is_ascii_whitespace() || *n == b'(')
        };
        let (all, after) = if opens("ALL") {
            (true, &after["ALL".len()..])
        } else if opens("DISTINCT") {
            (false, &after["DISTINCT".len()..])
        } else {
            (false, after)
        };
        if kind == SetKind::Union && !all {
            last_distinct = Some(branches.len());
        }
        ops.push(SetOp { kind, all });
        rest = after;
    }

    if branches.len() < 2 {
        return None;
    }

    let last = branches.pop().unwrap_or_default();
    let tail_at = [
        find_phrase(&last, &["ORDER", "BY"], 0),
        find_keyword(&last, "LIMIT", 0),
        find_keyword(&last, "OFFSET", 0),
        find_fetch(&last),
    ]
    .into_iter()
    .flatten()
    .min();
    let (body, tail) = match tail_at {
        Some(at) => (last[..at].trim(), last[at..].trim()),
        None => (last.trim(), ""),
    };
    branches.push(body.to_string());
    let branches = branches
        .iter()
        .map(|b| {
            let branch = unwrap_parentheses(b);
            crate::core::rql::set_ops::bare_constants(branch).unwrap_or_else(|| branch.to_string())
        })
        .collect();
    Some((branches, last_distinct.map_or(0, |at| at + 1), tail.to_string(), ops))
}

/// Where `FETCH FIRST` or `FETCH NEXT` opens at the top level of `text`, if
/// it does: the SQL:2008 spelling of `LIMIT`.
fn find_fetch(text: &str) -> Option<usize> {
    let at = find_keyword(text, "FETCH", 0)?;
    let next = text[at + "FETCH".len()..].split_whitespace().next()?;
    (next.eq_ignore_ascii_case("FIRST") || next.eq_ignore_ascii_case("NEXT")).then_some(at)
}

/// Reads `ORDER BY …` and then the page — `LIMIT n`, `OFFSET n`, or the
/// standard's `OFFSET n ROWS FETCH FIRST n ROWS ONLY` — any of them absent.
fn read_union_tail(tail: &str, parts: &mut UnionParts) -> Result<(), String> {
    let limit_at = find_keyword(tail, "LIMIT", 0);
    let offset_at = find_keyword(tail, "OFFSET", 0);
    let order_end = limit_at
        .into_iter()
        .chain(offset_at)
        .chain(find_fetch(tail))
        .min()
        .unwrap_or(tail.len());
    let unexpected = || format!("unexpected '{}' after the last branch of a UNION", tail);
    match find_phrase(tail, &["ORDER", "BY"], 0) {
        Some(0) => {
            let clause = tail["ORDER".len()..order_end].trim_start();
            parts.order_by = Some(clause["BY".len()..].trim().to_string());
        }
        // An `ORDER BY` behind the `LIMIT` is not PostgreSQL's grammar.
        Some(_) => return Err(unexpected()),
        None if order_end != 0 => return Err(unexpected()),
        None => {}
    }
    // The page is read by the reader a single statement's goes through, so
    // `FETCH FIRST 2 ROWS ONLY` and `OFFSET 2 ROWS` mean here what they mean
    // there. Read only as `LIMIT`/`OFFSET`, a `FETCH` was taken into the
    // `ORDER BY` and refused there, or with no `ORDER BY` left on the last
    // branch to limit that branch alone. Anything the reader does not take —
    // a bound parameter, `WITH TIES`, a clause after the page — is refused:
    // dropping it would answer a different question.
    let (limit, offset) =
        crate::core::tokenizer::pagination::read_page_clause(&tail[order_end..]).map_err(|e| {
            format!("the page after the last branch of a UNION cannot be read: {}", e)
        })?;
    parts.limit = limit;
    parts.offset = offset.unwrap_or(0);
    Ok(())
}

/// A branch without the parentheses that wrap all of it: `(SELECT … LIMIT 2)`
/// is the branch `SELECT … LIMIT 2`. Parentheses that close before the end,
/// as in `(a) + (b)`, are not one pair around the whole and are kept.
fn unwrap_parentheses(branch: &str) -> &str {
    let mut text = branch.trim();
    while text.starts_with('(') && text.ends_with(')') {
        let bytes = text.as_bytes();
        let mut depth = 0usize;
        let mut quote: Option<u8> = None;
        let mut closes_at = None;
        for (i, &c) in bytes.iter().enumerate() {
            match quote {
                Some(q) if c == q => quote = None,
                Some(_) => {}
                None if c == b'\'' || c == b'"' => quote = Some(c),
                None if c == b'(' => depth += 1,
                None if c == b')' => {
                    depth -= 1;
                    if depth == 0 {
                        closes_at = Some(i);
                        break;
                    }
                }
                None => {}
            }
        }
        if closes_at != Some(bytes.len() - 1) {
            break;
        }
        text = text[1..text.len() - 1].trim();
    }
    text
}

/// Splits a qualified name into `(qualifier, column)`. A dot inside quotes
/// is part of the name, and of `schema.table.column` the table qualifies the
/// column, since every relation here is known by its own name.
pub fn split_qualified(name: &str) -> (Option<String>, String) {
    let name = name.trim();
    let clean = |part: &str| part.trim().trim_matches('"').to_string();
    let Some(dot) = last_dot(name) else {
        return (None, clean(name));
    };
    let qualifier = &name[..dot];
    let is_name = |part: &str| {
        let part = part.trim();
        (part.len() > 2 && part.starts_with('"') && part.ends_with('"'))
            || (!part.is_empty() && part.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$'))
    };
    let qualifier = match last_dot(qualifier) {
        Some(at) if is_name(&qualifier[..at]) && is_name(&qualifier[at + 1..]) => &qualifier[at + 1..],
        _ => qualifier,
    };
    (Some(clean(qualifier)), clean(&name[dot + 1..]))
}

/// The column `name` as PostgreSQL's errors name it, after the table that
/// `written` gives it: in lower case, unless that is quoted.
fn named_with_table(written: &str, name: &str) -> String {
    let written = written.trim();
    let (Some(table), _) = split_qualified(written) else {
        return name.to_string();
    };
    let quoted = last_dot(written).is_some_and(|dot| written[..dot].trim_end().ends_with('"'));
    let table = if quoted { table } else { table.to_ascii_lowercase() };
    // A copy the statement made of it (a column-only table's rows).
    let table = crate::core::rql::cte::name_in_statement(&table).unwrap_or(&table);
    format!("{table}.{name}")
}

/// The last dot outside double quotes. In a text whose quotes are not those
/// of a name (one end was cut off: `c"."state`), the last dot.
fn last_dot(name: &str) -> Option<usize> {
    if !name.contains('"') {
        return name.rfind('.');
    }
    let (mut quoted, mut found) = (false, None);
    for (at, b) in name.bytes().enumerate() {
        match b {
            b'"' => {
                // A name's quote opens at its start or after a dot.
                let opens = !quoted && name[..at].trim_end().bytes().last().is_some_and(|b| b != b'.' && b != b'"');
                if opens {
                    return name.rfind('.');
                }
                quoted = !quoted;
            }
            b'.' if !quoted => found = Some(at),
            _ => {}
        }
    }
    if quoted { name.rfind('.') } else { found }
}

/// Makes a cross join (`FROM a, b`, `a CROSS JOIN b`, an `INNER JOIN` whose
/// `ON` has no key) an inner join on the top-level `WHERE` equalities
/// between its relation and one relation before it, each removed from the
/// post-join filter: `FROM a, b WHERE a.x = b.y` plans as `a JOIN b ON
/// a.x = b.y` does, a hash join on the key with its NULL keys dropped at the
/// scan, instead of a pass over every pair. The same answer: a pair the
/// equality rejects, or whose key is NULL, was dropped by the filter, and is
/// now never made. Equalities to a second earlier relation stay filters (a
/// join has one left relation).
///
/// Not when a later `RIGHT` or `FULL` join pads the tuples so far with
/// NULLs: the `WHERE` equality drops those padded tuples, and as a join key
/// it would no longer see them.
fn lift_where_equalities(
    joins: &mut [Option<JoinedRelation>],
    relations: &[RelationRef],
    schemas: &[SmallVec<[SchemaField; 20]>],
    cross_relation: &mut Vec<String>,
    plain: &dyn Fn(usize) -> bool,
) {
    for i in 1..joins.len() {
        if !joins[i].as_ref().is_some_and(|j| j.kind == JoinKind::Cross) {
            continue;
        }
        let padded_later = joins[i + 1..]
            .iter()
            .flatten()
            .any(|j| matches!(j.kind, JoinKind::Right | JoinKind::Full));
        if padded_later {
            continue;
        }
        let mut left_rel: Option<usize> = None;
        let mut keys: Vec<(String, String)> = Vec::new();
        cross_relation.retain(|term| {
            let Some(((ra, ca), (rb, cb))) = column_equality(term, relations, schemas) else {
                return true;
            };
            let (other, other_column, this_column) = if ra == i && rb < i {
                (rb, cb, ca)
            } else if rb == i && ra < i {
                (ra, ca, cb)
            } else {
                return true;
            };
            if *left_rel.get_or_insert(other) != other {
                return true;
            }
            keys.push((other_column, this_column));
            false
        });
        if let Some(left_rel) = left_rel {
            joins[i] = Some(JoinedRelation { kind: JoinKind::Inner, left_rel, keys });
        }
    }
    // A relation still crossed that an equality ties only to a relation
    // after it: keyed to that one, which then joins first
    // (`execution_order`). `FROM part, supplier, partsupp WHERE p_partkey =
    // ps_partkey AND s_suppkey = ps_suppkey` crossed every supplier with
    // every part's suppliers (TPC-H Q2, Q8, Q9 stopped at the join's memory
    // budget). Only where every join is inner or cross and no `ON` term
    // reads the tuples built so far, the joins `execution_order` may
    // reorder; and never into a cycle, which no order could satisfy.
    // Within the leading run of inner and cross joins whose `ON` terms read
    // only their own relation (`plain`), the run `execution_order` reorders;
    // nothing after it may pad tuples the WHERE equality must still see.
    let m = (0..joins.len())
        .find(|i| {
            !plain(*i)
                || match &joins[*i] {
                    None => *i != 0,
                    Some(j) => !matches!(j.kind, JoinKind::Inner | JoinKind::Cross),
                }
        })
        .unwrap_or(joins.len());
    let padded_after = joins[m.min(joins.len())..]
        .iter()
        .flatten()
        .any(|j| matches!(j.kind, JoinKind::Right | JoinKind::Full));
    if padded_after || m < 3 {
        return;
    }
    for i in 0..m {
        let unkeyed = match &joins[i] {
            None => i == 0,
            Some(j) => j.kind == JoinKind::Cross,
        };
        if !unkeyed {
            continue;
        }
        let mut left_rel: Option<usize> = None;
        let mut keys: Vec<(String, String)> = Vec::new();
        let leads_back = |from: usize, joins: &[Option<JoinedRelation>]| {
            // Whether following `from`'s keyed joins reaches `i`.
            let mut at = from;
            for _ in 0..joins.len() {
                match &joins[at] {
                    Some(j) if j.kind == JoinKind::Inner => {
                        if j.left_rel == i {
                            return true;
                        }
                        at = j.left_rel;
                    }
                    _ => return false,
                }
            }
            true
        };
        cross_relation.retain(|term| {
            let Some(((ra, ca), (rb, cb))) = column_equality(term, relations, schemas) else {
                return true;
            };
            let (other, other_column, this_column) = if ra == i && rb > i && rb < m {
                (rb, cb, ca)
            } else if rb == i && ra > i && ra < m {
                (ra, ca, cb)
            } else {
                return true;
            };
            if leads_back(other, joins) || *left_rel.get_or_insert(other) != other {
                return true;
            }
            keys.push((other_column, this_column));
            false
        });
        if let Some(left_rel) = left_rel {
            joins[i] = Some(JoinedRelation { kind: JoinKind::Inner, left_rel, keys });
        }
    }
}

/// The most constants carried onto one column. A clause pinning a key to
/// more values than this is not the shape this serves (a point read through
/// a join), and every one added is a term each scanned row evaluates.
const MAX_CARRIED_CONSTANTS: usize = 8;

/// Adds to each relation's scan the `column = constant` terms its join
/// equalities imply. Every row a relation's scan returns satisfies its
/// predicate's top-level `col = literal` conjuncts; across an equality
/// `a.x = b.y` that every surviving tuple satisfies, a row of `b` with `y`
/// other than that constant pairs with no row of `a`, so it is dropped from
/// `b`'s scan and nothing the join answers changes. The new terms route a
/// partitioned relation to the partitions holding the constant, and narrow
/// a plain one through its indexes and filter.
///
/// Where an equality carries a constant, by join kind:
/// - an `INNER` join's key: both ways;
/// - a `LEFT` join's key: from the preserved side to the joined
///   (null-supplying) one only. The other way would drop preserved rows that
///   must come out NULL-padded;
/// - `RIGHT`, `FULL` and cross joins: never;
/// - a top-level `WHERE` conjunct `a.x = b.y` across two relations: both
///   ways, whatever the join kinds. A tuple in which either side is
///   NULL-padded fails it, so no restriction it implies can drop a tuple
///   that would have come out.
///
/// Only between two columns of the same type, or two integer columns with
/// the constant in the target's range, and never a column with a
/// case-insensitive collation, whose `=` is not the bytes'. A text constant
/// ending in a space is not carried: a `character(n)` column compares
/// without trailing spaces, a `text` one with them. Facts are carried to a
/// fixpoint, so a chain `a = b = c` reaches `c`; a column given two
/// different constants reads nothing, as `x = 1 AND x = 2` does, and its
/// route is empty.
fn infer_join_constants(
    joins: &[Option<JoinedRelation>],
    relations: &[RelationRef],
    schemas: &[SmallVec<[SchemaField; 20]>],
    cross_relation: &[String],
    predicates: &mut [Vec<String>],
) {
    // (from relation, from column, to relation, to column)
    let mut edges: Vec<(usize, String, usize, String)> = Vec::new();
    let add = |edges: &mut Vec<(usize, String, usize, String)>, a: (usize, &str), b: (usize, &str), both: bool| {
        edges.push((a.0, a.1.to_string(), b.0, b.1.to_string()));
        if both {
            edges.push((b.0, b.1.to_string(), a.0, a.1.to_string()));
        }
    };
    for (i, join) in joins.iter().enumerate() {
        let Some(join) = join else { continue };
        let both = match join.kind {
            JoinKind::Inner => true,
            JoinKind::Left => false,
            JoinKind::Right | JoinKind::Full | JoinKind::Cross => continue,
        };
        for (left, right) in &join.keys {
            add(&mut edges, (join.left_rel, left), (i, right), both);
        }
    }
    for term in cross_relation {
        if let Some((a, b)) = column_equality(term, relations, schemas) {
            if a.0 != b.0 {
                add(&mut edges, (a.0, &a.1), (b.0, &b.1), true);
            }
        }
    }
    if edges.is_empty() {
        return;
    }

    // The constants each relation's scan pins each column to.
    let mut facts: Vec<Vec<(String, String)>> = predicates
        .iter()
        .enumerate()
        .map(|(rel, terms)| {
            terms
                .iter()
                .filter_map(|t| constant_equality(t, &relations[rel], &schemas[rel]))
                .collect()
        })
        .collect();
    loop {
        let mut added = false;
        for (from, from_col, to, to_col) in &edges {
            let (Some(from_field), Some(to_field)) = (
                schemas[*from].iter().find(|f| f.name == *from_col),
                schemas[*to].iter().find(|f| f.name == *to_col),
            ) else {
                continue;
            };
            if !crate::core::rql::collation::of(from_col, &schemas[*from]).is_binary()
                || !crate::core::rql::collation::of(to_col, &schemas[*to]).is_binary()
            {
                continue;
            }
            let carried: Vec<String> = facts[*from]
                .iter()
                .filter(|(c, _)| c == from_col)
                .map(|(_, v)| v.clone())
                .filter(|v| constant_fits(v, &from_field.db_type, &to_field.db_type))
                .collect();
            for value in carried {
                let held = facts[*to].iter().filter(|(c, _)| c == to_col).count();
                if held >= MAX_CARRIED_CONSTANTS || facts[*to].iter().any(|(c, v)| c == to_col && *v == value) {
                    continue;
                }
                predicates[*to].push(format!("{} = {}", bare_ident(to_col), value));
                facts[*to].push((to_col.clone(), value));
                added = true;
            }
        }
        if !added {
            break;
        }
    }
}

/// A column name as a scan reads it: bare when it is a plain lower-case
/// identifier, quoted otherwise.
fn bare_ident(name: &str) -> String {
    let plain = name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if plain { name.to_string() } else { format!("\"{}\"", name.replace('"', "\"\"")) }
}

/// Whether `literal`, pinning a column of type `from`, may be carried onto
/// one of type `to` and mean the same there.
fn constant_fits(literal: &str, from: &DbType, to: &DbType) -> bool {
    let integer = |t: &DbType| {
        matches!(
            t,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
        )
    };
    if literal.starts_with('\'') {
        // A text constant, only onto the same type, and not one a
        // `character(n)` column would read without its trailing spaces.
        return from == to && matches!(to, DbType::STRING) && !literal.trim_end_matches('\'').ends_with(' ');
    }
    if !(integer(from) && integer(to)) {
        return false;
    }
    let Ok(v) = literal.replace(' ', "").parse::<i128>() else {
        return false;
    };
    let (lo, hi): (i128, i128) = match to {
        DbType::I8 => (i8::MIN.into(), i8::MAX.into()),
        DbType::I16 => (i16::MIN.into(), i16::MAX.into()),
        DbType::I32 => (i32::MIN.into(), i32::MAX.into()),
        DbType::I64 => (i64::MIN.into(), i64::MAX.into()),
        DbType::U8 => (0, u8::MAX.into()),
        DbType::U16 => (0, u16::MAX.into()),
        DbType::U32 => (0, u32::MAX.into()),
        DbType::U64 => (0, u64::MAX.into()),
        _ => return false,
    };
    (lo..=hi).contains(&v)
}

/// `conjunct` as `column = literal` (or `literal = column`) over one column
/// of `rel`, the literal an integer or a single-quoted string as written;
/// `None` for anything else, so only a plain equality is a fact.
fn constant_equality(conjunct: &str, rel: &RelationRef, schema: &[SchemaField]) -> Option<(String, String)> {
    let (lhs, rhs) = split_equality(conjunct)?;
    let (column, literal) = match (column_of(lhs, rel, schema), column_of(rhs, rel, schema)) {
        (Some(c), None) => (c, rhs),
        (None, Some(c)) => (c, lhs),
        _ => return None,
    };
    is_plain_literal(literal).then(|| (column, literal.to_string()))
}

/// `conjunct` as `x.a = y.b` over two relations' columns, each side
/// qualified by a relation's label or table name.
fn column_equality(
    conjunct: &str,
    relations: &[RelationRef],
    schemas: &[SmallVec<[SchemaField; 20]>],
) -> Option<((usize, String), (usize, String))> {
    let (lhs, rhs) = split_equality(conjunct)?;
    let side = |text: &str| -> Option<(usize, String)> {
        let (qualifier, _) = text.split_once('.')?;
        let qualifier = qualifier.trim().trim_matches('"');
        let rel = relation_named(relations, qualifier)?;
        column_of(text, &relations[rel], &schemas[rel]).map(|c| (rel, c))
    };
    Some((side(lhs)?, side(rhs)?))
}

/// The two sides of a conjunct that is one top-level `=` and nothing else,
/// outer parentheses removed.
fn split_equality(conjunct: &str) -> Option<(&str, &str)> {
    let mut text = conjunct.trim();
    while text.starts_with('(') && text.ends_with(')') && wraps_whole(text) {
        text = text[1..text.len() - 1].trim();
    }
    let bytes = text.as_bytes();
    let (mut depth, mut quote, mut at) = (0usize, None::<u8>, None::<usize>);
    for (i, &c) in bytes.iter().enumerate() {
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
            }
            None => match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => depth = depth.checked_sub(1)?,
                b'=' if depth == 0 => {
                    let before = i.checked_sub(1).map(|j| bytes[j]);
                    let after = bytes.get(i + 1).copied();
                    if matches!(before, Some(b'<' | b'>' | b'!' | b'=' | b':')) || after == Some(b'=') || at.is_some() {
                        return None;
                    }
                    at = Some(i);
                }
                b'<' | b'>' | b'!' | b'|' | b'~' if depth == 0 => return None,
                _ => {}
            },
        }
    }
    let at = at?;
    let (lhs, rhs) = (text[..at].trim(), text[at + 1..].trim());
    // One operand each side: a keyword (`a = 1 OR b = 2` never reaches here
    // as one conjunct, but `x = 1 IS TRUE` could) makes it something else.
    let simple = |s: &str| {
        !s.is_empty()
            && (s.starts_with('\'') || !s.split_whitespace().nth(1).is_some_and(|w| w.chars().any(|c| c.is_ascii_alphabetic())))
    };
    (simple(lhs) && simple(rhs)).then_some((lhs, rhs))
}

/// Whether `text` opens with a parenthesis that closes at its last byte.
fn wraps_whole(text: &str) -> bool {
    let (mut depth, mut quote) = (0usize, None::<u8>);
    for (i, &c) in text.as_bytes().iter().enumerate() {
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
            }
            None => match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        return i == text.len() - 1;
                    }
                }
                _ => {}
            },
        }
    }
    false
}

/// `text` as a column of `rel`: bare or qualified by its label or table,
/// quoted or not. The field's own name.
fn column_of(text: &str, rel: &RelationRef, schema: &[SchemaField]) -> Option<String> {
    let text = text.trim();
    let column = match text.rsplit_once('.') {
        Some((qualifier, column)) if !text.starts_with('\'') => {
            let qualifier = qualifier.trim().trim_matches('"');
            if !qualifier.eq_ignore_ascii_case(&rel.label) && !qualifier.eq_ignore_ascii_case(&rel.table) {
                return None;
            }
            column.trim()
        }
        _ => text,
    };
    if let Some(quoted) = column.strip_prefix('"').and_then(|c| c.strip_suffix('"')) {
        return schema.iter().find(|f| f.name == quoted).map(|f| f.name.clone());
    }
    if column.is_empty() || !column.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return None;
    }
    if column.starts_with(|c: char| c.is_ascii_digit()) {
        return None;
    }
    schema.iter().find(|f| f.name.eq_ignore_ascii_case(column)).map(|f| f.name.clone())
}

/// An integer (`7`, `-7`, `- 7`) or one single-quoted string with no cast.
fn is_plain_literal(text: &str) -> bool {
    let t = text.trim();
    if let Some(inner) = t.strip_prefix('\'').and_then(|r| r.strip_suffix('\'')) {
        // One string: every quote inside doubled.
        return !inner.replace("''", "").contains('\'');
    }
    let digits = t.strip_prefix('-').map(str::trim_start).unwrap_or(t);
    !digits.is_empty() && digits.len() <= 39 && digits.chars().all(|c| c.is_ascii_digit())
}

/// Splits `text` on its top-level `OR`s, respecting quotes and parentheses.
pub(crate) fn split_top_level_or(text: &str) -> Vec<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let (mut start, mut depth, mut i) = (0usize, 0usize, 0usize);
    let mut cases = 0usize;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let c = bytes[i];
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        match c {
            b'\'' | b'"' => quote = Some(c),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b'c' | b'C' if word_at(bytes, i, b"CASE") => cases += 1,
            b'e' | b'E' if cases > 0 && word_at(bytes, i, b"END") => cases -= 1,
            _ if depth == 0
                && cases == 0
                && c.is_ascii_whitespace()
                && bytes.get(i + 1..i + 3).is_some_and(|w| w.eq_ignore_ascii_case(b"OR"))
                && bytes.get(i + 3).is_some_and(|b| b.is_ascii_whitespace()) =>
            {
                out.push(text[start..i].trim().to_string());
                i += 4;
                start = i;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    out.push(text[start..].trim().to_string());
    out
}

/// `text` without the parentheses around the whole of it, if they are.
pub(crate) fn strip_enclosing_parens(text: &str) -> &str {
    let mut t = text.trim();
    while t.starts_with('(') && t.ends_with(')') {
        let bytes = t.as_bytes();
        let (mut depth, mut quote, mut closes_at_end) = (0usize, None::<u8>, true);
        for (i, &c) in bytes.iter().enumerate() {
            if let Some(q) = quote {
                if c == q {
                    quote = None;
                }
                continue;
            }
            match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 && i + 1 < bytes.len() {
                        closes_at_end = false;
                        break;
                    }
                }
                _ => {}
            }
        }
        if !closes_at_end {
            break;
        }
        t = t[1..t.len() - 1].trim();
    }
    t
}

/// The terms a join's `WHERE` or `ON` requires: its conjuncts, each `OR`
/// without the branches that are never true and with the terms its branches
/// share taken out. Read whole, `a.k = b.k AND b.x = 1 OR 1 = 0` has no key
/// to join by, and every pair of rows was built.
fn required_terms(condition: &str) -> Vec<String> {
    split_conjuncts(condition)
        .into_iter()
        .flat_map(|c| match without_untrue_branches(&c) {
            Some(rest) => split_conjuncts(&rest),
            None => vec![c],
        })
        .flat_map(|c| factor_common_disjunct_terms(&c))
        .collect()
}

/// `conjunct`, an `OR`, without its branches that no row meets; `None` when
/// it has none, or nothing else.
fn without_untrue_branches(conjunct: &str) -> Option<String> {
    let branches = split_top_level_or(strip_enclosing_parens(conjunct));
    let kept: Vec<&str> = branches.iter().map(String::as_str).filter(|b| !never_true(b)).collect();
    if kept.is_empty() || kept.len() == branches.len() {
        return None;
    }
    Some(match kept.as_slice() {
        [only] => strip_enclosing_parens(only).to_string(),
        _ => kept.join(" OR "),
    })
}

/// Whether `branch` is false or NULL for every row by its literals alone:
/// `FALSE`, `NULL`, `1 = 0`, `'a' = 'b'`, `5 IS NULL`, or an `AND` with one
/// of them.
fn never_true(branch: &str) -> bool {
    crate::core::stack_limit::must();
    let text = strip_enclosing_parens(branch);
    if split_top_level_or(text).len() > 1 || is_disjunction(text) {
        return false;
    }
    let terms = split_conjuncts(text);
    if terms.len() > 1 {
        return terms.iter().any(|t| never_true(t));
    }
    if text.eq_ignore_ascii_case("FALSE") || text.eq_ignore_ascii_case("NULL") {
        return true;
    }
    if let Some(at) = find_keyword(text, "IS", 0) {
        return is_plain_literal(&text[..at]) && text[at + 2..].trim().eq_ignore_ascii_case("NULL");
    }
    let Some((left, right)) = text.split_once('=') else { return false };
    let (left, right) = (left.trim(), right.trim());
    if !is_plain_literal(left) || !is_plain_literal(right) {
        return false;
    }
    match (left.starts_with('\''), right.starts_with('\'')) {
        // Letters of another case may be equal under the collation.
        (true, true) => left.is_ascii() && right.is_ascii() && !left.trim_matches(['\'', ' ']).eq_ignore_ascii_case(right.trim_matches(['\'', ' '])),
        (false, false) => matches!((left.parse::<i128>(), right.parse::<i128>()), (Ok(l), Ok(r)) if l != r),
        _ => false,
    }
}

/// A `WHERE` or `ON` conjunct that is an `OR` of `AND`s sharing terms, as those
/// terms and the `OR` of what is left: `(a = b AND x) OR (a = b AND y)` is
/// `a = b AND (x OR y)`, as it is in SQL's three-valued logic too. TPC-H
/// Q19 repeats its join key in each of three branches; read as one term over
/// two relations it was a cross join filtered after (past the join's
/// memory budget at SF1). A branch with nothing left makes the `OR` true
/// once the shared terms hold, so only those remain. Terms are compared as
/// written, whitespace aside.
fn factor_common_disjunct_terms(conjunct: &str) -> Vec<String> {
    let whole = vec![conjunct.to_string()];
    let disjuncts = split_top_level_or(strip_enclosing_parens(conjunct));
    if disjuncts.len() < 2 {
        return whole;
    }
    let branches: Vec<Vec<String>> = disjuncts
        .iter()
        .map(|d| split_conjuncts(strip_enclosing_parens(d)).iter().map(|t| squashed(t)).collect())
        .collect();
    let common: Vec<String> = branches[0]
        .iter()
        .filter(|t| branches[1..].iter().all(|b| b.contains(t)))
        .cloned()
        .collect::<Vec<_>>();
    let mut common_unique: Vec<String> = Vec::new();
    for t in common {
        if !common_unique.contains(&t) {
            common_unique.push(t);
        }
    }
    if common_unique.is_empty() {
        return whole;
    }
    let rests: Vec<Vec<&String>> =
        branches.iter().map(|b| b.iter().filter(|t| !common_unique.contains(t)).collect()).collect();
    let mut out = common_unique;
    if rests.iter().all(|r| !r.is_empty()) {
        let ors: Vec<String> = rests
            .iter()
            .map(|r| format!("({})", r.iter().map(|t| t.as_str()).collect::<Vec<_>>().join(" AND ")))
            .collect();
        out.push(format!("({})", ors.join(" OR ")));
    }
    out
}

/// `text` with each run of whitespace outside quotes as one space: a string
/// keeps its own (`'x  y'`).
pub(crate) fn squashed(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut quote: Option<char> = None;
    for c in text.trim().chars() {
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
                out.push(c);
            }
            None if c.is_whitespace() => {
                if !out.ends_with(' ') {
                    out.push(' ');
                }
            }
            None => {
                if c == '\'' || c == '"' {
                    quote = Some(c);
                }
                out.push(c);
            }
        }
    }
    out
}

/// What an `OR` over several relations says of each one alone: `(n1.x =
/// 'A' AND n2.x = 'B') OR (n1.x = 'B' AND n2.x = 'A')` keeps only rows of
/// `n1` with `(n1.x = 'A') OR (n1.x = 'B')`, and of `n2` alike. Each is a
/// filter of its relation's scan; the `OR` itself is still judged over the
/// joined rows. TPC-H Q7 joined every nation's lineitems and orders before
/// its nation pair kept two of twenty-five; PostgreSQL derives these too.
///
/// A relation is given one only when every branch has a conjunct reading
/// it alone, and no branch has a subquery or a volatile call: a branch
/// without one says nothing of it. Implied, never equivalent: a row it
/// keeps may still fail the `OR`.
fn implied_by_disjuncts(
    conjunct: &str,
    referenced: &[usize],
    relations: &[RelationRef],
    schemas: &[SmallVec<[SchemaField; 20]>],
) -> Vec<(usize, String)> {
    let disjuncts = split_top_level_or(strip_enclosing_parens(conjunct));
    if disjuncts.len() < 2
        || crate::core::sql_scan::contains_ignore_ascii_case(conjunct, b"select")
        || crate::core::rql::replicated_values::calls_volatile(conjunct)
        || crate::core::rql::generated::moves_a_sequence(conjunct)
    {
        return Vec::new();
    }
    let branches: Vec<Vec<String>> = disjuncts.iter().map(|d| split_conjuncts(strip_enclosing_parens(d))).collect();
    let mut out = Vec::new();
    for &rel in referenced {
        let mut parts: Vec<String> = Vec::with_capacity(branches.len());
        for branch in &branches {
            let own: Vec<&str> = branch
                .iter()
                .map(|t| t.trim())
                .filter(|t| !t.is_empty() && relations_referenced(t, relations, schemas) == [rel])
                .collect();
            if own.is_empty() {
                break;
            }
            parts.push(format!("({})", own.join(" AND ")));
        }
        if parts.len() == branches.len() {
            out.push((rel, format!("({})", parts.join(" OR "))));
        }
    }
    out
}

/// Whether the word at byte `i` of `bytes`, where one may begin, is `word`:
/// a word of its own, not a part of a name nor a column of that name
/// (`t.or`).
fn word_at(bytes: &[u8], i: usize, word: &[u8]) -> bool {
    let of_a_name = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_' || !b.is_ascii();
    bytes.get(i..i + word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word))
        && !(i > 0 && (of_a_name(&bytes[i - 1]) || bytes[i - 1] == b'.'))
        && !bytes.get(i + word.len()).is_some_and(of_a_name)
}

/// Whether `condition` is an `OR` as a whole: it has one outside quotes,
/// parentheses and `CASE … END`.
pub(crate) fn is_disjunction(condition: &str) -> bool {
    let bytes = condition.as_bytes();
    let (mut depth, mut cases) = (0usize, 0usize);
    let mut quote: Option<u8> = None;
    for (i, &c) in bytes.iter().enumerate() {
        match (quote, c) {
            (Some(q), _) => {
                if c == q {
                    quote = None;
                }
            }
            (None, b'\'' | b'"') => quote = Some(c),
            (None, b'(') => depth += 1,
            (None, b')') => depth = depth.saturating_sub(1),
            (None, b'c' | b'C') if word_at(bytes, i, b"CASE") => cases += 1,
            (None, b'e' | b'E') if cases > 0 && word_at(bytes, i, b"END") => cases -= 1,
            (None, b'o' | b'O') if depth == 0 && cases == 0 && word_at(bytes, i, b"OR") => return true,
            _ => {}
        }
    }
    false
}

/// Whether byte `at` of `text` is inside a `CASE … END`.
pub(crate) fn in_a_case(text: &str, at: usize) -> bool {
    if !crate::core::sql_scan::contains_ignore_ascii_case(text, b"CASE") {
        return false;
    }
    let bytes = text.as_bytes();
    let mut cases = 0usize;
    let mut quote: Option<u8> = None;
    for (i, &c) in bytes.iter().enumerate().take(at) {
        match (quote, c) {
            (Some(q), _) => {
                if c == q {
                    quote = None;
                }
            }
            (None, b'\'' | b'"') => quote = Some(c),
            (None, b'c' | b'C') if word_at(bytes, i, b"CASE") => cases += 1,
            (None, b'e' | b'E') if cases > 0 && word_at(bytes, i, b"END") => cases -= 1,
            _ => {}
        }
    }
    cases > 0
}

/// [`find_keyword`], passing over those inside a `CASE … END`.
pub(crate) fn find_outside_case(text: &str, keyword: &str, start: usize) -> Option<usize> {
    let mut from = start;
    while let Some(at) = find_keyword(text, keyword, from) {
        if !in_a_case(text, at) {
            return Some(at);
        }
        from = at + keyword.len();
    }
    None
}

/// `term` as it stands beside an `AND`: an `OR` in parentheses.
pub(crate) fn bracketed(term: &str) -> String {
    if is_disjunction(term) { format!("({term})") } else { term.to_string() }
}

/// `terms`, all of them required, as one condition. Written with a bare
/// `AND` between them, `ON a OR b` beside `WHERE c` was `a OR (b AND c)`.
pub(crate) fn all_of(terms: &[String]) -> String {
    match terms {
        [only] => only.clone(),
        _ => terms.iter().map(|t| bracketed(t)).collect::<Vec<_>>().join(" AND "),
    }
}

/// Splits a `WHERE` clause into top-level `AND` conjuncts, respecting quotes,
/// parentheses and `CASE … END`.
///
/// A top-level `OR` makes the whole clause one conjunct: `AND` binds tighter,
/// so `a OR b AND c` is `a OR (b AND c)`. Cut at the `AND`, it was read as
/// `(a OR b) AND c`, and a join lost the rows `a` alone lets in.
pub fn split_conjuncts(where_clause: &str) -> Vec<String> {
    if is_disjunction(where_clause) {
        return vec![where_clause.trim().to_string()];
    }
    let bytes = where_clause.as_bytes();
    let upper = where_clause.to_ascii_uppercase();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    // A `BETWEEN` at the top level is waiting for the `AND` of its bounds.
    let mut between = false;
    // How many `CASE`s are open: an `AND` in one is its own.
    let mut cases = 0usize;

    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
                i += 1;
            }
            None => match c {
                b'\'' | b'"' => {
                    quote = Some(c);
                    i += 1;
                }
                b'(' => {
                    depth += 1;
                    i += 1;
                }
                b')' => {
                    depth = depth.saturating_sub(1);
                    i += 1;
                }
                b'c' | b'C' if word_at(bytes, i, b"CASE") => {
                    cases += 1;
                    i += 4;
                }
                b'e' | b'E' if cases > 0 && word_at(bytes, i, b"END") => {
                    cases -= 1;
                    i += 3;
                }
                _ if cases > 0 => i += 1,
                // `x BETWEEN a AND b`: the `AND` after a `BETWEEN` joins its
                // bounds, not two conjuncts. Split there, `p.qty BETWEEN 1 AND
                // 2` over a join was two terms, `p.qty BETWEEN 1` and `2`, and
                // the statement was refused ("BETWEEN bounds must be separated
                // by AND") whenever the column was not the first relation's.
                b'B' | b'b'
                    if depth == 0
                        && upper.as_bytes()[i..].starts_with(b"BETWEEN")
                        && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_' || bytes[i - 1] == b'.'))
                        && !bytes.get(i + 7).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_') =>
                {
                    between = true;
                    i += 7;
                }
                _ if depth == 0 && upper.as_bytes()[i..].starts_with(b" AND ") && i > start && between => {
                    between = false;
                    i += " AND ".len();
                }
                _ if depth == 0 && upper.as_bytes()[i..].starts_with(b" AND ") && i > start => {
                    out.push(where_clause[start..i].trim().to_string());
                    i += " AND ".len();
                    start = i;
                }
                _ => i += 1,
            },
        }
    }

    let tail = where_clause[start..].trim();
    if !tail.is_empty() {
        out.push(tail.to_string());
    }
    out
}

/// Rewrites `pg_column_size(<relation>)` into that relation's stored row width.
///
/// A row here is fixed-width, so the size of one is known from the schema
/// without reading anything. `SUM(pg_column_size(t))` over rows is therefore
/// `COUNT(*) * <width>`, which the aggregate path can answer directly.
///
/// Only the whole-relation form is rewritten. `pg_column_size(<column>)` names
/// a value, and the expression evaluator measures that itself.
fn rewrite_relation_size(
    item: &str,
    relations: &[RelationRef],
    schemas: &[SmallVec<[SchemaField; 20]>],
) -> String {
    const FUNC: &str = "pg_column_size";
    let lower = item.to_ascii_lowercase();
    let Some(at) = lower.find(FUNC) else {
        return item.to_string();
    };
    let after = &item[at + FUNC.len()..];
    let Some(open) = after.find('(') else {
        return item.to_string();
    };
    if !after[..open].trim().is_empty() {
        return item.to_string();
    }
    let Some(close) = after[open..].find(')').map(|c| open + c) else {
        return item.to_string();
    };
    let arg = after[open + 1..close].trim().trim_matches('"');

    // Qualified, so it names a column of a relation rather than the relation.
    if arg.contains('.') {
        return item.to_string();
    }

    let Some(idx) = relation_named(relations, arg) else {
        return item.to_string();
    };

    let width: u64 = schemas[idx]
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .map(|f| f.size as u64)
        .sum();

    let before = &item[..at];
    let rest = &after[close + 1..];

    let trimmed_before = before.trim_end();
    if trimmed_before.to_ascii_uppercase().ends_with("SUM(") {
        let head = &trimmed_before[..trimmed_before.len() - "SUM(".len()];
        let tail = rest.strip_prefix(')').unwrap_or(rest);
        return format!("{}COUNT(*) * {}{}", head, width, tail);
    }
    format!("{}{}{}", before, width, rest)
}

/// Resolves a parsed `FROM` clause and `SELECT` list against real schemas.
///
/// `schema_of` looks a relation's schema up by table name; the caller supplies
/// it so this module does not depend on `Database`.
/// `text` with each `"label".` of the given labels read as `label.`,
/// outside string literals. `None` when there is none.
fn unquote_labels<'a>(text: &str, labels: impl Iterator<Item = &'a str>) -> Option<String> {
    let labels: Vec<&str> = labels.filter(|l| !l.is_empty() && !l.contains('"')).collect();
    if !text.contains('"') || labels.is_empty() {
        return None;
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    let mut changed = false;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'\'').max(i + 1);
            }
            b'"' => {
                let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                let inner = text.get(i + 1..end.saturating_sub(1)).unwrap_or("");
                if bytes.get(end) == Some(&b'.') && labels.iter().any(|l| *l == inner) {
                    out.push_str(&text[copied..i]);
                    out.push_str(inner);
                    copied = end;
                    changed = true;
                }
                i = end.max(i + 1);
            }
            _ => i += 1,
        }
    }
    if !changed {
        return None;
    }
    out.push_str(&text[copied..]);
    Some(out)
}

pub fn plan(
    relations: Vec<RelationRef>,
    select_list: &str,
    where_clause: &str,
    group_by_clause: Option<&str>,
    having_clause: Option<&str>,
    order_by: Vec<crate::core::rql::order_by::SortTerm>,
    limit: Option<u64>,
    offset: Option<u64>,
    schema_of: &dyn Fn(&str) -> Option<SmallVec<[SchemaField; 20]>>,
) -> Result<JoinPlan, String> {
    let schemas: Vec<SmallVec<[SchemaField; 20]>> = relations
        .iter()
        .map(|r| {
            schema_of(&r.table).ok_or_else(|| format!("relation '{}' does not exist", r.table))
        })
        .collect::<Result<_, _>>()?;
    // `id` of one relation and `"Id"` of another are two names, which nothing
    // below tells apart unless each is qualified.
    let mut relations = relations;
    let mut order_by = order_by;
    let by_case = names_apart_by_case(&schemas);
    let told = |text: &str| (!by_case.is_empty()).then(|| qualify_by_case(text, &relations, &schemas, &by_case)).flatten();
    let told_list = told(select_list);
    let told_where = told(where_clause);
    let told_group = group_by_clause.and_then(told);
    let told_having = having_clause.and_then(told);
    if !by_case.is_empty() {
        // One that an item of the select list is called is that item.
        if let Some(items) = crate::core::rql::outer_columns::select_items(select_list) {
            for term in order_by.iter_mut() {
                let own = term.token.trim();
                let own = own.strip_prefix('"').and_then(|t| t.strip_suffix('"')).unwrap_or(own);
                if items.iter().any(|(name, _)| name == own) {
                    continue;
                }
                if let Some(text) = told(&term.token) {
                    term.token = text;
                }
            }
        }
        let ons: Vec<Option<[Option<String>; 2]>> = relations
            .iter()
            .map(|r| r.join.as_ref().map(|raw| [told(&raw.left_qualified), told(&raw.right_qualified)]))
            .collect();
        let extras: Vec<Vec<Option<String>>> = relations
            .iter()
            .map(|r| r.join.as_ref().map(|raw| raw.extra.iter().map(|t| told(t)).collect()).unwrap_or_default())
            .collect();
        for ((relation, on), extra) in relations.iter_mut().zip(ons).zip(extras) {
            let (Some(raw), Some([left, right])) = (relation.join.as_mut(), on) else { continue };
            raw.left_qualified = left.unwrap_or_else(|| std::mem::take(&mut raw.left_qualified));
            raw.right_qualified = right.unwrap_or_else(|| std::mem::take(&mut raw.right_qualified));
            for (term, text) in raw.extra.iter_mut().zip(extra) {
                if let Some(text) = text {
                    *term = text;
                }
            }
        }
    }
    let select_list = told_list.as_deref().unwrap_or(select_list);
    let where_clause = told_where.as_deref().unwrap_or(where_clause);
    let group_by_clause = told_group.as_deref().or(group_by_clause);
    let having_clause = told_having.as_deref().or(having_clause);
    // A caller may hand the select list with its `DISTINCT` (`parse_join`):
    // a DISTINCT over a column with a nondeterministic collation is a
    // grouping (below); any other is reported in `JoinPlan::distinct`.
    let (select_list, mut distinct) = match crate::core::rql::lexer_query::leading_word(select_list.trim(), "DISTINCT") {
        Some(rest) => (rest, true),
        None => (select_list, false),
    };
    let relations = qualify_on_clauses(relations, &schemas);
    if let Some(name) = ambiguous_on(&relations, &schemas) {
        return Err(format!("column reference \"{}\" is ambiguous", name));
    }

    // Columns with a nondeterministic collation compare by their keys: a
    // join key on two such columns joins their companions, `WHERE` and `ON`
    // comparisons read them (`collate_rewrite`), `GROUP BY` groups by them
    // (`build_aggregate_stage`), `ORDER BY` sorts by them first, and a
    // `SELECT DISTINCT` of plain columns is that grouping. What still cannot
    // be carried over is refused (`collation::refuse_in_join`).
    let mut relations = relations;
    let ci_where: String;
    let ci_group: String;
    let ci_select: String;
    let ci_windows: String;
    // `"User".disabled`: a quoted qualifier that spells a relation's label
    // exactly is that label. Left quoted, a WHERE kept whole (wrapped in
    // parentheses, or under OR) reached the joined row's filter as
    // `"User".disabled`, which matched no column ("neither a column nor a
    // value", n8n's TypeORM user and permission queries).
    let unquoted_where = unquote_labels(where_clause, relations.iter().map(|r| r.label.as_str()));
    let mut where_clause: &str = unquoted_where.as_deref().unwrap_or(where_clause);
    let mut group_by_clause = group_by_clause;
    let mut select_list = select_list;
    let mut order_by = order_by;
    // `SELECT DISTINCT a.name || 'x', b.y`, and `a.t COLLATE rdb_ci`.
    let ci_texts: String;
    if distinct && group_by_clause.is_none() {
        let labels: Vec<&str> = relations.iter().map(|relation| relation.label.as_str()).collect();
        if let Some(keys) = distinct_texts(select_list, &labels, &schemas) {
            ci_texts = keys;
            group_by_clause = Some(&ci_texts);
            distinct = false;
        }
    }
    if schemas.iter().any(|s| crate::core::rql::collation::any_order(s)) {
        let labelled: Vec<(String, SmallVec<[SchemaField; 20]>)> =
            relations.iter().zip(&schemas).map(|(r, s)| (r.label.clone(), s.clone())).collect();
        let columns = crate::core::tokenizer::collate_rewrite::Relations(
            labelled.iter().map(|(l, s)| (l.as_str(), &s[..])).collect(),
        );
        use crate::core::tokenizer::collate_rewrite::Columns;
        for r in relations.iter_mut() {
            let Some(j) = r.join.as_mut() else { continue };
            if !j.left_qualified.is_empty() {
                match (columns.ci(&j.left_qualified), columns.ci(&j.right_qualified)) {
                    // `uuid`s in SQL Server's order join on their values.
                    (Some((_, a)), Some((_, b))) if a == b && a.orders_only() => {}
                    (Some((_, a)), None) | (None, Some((_, a))) if a.orders_only() => {}
                    (Some((l, a)), Some((rr, b))) if a == b => {
                        j.left_qualified = l;
                        j.right_qualified = rr;
                    }
                    (None, None) => {}
                    _ => {
                        return Err(
                            "could not determine which collation to use for string comparison".to_string()
                        );
                    }
                }
            }
            for term in j.extra.iter_mut() {
                *term = crate::core::tokenizer::collate_rewrite::rewrite_with(term, &columns)?;
            }
        }
        ci_where = crate::core::tokenizer::collate_rewrite::rewrite_with(where_clause, &columns)?;
        where_clause = &ci_where;
        // `SELECT DISTINCT a.name, b.x`: grouped by what it selects.
        let list = select_list;
        if distinct
            && group_by_clause.is_none()
            && split_top_level(list).iter().all(|item| {
                let (expr, _) = split_expr_alias(item.trim());
                is_column_reference(expr)
            })
            && (split_top_level(list)
                .iter()
                .any(|item| columns.ci(split_expr_alias(item.trim()).0).is_some_and(|(_, s)| !s.orders_only()))
                // Sorted by a uuid in SQL Server's order: the grouping's
                // output sorts by its key (`min`, marked by the order).
                || order_by.iter().any(|t| columns.ci(t.token.trim()).is_some_and(|(_, s)| s.orders_only())))
        {
            ci_group = split_top_level(list)
                .iter()
                .map(|item| split_expr_alias(item.trim()).0.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            ci_select = list.to_string();
            group_by_clause = Some(&ci_group);
            select_list = &ci_select;
            distinct = false;
        }
        // A row's sort key under the collation, then its spelling, as one
        // table sorts (`collation::plan_single`). A grouped query sorts its
        // output instead (`aggregate::sort_output`).
        let grouped = group_by_clause.is_some()
            || split_top_level(select_list).iter().any(|item| {
                !crate::core::rql::lexer_query::find_aggregate_calls(split_expr_alias(item.trim()).0).is_empty()
            });
        if !grouped {
            let mut keyed = Vec::with_capacity(order_by.len());
            for term in order_by {
                if let Some((companion, _)) = columns.ci(term.token.trim()) {
                    keyed.push(crate::core::rql::order_by::SortTerm {
                        token: companion,
                        descending: term.descending,
                        nulls_first: term.nulls_first,
                    });
                }
                keyed.push(sorted_under_its_collation(term, select_list, &relations, &schemas));
            }
            order_by = keyed;
        }
        if let Some(windowed) = crate::core::tokenizer::collate_rewrite::rewrite_windows(select_list, &columns) {
            ci_windows = windowed;
            select_list = &ci_windows;
        }
        let labelled: Vec<(&str, &[SchemaField])> =
            relations.iter().zip(&schemas).map(|(r, s)| (r.label.as_str(), &s[..])).collect();
        let mut compared: Vec<&str> = Vec::new();
        compared.extend(having_clause);
        crate::core::rql::collation::refuse_in_join(&labelled, select_list, &compared)?;
    }

    // `pg_column_size(c)` names a whole *relation*, not a column, and has to be
    // answered from the row layout before anything reads the select list as
    // expressions — the projection and the aggregate stage each parse it
    // separately, and rewriting in only one left the other reporting
    // "Column 'pg_column_size(c)' not found in schema".
    let rewritten_select_list = split_top_level_commas(select_list)
        .into_iter()
        .map(|raw| rewrite_relation_size(raw.trim(), &relations, &schemas))
        .collect::<Vec<_>>()
        .join(", ");
    let select_list = rewritten_select_list.as_str();

    let index_of_label = |label: &str| relation_named(&relations, label);

    // Resolves a possibly-qualified column to (relation, field). An unqualified
    // name is only accepted when exactly one relation has it — otherwise the
    // reference is genuinely ambiguous and guessing would silently read the
    // wrong table.
    let resolve = |name: &str| -> Result<(usize, SchemaField), String> {
        let (qualifier, column) = split_qualified(name);
        match qualifier {
            Some(q) => {
                let idx = index_of_label(&q)
                    .ok_or_else(|| format!("unknown relation '{}' in '{}'", q, name))?;
                let field = schemas[idx]
                    .iter()
                    .find(|f| f.name.eq_ignore_ascii_case(&column) && !f.is_deleted)
                    .ok_or_else(|| {
                        format!(
                            "column '{}' not found in relation '{}'",
                            column, relations[idx].label
                        )
                    })?;
                Ok((idx, field.clone()))
            }
            None => {
                let mut found: Option<(usize, SchemaField)> = None;
                for (i, s) in schemas.iter().enumerate() {
                    if let Some(f) = s
                        .iter()
                        .find(|f| f.name.eq_ignore_ascii_case(&column) && !f.is_deleted)
                    {
                        if found.is_some() {
                            return Err(format!(
                                "column '{}' is ambiguous; qualify it with a relation name",
                                column
                            ));
                        }
                        found = Some((i, f.clone()));
                    }
                }
                found.ok_or_else(|| format!("Column '{}' not found in schema", name))
            }
        }
    };

    // A bare column of another type than boolean is no condition. Said here,
    // where the `ON` and the `WHERE` still stand apart.
    let no_condition = |term: &str| {
        let bare = strip_enclosing_parens(term);
        if !is_column_reference(bare) || crate::core::rql::expr::is_value_keyword(bare) {
            return None;
        }
        crate::core::tokenizer::predicate_rewrite::no_condition(&resolve(bare).ok()?.1).filter(|said| *said != "unknown")
    };
    for join in relations.iter().filter_map(|r| r.join.as_ref()) {
        let alone = join.extra.len() == 1 && join.left_qualified.is_empty();
        if let Some(said) = join.extra.iter().find_map(|t| no_condition(t)) {
            return Err(format!("argument of {} must be type boolean, not type {said}", if alone { "JOIN/ON" } else { "AND" }));
        }
    }
    let conditions = split_conjuncts(where_clause);
    if let Some(said) = conditions.iter().find_map(|t| no_condition(t)) {
        return Err(format!("argument of {} must be type boolean, not type {said}", if conditions.len() == 1 { "WHERE" } else { "AND" }));
    }

    // A HAVING term over grouping keys alone keeps or drops a group's rows
    // together, so it filters them before they are grouped, as over one table.
    let (keyed_where, keyed_having) = match (group_by_clause, having_clause) {
        (Some(keys), Some(having)) => {
            let unquoted = unquote_labels(having, relations.iter().map(|r| r.label.as_str()));
            let having = unquoted.as_deref().unwrap_or(having);
            let (moved, kept) = having_by_keys(select_list, keys, having, &resolve, &schemas)?;
            let written = Some(where_clause.trim()).filter(|w| !w.is_empty()).map(str::to_string);
            let filter: Vec<String> = written.into_iter().chain(moved).collect();
            (all_of(&filter), Some(kept.join(" AND ")).filter(|kept| !kept.is_empty()))
        }
        _ => (where_clause.to_string(), having_clause.map(str::to_string)),
    };
    let (where_clause, having_clause) = (keyed_where.as_str(), keyed_having.as_deref());

    // --- select list ---------------------------------------------------
    // `(position in `items`, the expression, its alias)` for each select-list
    // item that is not a bare column: a call that turns out not to be an
    // aggregate, or any other expression. Calls are kept apart from the
    // columns because the output column they produce may belong to the fold
    // rather than to the join.
    let mut expression_items: Vec<(usize, String, Option<String>)> = Vec::new();
    let mut items: Vec<JoinSelectItem> = Vec::new();
    // The relations a `*` item expands: every one for a bare `*`, the one it
    // names for `t.*`; `None` for any other item. A star expands to the
    // declared columns only (`visible_fields`): never a `__null_` companion,
    // never a dropped column. Each used to come out as a column of its own,
    // ten for six, and a client reading by position read the wrong values.
    let mut as_written: Vec<usize> = (0..relations.len()).collect();
    as_written.sort_by_key(|&rel| relations[rel].written);
    let star_relations = |item: &str| -> Option<Result<Vec<usize>, String>> {
        let item = item.trim();
        if item == "*" {
            return Some(Ok(as_written.clone()));
        }
        let qualifier = item.strip_suffix(".*")?.trim().trim_matches('"');
        Some(
            index_of_label(qualifier)
                .map(|rel| vec![rel])
                .ok_or_else(|| format!("missing FROM-clause entry for table \"{}\"", qualifier)),
        )
    };
    if select_list.trim() == "*" {
        for &i in &as_written {
            for f in crate::core::rql::nullable::visible_fields(&schemas[i]) {
                items.push(JoinSelectItem {
                    rel: i,
                    field: f.clone(),
                    label: f.name.clone(),
                    scalar: None,
                    literal: None,
                    expr: None,
                    pending_expression: false,
                });
            }
        }
    } else {
        // Split on commas the select list actually separates items with, not on
        // every comma. `COALESCE(a, NOW())` is one item; splitting inside it
        // produced the fragment `NOW())`, which came back as the baffling
        // "NOW() takes no arguments" from a statement that never called NOW
        // with an argument.
        for raw in split_top_level_commas(select_list) {
            let item = raw.trim();
            if item.is_empty() {
                continue;
            }
            if let Some(rels) = star_relations(item) {
                for rel in rels? {
                    for f in crate::core::rql::nullable::visible_fields(&schemas[rel]) {
                        items.push(JoinSelectItem {
                            rel,
                            label: f.name.clone(),
                            field: f,
                            scalar: None,
                            literal: None,
                            expr: None,
                            pending_expression: false,
                        });
                    }
                }
                continue;
            }
            if item.contains('(') {
                // A nullary scalar function is not an aggregate: it adds a
                // column without grouping anything, so it must not push the
                // statement onto the aggregate path — which would then demand
                // every other column appear in GROUP BY.
                //
                // Only when the call is the whole item: `now() IS NOT NULL`
                // was answered with `now()`, the rest of the item dropped.
                let (expr, alias) = select_entry(item);
                if let Some(open) = expr.find('(') {
                    let name = expr[..open].trim();
                    let whole_item = crate::core::rql::expr::matching_paren(&expr, open)
                        == Some(expr.len() - 1);
                    if let Some((func, db_type)) = crate::core::rql::aggregate::ScalarFunc::parse(name)
                        .filter(|_| whole_item)
                    {
                        let close = expr
                            .rfind(')')
                            .ok_or_else(|| format!("unterminated function call in '{}'", item))?;
                        if !expr[open + 1..close].trim().is_empty() {
                            return Err(format!("{}() takes no arguments", name));
                        }
                        items.push(JoinSelectItem {
                            rel: 0,
                            field: SchemaField::new(
                                name.to_ascii_lowercase(),
                                db_type.clone(),
                                db_type.get_size(),
                                0,
                                0,
                                false,
                            ),
                            label: alias.unwrap_or_else(|| name.to_ascii_lowercase()),
                            scalar: Some(func),
                            literal: None,
                            expr: None,
                            pending_expression: false,
                        });
                        continue;
                    }
                }
                // Set aside for the aggregate stage, which is where a call
                // becomes an output column when the list holds a real
                // aggregate. When it does not, the call is an ordinary
                // expression over the combined row and is filled in below.
                //
                // A placeholder goes into `items` now, at the position the item
                // was written, because that position is otherwise lost: the
                // stage only sees the calls it claimed, and appending the
                // expression afterwards would move it to the end of the select
                // list.
                // Only the position is recorded. Nothing goes into `items`
                // yet: the aggregate stage reads `items` to decide whether it
                // forms — an item not in the GROUP BY makes it decline — so a
                // placeholder put here stopped a grouped join from grouping,
                // and its aggregate came back NULL.
                //
                // `items.len()` is the index this item was written at, because
                // `items` is filled in select-list order and nothing else
                // inserts into it.
                let (expr, alias) = select_entry(item);
                expression_items.push((items.len(), expr, alias));
                continue;
            }

            // Anything but a bare column is an expression over the combined
            // row, evaluated like the calls above: an operator, a cast, a JSON
            // path, a comparison, a CASE, a constant.
            //
            // The item used to be split on whitespace and its first word
            // resolved as a column, so `a.n * 10 + b.n AS k` came back as
            // `a.n` labelled `*` — the first operand under the operator's name,
            // with nothing reporting it, and `INSERT … SELECT` stored it. A
            // constant was kept as bytes with no NULL of its own, so `NULL`
            // went out as an empty string.
            let (expr, alias) = select_entry(item);
            // `current_timestamp` is spelled like a column and is a value: resolved
            // as one it was "Column 'current_timestamp' not found in schema".
            if !is_column_reference(&expr) || crate::core::rql::expr::is_value_keyword(&expr) {
                expression_items.push((items.len(), expr, alias));
                continue;
            }
            let (rel, field) = resolve(&expr)?;
            let label = alias.unwrap_or_else(|| field.name.clone());
            items.push(JoinSelectItem {
                rel,
                field,
                label,
                scalar: None,
                literal: None,
                expr: None,
                pending_expression: false,
            });
        }
    }
    if items.is_empty() && expression_items.is_empty() {
        return Err("SELECT list is empty".to_string());
    }

    // --- join conditions -----------------------------------------------
    let mut joins: Vec<Option<JoinedRelation>> = vec![None; relations.len()];
    let mut on_extra: Vec<Vec<String>> = vec![Vec::new(); relations.len()];
    // `ON` terms of a `RIGHT`/`FULL` join on its own relation: evaluated at
    // match time, never pushed into the scan. See [`MatchCondition`].
    let mut match_terms: Vec<Vec<String>> = vec![Vec::new(); relations.len()];
    // `ON` terms over earlier relations only; see `Relation::left_condition`.
    let mut left_terms: Vec<Vec<String>> = vec![Vec::new(); relations.len()];
    // `ON` conditions with no hash key, which become post-join predicates.
    let mut expression_joins: Vec<String> = Vec::new();
    // `ON` terms evaluated on each candidate pair (`Relation::pair_condition`).
    let mut pair_terms: Vec<Vec<String>> = vec![Vec::new(); relations.len()];
    for (i, r) in relations.iter().enumerate() {
        let Some(raw) = r.join.as_ref() else { continue };

        // A cross join has no key: every row of this relation pairs with every
        // combined row so far, so there is nothing to resolve.
        if raw.kind == JoinKind::Cross {
            joins[i] = Some(JoinedRelation {
                kind: JoinKind::Cross,
                left_rel: i.saturating_sub(1),
                keys: Vec::new(),
            });
            continue;
        }

        // An `ON` with no column-to-column equality has no hash key. For an
        // inner join that is still a valid join — `A JOIN B ON p` is exactly
        // `A CROSS JOIN B WHERE p` — so it becomes a cross join and the whole
        // condition is evaluated after pairing. For an outer join the two are
        // *not* equivalent: a left row with no match must survive with NULLs,
        // and a cross join followed by a filter would drop it. So that is
        // refused rather than answered wrongly.
        if raw.left_qualified.is_empty() && raw.right_qualified.is_empty() {
            // An outer join with no key pairs every tuple with every row and
            // keeps the pairs its condition accepts, padding what found none
            // (`Relation::pair_condition`).
            if raw.kind != JoinKind::Inner {
                joins[i] = Some(JoinedRelation { kind: raw.kind, left_rel: i.saturating_sub(1), keys: Vec::new() });
                pair_terms[i].extend(raw.extra.iter().cloned());
                continue;
            }
            // An INNER join's condition is a filter on its pairs, so after
            // the join is as good as at it — unless a later RIGHT or FULL
            // join pads tuples with NULLs, which a filter after it would then
            // drop (`… JOIN b ON a.x < b.x RIGHT JOIN c ON …` lost every
            // padded row of `c`). Then it is decided at this step.
            let padded_later = relations[i + 1..]
                .iter()
                .any(|later| later.join.as_ref().is_some_and(|j| matches!(j.kind, JoinKind::Right | JoinKind::Full)));
            if padded_later {
                joins[i] = Some(JoinedRelation { kind: JoinKind::Inner, left_rel: i.saturating_sub(1), keys: Vec::new() });
                pair_terms[i].extend(raw.extra.iter().cloned());
                continue;
            }
            joins[i] = Some(JoinedRelation {
                kind: JoinKind::Cross,
                left_rel: i.saturating_sub(1),
                keys: Vec::new(),
            });
            expression_joins.extend(raw.extra.iter().cloned());
            continue;
        }

        let (a_rel, a_field) = resolve(&raw.left_qualified)?;
        let (b_rel, b_field) = resolve(&raw.right_qualified)?;

        // Whichever side names this relation is its own key; the other side
        // must name a relation already joined, so the plan can be built left to
        // right.
        let (left_rel, left_field, right_field) = if b_rel == i {
            (a_rel, a_field, b_field)
        } else if a_rel == i {
            (b_rel, b_field, a_field)
        } else {
            return Err(format!(
                "the ON condition for '{}' does not reference it",
                r.label
            ));
        };

        if left_rel >= i {
            return Err(format!(
                "'{}' is joined to a relation that appears after it",
                r.label
            ));
        }

        let mut keys = vec![(left_field.name.clone(), right_field.name.clone())];

        // Extra `ON` terms filter the relation being joined. Unlike a `WHERE`
        // term this is exact on the null-supplying side too: an `ON` term
        // decides what counts as a *match*, so a left row whose only candidate
        // fails it is unmatched and still survives with NULLs — which is
        // precisely what filtering the right scan produces.
        for term in &raw.extra {
            let referenced = relations_referenced(term, &relations, &schemas);
            match referenced.as_slice() {
                [only] if *only == i => {
                    if raw.kind.nulls_earlier() {
                        match_terms[i].push(term.clone());
                    } else {
                        on_extra[i].push(term.clone());
                    }
                }
                // `ON a.id = b.id AND 5 = 6`: no column at all. It still
                // decides what matches, so a LEFT join keeps its left rows
                // when it is false. A name that is no column of either side
                // is refused where the term is read.
                [] => match_terms[i].push(term.clone()),
                // A term spanning this relation and the one it joins to is a
                // further *equality* of the join key, not a filter — every
                // junction table is joined on both its columns. Matching on one
                // and filtering on the other is a different join: it fans out on
                // the first and then discards, which agrees with SQL only when
                // the first column is already unique.
                //
                // Anything else spanning the two is evaluated on each
                // candidate pair (`Relation::pair_condition`), or, for an
                // INNER join nothing later pads, after the join.
                [a, b] if (*a == i && *b == left_rel) || (*a == left_rel && *b == i) => {
                    // An INNER join's condition that is not a key equality
                    // (`a.id < b.id`) is a filter on the joined pair, the same
                    // as a WHERE term, so it joins the post-join predicates —
                    // unless a later RIGHT or FULL join can pad these rows
                    // with NULLs, after which a filter would drop what the
                    // ON kept.
                    let padded_later = relations[i + 1..].iter().any(|later| {
                        later.join.as_ref().is_some_and(|j| matches!(j.kind, JoinKind::Right | JoinKind::Full))
                    });
                    let key_equality = || -> Option<(usize, SchemaField, usize, SchemaField)> {
                        let eq = term.find('=')?;
                        let lhs = term[..eq].trim();
                        if lhs.ends_with(['!', '>', '<']) || term[eq + 1..].starts_with('=') {
                            return None;
                        }
                        let (p_rel, p_field) = resolve(lhs).ok()?;
                        let (q_rel, q_field) = resolve(term[eq + 1..].trim()).ok()?;
                        Some((p_rel, p_field, q_rel, q_field))
                    };
                    let Some((p_rel, p_field, q_rel, q_field)) = key_equality() else {
                        if raw.kind == JoinKind::Inner && !padded_later {
                            expression_joins.push(term.clone());
                        } else {
                            pair_terms[i].push(term.clone());
                        }
                        continue;
                    };
                    // Order the pair the same way as the primary key: left
                    // relation first, this one second.
                    if p_rel == left_rel && q_rel == i {
                        keys.push((p_field.name.clone(), q_field.name.clone()));
                    } else if q_rel == left_rel && p_rel == i {
                        keys.push((q_field.name.clone(), p_field.name.clone()));
                    } else if raw.kind == JoinKind::Inner && !padded_later {
                        expression_joins.push(term.clone());
                    } else {
                        pair_terms[i].push(term.clone());
                    }
                }
                // Reads only relations joined before this one: it decides which
                // of the tuples so far may match, never which of this
                // relation's rows exist.
                refs if refs.iter().all(|r| *r < i) => {
                    left_terms[i].push(term.clone());
                }
                // This relation and others joined before it: on each pair.
                refs if refs.iter().all(|r| *r <= i) => {
                    pair_terms[i].push(term.clone());
                }
                _ => {
                    return Err(format!(
                        "ON term '{}' spans more than the relation being joined, which is not \
                         supported yet: it would have to be evaluated after the join",
                        term.trim()
                    ));
                }
            }
        }

        joins[i] = Some(JoinedRelation {
            kind: raw.kind,
            left_rel,
            keys,
        });
    }

    // --- WHERE, split per relation --------------------------------------
    // Seeded with the extra `ON` terms, which are filters on their own relation
    // and are safe on the null-supplying side where a `WHERE` term is not.
    let mut predicates: Vec<Vec<String>> = on_extra;
    let mut anti_join: Vec<bool> = vec![false; relations.len()];
    let mut cross_relation: Vec<String> = expression_joins;
    for conjunct in required_terms(where_clause) {
        if conjunct.trim().is_empty() {
            continue;
        }
        let referenced = relations_referenced(&conjunct, &relations, &schemas);
        match referenced.len() {
            1 => {
                let rel = referenced[0];
                // A relation on the null-supplying side of an outer join must
                // not have its `WHERE` terms pushed into its own scan: the scan
                // happens *before* the join, so filtering it changes which left
                // rows count as unmatched. The module already refuses
                // two-relation conjuncts for exactly this reason; the same
                // argument applies here and was simply not carried over.
                //
                // A `RIGHT` or `FULL` join makes every relation before it
                // null-supplying too, and a `FULL` join its own relation.
                let kinds: Vec<Option<JoinKind>> =
                    joins.iter().map(|j| j.as_ref().map(|j| j.kind)).collect();
                let null_supplying = may_be_unmatched(&kinds, rel);
                if null_supplying {
                    match anti_join_column(
                        &conjunct,
                        rel,
                        &schemas,
                        joins[rel].as_ref(),
                    ) {
                        AntiJoin::Unmatched => {
                            anti_join[rel] = true;
                        }
                        // Any other term is answered where PostgreSQL answers
                        // a WHERE: after the join, over the padded rows, so an
                        // unmatched row's NULLs make it unknown. It was refused
                        // ("only '<column> IS NULL' is supported there"), and
                        // `LEFT JOIN … WHERE b.n > 0` is an ordinary query.
                        AntiJoin::NotApplicable => {
                            let term = null_test_of_all(&conjunct).unwrap_or(conjunct);
                            cross_relation.push(qualify_bare(&term, &relations, &schemas))
                        }
                    }
                } else {
                    predicates[rel].push(conjunct);
                }
            }
            0 if is_constant_term(&conjunct)
                && !crate::core::rql::replicated_values::calls_volatile(&conjunct)
                && !crate::core::rql::generated::moves_a_sequence(&conjunct) =>
            {
                // A term of pure literals — `1 = 1` / `1 = 0` — references no
                // relation but is still meaningful. These arise from resolving a
                // correlated `EXISTS` whose subquery returned nothing, where the
                // answer is "true for every row" or "false for every row". The
                // scan evaluates constants, so it rides along with the first
                // relation rather than needing a plan-level short circuit —
                // the first whose every joined row holds one of its own: with
                // none read from the null-supplying side of a RIGHT join, the
                // other side's rows came out padded (`f RIGHT JOIN g … WHERE
                // false`). A FULL join has no such relation, and the term is
                // tested on its joined rows.
                let kinds: Vec<Option<JoinKind>> = joins.iter().map(|j| j.as_ref().map(|j| j.kind)).collect();
                match (0..relations.len()).find(|rel| !may_be_unmatched(&kinds, *rel)) {
                    Some(rel) => predicates[rel].push(conjunct),
                    None => cross_relation.push(conjunct),
                }
            }
            0 if crate::core::rql::replicated_values::calls_volatile(&conjunct)
                || crate::core::rql::generated::moves_a_sequence(&conjunct) =>
            {
                // A call that answers anew at each call (`random()`,
                // `nextval('s')`) reads no relation and is no constant: judged
                // on each joined row, as PostgreSQL judges it. Refused here
                // before (`random()`), or folded once for the statement
                // (`nextval`, which then drew one value for every row).
                cross_relation.push(conjunct);
            }
            0 => {
                // Still an error for anything naming something: a misspelled
                // column must not be quietly treated as a constant.
                return Err(format!(
                    "WHERE term '{}' does not reference any column of the joined relations",
                    conjunct.trim()
                ));
            }
            _ => {
                // Spans relations, so it can only be answered once the rows are
                // combined. Pushing it into either scan would run it *before*
                // the join and change which rows pair up rather than which
                // pairs survive.
                // What it implies of one relation alone is that relation's
                // filter all the same (`implied_by_disjuncts`).
                let kinds: Vec<Option<JoinKind>> = joins.iter().map(|j| j.as_ref().map(|j| j.kind)).collect();
                for (rel, implied) in implied_by_disjuncts(&conjunct, &referenced, &relations, &schemas) {
                    if !may_be_unmatched(&kinds, rel) {
                        predicates[rel].push(implied);
                    }
                }
                cross_relation.push(qualify_bare(&conjunct, &relations, &schemas));
            }
        }
    }

    // --- WHERE equalities lifted into a comma join -----------------------
    //
    // `FROM a, b WHERE a.x = b.y` is `a JOIN b ON a.x = b.y`: the join
    // hashes on the key instead of testing every pair (`lift_where_equalities`).
    let plain = |i: usize| {
        left_terms[i].is_empty() && pair_terms[i].is_empty() && match_terms[i].is_empty() && !anti_join[i]
    };
    lift_where_equalities(&mut joins, &relations, &schemas, &mut cross_relation, &plain);

    // --- NULL join keys, dropped at the scan ----------------------------
    //
    // A NULL key matches nothing (`key_bytes`), so a row holding one can only
    // reach the output where its side is *preserved*. Where it is not, the
    // scan drops it and it is never materialised:
    //
    // * the relation an INNER or LEFT join attaches — its rows enter a tuple
    //   only by matching, so a NULL-keyed one never does;
    // * the left side of an INNER join — every tuple whose key there is NULL is
    //   dropped at that step, and a row removed from the scan yields either no
    //   tuple or a tuple with that side absent, which the step drops alike.
    //
    // Never the preserved side of an outer join (LEFT's left, RIGHT's right,
    // either side of FULL): those rows come out NULL-padded. The flag test is
    // the engine's own desugaring of `IS NOT NULL` (see `nullable`).
    let mut not_null: Vec<Vec<String>> = vec![Vec::new(); relations.len()];
    for (i, join) in joins.iter().enumerate() {
        let Some(join) = join.as_ref() else { continue };
        let sides: &[(usize, bool)] = match join.kind {
            JoinKind::Inner => &[(0, true), (1, true)],
            JoinKind::Left => &[(1, true)],
            JoinKind::Right | JoinKind::Full | JoinKind::Cross => &[],
        };
        for (side, _) in sides {
            let rel = if *side == 0 { join.left_rel } else { i };
            for (left_name, right_name) in &join.keys {
                let column = if *side == 0 { left_name } else { right_name };
                if let Some(flag) = crate::core::rql::nullable::flag_field(column, &schemas[rel]) {
                    let term = format!("{} = 0", flag.name);
                    if !not_null[rel].contains(&term) {
                        not_null[rel].push(term);
                    }
                }
            }
        }
    }
    for (rel, terms) in not_null.into_iter().enumerate() {
        predicates[rel].extend(terms);
    }

    // --- Key constants carried across the join --------------------------
    //
    // `s JOIN f ON f.case_id = s.case_id WHERE s.case_id = 7` reads `f` only
    // where `case_id = 7`: the constant is added to `f`'s scan, which routes
    // a partitioned `f` to one partition instead of all of them
    // (`infer_join_constants`).
    infer_join_constants(&joins, &relations, &schemas, &cross_relation, &mut predicates);

    // --- aggregate stage -------------------------------------------------
    //
    // The fold reads the *projected* join rows, whose columns are positional,
    // so each grouping key and aggregate argument is expressed as a synthetic
    // field whose `write_order` is that column's index in `items`. Building it
    // here — before the per-relation fetch is computed — means any column the
    // fold needs is added to `items` in time to be fetched.
    let mut expr_arguments: Vec<String> = Vec::new();
    let mut deferred_computed: Vec<(usize, String)> = Vec::new();
    // `p.*` in a grouped join (WordPress: `SELECT wp_posts.* … GROUP BY
    // wp_posts.ID`): the relation's columns, each then an item the fold reads
    // like any other (and allowed when grouped by the relation's key). It was
    // read as an expression, "'*' has no right operand".
    let expanded_select: String;
    let select_for_fold = if group_by_clause.is_some()
        && split_top_level_commas(select_list).iter().any(|i| i.trim().ends_with(".*"))
    {
        let mut parts: Vec<String> = Vec::new();
        for raw in split_top_level_commas(select_list) {
            let item = raw.trim();
            match (item.strip_suffix(".*"), star_relations(item)) {
                (Some(qualifier), Some(rels)) => {
                    for rel in rels? {
                        for f in crate::core::rql::nullable::visible_fields(&schemas[rel]) {
                            parts.push(format!("{}.{}", qualifier.trim(), crate::core::rql::views::quote_ident(&f.name)));
                        }
                    }
                }
                _ => parts.push(item.to_string()),
            }
        }
        expanded_select = parts.join(", ");
        expanded_select.as_str()
    } else {
        select_list
    };
    let mut aggregate = build_aggregate_stage(
        select_for_fold,
        group_by_clause,
        having_clause,
        &order_by,
        limit,
        offset,
        &mut items,
        &resolve,
        &schemas,
        &mut expr_arguments,
        &mut deferred_computed,
    )?;

    // A select item this cannot produce is refused, not dropped.
    //
    // Every item containing `(` is set aside above for the aggregate stage to
    // claim, because that is where a call becomes an output column. The stage
    // only forms when the list holds a real aggregate, so a *non*-aggregate
    // call — `COALESCE(s.a, t.b) AS eff`, or a parenthesised `(t.b + 1)` —
    // was set aside and then claimed by nobody. The statement succeeded and
    // the column was simply absent from the result, which a client meets as
    // "no column found for name: eff": an error about its own query, naming
    // nothing that would lead anyone here.
    //
    // Evaluating these over a join is a real feature — the value has to be
    // computed per combined row, the way a post-join predicate already is —
    // and until it exists, saying so is the only honest answer.
    // With a real aggregate the fold owns every call, including these, so the
    // placeholders must not also appear as projected columns.
    // With a real aggregate the fold owns every call, so the placeholders are
    // never created. Without one, each is an ordinary expression over the
    // combined row and takes the output position it was written at.
    if aggregate.is_some() {
        // The fold owns every call, so no select-list placeholder is created.
        // What may be pending instead are the aggregate's own expression
        // arguments, already in `items` at the positions their aggregates
        // point at.
        expression_items = expr_arguments
            .iter()
            .map(|text| (0usize, text.clone(), None))
            .collect();
    } else {
        for (offset, (position, expr_text, alias)) in expression_items.iter().enumerate() {
            // Named as PostgreSQL names it when there is no alias. The
            // expression's own text was used, which no client asks for by
            // name, and an ORDER BY of that text then matched the placeholder
            // as though it were a column.
            let label = alias.clone().unwrap_or_else(|| pg_column_name(expr_text));
            let at = (position + offset).min(items.len());
            items.insert(
                at,
                JoinSelectItem {
                    rel: 0,
                    field: SchemaField::new(
                        label.clone(),
                        DbType::STRING,
                        DbType::STRING.get_size(),
                        0,
                        0,
                        false,
                    ),
                    label,
                    scalar: None,
                    literal: None,
                    // Parsed once the relations' fetch lists are settled.
                    expr: None,
                    pending_expression: true,
                },
            );
        }
    }

    // With an aggregate, ordering and paging belong to the fold: they act on
    // groups, which do not exist until it has run.
    let (order_by, limit, offset) = if aggregate.is_some() {
        (Vec::new(), None, None)
    } else {
        (order_by, limit, offset)
    };

    // --- ORDER BY --------------------------------------------------------
    // `ORDER BY 2` names the second item of the select list *as written*.
    //
    // Resolved against the written list rather than against `items`: a call is
    // set aside for the aggregate stage and never reaches `items`, so counting
    // projected columns would shift every position after it and silently sort
    // by the wrong one. `SELECT *` has no written list to count, so its
    // expanded columns are the positions.
    let mut order_by = order_by;
    {
        // A star's columns are counted one by one, each named with its
        // relation: `ORDER BY 1` over `a JOIN b` must not find `id` ambiguous.
        let star_labels = |rels: Vec<usize>| -> Vec<String> {
            rels.into_iter()
                .flat_map(|rel| {
                    let label = relations[rel].label.as_str();
                    crate::core::rql::nullable::visible_fields(&schemas[rel])
                        .into_iter()
                        .map(move |f| format!("{}.{}", label, f.name))
                })
                .collect()
        };
        let mut labels: Vec<String> = Vec::new();
        // The names the items so far have in the answer.
        let mut named: Vec<String> = Vec::new();
        for raw in split_top_level_commas(select_list) {
            match star_relations(raw.trim()) {
                Some(rels) => {
                    let stars = star_labels(rels?);
                    named.extend(stars.iter().map(|l| l.rsplit('.').next().unwrap_or(l).to_string()));
                    labels.extend(stars);
                }
                None => {
                    let (expr, alias) = select_entry(raw.trim());
                    let name = alias.clone().unwrap_or_else(|| pg_column_name(&expr));
                    // An earlier item of the same name (`a.id AS x, b.id AS x`)
                    // would be found by it: this one is meant by what it is.
                    let repeated = named.iter().any(|n| n.eq_ignore_ascii_case(&name));
                    labels.push(alias.filter(|_| !repeated).unwrap_or(expr));
                    named.push(name);
                }
            }
        }
        crate::core::rql::order_by::resolve_ordinals(&mut order_by, &labels)?;
    }

    // The fast path compares *projected* bytes, so it can only serve a key that
    // is a column already in the SELECT list and carries no NULLS placement.
    // Anything else — an expression such as `COALESCE(s.a, t.b)`, an unselected
    // column, an explicit placement — needs the combined row, and then **every**
    // term goes that way: two comparators over one ORDER BY would disagree about
    // NULL placement and return the wrong rows rather than slow ones.
    let mut order_keys: Vec<(usize, SchemaField, bool)> = Vec::with_capacity(order_by.len());
    let mut needs_expressions = false;
    for term in &order_by {
        if term.nulls_first.is_some() {
            needs_expressions = true;
            break;
        }
        if let Some(item) = items.iter().find(|i| {
            i.label.eq_ignore_ascii_case(&term.token) && i.scalar.is_none() && i.literal.is_none()
        }) {
            // An expression's alias names a value the projection computes,
            // not a column it copies, so it is sorted by evaluating the
            // expression like any other computed key.
            if !item.reads_column() {
                needs_expressions = true;
                break;
            }
            order_keys.push((item.rel, item.field.clone(), term.descending));
            continue;
        }
        match resolve(&term.token) {
            Ok((rel, field))
                if items.iter().any(|i| {
                    i.reads_column() && i.rel == rel && i.field.write_order == field.write_order
                }) =>
            {
                order_keys.push((rel, field, term.descending));
            }
            _ => {
                needs_expressions = true;
                break;
            }
        }
    }
    // Kept as written so the columns they read can be fetched below, and parsed
    // once the relations' fetch lists are settled.
    let order_expr_terms: Vec<crate::core::rql::order_by::SortTerm> = if needs_expressions {
        order_by.clone()
    } else {
        Vec::new()
    };
    let order_by = if needs_expressions {
        Vec::new()
    } else {
        order_keys
    };

    // --- what each relation must fetch -----------------------------------
    let mut out_relations: Vec<Relation> = Vec::with_capacity(relations.len());
    for (i, r) in relations.iter().enumerate() {
        let mut fetch: Vec<SchemaField> = Vec::new();
        let push = |f: &SchemaField, fetch: &mut Vec<SchemaField>| {
            if !fetch.iter().any(|e| e.write_order == f.write_order) {
                fetch.push(f.clone());
            }
        };

        // Only the items that read a column: a computed item's field is a
        // placeholder at write order 0, and fetching it put a column of the
        // wrong name and type in that relation's slot, so the real column at
        // write order 0 was never fetched.
        for item in items.iter().filter(|it| it.rel == i && it.reads_column()) {
            push(&item.field, &mut fetch);
        }
        // This relation's own join key, and the key another relation joins to
        // it on.
        // Every column of the key, not just the first: a composite key that
        // fetched one column would match on that one alone and silently return
        // the wrong rows.
        if let Some(j) = joins[i].as_ref() {
            for (_, right_name) in &j.keys {
                if let Some(f) = schemas[i]
                    .iter()
                    .find(|f| f.name.eq_ignore_ascii_case(right_name) && !f.is_deleted)
                {
                    push(f, &mut fetch);
                }
            }
        }
        for j in joins.iter().flatten() {
            if j.left_rel == i {
                for (left_name, _) in &j.keys {
                    if let Some(f) = schemas[i]
                        .iter()
                        .find(|f| f.name.eq_ignore_ascii_case(left_name) && !f.is_deleted)
                    {
                        push(f, &mut fetch);
                    }
                }
            }
        }
        for (rel, field, _) in order_by.iter() {
            if *rel == i {
                push(field, &mut fetch);
            }
        }
        // Columns named only by a cross-relation term still have to be read, or
        // the post-join filter would have nothing to test.
        for conjunct in &cross_relation {
            for field in schemas[i].iter() {
                if term_names_column(conjunct, &r.label, &r.table, &field.name) {
                    push(field, &mut fetch);
                }
            }
        }
        // The same for a key sorted by expression: it is evaluated against the
        // combined row, so anything it reads has to be in it — and unlike a
        // projected key, it need not appear in the SELECT list at all.
        for term in &order_expr_terms {
            for field in schemas[i].iter() {
                if term_names_column(&term.token, &r.label, &r.table, &field.name) {
                    push(field, &mut fetch);
                }
            }
        }
        // And for a select-list expression, which reads columns the projection
        // has no other reason to fetch.
        for (_, text, _) in &expression_items {
            for field in schemas[i].iter() {
                if term_names_column(text, &r.label, &r.table, &field.name) {
                    push(field, &mut fetch);
                }
            }
        }
        // And for an `ON` term evaluated on each candidate pair.
        for terms in &pair_terms {
            for term in terms {
                for field in schemas[i].iter() {
                    if term_names_column(term, &r.label, &r.table, &field.name) {
                        push(field, &mut fetch);
                    }
                }
            }
        }
        // And for an `ON` term over earlier relations, evaluated against the
        // tuple so far.
        for terms in &left_terms {
            for term in terms {
                for field in schemas[i].iter() {
                    if term_names_column(term, &r.label, &r.table, &field.name) {
                        push(field, &mut fetch);
                    }
                }
            }
        }
        // And for an `ON` term evaluated at match time, which reads its
        // relation's rows directly.
        for term in &match_terms[i] {
            for field in schemas[i].iter() {
                if term_names_column(term, &r.label, &r.table, &field.name) {
                    push(field, &mut fetch);
                }
            }
        }
        // Every fetched column's NULL companion comes with it.
        //
        // A NULL is not a property of a value's bytes here — a NULL
        // fixed-width column is stored as its type's zeroes, which is
        // indistinguishable from a real zero. The companion column is what
        // says which it is. Without it a post-join predicate saw every NULL as
        // a present value holding zeroes, so `COALESCE(a, b)` returned `a`
        // where `a` was NULL instead of falling through to `b`, and
        // `a IS NOT NULL` answered true for a NULL.
        //
        // Added after the loops above rather than inside them, so a companion
        // is fetched exactly once however many reasons there were to read the
        // column it tracks.
        let schema_sv: smallvec::SmallVec<[SchemaField; 20]> = schemas[i].iter().cloned().collect();
        let tracked: Vec<String> = fetch
            .iter()
            .map(|f| f.name.clone())
            // Every value column, a hidden one too: a case-insensitive
            // column's key companion is what GROUP BY groups it by, and its
            // NULL read as the empty key without its flag.
            .filter(|n| !crate::core::rql::nullable::is_flag(n))
            .collect();
        for name in tracked {
            if let Some(flag) = crate::core::rql::nullable::flag_field(&name, &schema_sv) {
                push(flag, &mut fetch);
            }
        }

        // A relation with nothing to fetch still has to produce rows for the
        // join to see.
        if fetch.is_empty() {
            if let Some(f) = crate::core::rql::lexer_query::placeholder_column(&schemas[i], |f| f.write_order) {
                fetch.push(f.clone());
            }
        }

        let predicate = if predicates[i].is_empty() {
            String::new()
        } else {
            let joined = all_of(&predicates[i]);
            // The relation's scan reads this, as a single table's scan reads
            // its `WHERE`, so it gets the scan's rewrite: the operands only
            // the evaluator computes are lifted. Without it a cast on a
            // literal in arithmetic was dropped, and `a.n / 2::numeric = 1.5`
            // divided integers and matched nothing; `%`, `||` and a column
            // cast were refused.
            crate::core::tokenizer::predicate_rewrite::rewrite_scan_where(&joined, &schemas[i])?
        };

        // Read against the relation's own schema: the qualifier is stripped,
        // since the scanned rows carry the table's real write orders.
        let match_condition = if match_terms[i].is_empty() {
            None
        } else {
            let written = all_of(&match_terms[i]);
            let mut text = written.clone();
            let mut fields: Vec<&SchemaField> = schemas[i].iter().collect();
            // Longest first, so `b.ab` is not partly rewritten by `b.a`.
            fields.sort_by_key(|f| std::cmp::Reverse(f.name.len()));
            for field in fields {
                for prefix in [&r.label, &r.table] {
                    text = replace_qualified(&text, &format!("{}.{}", prefix, field.name), &field.name);
                }
            }
            let schema: Vec<SchemaField> = schemas[i].iter().cloned().collect();
            let cond = crate::core::rql::expr::parse_cond(&text, &schema).map_err(|e| {
                format!(
                    "ON term '{}' of the join on '{}' could not be read: {}",
                    written.trim(),
                    r.label,
                    e
                )
            })?;
            Some(MatchCondition { cond, schema })
        };

        out_relations.push(Relation {
            table: r.table.clone(),
            label: r.label.clone(),
            join: joins[i].clone(),
            predicate,
            fetch_columns: fetch,
            require_unmatched: anti_join[i],
            match_condition,
            left_condition: None,
            pair_condition: None,
        });
    }
    for (i, terms) in left_terms.iter().enumerate() {
        if !terms.is_empty() {
            let filter = build_post_join_filter(terms, &out_relations, &schemas)?;
            out_relations[i].left_condition = Some(filter);
        }
    }
    for (i, terms) in pair_terms.iter().enumerate() {
        if !terms.is_empty() {
            let filter = build_post_join_filter(terms, &out_relations, &schemas)?;
            out_relations[i].pair_condition = Some(filter);
        }
    }

    let post_join = if cross_relation.is_empty() {
        None
    } else {
        Some(build_post_join_filter(&cross_relation, &out_relations, &schemas)?)
    };

    // Parsed here, not with the rest of the ORDER BY: the combined row's schema
    // is built from each relation's *fetch* list, which is only settled above.
    let mut order_exprs: Vec<(crate::core::rql::expr::Expr, bool, Option<bool>)> = Vec::new();
    let mut order_layout: Option<CombinedLayout> = None;
    if !order_expr_terms.is_empty() || !expression_items.is_empty() {
        let mut layout = combined_layout(&out_relations);
        // A column only one relation has may be written bare in an
        // expression, as PostgreSQL reads it: `CASE WHEN revenue > 5 …` over
        // `ev JOIN u`. The layout names every column `<label>__<column>`, so
        // a bare name found nothing ("'revenue' is neither a column nor a
        // value"). Each such column, and its NULL companion, is also reachable
        // by its own name, at the same write order. A name two relations have
        // gets no alias and stays unresolved, as PostgreSQL's 42702.
        let aliases = bare_aliases(&out_relations, &schemas, &layout);
        let bare_marks = collation_marks_of(&aliases, &out_relations, &schemas);
        layout.schema.extend(aliases);
        layout.schema.extend(bare_marks);
        layout.schema.extend(collation_marks(&out_relations, &schemas));

        // A select-list expression, filled into the placeholder holding its
        // position. Paired in order rather than by a recorded index: both lists
        // are in select-list order, and an index taken before the aggregate
        // stage ran no longer names the same item — removing by one of those
        // deleted a real column and returned it as NULL.
        let pending: Vec<usize> = items
            .iter()
            .enumerate()
            .filter(|(_, item)| item.pending_expression)
            .map(|(at, _)| at)
            .collect();
        for (position, (_, text, _)) in pending.iter().zip(expression_items.iter()) {
            let mut rewritten = text.trim().to_string();
            for (from, to) in &layout.renames {
                rewritten = replace_qualified(&rewritten, from, to);
            }
            // A comparison is a boolean value here, which the expression
            // grammar does not read; it is tried only once that has failed.
            let parsed = match crate::core::rql::expr::parse(&rewritten, &layout.schema) {
                Ok(parsed) => Ok(parsed),
                Err(e) => comparison_value(&rewritten, &layout.schema)?.ok_or(e),
            }
            .map_err(|e| match ambiguous_in(&e, &schemas) {
                    // A bare name more than one relation has: PostgreSQL's
                    // 42702, not an unknown name.
                    Some(name) => format!("column reference \"{}\" is ambiguous", name),
                    None => format!(
                        "the SELECT list item '{}' could not be read as an expression \
                         over this join: {}",
                        text.trim(),
                        e
                    ),
                })?;
            // The declared type comes from the expression itself, so the row
            // description and the bytes that follow it agree.
            let db_type = crate::core::rql::expr::static_type(&parsed);
            // A `timestamp` (without time zone) is said to be one: `ts AT
            // TIME ZONE u.tz` over a join was sent as a timestamptz with
            // `+00`, and a client applied the user's offset a second time
            // (Miniflux showed every date shifted).
            let without_zone = db_type == DbType::DATETIME && crate::core::rql::expr::yields_timestamp(&parsed);
            if let Some(item) = items.get_mut(*position) {
                item.field.db_type = db_type.clone();
                item.field.size = db_type.get_size();
                item.field.without_time_zone = without_zone;
                item.expr = Some(parsed);
                item.pending_expression = false;
            }
            // An aggregate pointing at this position was built before the type
            // was known — `AVG` of an integer and `AVG` of a double do not
            // report the same type, and the fold reads the argument's to decide.
            if let Some(plan) = aggregate.as_mut() {
                for fold_item in plan.items.iter_mut() {
                    match fold_item {
                        crate::core::rql::aggregate::SelectItem::Aggregate { arg: Some(field), .. } => {
                            if field.write_order as usize == *position {
                                field.db_type = db_type.clone();
                                field.size = db_type.get_size();
                                field.without_time_zone = without_zone;
                            }
                        }
                        // An expression over the grouping keys, echoed as
                        // the key it is grouped by.
                        crate::core::rql::aggregate::SelectItem::Column { field, .. } => {
                            if field.write_order as usize == *position {
                                field.db_type = db_type.clone();
                                field.size = db_type.get_size();
                                field.without_time_zone = without_zone;
                            }
                        }
                        // A call inside an expression reads its computed
                        // argument the same way.
                        crate::core::rql::aggregate::SelectItem::Computed { inputs, .. } => {
                            for field in inputs.iter_mut().filter_map(|i| i.arg.as_mut()) {
                                if field.write_order as usize == *position {
                                    field.db_type = db_type.clone();
                                    field.size = db_type.get_size();
                                    field.without_time_zone = without_zone;
                                }
                            }
                        }
                        _ => {}
                    }
                }
                for key in plan.group_by.iter_mut() {
                    if key.write_order as usize == *position {
                        key.db_type = db_type.clone();
                        key.size = db_type.get_size();
                        key.without_time_zone = without_zone;
                    }
                }
            }
        }
        // An expression around calls whose arguments are computed, parsed
        // again now that those arguments, and so the calls, have their types:
        // `MAX(EXTRACT(EPOCH FROM (a - b)))::float8`, `(AVG(…) FILTER (…))::
        // float8`. Parsed with the placeholder types, the cast and the result
        // type were decided for an argument the expression does not have.
        if let Some(plan) = aggregate.as_mut() {
            for (index, text) in &deferred_computed {
                if let Some(crate::core::rql::aggregate::SelectItem::Computed { expr, inputs, db_type, .. }) =
                    plan.items.get_mut(*index)
                {
                    let synth = computed_synth_schema(inputs);
                    let parsed = crate::core::rql::expr::parse(text, &synth)?;
                    *db_type = crate::core::rql::expr::static_type(&parsed);
                    *expr = parsed;
                }
            }
        }

        for term in &order_expr_terms {
            // A select-list label first, as the fast path resolves it — turned
            // into the qualified column it stands for so the rename below
            // reaches it like any other reference.
            let written = match items.iter().find(|i| {
                i.label.eq_ignore_ascii_case(&term.token)
                    && i.scalar.is_none()
                    && i.literal.is_none()
            }) {
                // The alias of a select-list expression sorts by that
                // expression, already parsed above.
                Some(item) if item.expr.is_some() => {
                    let expr = item.expr.clone().expect("checked");
                    order_exprs.push((expr, term.descending, term.nulls_first));
                    continue;
                }
                Some(item) => format!("{}.{}", out_relations[item.rel].label, item.field.name),
                // A quoted qualified column, `"case"."updated_at"` (SeaORM's
                // spelling), unquoted so the renames below meet it: kept
                // quoted, a column two relations share was never renamed to
                // the layout's and read as nothing.
                None if term.token.contains('"') && is_column_reference(&term.token) && term.token.contains('.') => {
                    match split_qualified(&term.token) {
                        (Some(q), c) => format!("{q}.{c}"),
                        (None, c) => c,
                    }
                }
                None => term.token.clone(),
            };
            let mut rewritten = written;
            for (from, to) in &layout.renames {
                rewritten = replace_qualified(&rewritten, from, to);
            }
            // A comparison (`ORDER BY 1` of `SELECT a.x = b.x`) is a value
            // here as it is in the select list.
            let expr = match crate::core::rql::expr::parse(&rewritten, &layout.schema) {
                Ok(expr) => Ok(expr),
                Err(e) => comparison_value(&rewritten, &layout.schema)?.ok_or(e),
            }
            .map_err(|e| {
                format!(
                    "ORDER BY term '{}' is not a column of this join and could not be read \
                     as an expression: {}",
                    term.token, e
                )
            })?;
            order_exprs.push((expr, term.descending, term.nulls_first));
        }
        order_layout = Some(layout);
    }

    refuse_json_keys(&items, aggregate.as_ref(), &order_by, &order_exprs, distinct)?;

    Ok(JoinPlan {
        relations: out_relations,
        items,
        order_by,
        order_exprs,
        order_layout,
        limit,
        offset,
        aggregate,
        post_join,
        // A `DISTINCT` the select list was handed with (most callers strip
        // it and set this themselves).
        distinct,
    })
}

/// Refuses a `json` value where rows are compared or sorted: the type has no
/// equality and no order.
fn refuse_json_keys(
    items: &[JoinSelectItem],
    aggregate: Option<&crate::core::rql::aggregate::AggregatePlan>,
    order_by: &[(usize, SchemaField, bool)],
    order_exprs: &[(crate::core::rql::expr::Expr, bool, Option<bool>)],
    distinct: bool,
) -> Result<(), String> {
    use crate::core::rql::aggregate::SelectItem;
    use crate::core::rql::expr::lacks_equality;
    use crate::core::rql::set_ops::{NO_JSON_EQUALITY, NO_JSON_ORDER};
    let is_json = |f: &SchemaField| f.literal_type() == DbType::JSONTEXT;
    let item_is_json = |item: &JoinSelectItem| match &item.expr {
        Some(expr) => lacks_equality(expr),
        None => item.reads_column() && is_json(&item.field),
    };
    if let Some(plan) = aggregate {
        // The keys hold the columns a written one determines (`GROUP BY p.id`
        // with `p.js` selected); a written `json` column is refused where the
        // clause is read, and a computed one below.
        crate::core::rql::aggregate::refuse_json_equality(&plan.items, &[], &plan.computed_keys, distinct)?;
        // A computed argument or key is a projected position, its type there.
        let at_is_json = |f: &SchemaField| items.get(f.write_order as usize).is_some_and(item_is_json);
        let counted = |distinct: bool, arg: &Option<SchemaField>| distinct && arg.as_ref().is_some_and(at_is_json);
        let computed = |f: &SchemaField| items.get(f.write_order as usize).is_some_and(|i| !i.reads_column() && item_is_json(i));
        let compared = plan.group_by.iter().any(computed)
            || plan.items.iter().any(|item| match item {
                SelectItem::Aggregate { arg, distinct, .. } => counted(*distinct, arg),
                SelectItem::Computed { inputs, .. } => inputs.iter().any(|i| counted(i.distinct, &i.arg)),
                _ => false,
            });
        if compared {
            return Err(NO_JSON_EQUALITY.to_string());
        }
        return Ok(());
    }
    if distinct && items.iter().any(item_is_json) {
        return Err(NO_JSON_EQUALITY.to_string());
    }
    if order_by.iter().any(|(_, field, _)| is_json(field)) || order_exprs.iter().any(|(expr, ..)| lacks_equality(expr)) {
        return Err(NO_JSON_ORDER.to_string());
    }
    Ok(())
}

/// `text` with a leading `keyword` removed, when it is there as a whole word.
///
/// Whole-word so a column named `distinctive` is not mistaken for the keyword.
fn strip_keyword_prefix<'a>(text: &'a str, keyword: &str) -> Option<&'a str> {
    let trimmed = text.trim_start();
    if !trimmed.get(..keyword.len())?.eq_ignore_ascii_case(keyword) {
        return None;
    }
    let rest = &trimmed[keyword.len()..];
    match rest.chars().next() {
        None => Some(rest),
        Some(c) if c.is_whitespace() || c == '(' => Some(rest.trim_start()),
        _ => None,
    }
}

/// True when `term` names `column` of the relation labelled `label`.
///
/// Qualified (`r.col`) or bare — a bare name is taken to belong to this
/// relation, which over-fetches at worst.
/// Projects an aggregate's computed argument as a column of the joined row,
/// to be parsed once the fetch lists are settled (`expr_arguments`), and
/// returns the field the aggregate reads it by. Its type is a placeholder
/// until then.
/// An expression's text with the spaces outside quotes dropped and the rest
/// lowercased outside quotes: how a select item is matched to the grouping
/// key it repeats (`COALESCE(n.name,'?')` is `coalesce(n.name, '?')`), and
/// without the parentheses around it all: `(a + 1)` is `a + 1`.
pub(crate) fn key_spelling(text: &str) -> String {
    let text = crate::core::sql_scan::without_outer_parentheses(text);
    let mut out = String::with_capacity(text.len());
    let mut quote: Option<char> = None;
    for c in text.chars() {
        match quote {
            Some(q) => {
                out.push(c);
                if c == q {
                    quote = None;
                }
            }
            None if c == '\'' || c == '"' => {
                quote = Some(c);
                out.push(c);
            }
            None if c.is_whitespace() => {}
            None => out.extend(c.to_lowercase()),
        }
    }
    out
}

/// Whether `text` is one call, `f(…)`: whatever stands around it reads its
/// value alone, where `a.x + 1` in `a.x + 1 * 2` is no part of its own.
fn is_one_call(text: &str) -> bool {
    let open = text.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(text.len());
    open > 0 && text[open..].starts_with('(') && crate::core::sql_scan::matching_close(text, open) == Some(text.len() - 1)
}

/// `expr` with each of `calls`, grouping keys ([`is_one_call`]), as a constant.
fn without_keys(expr: &str, calls: &[String]) -> String {
    let mut out = expr.to_string();
    for call in calls {
        let mut from = 0;
        while let Some(at) = out[from..].find(call.as_str()).map(|at| at + from) {
            // Not the end of another name (`x_coalesce(…)`).
            if out[..at].ends_with(|c: char| c.is_alphanumeric() || matches!(c, '_' | '.' | '"')) {
                from = at + 1;
                continue;
            }
            out.replace_range(at..at + call.len(), "0");
            from = at + 1;
        }
    }
    out
}

fn project_computed_argument(
    arg_text: &str,
    items: &mut Vec<JoinSelectItem>,
    expr_arguments: &mut Vec<String>,
) -> SchemaField {
    let position = items.len();
    items.push(JoinSelectItem {
        rel: 0,
        field: SchemaField::new(arg_text.to_string(), DbType::F64, DbType::F64.get_size(), 0, 0, false),
        label: arg_text.to_string(),
        scalar: None,
        literal: None,
        expr: None,
        pending_expression: true,
    });
    expr_arguments.push(arg_text.to_string());
    SchemaField::new(arg_text.to_string(), DbType::F64, DbType::F64.get_size(), 0, position as u64, false)
}

/// The type of an expression over a join's columns, as the placeholder
/// [`project_computed_argument`] makes for it is typed once the fetch lists
/// are settled: parsed against the columns it names, a qualified name under
/// a name of its own, as the aggregate `FILTER` reads them.
fn computed_argument_type(
    text: &str,
    resolve: &dyn Fn(&str) -> Result<(usize, SchemaField), String>,
) -> Result<DbType, String> {
    let mut schema: Vec<SchemaField> = Vec::new();
    let mut renames: Vec<(String, String)> = Vec::new();
    for name in column_references(text) {
        let Ok((_, field)) = resolve(&name) else {
            continue;
        };
        let unique = match name.split_once('.') {
            Some((qualifier, column)) => {
                let unique = format!("{}__{}", qualifier, column);
                renames.push((name.clone(), unique.clone()));
                unique
            }
            None => field.name.clone(),
        };
        let mut synthetic = field.clone();
        synthetic.name = unique;
        if !schema.iter().any(|f| f.name == synthetic.name) {
            schema.push(synthetic);
        }
    }
    renames.sort_by_key(|(from, _)| std::cmp::Reverse(from.len()));
    let mut rewritten = text.to_string();
    for (from, to) in &renames {
        rewritten = replace_qualified(&rewritten, from, to);
    }
    let parsed = crate::core::rql::expr::parse(&rewritten, &schema)
        .map_err(|e| format!("the aggregate argument '{}' could not be read over this join: {}", text.trim(), e))?;
    Ok(crate::core::rql::expr::static_type(&parsed))
}

/// The nondeterministic collation the text `text` over a join's columns groups
/// under (`collated::grouped_under`), each column named by its relation and
/// its name there, as [`computed_argument_type`] names them.
fn computed_argument_collation(
    text: &str,
    resolve: &dyn Fn(&str) -> Result<(usize, SchemaField), String>,
    schemas: &[SmallVec<[SchemaField; 20]>],
) -> Option<crate::core::rql::collation::Strength> {
    use crate::core::rql::collation;
    let given = crate::core::sql_scan::contains_ignore_ascii_case(text, b"__rdb_ci_");
    if !given && !schemas.iter().any(|s| collation::any(s)) {
        return None;
    }
    let mut schema: Vec<SchemaField> = Vec::new();
    let mut marks: Vec<SchemaField> = Vec::new();
    let mut renames: Vec<(String, String)> = Vec::new();
    for name in column_references(text) {
        let Ok((rel, field)) = resolve(&name) else { continue };
        let unique = match name.split_once('.') {
            Some((qualifier, column)) => {
                let unique = format!("{qualifier}__{column}");
                renames.push((name.clone(), unique.clone()));
                unique
            }
            None => field.name.clone(),
        };
        if schema.iter().any(|f| f.name == unique) {
            continue;
        }
        let strength = schemas.get(rel).map(|s| collation::of(&field.name, s));
        marks.extend(strength.and_then(|s| crate::core::rql::collated::mark(&unique, s)));
        let mut synthetic = field;
        synthetic.name = unique;
        schema.push(synthetic);
    }
    if marks.is_empty() && !given {
        return None;
    }
    // Longest first, so `a.bc` is not partly rewritten by a rule for `a.b`.
    renames.sort_by_key(|(from, _)| std::cmp::Reverse(from.len()));
    let mut rewritten = text.to_string();
    for (from, to) in &renames {
        rewritten = replace_qualified(&rewritten, from, to);
    }
    marks.extend(schema);
    let parsed = crate::core::rql::expr::parse(&rewritten, &marks).ok()?;
    crate::core::rql::collated::grouped_under(&parsed, &marks)
}

/// The nondeterministic collation of the text `text` over `relations`, each
/// its label and its columns.
pub(crate) fn strength_over(text: &str, relations: &[(&str, &[SchemaField])]) -> Option<crate::core::rql::collation::Strength> {
    let given = crate::core::sql_scan::contains_ignore_ascii_case(text, b"__rdb_ci_");
    if !given && !relations.iter().any(|(_, fields)| crate::core::rql::collation::any(fields)) {
        return None;
    }
    let schemas: Vec<SmallVec<[SchemaField; 20]>> = relations.iter().map(|(_, fields)| fields.iter().cloned().collect()).collect();
    let labels: Vec<&str> = relations.iter().map(|(label, _)| *label).collect();
    computed_argument_collation(text, &|name| column_among(name, &labels, &schemas), &schemas)
}

/// The column `name`, qualified or not, of the relations `labels`.
fn column_among(name: &str, labels: &[&str], schemas: &[SmallVec<[SchemaField; 20]>]) -> Result<(usize, SchemaField), String> {
    let (label, column) = match name.rsplit_once('.') {
        Some((label, column)) => (Some(label.trim_matches('"')), column),
        None => (None, name),
    };
    let column = column.trim_matches('"');
    labels
        .iter()
        .zip(schemas)
        .enumerate()
        .filter(|(_, (own, _))| label.is_none_or(|label| own.trim_matches('"').eq_ignore_ascii_case(label)))
        .find_map(|(at, (_, fields))| {
            fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)).map(|f| (at, f.clone()))
        })
        .ok_or_else(|| format!("column '{name}' not found"))
}

/// `term` of a join's `ORDER BY`, a text made of a case-insensitive column
/// (`a.n || 'x'`, or the name or number of such an item), by its key.
fn sorted_under_its_collation(
    term: crate::core::rql::order_by::SortTerm,
    select_list: &str,
    relations: &[RelationRef],
    schemas: &[SmallVec<[SchemaField; 20]>],
) -> crate::core::rql::order_by::SortTerm {
    let token = term.token.trim();
    let items = split_top_level(select_list);
    let of_the_list = |item: &String| {
        let (expr, alias) = split_expr_alias(item.trim());
        alias.is_some_and(|alias| alias.trim_matches('"').eq_ignore_ascii_case(token.trim_matches('"'))).then(|| expr.trim().to_string())
    };
    let text = match token.parse::<usize>() {
        Ok(number) => items.get(number.wrapping_sub(1)).map(|item| split_expr_alias(item.trim()).0.trim().to_string()),
        Err(_) => items.iter().find_map(of_the_list),
    };
    let text = text.unwrap_or_else(|| token.to_string());
    if !text.contains(['(', '|']) && !crate::core::sql_scan::starts_with_keyword(&text, "CASE") {
        return term;
    }
    let labels: Vec<&str> = relations.iter().map(|relation| relation.label.as_str()).collect();
    let resolve = |name: &str| column_among(name, &labels, schemas);
    match computed_argument_collation(&text, &resolve, schemas).and_then(|strength| strength.function()) {
        Some(function) => crate::core::rql::order_by::SortTerm { token: format!("{function}({text})"), ..term },
        None => term,
    }
}

/// What a `SELECT DISTINCT` of `list` groups by, where one of its items is a
/// text made of a case-insensitive column (`a.n || 'x'`), or given such a
/// collation: each item but the constants. `None` where there is none, or an
/// item is an aggregate, a window or a `*`.
fn distinct_texts(list: &str, labels: &[&str], schemas: &[SmallVec<[SchemaField; 20]>]) -> Option<String> {
    let items = split_top_level(list);
    let texts: Vec<&str> = items.iter().map(|item| split_expr_alias(item.trim()).0.trim()).collect();
    let resolve = |name: &str| column_among(name, labels, schemas);
    let made = |text: &&str| !is_column_reference(text) && computed_argument_collation(text, &resolve, schemas).is_some();
    if !texts.iter().any(made) {
        return None;
    }
    let is_grouped_by = |text: &&str| {
        *text != "*"
            && !text.ends_with(".*")
            && find_keyword(text, "OVER", 0).is_none()
            && crate::core::rql::lexer_query::find_aggregate_calls(text).is_empty()
    };
    if !texts.iter().all(is_grouped_by) {
        return None;
    }
    // (A number in a `GROUP BY` is a place in the list.)
    let is_constant = |text: &&str| {
        text.parse::<f64>().is_ok()
            || text.starts_with('\'') && crate::core::sql_scan::skip_quoted(text.as_bytes(), 0) == Some(text.len())
            || ["null", "true", "false"].iter().any(|word| text.eq_ignore_ascii_case(word))
    };
    Some(texts.into_iter().filter(|text| !is_constant(text)).collect::<Vec<_>>().join(", "))
}

/// The least value of a group of `text`, whose key is that under `strength`.
fn least_of_group(
    text: &str,
    strength: crate::core::rql::collation::Strength,
    label: String,
    items: &mut Vec<JoinSelectItem>,
    expr_arguments: &mut Vec<String>,
) -> crate::core::rql::aggregate::SelectItem {
    crate::core::rql::aggregate::SelectItem::Aggregate {
        distinct: false,
        func: crate::core::rql::aggregate::AggFunc::Min,
        arg: Some(project_computed_argument(text, items, expr_arguments)),
        label,
        filter: None,
        arg_expr: None,
        call: Some(Box::new(crate::core::rql::aggregate::AggCall { collation: Some(strength), ..Default::default() })),
    }
}

/// The key `text` groups by: under a nondeterministic collation, its key.
fn grouping_key_text(text: &str, strength: Option<crate::core::rql::collation::Strength>) -> std::borrow::Cow<'_, str> {
    match strength.and_then(|s| s.function()) {
        Some(function) => format!("{function}({text})").into(),
        None => text.into(),
    }
}

/// The synthetic `__agg_N` columns a computed item's expression reads, typed
/// from its inputs as they are now.
fn computed_synth_schema(inputs: &[crate::core::rql::aggregate::ComputedInput]) -> Vec<SchemaField> {
    // (Which of them compare without case: `collated::mark`.)
    let marks = inputs.iter().enumerate().filter_map(|(slot, input)| {
        let strength = input.call.as_ref()?.collation?;
        crate::core::rql::collated::mark(&format!("__agg_{}", slot), strength)
    });
    inputs
        .iter()
        .enumerate()
        .map(|(slot, input)| {
            let ty = input.func.result_type(input.arg.as_ref().map(|f| &f.db_type));
            let mut field = SchemaField::new(format!("__agg_{}", slot), ty.clone(), ty.get_size(), 0, slot as u64, false);
            if ty == DbType::DECIMAL {
                field.scale = input.func.synthetic_scale(input.arg.as_ref());
            }
            // `max(coalesce(f.ts, g.ts))::text` is a wall clock's.
            field.without_time_zone = matches!(input.func, crate::core::rql::aggregate::AggFunc::Min | crate::core::rql::aggregate::AggFunc::Max)
                && input.arg.as_ref().is_some_and(|f| f.without_time_zone);
            // And so is the greatest `character(n)` one.
            if ty == DbType::STRING
                && let Some(n) =
                    crate::core::rql::aggregate::picked_character(input.func, input.arg.as_ref(), input.arg_expr.as_ref())
            {
                field.set_text_typmod(Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(n)));
            }
            field
        })
        .chain(marks)
        .collect()
}

/// The name an evaluator error says it could not resolve, when more than one
/// relation of the statement has a column by that name.
fn ambiguous_in(error: &str, schemas: &[SmallVec<[SchemaField; 20]>]) -> Option<String> {
    let rest = error.strip_prefix('\'')?;
    let name = &rest[..rest.find("' is neither a column nor a value")?];
    let holders = schemas
        .iter()
        .filter(|s| s.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name)))
        .count();
    (holders > 1).then(|| name.to_string())
}

/// The marks that say which columns of the combined row have a
/// case-insensitive collation (`collated::mark`), by their names there.
fn collation_marks(relations: &[Relation], schemas: &[SmallVec<[SchemaField; 20]>]) -> Vec<SchemaField> {
    let mut out = Vec::new();
    for (relation, fields) in relations.iter().zip(schemas) {
        if !crate::core::rql::collation::any(fields) {
            continue;
        }
        for field in &relation.fetch_columns {
            let strength = crate::core::rql::collation::of(&field.name, fields);
            out.extend(crate::core::rql::collated::mark(&format!("{}__{}", relation.label, field.name), strength));
        }
    }
    out
}

/// The same for `aliases` ([`bare_aliases`]), each the one relation's that
/// has the column.
fn collation_marks_of(
    aliases: &[SchemaField],
    relations: &[Relation],
    schemas: &[SmallVec<[SchemaField; 20]>],
) -> Vec<SchemaField> {
    let mut out = Vec::new();
    for (relation, fields) in relations.iter().zip(schemas) {
        if !crate::core::rql::collation::any(fields) {
            continue;
        }
        for alias in aliases {
            if relation.fetch_columns.iter().any(|f| f.name.eq_ignore_ascii_case(&alias.name)) {
                let strength = crate::core::rql::collation::of(&alias.name, fields);
                out.extend(crate::core::rql::collated::mark(&alias.name, strength));
            }
        }
    }
    out
}

/// The fields by which an unambiguous column, and its NULL companion, can be
/// named bare in an expression over the combined row: copies of the layout's
/// fields under the relation's own column names. A column any other relation
/// of the statement also has (fetched or not) gets none.
fn bare_aliases(
    relations: &[Relation],
    schemas: &[SmallVec<[SchemaField; 20]>],
    layout: &CombinedLayout,
) -> Vec<SchemaField> {
    let prefix = crate::core::rql::nullable::NULL_FLAG_PREFIX;
    let mut out: Vec<SchemaField> = Vec::new();
    for (i, relation) in relations.iter().enumerate() {
        for (k, field) in relation.fetch_columns.iter().enumerate() {
            let base = field.name.strip_prefix(prefix).filter(|_| crate::core::rql::nullable::is_flag(&field.name)).unwrap_or(&field.name);
            let elsewhere = schemas
                .iter()
                .enumerate()
                .any(|(j, s)| j != i && s.iter().any(|g| !g.is_deleted && g.name.eq_ignore_ascii_case(base)));
            if elsewhere || out.iter().any(|o| o.name.eq_ignore_ascii_case(&field.name)) {
                continue;
            }
            let Some(write_order) = layout.columns.get(i).and_then(|c| c.get(k)) else { continue };
            if let Some(synthetic) = layout.schema.iter().find(|f| f.write_order == *write_order) {
                let mut alias = synthetic.clone();
                alias.name = field.name.clone();
                out.push(alias);
            }
        }
    }
    out
}

fn term_names_column(term: &str, label: &str, table: &str, column: &str) -> bool {
    let upper = term.to_ascii_uppercase();
    let col = column.to_ascii_uppercase();
    for prefix in [label, table] {
        let qualified = format!("{}.{}", prefix.to_ascii_uppercase(), col);
        if upper.contains(&qualified) {
            return true;
        }
    }
    // Bare mention as a whole word.
    upper.match_indices(&col).any(|(at, _)| {
        let before_ok = at == 0
            || !upper.as_bytes()[at - 1].is_ascii_alphanumeric()
                && upper.as_bytes()[at - 1] != b'_'
                && upper.as_bytes()[at - 1] != b'.';
        let after = at + col.len();
        let after_ok = after >= upper.len()
            || !(upper.as_bytes()[after].is_ascii_alphanumeric()
                || upper.as_bytes()[after] == b'_');
        before_ok && after_ok
    })
}

/// Flattens every relation's fetched columns into one synthetic schema and
/// rewrites the cross-relation terms against it.
///
/// Names become `<label>__<column>` so two relations that both have `id` stay
/// distinct — the reason the combined row needs a schema of its own rather than
/// reusing either side's.
/// The synthetic schema a combined row is laid out to, and how to reach it.
///
/// Shared by the post-join predicate and the join's `ORDER BY` expressions:
/// both evaluate against the same flattened row, and building it twice by two
/// slightly different rules is how the two would come to disagree about which
/// column a name means.
#[derive(Debug, Clone)]
pub struct CombinedLayout {
    /// The synthetic schema, in write order.
    pub schema: Vec<SchemaField>,
    /// `columns[relation][i]` is the synthetic write order of that relation's
    /// `fetch_columns[i]`.
    pub columns: Vec<Vec<u64>>,
    /// `t.col` -> `t__col`, longest first so `a.bc` is not partly rewritten by
    /// a rule for `a.b`.
    pub renames: Vec<(String, String)>,
}

/// Flattens every relation's fetched columns into one synthetic schema.
///
/// Names become `<label>__<column>` so two relations that both have `id` stay
/// distinct — the reason the combined row needs a schema of its own rather than
/// reusing either side's.
pub fn combined_layout(relations: &[Relation]) -> CombinedLayout {
    let mut schema: Vec<SchemaField> = Vec::new();
    let mut columns: Vec<Vec<u64>> = Vec::with_capacity(relations.len());
    let mut renames: Vec<(String, String)> = Vec::new();

    for relation in relations.iter() {
        let mut mapping = Vec::with_capacity(relation.fetch_columns.len());
        for field in &relation.fetch_columns {
            let write_order = schema.len() as u64;
            // A NULL companion keeps its prefix in front, as `__null_b__v`,
            // so it is still the companion of `b__v` to every lookup that
            // derives one name from the other. Named `b____null_v`, it was the
            // companion of nothing: the tokenizer put no NULL guard on a
            // post-join term, and a NULL cell, which holds its type's zeroes,
            // compared as zero — `a.v <> b.v` kept a row where `b.v` was NULL.
            let prefix = crate::core::rql::nullable::NULL_FLAG_PREFIX;
            let name = if crate::core::rql::nullable::is_flag(&field.name) {
                format!("{}{}__{}", prefix, relation.label, &field.name[prefix.len()..])
            } else {
                format!("{}__{}", relation.label, field.name)
            };
            renames.push((format!("{}.{}", relation.label, field.name), name.clone()));
            // Not where another relation goes by that name (`d x JOIN d`).
            if !relations.iter().any(|r| r.label.eq_ignore_ascii_case(&relation.table)) {
                renames.push((format!("{}.{}", relation.table, field.name), name.clone()));
            }
            let mut synthetic = field.clone();
            synthetic.name = name;
            synthetic.write_order = write_order;
            synthetic.offset = 0;
            schema.push(synthetic);
            mapping.push(write_order);
        }
        columns.push(mapping);
    }

    renames.sort_by_key(|(from, _)| std::cmp::Reverse(from.len()));
    CombinedLayout {
        schema,
        columns,
        renames,
    }
}

/// Flattens one combined tuple into a row laid out to [`CombinedLayout::schema`].
///
/// A relation left unmatched by an outer join contributes empty values, which
/// is how a NULL is stored.
///
/// **A NULL has to carry through as a NULL.** The evaluator reads a cell's
/// *type* to decide that, and this row is rebuilt from declared types — so the
/// companion's flag is turned into `DbType::NULL` here, or every NULL arrives
/// as a value holding zeroes and comparisons against it quietly succeed.
pub fn combined_row(plan: &JoinPlan, columns_map: &[Vec<u64>], tuple: Tuple<'_>) -> Row {
    combined_row_with(plan, columns_map, &Companions::new(plan, columns_map), tuple)
}

/// Each mapped column's NULL companion, by relation and position: the write
/// order of the `__null_` field that tracks it, if any.
///
/// Found once per plan rather than by a name search per column per tuple —
/// which made flattening a tuple quadratic in the number of fetched columns.
pub struct Companions(Vec<Vec<Option<u64>>>);

impl Companions {
    pub fn new(plan: &JoinPlan, columns_map: &[Vec<u64>]) -> Self {
        Companions(
            columns_map
                .iter()
                .enumerate()
                .map(|(rel, mapping)| {
                    (0..mapping.len())
                        .map(|i| {
                            let relation = &plan.relations[rel];
                            let field = &relation.fetch_columns[i];
                            relation
                                .fetch_columns
                                .iter()
                                .find(|f| {
                                    crate::core::rql::nullable::is_flag(&f.name)
                                        && f.name.len()
                                            > crate::core::rql::nullable::NULL_FLAG_PREFIX.len()
                                        && f.name
                                            [crate::core::rql::nullable::NULL_FLAG_PREFIX.len()..]
                                            .eq_ignore_ascii_case(&field.name)
                                })
                                .map(|flag| flag.write_order)
                        })
                        .collect()
                })
                .collect(),
        )
    }
}

/// [`combined_row`] with the companions already resolved.
pub fn combined_row_with(
    plan: &JoinPlan,
    columns_map: &[Vec<u64>],
    companions: &Companions,
    tuple: Tuple<'_>,
) -> Row {
    let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
    // Each relation's row read once into its cells, then each column looked
    // up among them: `RowRef::column` walks a serialized row from its start,
    // and was called once a column and once a companion flag, a fifth of a
    // many-way join's time (TPC-H Q5, Q7, Q14).
    let mut cells: SmallVec<[(u64, &[u8]); 24]> = SmallVec::new();
    must_turn(A_ROW);
    for (rel, mapping) in columns_map.iter().enumerate() {
        must_turn(A_PAIR * mapping.len());
        let row = tuple.get(rel);
        // One or two columns of a row (a post-join filter's): found by
        // walking to each, which stops there, rather than reading every cell.
        let few = mapping.len() <= 2;
        cells.clear();
        if !few && let Some(row) = row {
            row.cells(&mut cells);
        }
        let cell = |id: u64| match (few, row) {
            (true, Some(row)) => row.column(id).map(|(b, _)| b),
            (true, None) => None,
            (false, _) => cells.iter().find(|(c, _)| *c == id).map(|(_, b)| *b),
        };
        for (i, write_order) in mapping.iter().enumerate() {
            let field = &plan.relations[rel].fetch_columns[i];
            let data = cell(field.write_order).map(mb_from).unwrap_or_default();

            // An outer join that matched nothing contributes no row at all, and
            // every column it would have supplied is NULL by definition. Typed
            // NULL here rather than left as the declared type holding no bytes:
            // the evaluator decides nullness from the *type*, so an untyped
            // empty value is a present value — `COALESCE(s.a, t.b)` returned
            // that emptiness instead of falling through to `t.b`, and it then
            // compared as incomparable, which a sort reads as "equal" and
            // leaves in scan order while reporting the rows as ordered.
            let unmatched = row.is_none();
            let is_null = unmatched
                || companions.0[rel][i]
                    .and_then(|flag| cell(flag).map(crate::core::rql::nullable::flag_is_set))
                    .unwrap_or(false);

            columns.push(Column {
                schema_id: crate::core::row::row::schema_id_of(*write_order),
                data,
                column_type: if is_null {
                    crate::core::db_type::DbType::NULL
                } else {
                    field.db_type.clone()
                },
            });
        }
    }
    Row {
        position: 0,
        length: 0,
        columns,
    }
}

/// Rewrites the cross-relation terms against the combined layout.
fn build_post_join_filter(
    terms: &[String],
    relations: &[Relation],
    schemas: &[SmallVec<[SchemaField; 20]>],
) -> Result<PostJoinFilter, String> {
    let CombinedLayout {
        schema,
        columns,
        renames,
    } = combined_layout(relations);
    // What the evaluator reads the terms with: the row's columns, and which
    // of them are case-insensitive.
    let read_as: Vec<SchemaField> = schema.iter().cloned().chain(collation_marks(relations, schemas)).collect();

    let schema_sv: smallvec::SmallVec<[SchemaField; 20]> = schema.iter().cloned().collect();

    // Each term is tried against the predicate tokenizer first, and handed to
    // the expression evaluator only if that cannot read it. Splitting per term
    // rather than per statement keeps the fast path for everything ordinary:
    // one term needing `||` does not push the rest onto the slower evaluator.
    let mut tokenizer_terms: Vec<String> = Vec::new();
    let mut expr_terms: Vec<crate::core::rql::expr::Cond> = Vec::new();

    // Relations that may contribute no row at all: the right side of a LEFT
    // JOIN. Their columns arrive *empty* in the combined row when nothing
    // matched, and the predicate tokenizer compares fixed-width operands by
    // size — eight bytes of timestamp against nothing is `OperandSizeMismatch`,
    // reported bare, with no hint that an outer join is involved.
    //
    // The expression evaluator reads the cell's *type*, which `combined_row`
    // sets to NULL for exactly those cells, so it answers "unknown" as SQL
    // says it should. A term that can see one is therefore sent there, even
    // though the tokenizer would happily compile it.
    let kinds: Vec<Option<JoinKind>> = relations
        .iter()
        .map(|r| r.join.as_ref().map(|j| j.kind))
        .collect();
    let optional: Vec<bool> = (0..relations.len())
        .map(|at| may_be_unmatched(&kinds, at))
        .collect();

    // The predicate engine reads the combined row through a `u8` position map
    // (`RowView`), with `u8::MAX` meaning "absent". A combined row of 255 or
    // more columns cannot be addressed by it: position 256 wrapped to 0 and
    // read another column's bytes, and position 255 read as absent — both
    // answering rather than failing. The expression evaluator looks columns up
    // by write order with no such limit, so a row that wide sends every term
    // there instead.
    let too_wide_for_tokenizer = schema.len() >= u8::MAX as usize;

    for term in terms {
        let touches_optional = relations.iter().enumerate().any(|(at, relation)| {
            optional[at]
                && relation.fetch_columns.iter().any(|field| {
                    term_names_column(term, &relation.label, &relation.table, &field.name)
                })
        });

        let mut rewritten = term.clone();
        for (from, to) in &renames {
            rewritten = replace_qualified(&rewritten, from, to);
        }
        // `a.c IN (b.i, b.k)` as its comparisons, before it is asked who can
        // read it: `a.c = b.i` of two number types is the evaluator's.
        rewritten = crate::core::tokenizer::predicate_rewrite::expand_expression_in_lists(&rewritten, &schema_sv);

        // A term holding what only the evaluator computes goes there whole,
        // as a scan would lift it. The tokenizer can read some such terms
        // and not answer them: `a.n / 2::numeric = b.m` tokenized, then
        // failed to plan on the cast the rewrite keeps for the evaluator.
        let needs_evaluator = crate::core::tokenizer::predicate_rewrite::lift_evaluated_operands(
            &rewritten,
            &schema_sv,
        )
        .is_ok_and(|lifted| lifted != rewritten)
            // `a.d <= b.ts`, a date against a timestamp: the tokenizer
            // compared the two columns' bytes as one type and kept the wrong
            // rows (or refused `b.ts >= a.d` by operand size).
            || crate::core::tokenizer::predicate_rewrite::compares_date_with_timestamp_columns(&rewritten, &schema_sv)
            // `a.l = 9007199254740992.5 OR b.k = 1`: the tokenizer compares
            // the integer column with the number as doubles.
            || crate::core::tokenizer::predicate_rewrite::mentions_long_decimal(&rewritten);
        // One of literals alone, over padded rows (`FULL JOIN … WHERE false`).
        let constant = optional.iter().all(|o| *o) && is_constant_term(&rewritten);
        if touches_optional || too_wide_for_tokenizer || needs_evaluator || constant {
            expr_terms.push(crate::core::rql::expr::parse_cond(&rewritten, &read_as)?);
            continue;
        }

        match crate::core::tokenizer::predicate_rewrite::rewrite_where(&rewritten, &schema_sv) {
            Ok(clause)
                // (An operand the tokenizer computes, a `timestamp` beside a
                // `timestamptz` in another zone than UTC, is the evaluator's.)
                if crate::core::tokenizer::query_tokenizer::try_tokenize(&clause, &schema_sv).is_ok_and(|tokens| {
                    !tokens.iter().any(|t| matches!(t, crate::core::tokenizer::query_tokenizer::Token::Evaluated(_)))
                }) =>
            {
                tokenizer_terms.push(clause);
            }
            _ => {
                // Refused rather than dropped if this fails too: a join term
                // silently ignored would widen the result set.
                expr_terms.push(crate::core::rql::expr::parse_cond(&rewritten, &read_as)?);
            }
        }
    }

    let where_clause = all_of(&tokenizer_terms);
    Ok(PostJoinFilter {
        schema,
        where_clause,
        columns,
        expr_terms,
    })
}

/// The `a.b` and bare `b` identifiers a predicate mentions, in order.
///
/// Deliberately generous: a keyword or a function name may come back, and the
/// caller discards whatever does not resolve to a column. Anything inside a
/// string literal is skipped, so `WHERE status = 'a.b'` names nothing.
pub(crate) fn column_references(text: &str) -> Vec<String> {
    let bytes = text.as_bytes();
    let mut out: Vec<String> = Vec::new();
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let c = bytes[i];
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if c == b'\'' {
            quote = Some(c);
            i += 1;
            continue;
        }
        if c.is_ascii_alphabetic() || c == b'_' || c == b'"' {
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric()
                    || bytes[i] == b'_'
                    || bytes[i] == b'.'
                    || bytes[i] == b'"')
            {
                i += 1;
            }
            let word = text[start..i].trim_end_matches('.');
            // A call, not a column: the name is followed by `(`.
            let is_call = bytes.get(i) == Some(&b'(');
            if !word.is_empty() && !is_call && !out.iter().any(|w| w == word) {
                out.push(word.to_string());
            }
            continue;
        }
        i += 1;
    }
    out
}

/// A two-part `qualifier.column` reference starting at `i`, either part
/// quoted (`""` inside a quoted part is one `"`): its end and both names
/// unquoted. `None` when what starts at `i` is not one, or is followed by a
/// third part.
fn qualified_at(bytes: &[u8], i: usize) -> Option<(usize, String, String)> {
    fn part(bytes: &[u8], i: usize) -> Option<(usize, String)> {
        if bytes.get(i) == Some(&b'"') {
            let mut name = Vec::new();
            let mut j = i + 1;
            loop {
                match bytes.get(j)? {
                    b'"' if bytes.get(j + 1) == Some(&b'"') => {
                        name.push(b'"');
                        j += 2;
                    }
                    b'"' => return Some((j + 1, String::from_utf8(name).ok()?)),
                    b => {
                        name.push(*b);
                        j += 1;
                    }
                }
            }
        }
        let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || !b.is_ascii();
        let mut j = i;
        while j < bytes.len() && word(bytes[j]) {
            j += 1;
        }
        (j > i && !bytes[i].is_ascii_digit()).then(|| (j, String::from_utf8_lossy(&bytes[i..j]).into_owned()))
    }
    let (after_qualifier, qualifier) = part(bytes, i)?;
    if bytes.get(after_qualifier) != Some(&b'.') {
        return None;
    }
    let (end, column) = part(bytes, after_qualifier + 1)?;
    if matches!(bytes.get(end), Some(b'.') | Some(b'"')) || bytes.get(end).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_') {
        return None;
    }
    Some((end, qualifier, column))
}

/// Replaces a qualified name with another, matching whole identifiers only and
/// skipping string literals.
///
/// Copied byte for byte. It pushed each byte as a `char`, which re-encoded
/// every byte of a multi-byte character on its own: `'é'` came out as `'Ã©'`,
/// so a join's `a.t || 'é'` returned the wrong text, and the next pass over it
/// sliced inside the `©` and panicked, closing the connection.
fn replace_qualified(sql: &str, from: &str, to: &str) -> String {
    let mut out: Vec<u8> = Vec::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let from_bytes = from.as_bytes();
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let c = bytes[i];
        if let Some(q) = quote {
            out.push(c);
            if c == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        // A quoted spelling of `from`: `"d"."c"`, `d."c"` or `"d".c`, as EF
        // Core and SeaORM write every reference. Copied verbatim as a quoted
        // identifier, it was never renamed: a column two relations share is
        // renamed in the join's layout, so `COALESCE("d"."c", 0)` read as
        // "neither a column nor a value".
        let starts_identifier = i == 0
            || !(bytes[i - 1].is_ascii_alphanumeric()
                || bytes[i - 1] == b'_'
                || bytes[i - 1] == b'.'
                || bytes[i - 1] == b'"'
                || !bytes[i - 1].is_ascii());
        if starts_identifier
            && (c == b'"' || c.is_ascii_alphabetic() || c == b'_')
            && let Some((end, qualifier, column)) = qualified_at(bytes, i)
            && let Some((fq, fc)) = from.split_once('.')
            && qualifier.eq_ignore_ascii_case(fq)
            && column.eq_ignore_ascii_case(fc)
        {
            out.extend_from_slice(to.as_bytes());
            i = end;
            continue;
        }
        if c == b'\'' || c == b'"' {
            quote = Some(c);
            out.push(c);
            i += 1;
            continue;
        }
        if bytes[i..].len() >= from_bytes.len()
            && bytes[i..i + from_bytes.len()].eq_ignore_ascii_case(from_bytes)
        {
            let before_ok =
                i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            let after = i + from_bytes.len();
            let after_ok = after >= bytes.len()
                || !(bytes[after].is_ascii_alphanumeric() || bytes[after] == b'_');
            if before_ok && after_ok {
                out.extend_from_slice(to.as_bytes());
                i = after;
                continue;
            }
        }
        out.push(c);
        i += 1;
    }
    // A match starts on a character's first byte, since `from` is text, so
    // what is copied around it is whole characters in their order.
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

/// Builds the fold that runs over the projected join rows, or `None` when the
/// `SELECT` list has no aggregate call.
#[allow(clippy::too_many_arguments)]
fn build_aggregate_stage(
    select_list: &str,
    group_by_clause: Option<&str>,
    having_clause: Option<&str>,
    order_by: &[crate::core::rql::order_by::SortTerm],
    limit: Option<u64>,
    offset: Option<u64>,
    items: &mut Vec<JoinSelectItem>,
    resolve: &dyn Fn(&str) -> Result<(usize, SchemaField), String>,
    // Each relation's schema, for the functional-dependency test.
    schemas: &[SmallVec<[SchemaField; 20]>],
    // Aggregate arguments that are expressions, in the order their placeholder
    // items were pushed. The caller parses them once the fetch lists are
    // settled and fills in both the item and the aggregate's argument type.
    expr_arguments: &mut Vec<String>,
    // `(fold item, rewritten expression)` for each expression around calls
    // with a computed argument, parsed again once the argument types are in.
    deferred_computed: &mut Vec<(usize, String)>,
) -> Result<Option<crate::core::rql::aggregate::AggregatePlan>, String> {
    use crate::core::rql::aggregate::{AggFunc, SelectItem};

    // Only a genuine aggregate puts the statement on the fold path. A nullary
    // scalar like `now()` adds a column without grouping anything; counting it
    // here demanded every other column appear in GROUP BY, so
    // `SELECT a.id, b.id, now() FROM …` was refused.
    // An aggregate *anywhere* in the item puts the statement on the fold path.
    // Testing only the outermost call meant `COALESCE(SUM(x), 0)` was not
    // recognised as aggregating at all: it fell through to the projection,
    // which has no aggregate to project, and the statement answered one row of
    // NULL instead of the sum.
    let has_call = select_list.trim() != "*"
        && split_top_level(select_list).iter().any(|item| {
            let (expr, _) = split_expr_alias(item.trim());
            !crate::core::rql::lexer_query::find_aggregate_calls(expr).is_empty()
        });

    // A GROUP BY makes the query grouped by itself — `SELECT a.city FROM a
    // JOIN b … GROUP BY a.city` is a DISTINCT, and an aggregate may appear
    // only in the HAVING. `SELECT *` is the one shape still refused: the fold
    // checks each named column against the keys, and a star names none.
    let grouped = has_call || (group_by_clause.is_some() && select_list.trim() != "*");

    if !grouped {
        if group_by_clause.is_some() {
            return Err(
                "GROUP BY over a join needs the columns listed explicitly, not '*'".to_string(),
            );
        }
        if having_clause.is_some() {
            return Err("HAVING requires an aggregate in the SELECT list".to_string());
        }
        return Ok(None);
    }

    // Adds a column to the join's output if it is not already there, and
    // returns a field addressing it by position in the projected row.
    fn positional(rel: usize, field: SchemaField, items: &mut Vec<JoinSelectItem>) -> SchemaField {
        let pos = match items.iter().position(|i| {
            i.reads_column() && i.rel == rel && i.field.write_order == field.write_order
        }) {
            Some(p) => p,
            None => {
                items.push(JoinSelectItem {
                    rel,
                    field: field.clone(),
                    label: field.name.clone(),
                    scalar: None,
                    literal: None,
                    expr: None,
                    pending_expression: false,
                });
                items.len() - 1
            }
        };
        let mut positioned = SchemaField::new(
            field.name.clone(),
            field.db_type.clone(),
            field.size,
            0,
            pos as u64,
            false,
        );
        // What its bytes are said to be: `min(f.ts)` of a `timestamp` was
        // described as a `timestamptz` and shown with `+00`, and
        // `json_agg(f.doc)` of a `json` quoted the document.
        positioned.without_time_zone = field.without_time_zone;
        positioned.json_text = field.json_text;
        positioned.cidr = field.cidr;
        // The projected bytes are the column's own, at its declared scale. The
        // fold's `SUM`/`AVG`, `HAVING`'s literal coercion and the rendered
        // scale all read it from here; dropping it compared a `NUMERIC(10,2)`
        // sum against a literal encoded at nine places.
        positioned.scale = field.scale;
        positioned
    }

    /// An `ORDER BY` key inside an aggregate over the join: a column of one
    /// of its relations, or an expression over them, projected as an
    /// aggregate's argument is, and read from the joined row by position. An
    /// expression is typed here, as HAVING's arguments are
    /// (`computed_argument_type`).
    fn join_order_key(
        text: &str,
        resolve: &dyn Fn(&str) -> Result<(usize, SchemaField), String>,
        schemas: &[SmallVec<[SchemaField; 20]>],
        items: &mut Vec<JoinSelectItem>,
        expr_arguments: &mut Vec<String>,
    ) -> Result<(crate::core::rql::expr::Expr, Vec<SchemaField>), String> {
        let keyed = grouping_key_text(text.trim(), computed_argument_collation(text, resolve, schemas));
        let text: &str = &keyed;
        let f = match resolve(text.trim()) {
            Ok((rel, field)) => positional(rel, field, items),
            Err(e) if is_column_reference(text) => return Err(e),
            Err(_) => {
                let ty = computed_argument_type(text, resolve)?;
                let mut field = project_computed_argument(text, items, expr_arguments);
                field.size = ty.get_size();
                field.db_type = ty;
                field
            }
        };
        Ok((crate::core::rql::expr::Expr::Column(f.clone()), vec![f]))
    }

    let mut group_by: Vec<SchemaField> = Vec::new();
    // Relations a grouping key determines: grouped by a column that is unique
    // and NOT NULL in that relation (`lexer_query::determines_its_relation`),
    // every group holds at most one of its rows — so its other columns may be
    // selected without being grouped, as PostgreSQL allows for a primary key.
    let mut determined: Vec<bool> = vec![false; schemas.len()];
    // Grouping columns with a nondeterministic collation, grouped by key.
    let mut ci_keys: Vec<(usize, u64)> = Vec::new();
    // Computed grouping keys (`coalesce(n.name, '?')`, `g::date`), by their
    // text with spaces and case set aside, and the projected column holding
    // each. A select item spelled the same reads that column.
    // (And the collation of one whose column holds its key under it.)
    let mut computed_keys: Vec<(String, SchemaField, Option<crate::core::rql::collation::Strength>)> = Vec::new();
    // Those that are one call, as written ([`without_keys`]).
    let mut key_calls: Vec<String> = Vec::new();
    if let Some(list) = group_by_clause {
        // Split at the commas outside parentheses: `coalesce(n.name, '?')` is
        // one key, and was cut into `coalesce(n.name` and `'?')`.
        for raw in split_top_level(list) {
            let raw = raw.as_str();
            // `GROUP BY 1` and `GROUP BY k` (an output name) stand for a
            // select-list item; read that item instead. The number was looked
            // up as a column named `1`.
            let key = select_item_for_group_key(select_list, raw.trim(), |name| resolve(name).is_ok())?;
            let raw = key.as_str();
            let name = raw.trim().split_whitespace().next().unwrap_or("");
            if name.is_empty() {
                continue;
            }
            // A computed key (`a.doc->>'k'`, `upper(a.s)`) is not grouped
            // over a join. Resolved as a name, it was reported as a missing
            // column of whatever preceded its last dot.
            if !is_column_reference(raw.trim()) {
                let text = raw.trim();
                // A constant groups nothing apart: it is one group.
                if column_references(text).iter().all(|name| resolve(name).is_err()) {
                    if crate::core::rql::expr::parse(text, &[]).is_ok() {
                        continue;
                    }
                    return Err(format!(
                        "GROUP BY {} over a join is not supported yet; group by a column, or by \
                         the expression's value in a derived table",
                        text
                    ));
                }
                let spelled = key_spelling(text);
                if computed_keys.iter().any(|(k, ..)| *k == spelled) {
                    continue;
                }
                let strength = computed_argument_collation(text, resolve, schemas);
                let field = project_computed_argument(&grouping_key_text(text, strength), items, expr_arguments);
                group_by.push(field.clone());
                computed_keys.push((spelled, field, strength));
                if is_one_call(text) {
                    key_calls.push(text.to_string());
                }
                continue;
            }
            let (rel, field) = resolve(name)?;
            if field.literal_type() == DbType::JSONTEXT {
                return Err(crate::core::rql::set_ops::NO_JSON_EQUALITY.to_string());
            }
            if schemas.get(rel).is_some_and(|schema| {
                crate::core::rql::lexer_query::determines_its_relation(&field, schema)
            }) {
                determined[rel] = true;
            }
            // A column with a nondeterministic collation groups by its key:
            // its companion. The column itself is then the group's least
            // spelling (below).
            let keyed = schemas.get(rel).and_then(|schema| {
                crate::core::rql::collation::companion(&field.name, schema).map(|(c, _)| c.clone())
            });
            match keyed {
                Some(companion) => {
                    ci_keys.push((rel, field.write_order));
                    group_by.push(positional(rel, companion, items));
                }
                None => group_by.push(positional(rel, field, items)),
            }
        }
    }

    // The predicate of one `FILTER (WHERE …)`, resolved against the *projected*
    // row the fold sees.
    //
    // The clause names columns by relation — `c.closed_at` — and the fold has
    // only the projected row, so each referenced column is added to the
    // projection (if it is not there already) and the predicate is rewritten to
    // address it by position. Names become `<label>__<column>` for the same
    // reason the post-join filter does it: two relations may both have `id`.
    let filter_over_join = |text: &str,
                            items: &mut Vec<JoinSelectItem>|
     -> Result<crate::core::rql::aggregate::AggregateFilter, String> {
        let mut schema: Vec<SchemaField> = Vec::new();
        // (Which of them compare without case: `collated::mark`.)
        let mut marks: Vec<SchemaField> = Vec::new();
        let mut renames: Vec<(String, String)> = Vec::new();
        for name in column_references(text) {
            // Not every identifier is a column — `WHERE status = 'queued'`
            // holds one of each — so anything that does not resolve is left
            // alone for `parse_condition` to judge.
            let Ok((rel, field)) = resolve(&name) else {
                continue;
            };
            let strength = schemas.get(rel).map(|s| crate::core::rql::collation::of(&field.name, s));
            let positioned = positional(rel, field.clone(), items);
            // Qualified references get a unique synthetic name, because two
            // relations may both have `id`. An unqualified one already had to
            // be unambiguous for `resolve` to accept it.
            let unique = match name.split_once('.') {
                Some((qualifier, column)) => {
                    let unique = format!("{}__{}", qualifier, column);
                    renames.push((name.clone(), unique.clone()));
                    unique
                }
                None => field.name.clone(),
            };
            let mut synthetic = positioned;
            synthetic.name = unique;
            if !schema
                .iter()
                .any(|f: &SchemaField| f.name == synthetic.name)
            {
                marks.extend(strength.and_then(|s| crate::core::rql::collated::mark(&synthetic.name, s)));
                schema.push(synthetic);
            }
        }
        // Longest first, so `a.bc` is not partly rewritten by a rule for `a.b`.
        renames.sort_by_key(|(from, _)| std::cmp::Reverse(from.len()));
        let mut rewritten = text.to_string();
        for (from, to) in &renames {
            rewritten = replace_qualified(&rewritten, from, to);
        }
        marks.extend(schema.iter().cloned());
        let condition = crate::core::rql::expr::parse_cond(&rewritten, &marks)?;
        // No NULL companions here, unlike the single-relation path: `project`
        // already types an absent or unmatched value as `NULL`, so the row the
        // fold reads carries its own nullness.
        Ok(crate::core::rql::aggregate::AggregateFilter { condition, schema })
    };

    let mut fold_items: Vec<SelectItem> = Vec::new();
    for raw in split_top_level(select_list) {
        let entry = raw.trim();
        if entry.is_empty() {
            continue;
        }
        // Peeled before anything reads the item as a call, exactly as the
        // single-relation path does: a cast usually follows the clause, and
        // leaving it attached sends the item down the wrapped-aggregate path.
        let (rebuilt, filter_text) = crate::core::rql::lexer_query::split_aggregate_filter(entry);
        // A cast around a filtered aggregate — `(AVG(x) FILTER (…))::float8`,
        // which is how sea-orm writes one — would otherwise make the item an
        // expression *around* a call and take the wrapped-aggregate path, which
        // carries no filter. Dropped for the same reason the single-relation
        // path drops it: it is a no-op on a count, and on an average it only
        // widens what the argument already produces.
        // The peel below drops a cast around the call. That was harmless while
        // every such cast widened what the argument already produced; it is
        // not once `EXTRACT(EPOCH …)` is a numeric, `(AVG(…) FILTER (…))::
        // float8` then answering a numeric a client decodes as a double. So
        // only an item that is one call inside its parentheses is peeled; a
        // cast, or anything else around the call, takes the wrapped path,
        // whose calls keep their own FILTER and whose cast is applied.
        let (rebuilt, filter_text) = match &rebuilt {
            Some(text) => {
                let (head, _) = split_expr_alias(text);
                let mut call = head.trim();
                while call.starts_with('(') && crate::core::rql::expr::matching_paren(call, 0) == Some(call.len() - 1) {
                    call = call[1..call.len() - 1].trim();
                }
                if crate::core::rql::lexer_query::is_one_aggregate_call(call) {
                    (rebuilt, filter_text)
                } else {
                    (None, None)
                }
            }
            None => (None, None),
        };
        let rebuilt = rebuilt.map(|text| {
            let (head, alias) = split_expr_alias(&text);
            // sea-orm writes a filtered aggregate as
            // `(AVG(x) FILTER (…))::float8`, so removing the clause leaves
            // `(AVG(x))::float8` — a cast around a parenthesised call. Both
            // wrappers have to come off, in whichever order they appear, or the
            // "function name" before the first `(` is the empty string.
            //
            // The cast is dropped rather than applied: it is a no-op on a count,
            // and on an average it only widens what the argument already
            // produces. Parentheses are peeled only when the pair encloses the
            // *whole* expression, so `(a + b) * 2` is untouched.
            let mut call = head.trim();
            loop {
                let before = call;
                if call.starts_with('(')
                    && crate::core::rql::expr::matching_paren(call, 0) == Some(call.len() - 1)
                {
                    call = call[1..call.len() - 1].trim();
                }
                if let Some((inner, _)) = crate::core::rql::expr::trailing_cast(call) {
                    call = inner.trim();
                }
                if call == before {
                    break;
                }
            }
            match alias {
                Some(alias) => format!("{} AS {}", call, alias),
                None => call.to_string(),
            }
        });
        let entry = rebuilt.as_deref().unwrap_or(entry);
        let (expr, alias) = split_expr_alias(entry);

        // An expression *around* an aggregate — `COALESCE(SUM(x), 0)`,
        // `SUM(x) / COUNT(*)`. Each aggregate is pulled out into its own input
        // and the surrounding expression is evaluated once per emitted group,
        // exactly as the single-relation path does.
        let calls = crate::core::rql::lexer_query::find_aggregate_calls(expr);

        // An expression over the grouping keys and no aggregate —
        // `upper(c.name)`, `c.id + 1`, `coalesce(c.name, '-')`: computed by
        // the join's projection as a column
        // of its own and grouped by too, which splits no group, as it reads
        // only what the group is keyed on. The single-relation path reads it
        // the same way (`computed_keys`). Read as a call, it was "function
        // 'upper' is not supported yet"; as a column, "not found".
        // A constant (`SELECT 'label', COUNT(*) … JOIN …`) reads no column:
        // the same value in the one row an ungrouped aggregate answers. As a
        // grouping key it made a group of its own, and over a join matching
        // nothing there was then no group and no row (PostgreSQL and MySQL
        // answer `label|0`).
        if calls.is_empty() && resolve(expr).is_err() && column_references(expr).is_empty() {
            if let Ok(parsed) = crate::core::rql::expr::parse(expr, &[]) {
                let row = crate::core::row::row::Row::default();
                let value = crate::core::rql::expr::eval(&parsed, &row, &[]);
                // Not a key instead: over no rows, there would be no group.
                if let Err(e) = &value
                    && e.contains("() is supported only in the select list of a query")
                {
                    return Err(e.clone());
                }
                if let Ok(value) = value {
                    let (bytes, db_type) = match crate::core::rql::zoned::kept(value, &parsed) {
                        crate::core::rql::expr::Value::Data { bytes, db_type } => (bytes, db_type),
                        crate::core::rql::expr::Value::Null => (Vec::new(), crate::core::rql::expr::null_constant_type(&parsed)),
                    };
                    let label = alias.clone().unwrap_or_else(|| pg_column_name(expr));
                    fold_items.push(SelectItem::Literal { bytes, db_type, label });
                    continue;
                }
            }
        }
        if calls.is_empty() && resolve(expr).is_err() {
            let spelled = key_spelling(expr);
            if let Some((_, field, strength)) = computed_keys.iter().find(|(k, ..)| *k == spelled) {
                let label = alias.unwrap_or_else(|| pg_column_name(expr));
                if let Some(strength) = strength {
                    fold_items.push(least_of_group(expr, *strength, label, items, expr_arguments));
                    continue;
                }
                fold_items.push(SelectItem::Column { field: field.clone(), label });
                continue;
            }
            // What it reads beside a whole key (`coalesce(a.id, b.id) + 1`,
            // `id + 1` over a `FULL JOIN … USING (id)`): the key has one value
            // in a group, whatever its columns have.
            let beside_keys = without_keys(expr, &key_calls);
            for name in column_references(&beside_keys) {
                let Ok((rel, field)) = resolve(&name) else {
                    continue;
                };
                // A column with a case-insensitive collation is grouped by its
                // companion (`ci_keys`): the expression over it is a key of
                // its own, as on one relation (Grafana's role counts).
                let ci_keyed = ci_keys.contains(&(rel, field.write_order));
                let positioned = positional(rel, field, items);
                let keyed = group_by.iter().any(|g| g.write_order == positioned.write_order)
                    || ci_keyed
                    || determined.get(rel).copied().unwrap_or(false);
                if !keyed {
                    return Err(format!(
                        "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
                        name
                    ));
                }
            }
            let label = alias.unwrap_or_else(|| pg_column_name(expr));
            if let Some(strength) = computed_argument_collation(expr, resolve, schemas) {
                let key = grouping_key_text(expr, Some(strength));
                group_by.push(project_computed_argument(&key, items, expr_arguments));
                fold_items.push(least_of_group(expr, strength, label, items, expr_arguments));
                continue;
            }
            let field = project_computed_argument(expr, items, expr_arguments);
            if !group_by.iter().any(|g| g.write_order == field.write_order) {
                group_by.push(field.clone());
            }
            fold_items.push(SelectItem::Column { field, label });
            continue;
        }

        let wrapped =
            !calls.is_empty() && !(calls.len() == 1 && calls[0].0 == 0 && calls[0].1 == expr.len());
        if wrapped {
            let mut inputs: Vec<crate::core::rql::aggregate::ComputedInput> = Vec::new();
            let mut synth_schema: Vec<SchemaField> = Vec::new();
            let mut rewritten = String::with_capacity(expr.len());
            let mut cursor = 0usize;

            let mut computed_argument = false;
            let mut marks: Vec<SchemaField> = Vec::new();
            for (start, end) in &calls {
                // A call inside the previous call's FILTER clause.
                if *start < cursor {
                    continue;
                }
                rewritten.push_str(&expr[cursor..*start]);
                let call = &expr[*start..*end];
                let open = call.find('(').expect("a call has one");
                let close = call.rfind(')').expect("a call has one");
                let name = call[..open].trim();
                let func = AggFunc::parse(name)
                    .ok_or_else(|| format!("function '{}' is not supported yet", name))?;
                // `(array_agg(DISTINCT q.name))[1:3]`: each value once.
                let inner = call[open + 1..close].trim();
                let (distinct, inner) = match crate::core::rql::lexer_query::leading_word(inner, "DISTINCT") {
                    Some(rest) => (true, rest),
                    None => (false, crate::core::rql::lexer_query::leading_word(inner, "ALL").unwrap_or(inner)),
                };
                let (arg_text, second, order) = crate::core::rql::aggregate::split_call_arguments(inner)?;
                let extras = crate::core::rql::aggregate::build_call(func, arg_text, second, order, distinct, &mut |key| {
                    join_order_key(key, resolve, schemas, items, expr_arguments)
                })?;

                let arg = if arg_text == "*" {
                    if func != AggFunc::Count {
                        return Err(format!("{}(*) is not valid", name.to_uppercase()));
                    }
                    None
                } else if let Ok((rel, field)) = resolve(arg_text) {
                    if matches!(func, AggFunc::Min | AggFunc::Max)
                        && let Some(fields) = schemas.get(rel)
                    {
                        let strength = crate::core::rql::collation::of(&field.name, fields);
                        marks.extend(crate::core::rql::collated::mark(&format!("__agg_{}", inputs.len()), strength));
                    }
                    Some(positional(rel, field, items))
                } else {
                    // Computed: projected as a column, as a lone aggregate's
                    // argument is, and the whole expression parsed again once
                    // its type is known (`deferred_computed`). Parsed only
                    // with the placeholder, the slot's type was wrong and the
                    // column came back NULL.
                    computed_argument = true;
                    let mut field = project_computed_argument(arg_text, items, expr_arguments);
                    // (`lower(max(a.n || ''))` is no call on a number.)
                    if let Ok(ty) = computed_argument_type(arg_text, resolve) {
                        field.size = ty.get_size();
                        field.db_type = ty;
                    }
                    if matches!(func, AggFunc::Min | AggFunc::Max)
                        && let Some(strength) = computed_argument_collation(arg_text, resolve, schemas)
                    {
                        marks.extend(crate::core::rql::collated::mark(&format!("__agg_{}", inputs.len()), strength));
                    }
                    Some(field)
                };
                // `COUNT(*) FILTER (WHERE …) * 100.0 / COUNT(*)`: the clause
                // is this call's.
                let (filter, end) = match crate::core::rql::lexer_query::trailing_filter(expr, *end) {
                    Some((text, past)) => (Some(filter_over_join(text, items)?), past),
                    None => (None, *end),
                };

                let slot = inputs.len();
                let ty = func.result_type(arg.as_ref().map(|f: &SchemaField| &f.db_type));
                let synth_name = format!("__agg_{}", slot);
                let mut synth = SchemaField::new(synth_name.clone(), ty.clone(), ty.get_size(), 0, slot as u64, false);
                // At the scale the fold produces it at, as `computed_synth_schema`
                // types it. Left unset, a `NUMERIC(19,6)` sum read through a
                // cast (`SUM(b.q)::text`, `(SUM(b.q)+0)`, `MAX(b.q)::text`)
                // was taken at nine places: a thousand times too small, with
                // no error, over every join.
                if ty == DbType::DECIMAL {
                    synth.scale = func.synthetic_scale(arg.as_ref());
                }
                // `max(b.p)::text` is a wall clock's, with no offset.
                synth.without_time_zone = matches!(func, AggFunc::Min | AggFunc::Max)
                    && arg.as_ref().is_some_and(|f| f.without_time_zone);
                synth_schema.push(synth);
                inputs.push(crate::core::rql::aggregate::ComputedInput { func, arg, arg_expr: None, filter, call: extras, distinct });
                rewritten.push_str(&synth_name);
                cursor = end;
            }
            rewritten.push_str(&expr[cursor..]);
            synth_schema.extend(marks);

            // A condition over aggregates (`count(*) > 0`) as its CASE
            // (`lexer_query::parse_over_aggregates`); the text that parsed is
            // what is parsed again once the types are known.
            let (parsed, db_type, parsed_text) = crate::core::rql::lexer_query::parse_over_aggregates(&rewritten, &synth_schema)?;
            if computed_argument {
                deferred_computed.push((fold_items.len(), parsed_text));
            }
            fold_items.push(SelectItem::Computed {
                expr: parsed,
                inputs,
                db_type,
                // PostgreSQL's name for it, as one table's has:
                // `coalesce(max(b.x), 0)` is `coalesce`.
                label: alias.unwrap_or_else(|| pg_column_name(expr)),
            });
            continue;
        }

        if let Some(open) = expr.find('(') {
            let func_name = expr[..open].trim();
            let Some(func) = AggFunc::parse(func_name) else {
                return Err(format!("function '{}' is not supported yet", func_name));
            };
            let close = expr
                .rfind(')')
                .ok_or_else(|| format!("unterminated function call in '{}'", entry))?;
            // `string_agg(u.tag, ',' ORDER BY u.tag)`: a second argument and
            // an ORDER BY inside the call, each key a column of the join.
            // `COUNT(DISTINCT o.id)`, `array_agg(DISTINCT tag)`: each value
            // once, as over a single table (`lexer_query`). Read as part of
            // the argument, the DISTINCT made it an expression nothing could
            // read ("'DISTINCT o__id' is neither a column nor a value").
            let inner = expr[open + 1..close].trim();
            let (distinct, inner) = match crate::core::rql::lexer_query::leading_word(inner, "DISTINCT") {
                Some(rest) => (true, rest),
                None => (false, crate::core::rql::lexer_query::leading_word(inner, "ALL").unwrap_or(inner)),
            };
            let (arg_text, second, order) = crate::core::rql::aggregate::split_call_arguments(inner)?;
            if distinct && arg_text == "*" {
                return Err(format!("{}(DISTINCT *) is not valid", func_name.to_uppercase()));
            }
            let call = crate::core::rql::aggregate::build_call(func, arg_text, second, order, distinct, &mut |key| {
                join_order_key(key, resolve, schemas, items, expr_arguments)
            })?;

            let arg = if arg_text == "*" {
                if func != AggFunc::Count {
                    return Err(format!("{}(*) is not valid", func_name.to_uppercase()));
                }
                None
            } else if let Ok((rel, field)) = resolve(arg_text) {
                // Refused over a type with no such aggregate, as over one
                // table: through a join `sum(text)` answered NULL and
                // `min(jsonb)` a document picked by its bytes.
                func.check_argument(Some(&field))?;
                Some(positional(rel, field, items))
            } else {
                // `AVG(EXTRACT(EPOCH FROM (a - b)))` — the argument is computed,
                // not read. The fold addresses an argument as a column of the
                // projected row, so the value is projected as one and the
                // aggregate points at that position.
                //
                // Its type is not known yet: the expression can only be parsed
                // once the relations' fetch lists are settled, and an
                // aggregate's result type depends on its argument's. Both are
                // filled in afterwards, and `expr_arguments` is what says which
                // item to fill.
                Some(project_computed_argument(arg_text, items, expr_arguments))
            };

            let filter = match &filter_text {
                Some(text) => Some(filter_over_join(text, items)?),
                None => None,
            };
            fold_items.push(SelectItem::Aggregate { distinct,
                func,
                arg,
                label: alias.unwrap_or_else(|| func.name().to_string()),
                filter,
                // The join projects a computed argument as a column instead, so
                // the fold reads it positionally like any other.
                arg_expr: None,
                call,
            });
        } else {
            let (rel, field) = resolve(expr)?;
            let label = alias.unwrap_or_else(|| field.name.clone());
            if ci_keys.contains(&(rel, field.write_order)) {
                // Its order's view: a uuid in SQL Server's order is binary
                // to equality, and its groups sorted by their bytes.
                let strength = crate::core::rql::collation::order_of(&field.name, &schemas[rel]);
                let arg = positional(rel, field, items);
                fold_items.push(SelectItem::Aggregate {
                    distinct: false,
                    func: AggFunc::Min,
                    arg: Some(arg),
                    label,
                    filter: None,
                    arg_expr: None,
                    call: Some(Box::new(crate::core::rql::aggregate::AggCall {
                        collation: Some(strength),
                        ..Default::default()
                    })),
                });
                continue;
            }
            let synthetic = positional(rel, field, items);
            if !group_by
                .iter()
                .any(|g| g.write_order == synthetic.write_order)
                && determined.get(rel).copied().unwrap_or(false)
            {
                // Functionally dependent on a grouped key of its own
                // relation. Appended to the group key rather than assumed
                // constant per group: if the data ever broke the uniqueness,
                // groups would split, never merge rows with different values.
                group_by.push(synthetic.clone());
            }
            if !group_by
                .iter()
                .any(|g| g.write_order == synthetic.write_order)
            {
                // With the table it is written with: beside a merged key
                // `id`, it is `a.id` that is no key.
                return Err(format!(
                    "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
                    named_with_table(expr, &synthetic.name)
                ));
            }
            fold_items.push(SelectItem::Column {
                field: synthetic,
                label,
            });
        }
    }

    // The shared `HAVING` parser (`having.rs`): a boolean tree whose every
    // literal is coerced against its aggregate at plan time. The one-comparison
    // splitter it replaces took everything after the first operator as the
    // literal, could not read `1 AND SUM(x) > 5`, and kept every group.
    let having = match having_clause {
        None => None,
        Some(text) => {
            let mut resolve_call = |call: &str| -> Result<SelectItem, String> {
                let (rebuilt, filter_text) =
                    crate::core::rql::lexer_query::split_aggregate_filter(call);
                let call = rebuilt.as_deref().unwrap_or(call).trim();
                let open = call
                    .find('(')
                    .ok_or_else(|| format!("'{}' is not an aggregate call", call))?;
                let close = call
                    .rfind(')')
                    .ok_or_else(|| format!("unterminated function call in '{}'", call))?;
                if !call[close + 1..].trim().is_empty() {
                    return Err(format!("'{}' is not an aggregate call", call));
                }
                let name = call[..open].trim();
                let func = AggFunc::parse(name)
                    .ok_or_else(|| format!("function '{}' is not supported yet", name))?;
                if func.collects() {
                    return Err(format!("{} in HAVING over a join is not supported yet", func.name()));
                }
                let arg_text = call[open + 1..close].trim();
                let (distinct, arg_text) = match crate::core::rql::lexer_query::leading_word(arg_text, "DISTINCT") {
                    Some(rest) => (true, rest),
                    None => (false, crate::core::rql::lexer_query::leading_word(arg_text, "ALL").unwrap_or(arg_text)),
                };
                let arg = if arg_text == "*" {
                    if func != AggFunc::Count || distinct {
                        return Err(format!("{}(*) is not valid", name.to_uppercase()));
                    }
                    None
                } else if let Ok((rel, field)) = resolve(arg_text) {
                    func.check_argument(Some(&field))?;
                    Some(positional(rel, field, items))
                } else {
                    // Computed (`sum(ps_supplycost * ps_availqty) > …`, TPC-H
                    // Q11): projected as a select-list aggregate's argument
                    // is. Its placeholder is typed only once the fetch lists
                    // are settled, after this tree's literals are coerced
                    // against it, so it is typed here, from the columns it
                    // reads (`computed_argument_type`).
                    let ty = computed_argument_type(arg_text, resolve)?;
                    let mut field = project_computed_argument(arg_text, items, expr_arguments);
                    field.size = ty.get_size();
                    field.db_type = ty;
                    func.check_argument_as_written(Some(&field), arg_text)?;
                    Some(field)
                };
                let filter = match &filter_text {
                    Some(text) => Some(filter_over_join(text, items)?),
                    None => None,
                };
                Ok(SelectItem::Aggregate { distinct,
                    func,
                    arg,
                    label: func.name().to_string(),
                    filter,
                    arg_expr: None,
                    call: None,
                })
            };
            let split = crate::core::rql::having::parse(text, &mut resolve_call)?;
            // Terms over grouping keys are in the `WHERE` by now, and a column
            // beside an aggregate is a key (`having_by_keys`); with no GROUP BY
            // there is none. Refused rather than dropped: dropping a term
            // widens the result.
            let read = split.row_terms.iter().flat_map(|t| &t.columns).filter(|c| resolve(c).is_ok());
            if group_by_clause.is_none()
                && let Some(column) = split.key_columns.iter().chain(read).next()
            {
                return Err(format!(
                    "column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
                ));
            }
            if let Some(term) = split.row_terms.first() {
                return Err(format!(
                    "HAVING term '{}' over a join must test an aggregate; move it to WHERE",
                    term.text
                ));
            }
            split.having
        }
    };

    // Ordering is by output label: a group has no relation to sort within.
    // Two items may share one (`f.k, g.k`; `max(f.a), max(g.a)`), so the
    // item a term means is found by what it reads, its label last: `ORDER BY
    // g.k` sorted by `f.k`, and a LIMIT then kept the wrong rows.
    let entries: Vec<String> = if order_by.is_empty() {
        Vec::new()
    } else {
        split_top_level(select_list)
            .iter()
            .map(|entry| split_expr_alias(entry.trim()).0.trim().to_string())
            .filter(|entry| !entry.is_empty())
            .collect()
    };
    let item_read = |token: &str| -> Option<usize> {
        // (One entry makes one item, in order.)
        if entries.len() != fold_items.len() {
            return None;
        }
        let token = token.trim();
        if is_column_reference(token) {
            // A bare name is an output column before it is an input one.
            let bare = crate::core::rql::lexer_query::column_name(token);
            if split_qualified(token).0.is_none()
                && let Some(at) = fold_items.iter().position(|i| i.label().eq_ignore_ascii_case(bare))
            {
                return Some(at);
            }
            let (rel, field) = resolve(token).ok()?;
            return entries.iter().position(|entry| {
                is_column_reference(entry)
                    && resolve(entry).is_ok_and(|(r, f)| r == rel && f.write_order == field.write_order)
            });
        }
        let spelled = key_spelling(token);
        if let Some(at) = entries.iter().position(|entry| key_spelling(entry) == spelled) {
            return Some(at);
        }
        // (A call by the column it reads: `resolve_order_label`.)
        None
    };
    let mut fold_order = Vec::with_capacity(order_by.len());
    let position_of = |argument: &str| -> Option<u64> {
        let (rel, field) = resolve(argument).ok()?;
        let at = items.iter().position(|i| i.reads_column() && i.rel == rel && i.field.write_order == field.write_order);
        // A column the rows do not have is no item's: `sum(b.v)` is not the
        // `sum(a.v)` of the same name.
        Some(at.map_or(u64::MAX, |at| at as u64))
    };
    for term in order_by {
        // `ORDER BY 1`: the first output column, as PostgreSQL reads a
        // position. It was refused over a grouped join.
        let position = term.token.trim().parse::<usize>().ok();
        let label = match position {
            Some(n) => n
                .checked_sub(1)
                .filter(|at| *at < fold_items.len())
                .map(|at| crate::core::rql::aggregate::output_key(at, &fold_items))
                .ok_or_else(|| format!("ORDER BY position {} is not in the select list, which has {} item(s)", n, fold_items.len()))?,
            None => match item_read(&term.token)
                .map(|at| crate::core::rql::aggregate::output_key(at, &fold_items))
                .or_else(|| crate::core::rql::aggregate::resolve_order_label(&term.token, &fold_items, &position_of))
                .or_else(|| crate::core::rql::aggregate::resolve_order_text(&term.token, select_list, &fold_items))
            {
                Some(label) => label,
                // No GROUP BY: one row, which no aggregate reorders.
                None if group_by.is_empty() && crate::core::rql::distinct_on::calls_an_aggregate(&term.token) => continue,
                None => return Err(format!("ORDER BY term '{}' is not in the SELECT list", term.token)),
            },
        };
        fold_order.push((label, term.descending, term.nulls_first));
    }

    // An aggregate over a column with a nondeterministic collation compares
    // by it (`collation::mark_aggregates` does this over one table): the
    // argument is a projected position, whose relation column says.
    {
        let strength_at = |arg: &Option<SchemaField>| -> Option<crate::core::rql::collation::Strength> {
            let item = items.get(arg.as_ref()?.write_order as usize)?;
            if item.pending_expression {
                return computed_argument_collation(&item.label, resolve, schemas);
            }
            if !item.reads_column() {
                return None;
            }
            Some(crate::core::rql::collation::order_of(&item.field.name, schemas.get(item.rel)?)).filter(|s| !s.is_binary())
        };
        let mark = |call: &mut Option<Box<crate::core::rql::aggregate::AggCall>>, strength| {
            if let Some(strength) = strength {
                call.get_or_insert_with(Default::default).collation = Some(strength);
            }
        };
        for item in fold_items.iter_mut() {
            match item {
                SelectItem::Aggregate { arg, call, .. } => {
                    let strength = strength_at(arg);
                    mark(call, strength);
                }
                SelectItem::Computed { inputs, .. } => {
                    for input in inputs.iter_mut() {
                        let strength = strength_at(&input.arg);
                        mark(&mut input.call, strength);
                    }
                }
                _ => {}
            }
        }
    }

    Ok(Some(crate::core::rql::aggregate::AggregatePlan {
        items: fold_items,
        group_by,
        computed_keys: Vec::new(),
        having,
        order_by: fold_order,
        limit,
        offset,
    }))
}

/// Splits a comma-separated list on commas outside parentheses and quotes.
fn split_top_level(list: &str) -> Vec<String> {
    // Each item is the slice between two separating commas, copied once.
    // Every character used to be pushed onto a growing `String`, and every
    // statement's dispatch splits a list or three. Byte-wise is exact: the
    // quotes, parentheses and commas are ASCII, and no byte of a multi-byte
    // character equals one.
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    for (i, b) in list.bytes().enumerate() {
        match quote {
            Some(q) => {
                if b == q {
                    quote = None;
                }
            }
            None => match b {
                b'\'' | b'"' => quote = Some(b),
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                b',' if depth == 0 => {
                    out.push(list[start..i].to_string());
                    start = i + 1;
                }
                _ => {}
            },
        }
    }
    let rest = &list[start..];
    if !rest.trim().is_empty() {
        out.push(rest.to_string());
    }
    out
}

/// The terms of a join's `HAVING` that read its grouping keys and no
/// aggregate, and the others. Refused when one reads a column that is no key
/// beside them.
fn having_by_keys(
    select_list: &str,
    group_by: &str,
    having: &str,
    resolve: &dyn Fn(&str) -> Result<(usize, SchemaField), String>,
    schemas: &[SmallVec<[SchemaField; 20]>],
) -> Result<(Vec<String>, Vec<String>), String> {
    let mut plain: Vec<(usize, u64)> = Vec::new();
    // As `build_aggregate_stage` has it: grouped by its key, a relation has
    // one row in a group.
    let mut determined = vec![false; schemas.len()];
    let mut computed: Vec<String> = Vec::new();
    for raw in split_top_level(group_by) {
        let key = select_item_for_group_key(select_list, raw.trim(), |name| resolve(name).is_ok())?;
        match resolve(key.trim()) {
            Ok((rel, field)) => {
                determined[rel] |= crate::core::rql::lexer_query::determines_its_relation(&field, &schemas[rel]);
                plain.push((rel, field.write_order));
            }
            Err(_) => computed.push(key),
        }
    }
    let (mut moved, mut kept) = (Vec::new(), Vec::new());
    for term in crate::core::rql::having::terms(having, &computed)? {
        let ungrouped = |name: &String| {
            resolve(name).is_ok_and(|(rel, field)| !determined[rel] && !plain.contains(&(rel, field.write_order)))
        };
        if let Some(name) = term.columns.iter().find(|name| ungrouped(name)) {
            return Err(format!(
                "column \"{name}\" must appear in the GROUP BY clause or be used in an aggregate function"
            ));
        }
        if term.aggregate { kept.push(term.text) } else { moved.push(term.text) }
    }
    Ok((moved, kept))
}

/// The text a `GROUP BY` key of a join stands for: a position (`1`) names
/// that select-list item, and a name that is no column but is a select item's
/// output name (`k` of `t.x AS k`) names that item, as in PostgreSQL, where a
/// column wins over an output name. Anything else is returned as written.
fn select_item_for_group_key(
    select_list: &str,
    key: &str,
    is_column: impl Fn(&str) -> bool,
) -> Result<String, String> {
    let items = split_top_level_commas(select_list);
    if let Ok(position) = key.parse::<usize>() {
        if position == 0 || position > items.len() {
            return Err(format!(
                "GROUP BY position {} is not in the select list, which has {} item(s)",
                position,
                items.len()
            ));
        }
        return Ok(select_entry(items[position - 1].trim()).0);
    }
    if is_column_reference(key) && !is_column(key) {
        let wanted = key.trim_matches('"');
        for item in &items {
            let (expression, alias) = select_entry(item.trim());
            if alias.is_some_and(|a| a.trim_matches('"').eq_ignore_ascii_case(wanted)) {
                return Ok(expression);
            }
        }
    }
    Ok(key.to_string())
}

/// Separates a select item from its output name.
///
/// The single-relation splitter, so a join reads an alias exactly as a plain
/// `SELECT` does. This one had its own copy, which honoured `AS` only after
/// the last `)`: `COALESCE(a.n, -1) + b.m AS s` kept `AS s` in the
/// expression, and the item was refused as "'b__m AS s' is neither a column
/// nor a value".
pub(crate) fn split_expr_alias(entry: &str) -> (&str, Option<String>) {
    crate::core::rql::lexer_query::split_alias(entry)
}

/// A select item's expression and alias, with a null test kept whole.
///
/// `a.n IS NULL` has no alias, but a whitespace split reads `IS` as one, and
/// the item came back as the column `a.n` labelled `IS`.
fn select_entry(item: &str) -> (String, Option<String>) {
    if let Some((test, alias)) = crate::core::rql::lexer_query::null_test_item(item) {
        return (test, alias);
    }
    let (expr, alias) = split_expr_alias(item);
    (expr.trim().to_string(), alias)
}

/// Whether a select item names a column — `n`, `a.n`, `"A"."N"` — rather than
/// computing a value. `NULL`, `TRUE` and `FALSE` are spelled like names and
/// are constants.
fn is_column_reference(text: &str) -> bool {
    let text = text.trim();
    let starts_like_a_name = text
        .chars()
        .next()
        .is_some_and(|c| c.is_alphabetic() || c == '_' || c == '"');
    starts_like_a_name
        // `t.*` ends in its star; `a.x*b.y` is a product, not a name.
        && text
            .strip_suffix(".*")
            .unwrap_or(text)
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '"' | '$'))
        && !["NULL", "TRUE", "FALSE"]
            .iter()
            .any(|keyword| text.eq_ignore_ascii_case(keyword))
}

/// A comparison used as a value — `a.n > b.m`, `x = 3`, `x IS NULL` — as the
/// boolean expression it stands for, or `None` when `text` is not one.
///
/// SQL's comparison is three-valued: a NULL on either side makes it NULL, not
/// false (`Expr::Truth`). A null test is never NULL.
///
/// `Err` only for a constant that is not a value of the type it meets
/// (`n = 'q'`: 22P02), which is the answer rather than a reason to try the
/// next reading; anything else that does not parse is `Ok(None)`.
pub(crate) fn comparison_value(
    text: &str,
    schema: &[SchemaField],
) -> Result<Option<crate::core::rql::expr::Expr>, String> {
    use crate::core::rql::expr::{Cond, Expr};
    let condition = match crate::core::rql::expr::parse_condition(text, schema) {
        Ok(condition) => condition,
        // `x [NOT] IN (…)` or `x [NOT] BETWEEN a AND b` as a value: TRUE,
        // FALSE, or NULL where SQL's three values say UNKNOWN (`2 IN (1,
        // NULL)`, a NULL `x`). `NOT` is evaluated three-valued
        // (`Cond::Not`), so UNKNOWN takes neither arm. It was "function
        // 'x IN' is not supported yet".
        Err(e) if crate::core::rql::expr::is_input_error(&e) => return Err(e),
        // A combination of conditions too (`(n > 1 OR n IN (NULL))`, `NOT
        // (a = b)`), which is how a quantified subquery is answered
        // (`subquery::quantified_predicate`).
        Err(_)
            if ["IN", "BETWEEN", "AND", "OR", "NOT", "LIKE", "ILIKE", "DISTINCT", "ANY", "SOME", "ALL"].iter().any(|w| find_keyword(text, w, 0).is_some())
                || is_parenthesised(text)
                || text.trim_start().starts_with('(') =>
        {
            let cond = match crate::core::rql::expr::parse_cond(text, schema) {
                Ok(cond) => cond,
                Err(e) if crate::core::rql::expr::is_input_error(&e) => return Err(e),
                Err(_) => return Ok(None),
            };
            return Ok(Some(Expr::Truth(Box::new(cond))));
        }
        Err(_) => return Ok(None),
    };
    // Its operands are computed once: as a `CASE` that asked first whether
    // each is NULL, `nextval('s') <= 9` took two numbers and compared the
    // second.
    Ok(Some(Expr::Truth(Box::new(Cond::Cmp(condition)))))
}

/// Whether `text` is one parenthesised whole, `( … )`.
fn is_parenthesised(text: &str) -> bool {
    let t = text.trim();
    t.starts_with('(') && crate::core::sql_scan::matching_close(t, 0) == Some(t.len() - 1)
}

/// The name PostgreSQL gives a select item written without an alias — its
/// `FigureColname`.
///
/// A column is named after the column, a function call after the function, a
/// `CASE` after its `ELSE` when that has a name and `case` otherwise, and a
/// cast after what it casts or, when that has no name, the type. Anything else
/// — an operator, a constant, a comparison, a JSON path — is `?column?`.
pub(crate) fn pg_column_name(text: &str) -> String {
    figure_column_name(text)
        .map(|(name, _)| name)
        .unwrap_or_else(|| "?column?".to_string())
}

/// The name and its strength, as PostgreSQL ranks them: 2 for a column or a
/// call, 1 for a fallback such as `case` or a cast's type name. A cast or a
/// `CASE` keeps its operand's name only when that is a strong one.
fn figure_column_name(text: &str) -> Option<(String, u8)> {
    figure_name_of(text, false)
}

/// [`figure_column_name`]; `single` when `text` is known to be one operand
/// ([`is_single_operand`]). What a cast of one operand casts is one too:
/// asked again at each cast of `x::a::b::c …`, the time grew with the cube of
/// their number.
fn figure_name_of(text: &str, single: bool) -> Option<(String, u8)> {
    crate::core::stack_limit::must();
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    // Parentheses group; they do not name anything.
    if text.starts_with('(')
        && crate::core::rql::expr::matching_paren(text, 0) == Some(text.len() - 1)
    {
        return figure_name_of(&text[1..text.len() - 1], false);
    }
    // A subquery has its column's name.
    if crate::core::sql_scan::starts_with_keyword(text, "SELECT") {
        let columns = crate::core::rql::join_using::derived_columns(text)?;
        // A constant's column has no name, and a cast of the subquery none.
        let constant = |name: &str| {
            name.starts_with(|c: char| c.is_ascii_digit()) || ["null", "true", "false"].iter().any(|w| name.eq_ignore_ascii_case(w))
        };
        return columns.into_iter().next().map(|name| (if constant(&name) { "?column?".to_string() } else { name }, 2));
    }
    // `ARRAY[…]` is named `array`, as PostgreSQL's `FigureColname` names it.
    if crate::core::rql::expr::array_constructor_body(text).is_some() {
        return Some(("array".to_string(), 2));
    }
    // `x AT TIME ZONE z` is a call of `timezone`.
    if !crate::core::sql_scan::starts_with_keyword(text, "CASE")
        && let Some((value, zone)) = at_time_zone(text)
    {
        return (is_single_operand(value) && is_single_operand(zone)).then(|| ("timezone".to_string(), 2));
    }
    // The sign is over the cast: `-1::int` is `-(1::int)`.
    if text.starts_with(['-', '+']) {
        return None;
    }
    if let Some((operand, type_name)) = crate::core::rql::expr::trailing_cast(text) {
        // `a + b::int` casts `b` alone, so the item is the sum and unnamed.
        if !single && !is_single_operand(operand) {
            return None;
        }
        // `(n)::int BETWEEN 2 AND 4` is a comparison of the cast, not a cast:
        // what follows `::` is a type name only when nothing but one could be.
        if !is_type_alone(type_name) {
            return None;
        }
        return cast_name(figure_name_of(operand, true), type_name);
    }
    // `DATE '2020-01-01'` is a cast of the string.
    if let Some(type_name) = typed_literal(text) {
        return Some((pg_type_name(type_name), 1));
    }
    let upper = text.to_ascii_uppercase();
    if upper.starts_with("CASE")
        && upper[4..].starts_with(|c: char| c.is_ascii_whitespace())
        && upper.ends_with("END")
    {
        // The `ELSE` result, when it is the last top-level one.
        let else_at = find_keyword(text, "ELSE", 0).and_then(|mut at| {
            while let Some(next) = find_keyword(text, "ELSE", at + 4) {
                at = next;
            }
            Some(at)
        });
        let named = else_at
            .and_then(|at| figure_column_name(&text[at + 4..text.len() - 3]))
            .filter(|(_, strength)| *strength == 2);
        return Some(named.unwrap_or_else(|| ("case".to_string(), 1)));
    }
    if text.eq_ignore_ascii_case("TRUE") || text.eq_ignore_ascii_case("FALSE") {
        return None;
    }
    // `a[1]` and `(a)[1]` are named after `a`.
    if let Some(value) = subscripted(text) {
        return if is_single_operand(value) { figure_column_name(value) } else { None };
    }
    // `(row).field` after the field.
    if let Some((row, field)) = text.rsplit_once('.')
        && row.ends_with(')')
        && is_column_reference(field)
        && is_single_operand(row)
    {
        return Some((field.trim_matches('"').to_string(), 2));
    }
    if is_column_reference(text) {
        let (_, column) = split_qualified(text);
        return Some((column.trim_matches('"').to_string(), 2));
    }
    // A call: a name, then one parenthesised argument list that ends the item.
    if let Some(open) = text.find('(') {
        let name = text[..open].trim();
        if crate::core::rql::expr::matching_paren(text, open) == Some(text.len() - 1)
            && is_column_reference(name)
            && !name.contains('"')
        {
            let (_, function) = split_qualified(name);
            if function.eq_ignore_ascii_case("CAST") {
                let inside = &text[open + 1..text.len() - 1];
                let as_at = find_keyword(inside, "AS", 0)?;
                let mut last = as_at;
                while let Some(next) = find_keyword(inside, "AS", last + 2) {
                    last = next;
                }
                return cast_name(figure_column_name(&inside[..last]), &inside[last + 2..]);
            }
            // `not (x)` calls nothing.
            if function.eq_ignore_ascii_case("NOT") {
                return None;
            }
            // `trim` is written for one of three functions.
            if function.eq_ignore_ascii_case("TRIM") {
                let inside = text[open + 1..].trim_start();
                let side = |word: &str| crate::core::sql_scan::starts_with_keyword(inside, word);
                let name = if side("LEADING") { "ltrim" } else if side("TRAILING") { "rtrim" } else { "btrim" };
                return Some((name.to_string(), 2));
            }
            return Some((crate::core::rql::overloads::shown(&function).to_ascii_lowercase(), 2));
        }
    }
    None
}

/// The type of `DATE '…'`, `TIMESTAMP WITH TIME ZONE '…'` or `INTERVAL '1'
/// DAY`, one date or time literal and nothing more, as written.
fn typed_literal(text: &str) -> Option<&str> {
    const TYPES: &[&str] = &["timestamptz", "timestamp", "timetz", "time", "date", "interval"];
    let first = text.as_bytes().first()?;
    if !matches!(first, b't' | b'T' | b'd' | b'D' | b'i' | b'I') || !text.contains('\'') {
        return None;
    }
    let word = TYPES.iter().find(|w| crate::core::sql_scan::starts_with_keyword(text, w))?;
    let quote = text.find('\'')?;
    let mut between = text[word.len()..quote].trim();
    if let Some(rest) = between.strip_prefix('(') {
        between = rest.split_once(')')?.1.trim();
    }
    let zone: Vec<&str> = between.split_whitespace().collect();
    let zoned = zone.len() == 3
        && ["WITH", "WITHOUT"].iter().any(|w| zone[0].eq_ignore_ascii_case(w))
        && zone[1].eq_ignore_ascii_case("TIME")
        && zone[2].eq_ignore_ascii_case("ZONE")
        && word.starts_with("time");
    if !(between.is_empty() || zoned) {
        return None;
    }
    let after = text[crate::core::sql_scan::quoted_end(text.as_bytes(), quote, b'\'')..].trim();
    const UNITS: &[&str] = &["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND", "TO"];
    let units = *word == "interval" && after.split_whitespace().all(|w| UNITS.iter().any(|u| w.eq_ignore_ascii_case(u)));
    (after.is_empty() || units).then(|| text[..quote].trim_end())
}

/// The two sides of the last top-level `AT TIME ZONE` of `text`.
fn at_time_zone(text: &str) -> Option<(&str, &str)> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(text, b"zone") {
        return None;
    }
    let mut found = None;
    let mut from = 0;
    while let Some(at) = find_keyword(text, "AT", from) {
        from = at + 2;
        let rest = text[from..].trim_start();
        if !crate::core::sql_scan::starts_with_keyword(rest, "TIME") {
            continue;
        }
        let rest = rest[4..].trim_start();
        if crate::core::sql_scan::starts_with_keyword(rest, "ZONE") {
            found = Some((text[..at].trim(), rest[4..].trim()));
        }
    }
    found
}

/// What the subscript ending `text` is of; `None` when it ends in none, or
/// is an `ARRAY[…]`.
fn subscripted(text: &str) -> Option<&str> {
    if !text.ends_with(']') {
        return None;
    }
    let bytes = text.as_bytes();
    let (mut depth, mut open, mut i) = (0i32, 0, 0);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'[' => {
                if depth == 0 {
                    open = i;
                }
                depth += 1;
            }
            b']' => depth -= 1,
            _ => {}
        }
        i += 1;
    }
    let value = text[..open].trim_end();
    (depth == 0 && !value.is_empty() && !value.eq_ignore_ascii_case("ARRAY")).then_some(value)
}

/// A cast's name: its operand's when that is a strong one, else the type's.
fn cast_name(operand: Option<(String, u8)>, type_name: &str) -> Option<(String, u8)> {
    if let Some((name, 2)) = operand {
        return Some((name, 2));
    }
    Some((pg_type_name(type_name), 1))
}

/// Whether what follows a `::` can be a type's name and nothing after it.
fn is_type_alone(type_name: &str) -> bool {
    let type_like = type_name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b' ' | b'(' | b')' | b'[' | b']' | b',' | b'"' | b'.'));
    let operator_word = ["BETWEEN", "IN", "IS", "LIKE", "ILIKE", "SIMILAR", "AND", "OR", "NOT"]
        .iter()
        .any(|w| find_keyword(type_name, w, 0).is_some());
    type_like && !operator_word
}

/// Whether `text` is one operand — a name, a constant, a call, a
/// parenthesised group or a cast of one — rather than operators over several.
fn is_single_operand(text: &str) -> bool {
    crate::core::stack_limit::must();
    let text = text.trim();
    if text.is_empty() {
        return false;
    }
    if text.starts_with('(')
        && crate::core::rql::expr::matching_paren(text, 0) == Some(text.len() - 1)
    {
        return true;
    }
    if let Some((operand, type_name)) = crate::core::rql::expr::trailing_cast(text) {
        // (`'1'::int = '2'` is a comparison: more than a type follows its `::`.)
        return is_type_alone(type_name) && is_single_operand(operand);
    }
    if is_column_reference(text)
        || text.parse::<f64>().is_ok()
        // A parameter, `$1`.
        || text.strip_prefix('$').is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        || typed_literal(text).is_some()
        || ["NULL", "TRUE", "FALSE"]
            .iter()
            .any(|keyword| text.eq_ignore_ascii_case(keyword))
    {
        return true;
    }
    if at_time_zone(text).is_some_and(|(value, zone)| is_single_operand(value) && is_single_operand(zone)) {
        return true;
    }
    if let Some(value) = subscripted(text) {
        return is_single_operand(value);
    }
    if crate::core::rql::expr::array_constructor_body(text).is_some() {
        return true;
    }
    // `B'1010'`, `E'a'`: the letter is the literal's.
    let text = match text.as_bytes() {
        [b'b' | b'B' | b'x' | b'X' | b'e' | b'E' | b'n' | b'N', b'\'', ..] => &text[1..],
        _ => text,
    };
    if text.starts_with('\'') && text.ends_with('\'') && text.len() >= 2 {
        // One literal, unless a quote inside it closes it early: `'a' || 'b'`.
        let inner = &text[1..text.len() - 1];
        return !inner.replace("''", "").contains('\'');
    }
    match text.find('(') {
        Some(open) => {
            crate::core::rql::expr::matching_paren(text, open) == Some(text.len() - 1)
                && is_column_reference(text[..open].trim())
        }
        None => false,
    }
}

/// The name PostgreSQL reports for a type as written in a cast: its internal
/// name, without a length or precision.
fn pg_type_name(written: &str) -> String {
    let lower = written.trim().to_ascii_lowercase();
    // `"char"`, the one-byte type, is not `char`.
    if lower == "\"char\"" {
        return "char".to_string();
    }
    let base = lower
        .split(['(', '['])
        .next()
        .unwrap_or("")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let base = base.rsplit('.').next().unwrap_or("").trim_matches('"');
    match base {
        "int" | "integer" | "int4" => "int4",
        "bigint" | "int8" => "int8",
        "smallint" | "int2" => "int2",
        "real" | "float4" => "float4",
        "double precision" | "float" | "float8" => "float8",
        "boolean" | "bool" => "bool",
        "decimal" | "numeric" => "numeric",
        "character varying" | "varchar" => "varchar",
        "character" | "char" | "bpchar" => "bpchar",
        "timestamp" | "timestamp without time zone" => "timestamp",
        "timestamptz" | "timestamp with time zone" => "timestamptz",
        "time" | "time without time zone" => "time",
        "timetz" | "time with time zone" => "timetz",
        "bit varying" => "varbit",
        // `interval day to second`.
        other if other.starts_with("interval ") => "interval",
        other => other,
    }
    .to_string()
}

/// True when a `SELECT` statement's `FROM` clause contains a join.
pub fn statement_has_join(sql: &str) -> bool {
    let upper = sql.to_ascii_uppercase();
    // Whole-word matching, or a statement formatted across lines is not seen as
    // a join at all and goes to the single-table path — which then reports
    // "JOIN is not supported yet" about a join the engine does support.
    let Some(from) = find_keyword(sql, "FROM", 0) else {
        return false;
    };
    let start = from + "FROM".len();
    // `UNION` ends the first branch's FROM clause: without it the comma in the
    // *next* branch's select list — `FROM a UNION SELECT id, label FROM b` —
    // read as a comma join, and the statement was planned as one, failing
    // with "relation 'label' does not exist".
    let end = ["WHERE", "ORDER", "LIMIT", "OFFSET", "GROUP", "HAVING", "UNION", "INTERSECT", "EXCEPT"]
        .iter()
        .filter_map(|kw| find_keyword(sql, kw, start))
        .min()
        .unwrap_or(upper.len());
    find_keyword(&sql[start..end], "JOIN", 0).is_some() || sql[start..end].contains(',')
}

/// Splits a joined `SELECT` into its clauses and plans it.
pub fn plan_statement(
    sql: &str,
    schema_of: &dyn Fn(&str) -> Option<SmallVec<[SchemaField; 20]>>,
) -> Result<JoinPlan, String> {
    // The plan made for this statement already, by whichever of its
    // readers came first (`lexer_query::join_plan_memo`).
    if let Some(plan) = crate::core::rql::lexer_query::join_plan_memo(sql, schema_of) {
        return plan;
    }
    // Each relation's fields as the planner is told them: what the plan
    // holds for, and what a later reader checks before taking it.
    let asked: std::cell::RefCell<Vec<(String, Option<SmallVec<[SchemaField; 20]>>)>> = std::cell::RefCell::new(Vec::new());
    let recording = |name: &str| {
        let fields = schema_of(name);
        let mut asked = asked.borrow_mut();
        if !asked.iter().any(|(n, _)| n == name) {
            asked.push((name.to_string(), fields.clone()));
        }
        fields
    };
    let plan = plan_statement_now(sql, &recording);
    crate::core::rql::lexer_query::remember_join_plan(sql, asked.into_inner(), &plan);
    plan
}

#[cfg(test)]
thread_local! {
    /// Joins actually planned on this thread, for the memo's tests.
    pub(crate) static PLANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// [`plan_statement`], planned now whatever was planned before.
fn plan_statement_now(
    sql: &str,
    schema_of: &dyn Fn(&str) -> Option<SmallVec<[SchemaField; 20]>>,
) -> Result<JoinPlan, String> {
    #[cfg(test)]
    PLANS.with(|n| n.set(n.get() + 1));
    // Same normalisation the single-table path applies: the clause split below
    // only recognises `LIMIT` and `OFFSET`.
    let sql = crate::core::tokenizer::pagination::normalize_pagination(sql.trim())?;
    let sql = sql.as_str();
    let upper = sql.to_ascii_uppercase();

    // Whole-word matching throughout: the literal `" SELECT "` / `" FROM "`
    // forms fail on any statement formatted across lines, which is how every
    // ORM emits them.
    if !upper.trim_start().starts_with("SELECT") {
        return Err("Not a SELECT query".to_string());
    }
    let from_at =
        find_keyword(sql, "FROM", 0).ok_or_else(|| "Missing FROM in SELECT query".to_string())?;

    let select_start = find_keyword(sql, "SELECT", 0)
        .map(|i| i + "SELECT".len())
        .unwrap_or(0);
    let mut select_list = sql[select_start..from_at].trim();
    let mut distinct = false;
    if let Some(rest) = strip_keyword_prefix(select_list, "DISTINCT") {
        // `DISTINCT ON (expr)` keeps the *first* row of each group under the
        // ORDER BY, which is a different operation from collapsing identical
        // rows and would silently return the wrong one of each group if it were
        // treated as plain DISTINCT.
        if strip_keyword_prefix(rest, "ON").is_some() {
            return Err("SELECT DISTINCT ON is not supported yet".to_string());
        }
        distinct = true;
        select_list = rest;
    }

    let after_from = &sql[from_at + "FROM".len()..];

    let where_at = find_keyword(after_from, "WHERE", 0);
    let order_at = find_keyword(after_from, "ORDER", 0);
    let limit_at = find_keyword(after_from, "LIMIT", 0);
    let offset_at = find_keyword(after_from, "OFFSET", 0);
    let group_at = find_keyword(after_from, "GROUP", 0);
    let having_at = find_keyword(after_from, "HAVING", 0);

    let from_end = [where_at, order_at, limit_at, offset_at, group_at, having_at]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(after_from.len());

    let where_clause = match where_at {
        None => "",
        Some(w) => {
            let start = w + "WHERE".len();
            let end = [order_at, limit_at, offset_at, group_at, having_at]
                .into_iter()
                .flatten()
                .filter(|p| *p >= start)
                .min()
                .unwrap_or(after_from.len());
            after_from[start..end].trim()
        }
    };

    let group_by_clause = group_at.map(|g| {
        let start = g + "GROUP".len();
        let end = [having_at, order_at, limit_at, offset_at]
            .into_iter()
            .flatten()
            .filter(|p| *p >= start)
            .min()
            .unwrap_or(after_from.len());
        let clause = after_from[start..end].trim_start();
        clause
            .strip_prefix("BY")
            .or_else(|| clause.strip_prefix("by"))
            .unwrap_or(clause)
            .trim()
    });

    let having_clause = having_at.map(|h| {
        let start = h + "HAVING".len();
        let end = [order_at, limit_at, offset_at]
            .into_iter()
            .flatten()
            .filter(|p| *p >= start)
            .min()
            .unwrap_or(after_from.len());
        after_from[start..end].trim()
    });

    let order_by = match order_at {
        None => Vec::new(),
        Some(o) => {
            // `find_keyword` matched only the first word of `ORDER BY`.
            let start = o + "ORDER".len();
            let end = [limit_at, offset_at]
                .into_iter()
                .flatten()
                .filter(|p| *p >= start)
                .min()
                .unwrap_or(after_from.len());
            let clause = after_from[start..end].trim_start();
            let clause = clause
                .strip_prefix("BY")
                .or_else(|| clause.strip_prefix("by"))
                .unwrap_or(clause);
            crate::core::rql::order_by::parse(clause)?
        }
    };

    let parse_count = |at: Option<usize>, kw: &str| -> Result<Option<u64>, String> {
        let Some(p) = at else { return Ok(None) };
        let start = p + kw.len();
        let token = after_from[start..]
            .trim()
            .split_whitespace()
            .next()
            .unwrap_or("");
        token
            .parse::<u64>()
            .map(Some)
            .map_err(|_| format!("Invalid {} value '{}'", kw.trim(), token))
    };
    let limit = parse_count(limit_at, "LIMIT")?;
    let offset = parse_count(offset_at, "OFFSET")?;

    // Set operations this does not implement are refused by name (0A000),
    // as on one table; they reached the select list as a column name.
    for clause in ["INTERSECT", "EXCEPT"] {
        if find_keyword(sql, clause, 0).is_some() {
            return Err(format!("{clause} is not supported"));
        }
    }
    let relations = planning_order(after_from[..from_end].trim())?;
    // Every qualifier names a relation of the FROM clause, an aliased one by
    // its alias alone (PostgreSQL's 42P01). An unknown one was refused with
    // the wrong words, or — `FROM t a JOIN u b ON b.tid = t.id` — read as the
    // table behind the alias and answered.
    {
        let mut allowed: Vec<String> = Vec::new();
        for r in &relations {
            // An alias differing from its table only in case is an alias
            // (TypeORM names each by its entity: `FROM "role" "Role"`);
            // dropped, `"Role".slug` matched nothing (42P01).
            let alias = (r.label != r.table).then_some(r.label.as_str());
            allowed.extend(crate::core::sql_scan::relation_qualifiers(&r.table, alias));
        }
        let allowed: Vec<&str> = allowed.iter().map(String::as_str).collect();
        let from_text = &after_from[..from_end];
        let tail = &after_from[from_end..];
        let mut texts: Vec<&str> = vec![select_list, tail];
        texts.extend(on_segments(from_text));
        if let Some(q) = texts.iter().find_map(|t| crate::core::sql_scan::unknown_qualifier(t, &allowed)) {
            return Err(crate::core::sql_scan::missing_from_entry(&q));
        }
    }
    // Handed over with its DISTINCT: one over a nondeterministic column is
    // planned as a grouping.
    let written = if distinct { format!("DISTINCT {select_list}") } else { select_list.to_string() };
    let planned = plan(
        relations,
        &written,
        where_clause,
        group_by_clause,
        having_clause,
        order_by,
        limit,
        offset,
        schema_of,
    )?;
    Ok(planned)
}

/// The `ON` conditions of a FROM clause, each from its `ON` to the next join.
pub(crate) fn on_segments(from_text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut at = 0;
    while let Some(on) = find_keyword(from_text, "ON", at) {
        let start = on + 2;
        let end = ["JOIN", "LEFT", "RIGHT", "INNER", "FULL", "CROSS"]
            .iter()
            .filter_map(|k| find_keyword(from_text, k, start))
            .min()
            .unwrap_or(from_text.len());
        out.push(&from_text[start..end]);
        at = end;
    }
    out
}

/// Which relations a `WHERE` conjunct refers to.
/// `conjunct` with each bare word that is a column of exactly one relation
/// qualified by that relation's label (`v > b.z` → `u1.v > b.z`), outside
/// quotes and never a call's name or a cast's type. The post-join filter
/// names the combined row's columns by relation, so a bare name found
/// nothing ("'v' is neither a column nor a value") though PostgreSQL reads
/// it as the one column it can be.
fn qualify_bare(conjunct: &str, relations: &[RelationRef], schemas: &[SmallVec<[SchemaField; 20]>]) -> String {
    let bytes = conjunct.as_bytes();
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out = String::with_capacity(conjunct.len() + 16);
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        if c == b'\'' || c == b'"' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, c).min(bytes.len());
            // A quoted name standing alone (`"file_id" = 96`, Nextcloud's
            // joins) is qualified as a bare one is, matched exactly. Left
            // unqualified it was "neither a column nor a value".
            if c == b'"' && end > i + 1 && (i == 0 || bytes[i - 1] != b'.') && bytes.get(end) != Some(&b'.') {
                let name = conjunct[i + 1..end - 1].replace("\"\"", "\"");
                let owners: Vec<usize> = (0..relations.len())
                    .filter(|&r| schemas[r].iter().any(|f| !f.is_deleted && f.name == name))
                    .collect();
                if owners.len() == 1 && !follows_as(&conjunct[..i]) {
                    out.push_str(&format!("{}.{}", relations[owners[0]].label, &conjunct[i..end]));
                    i = end;
                    continue;
                }
            }
            out.push_str(&conjunct[i..end]);
            i = end.max(i + 1);
            continue;
        }
        if is_word(c) && (i == 0 || !(is_word(bytes[i - 1]) || bytes[i - 1] == b'.')) && !c.is_ascii_digit() {
            let start = i;
            while i < bytes.len() && is_word(bytes[i]) {
                i += 1;
            }
            let word = &conjunct[start..i];
            let next = conjunct[i..].trim_start();
            let after_cast = conjunct[..start].trim_end().ends_with("::") || follows_as(&conjunct[..start]);
            let qualified_next = bytes.get(i) == Some(&b'.');
            let owners: Vec<usize> = (0..relations.len())
                .filter(|&r| schemas[r].iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(word)))
                .collect();
            if owners.len() == 1 && !next.starts_with('(') && !after_cast && !qualified_next {
                out.push_str(&format!("{}.{}", relations[owners[0]].label, word));
            } else {
                out.push_str(word);
            }
            continue;
        }
        // A whole character, so a multi-byte one is copied intact.
        let ch = conjunct[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn relations_referenced(
    conjunct: &str,
    relations: &[RelationRef],
    schemas: &[SmallVec<[SchemaField; 20]>],
) -> Vec<usize> {
    let mut hits: Vec<usize> = Vec::new();

    for token in
        conjunct.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.' || c == '"'))
    {
        let token = token.trim_matches('"');
        if token.is_empty() {
            continue;
        }
        let (qualifier, column) = split_qualified(token);
        match qualifier {
            Some(q) => {
                if let Some(i) = relation_named(relations, &q) {
                    if schemas[i]
                        .iter()
                        .any(|f| f.name.eq_ignore_ascii_case(&column))
                        && !hits.contains(&i)
                    {
                        hits.push(i);
                    }
                }
            }
            None => {
                for (i, s) in schemas.iter().enumerate() {
                    if s.iter().any(|f| f.name.eq_ignore_ascii_case(&column)) && !hits.contains(&i)
                    {
                        hits.push(i);
                    }
                }
            }
        }
    }

    hits
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `GROUP BY 1` and `GROUP BY k` stand for select-list items; a column of
    /// that name wins over an output name, and a position past the list is an
    /// error, not a column named `3`.
    #[test]
    fn a_group_by_position_or_output_name_reads_its_select_item() {
        let list = "t.system_key AS k, count(*), upper(t.s) u";
        let none = |_: &str| false;
        assert_eq!(select_item_for_group_key(list, "1", none).unwrap(), "t.system_key");
        assert_eq!(select_item_for_group_key(list, "2", none).unwrap(), "count(*)");
        assert_eq!(select_item_for_group_key(list, "3", none).unwrap(), "upper(t.s)");
        assert_eq!(select_item_for_group_key(list, "k", none).unwrap(), "t.system_key");
        assert_eq!(select_item_for_group_key(list, "\"K\"", none).unwrap(), "t.system_key");
        // A real column named like an output name is that column.
        assert_eq!(select_item_for_group_key(list, "k", |n| n == "k").unwrap(), "k");
        assert_eq!(select_item_for_group_key(list, "t.x", none).unwrap(), "t.x");
        for bad in ["0", "4"] {
            let e = select_item_for_group_key(list, bad, none).unwrap_err();
            assert!(e.contains("is not in the select list, which has 3 item(s)"), "{e}");
        }
    }

    /// The join budget is read once: the value in effect can be set again
    /// (two engines in a process asking for the same), another cannot, and
    /// zero is never a budget.
    /// Breaks when a name is split at a dot inside its quotes, or the schema
    /// stays in the qualifier.
    #[test]
    fn a_qualified_name_splits_outside_quotes() {
        let split = |name: &str| {
            let (q, c) = split_qualified(name);
            (q.unwrap_or_default(), c)
        };
        let pair = |q: &str, c: &str| (q.to_string(), c.to_string());
        assert_eq!(split("state"), pair("", "state"));
        assert_eq!(split("\"c\".\"state\""), pair("c", "state"));
        assert_eq!(split("public.c.state"), pair("c", "state"));
        assert_eq!(split("\"public\".\"c\".\"state\""), pair("c", "state"));
        assert_eq!(split("\"c\".\"unit.price\""), pair("c", "unit.price"));
        assert_eq!(split("\"unit.price\""), pair("", "unit.price"));
        assert_eq!(split("c\".\"state"), pair("c", "state"), "its outer quotes cut off");
    }

    /// A join's own loops look at the statement's signal. Breaks when they
    /// run to the end: the scans are over by then.
    #[tokio::test]
    async fn a_join_past_its_time_stops() {
        assert_eq!(stop_if_cancelled(4095), Ok(()), "outside a statement nothing stops it");
        let signal = std::sync::Arc::new(crate::core::cancel::StatementCancel::new(Some(std::time::Instant::now())));
        crate::core::cancel::STATEMENT_CANCEL
            .scope(signal, async {
                assert_eq!(stop_if_cancelled(0), Ok(()), "asked once in 4096 rows");
                assert!(stop_if_cancelled(4095).unwrap_err().contains("statement timeout"));
            })
            .await;
    }

    #[test]
    fn the_join_budget_is_set_once() {
        let now = join_memory_mb();
        assert!(now > 0);
        assert!(set_join_memory_mb(now));
        assert!(!set_join_memory_mb(now + 1));
        assert!(!set_join_memory_mb(0));
        assert_eq!(join_memory_mb(), now);
        assert_eq!(join_slots_limit(), join_slots_for(now));
    }

    #[test]
    fn on_splits_the_join_key_from_its_extra_filters() {
        let (l, r, extra) =
            split_on_condition("r.domain_id = d.id AND r.name = 'SuperAdministrator'").unwrap();
        assert_eq!(l, "r.domain_id");
        assert_eq!(r, "d.id");
        assert_eq!(extra, vec!["r.name = 'SuperAdministrator'".to_string()]);
    }

    #[test]
    fn on_still_works_with_a_single_term() {
        // Parentheses around the condition or a conjunct hide no key.
        for on in ["(a.x = b.y)", "((a.x = b.y))", "(a.x = b.y AND b.z = 5)", "(b.z = 5) AND (a.x = b.y)"] {
            let (l, r, _) = split_on_condition(on).unwrap();
            assert_eq!((l.as_str(), r.as_str()), ("a.x", "b.y"), "{on}");
        }
        let (_, _, extra) = split_on_condition("(a.x = b.y AND b.z = 5)").unwrap();
        assert_eq!(extra, vec!["b.z = 5".to_string()]);
        let (l, r, extra) = split_on_condition("a.x = b.y").unwrap();
        assert_eq!((l.as_str(), r.as_str()), ("a.x", "b.y"));
        assert!(extra.is_empty());
    }

    #[test]
    fn an_on_without_a_column_equality_yields_no_key() {
        // A lone literal comparison names no join key. That is reported by
        // returning an empty key rather than by failing: an *inner* join on a
        // predicate is a cross join filtered by it, and an outer join decides
        // it on each pair (`Relation::pair_condition`).
        let (l, r, extra) = split_on_condition("r.name = 'x'").unwrap();
        assert!(l.is_empty() && r.is_empty(), "no key: {:?} {:?}", l, r);
        assert_eq!(extra, vec!["r.name = 'x'".to_string()]);

        // An OR is no key either: one term, decided on each pair.
        let (l, r, extra) = split_on_condition("a.x = b.y OR a.z = b.w").unwrap();
        assert!(l.is_empty() && r.is_empty(), "no key: {:?} {:?}", l, r);
        assert_eq!(extra, vec!["a.x = b.y OR a.z = b.w".to_string()]);
        // Beside a key equality it is a further term, the key kept.
        let (l, r, extra) = split_on_condition("a.id = b.id AND (a.x = b.y OR a.z = b.w)").unwrap();
        assert_eq!((l.as_str(), r.as_str()), ("a.id", "b.id"));
        assert_eq!(extra, vec!["(a.x = b.y OR a.z = b.w)".to_string()]);
    }

    #[test]
    fn a_literal_comparison_is_never_mistaken_for_the_join_key() {
        // `'2024-01-01'` is qualified-looking only if you squint; it must not
        // become the join key or the real key would be pushed down as a filter.
        let (l, r, extra) =
            split_on_condition("b.created = '2024-01-01' AND a.id = b.aid").unwrap();
        assert_eq!((l.as_str(), r.as_str()), ("a.id", "b.aid"));
        assert_eq!(extra, vec!["b.created = '2024-01-01'".to_string()]);
    }
    use crate::memory_pool::MEMORY_POOL;

    fn field(name: &str, ty: DbType, write_order: u64) -> SchemaField {
        SchemaField::new(
            name.to_string(),
            ty.clone(),
            ty.get_size(),
            0,
            write_order,
            false,
        )
    }

    fn mb(bytes: &[u8]) -> crate::memory_pool::MemoryBlock {
        let mut m = MEMORY_POOL.acquire(bytes.len());
        m.into_slice_mut().copy_from_slice(bytes);
        m
    }

    fn row(cells: &[(u64, DbType, &[u8])]) -> Row {
        let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
        for (schema_id, ty, bytes) in cells {
            columns.push(Column {
                schema_id: crate::core::row::row::schema_id_of(*schema_id),
                data: mb(bytes),
                column_type: ty.clone(),
            });
        }
        Row {
            position: 0,
            columns,
            length: 0,
        }
    }

    /// `RowRef::cells` finds what `RowRef::column` finds for every id, the
    /// first of a repeated one included, over both forms of a row; a
    /// serialized row cut partway through a cell gives the cells before it.
    #[test]
    fn a_rows_cells_are_what_column_finds() {
        let r = row(&[
            (0, DbType::I64, &7i64.to_le_bytes()),
            (3, DbType::STRING, b"abc"),
            (1, DbType::STRING, b""),
            (3, DbType::STRING, b"second"),
            (9, DbType::U8, &[1]),
        ]);
        let serialized = RowSet::serialize(std::slice::from_ref(&r)).unwrap();
        let decoded = RowSet::Rows(vec![r]);
        for set in [&serialized, &decoded] {
            let at = set.get(0).unwrap();
            let mut cells = SmallVec::new();
            at.cells(&mut cells);
            assert_eq!(cells.len(), 5);
            for id in 0..12u64 {
                let found = cells.iter().find(|(c, _)| *c == id).map(|(_, b)| *b);
                assert_eq!(found, at.column(id).map(|(b, _)| b), "id {id}");
            }
        }
        let RowSet::Serialized { bytes, .. } = &serialized else { unreachable!() };
        for cut in 0..bytes.len() {
            let mut cells = SmallVec::new();
            RowRef::Bytes(&bytes[..cut]).cells(&mut cells);
            for id in 0..12u64 {
                let found = cells.iter().find(|(c, _)| *c == id).map(|(_, b)| *b);
                assert_eq!(found, RowRef::Bytes(&bytes[..cut]).column(id).map(|(b, _)| b), "cut {cut} id {id}");
            }
        }
    }

    /// A relation whose rows each make their own rows of the result may be
    /// joined in parts; one an outer join fills with NULLs is asked whole.
    #[test]
    fn a_relation_is_read_in_parts_where_its_rows_stand_alone() {
        use crate::core::rql::join_parts::may_be_read_in_parts;
        for (kind, first, second) in [
            (JoinKind::Inner, true, true),
            (JoinKind::Cross, true, true),
            (JoinKind::Left, true, false),
            (JoinKind::Right, false, true),
            (JoinKind::Full, false, false),
        ] {
            let plan = two_relation_plan(kind);
            assert_eq!((may_be_read_in_parts(&plan, 0), may_be_read_in_parts(&plan, 1)), (first, second), "{kind:?}");
        }
        assert!(has_own_share("id > 1"));
        assert!(has_own_share(&format!("{}id = 0 AND id > 1", crate::core::rql::nullable::NULL_FLAG_PREFIX)));
        assert!(!has_own_share(&format!("{}id = 0", crate::core::rql::nullable::NULL_FLAG_PREFIX)));
        assert!(!has_own_share(""));
    }

    /// What a join makes is on its statement's account once, while it is
    /// held; and not at all once it is dropped, or refused.
    #[test]
    fn the_tuples_of_a_join_are_charged_once_and_given_back() {
        use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel};
        let many = |rows: Vec<Row>| rows.iter().cycle().take(600).cloned().collect::<Vec<Row>>();
        let plan = two_relation_plan(JoinKind::Cross);
        let scanned = sets(vec![many(users()), many(domains())]);
        let signal = std::sync::Arc::new(StatementCancel::new(None));
        STATEMENT_CANCEL.sync_scope(signal.clone(), || {
            let joined = combine(&plan, &scanned).expect("join");
            assert_eq!(joined.len(), 360_000);
            assert_eq!(signal.charged(), 2 * 4 * 360_000);
            let mut out = Vec::new();
            project_serialized(&plan, &joined, &mut out).expect("project");
            assert_eq!(signal.charged(), 2 * 4 * 360_000, "the answer is its caller's");
        });
        assert_eq!(signal.charged(), 0);
        let signal = std::sync::Arc::new(StatementCancel::new(None).with_memory_budget(1 << 20));
        let refused = STATEMENT_CANCEL.sync_scope(signal.clone(), || combine(&plan, &scanned).err()).expect("3 MB in 1");
        assert!(refused.contains("statement_memory"), "{refused}");
        assert_eq!(signal.charged(), 0);
    }

    /// users(id, name, domain_id) joined to domain(id, name).
    fn two_relation_plan(kind: JoinKind) -> JoinPlan {
        let u_id = field("id", DbType::STRING, 0);
        let u_name = field("name", DbType::STRING, 1);
        let u_domain = field("domain_id", DbType::STRING, 2);
        let d_id = field("id", DbType::STRING, 0);
        let d_name = field("name", DbType::STRING, 1);

        JoinPlan {
            relations: vec![
                Relation {
                    table: "users".into(),
                    label: "u".into(),
                    join: None,
                    predicate: String::new(),
                    require_unmatched: false,
                    match_condition: None,
                    left_condition: None,
                    pair_condition: None,
                    fetch_columns: vec![u_id, u_name.clone(), u_domain],
                },
                Relation {
                    table: "domain".into(),
                    label: "d".into(),
                    join: Some(JoinedRelation {
                        kind,
                        left_rel: 0,
                        keys: vec![("domain_id".into(), "id".into())],
                    }),
                    predicate: String::new(),
                    require_unmatched: false,
                    match_condition: None,
                    left_condition: None,
                    pair_condition: None,
                    fetch_columns: vec![d_id, d_name.clone()],
                },
            ],
            items: vec![
                JoinSelectItem {
                    rel: 0,
                    field: u_name,
                    label: "name".into(),
                    scalar: None,
                    literal: None,
                    expr: None,
                    pending_expression: false,
                },
                JoinSelectItem {
                    rel: 1,
                    field: d_name,
                    label: "domain".into(),
                    scalar: None,
                    literal: None,
                    expr: None,
                    pending_expression: false,
                },
            ],
            order_by: Vec::new(),
            order_exprs: Vec::new(),
            order_layout: None,
            limit: None,
            offset: None,
            aggregate: None,
            post_join: None,
            distinct: false,
        }
    }

    fn users() -> Vec<Row> {
        vec![
            row(&[
                (0, DbType::STRING, b"u1"),
                (1, DbType::STRING, b"Alice"),
                (2, DbType::STRING, b"d1"),
            ]),
            row(&[
                (0, DbType::STRING, b"u2"),
                (1, DbType::STRING, b"Bob"),
                (2, DbType::STRING, b"d1"),
            ]),
            row(&[
                (0, DbType::STRING, b"u3"),
                (1, DbType::STRING, b"Carol"),
                (2, DbType::STRING, b"d2"),
            ]),
        ]
    }

    fn domains() -> Vec<Row> {
        vec![
            row(&[(0, DbType::STRING, b"d1"), (1, DbType::STRING, b"Acme")]),
            row(&[(0, DbType::STRING, b"d2"), (1, DbType::STRING, b"Globex")]),
        ]
    }

    fn rendered(rows: &[Row]) -> Vec<String> {
        rows.iter()
            .map(|r| {
                r.columns
                    .iter()
                    .map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned())
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect()
    }

    #[test]
    fn inner_join_pairs_rows_on_the_key() {
        let plan = two_relation_plan(JoinKind::Inner);
        let out = project(&plan, combine(&plan, &sets(vec![users(), domains()])).expect("join")).expect("project");
        assert_eq!(
            rendered(&out),
            vec!["Alice|Acme", "Bob|Acme", "Carol|Globex"]
        );
    }

    #[test]
    fn inner_join_drops_rows_with_no_match() {
        let plan = two_relation_plan(JoinKind::Inner);
        // Only d2 exists, so Alice and Bob have nothing to join to.
        let only_globex = vec![domains()[1].clone()];
        let out = project(
            &plan,
            combine(&plan, &sets(vec![users(), only_globex])).expect("join"),
        )
        .expect("project");
        assert_eq!(rendered(&out), vec!["Carol|Globex"]);
    }

    #[test]
    fn left_join_keeps_unmatched_rows_with_an_empty_right_side() {
        let plan = two_relation_plan(JoinKind::Left);
        let only_globex = vec![domains()[1].clone()];
        let out = project(
            &plan,
            combine(&plan, &sets(vec![users(), only_globex])).expect("join"),
        )
        .expect("project");
        assert_eq!(rendered(&out), vec!["Alice|", "Bob|", "Carol|Globex"]);
    }

    /// A one-to-many join must produce one output row per match, not one per
    /// left row.
    #[test]
    fn a_key_matching_several_rows_fans_out() {
        let plan = two_relation_plan(JoinKind::Inner);
        let mut ds = domains();
        // A second domain sharing d1's key.
        ds.push(row(&[
            (0, DbType::STRING, b"d1"),
            (1, DbType::STRING, b"Acme Two"),
        ]));
        let out = project(&plan, combine(&plan, &sets(vec![users(), ds])).expect("join")).expect("project");
        assert_eq!(out.len(), 5, "Alice and Bob each match two rows");
    }

    #[test]
    fn ordering_runs_over_the_combined_rows() {
        let mut plan = two_relation_plan(JoinKind::Inner);
        let name = plan.relations[0].fetch_columns[1].clone();
        plan.order_by = vec![(0, name, true)];
        let out = project(&plan, combine(&plan, &sets(vec![users(), domains()])).expect("join")).expect("project");
        assert_eq!(
            rendered(&out),
            vec!["Carol|Globex", "Bob|Acme", "Alice|Acme"]
        );
    }

    /// The second key decides the order within a tie on the first.
    #[test]
    fn ordering_over_several_keys_breaks_ties_with_the_later_ones() {
        let mut plan = two_relation_plan(JoinKind::Inner);
        let domain = plan.relations[1].fetch_columns[1].clone();
        let name = plan.relations[0].fetch_columns[1].clone();
        // Domain ascending, and within one domain the name descending. Alice
        // and Bob tie on Acme, so only the second key separates them.
        plan.order_by = vec![(1, domain, false), (0, name, true)];
        let out = project(&plan, combine(&plan, &sets(vec![users(), domains()])).expect("join")).expect("project");
        assert_eq!(
            rendered(&out),
            vec!["Bob|Acme", "Alice|Acme", "Carol|Globex"]
        );
    }

    #[test]
    fn paging_runs_after_the_join_not_before() {
        let mut plan = two_relation_plan(JoinKind::Inner);
        let name = plan.relations[0].fetch_columns[1].clone();
        plan.order_by = vec![(0, name, false)];
        plan.offset = Some(1);
        plan.limit = Some(1);
        let out = project(&plan, combine(&plan, &sets(vec![users(), domains()])).expect("join")).expect("project");
        assert_eq!(rendered(&out), vec!["Bob|Acme"]);
    }

    /// The rows a page is made of without the others are those the whole
    /// sorted result has there, ties in scan order.
    #[test]
    fn a_page_is_a_slice_of_the_whole_order() {
        let mut plan = two_relation_plan(JoinKind::Left);
        let name = plan.relations[0].fetch_columns[1].clone();
        let domain = plan.relations[1].fetch_columns[1].clone();
        let people: Vec<Row> = (0..500usize)
            .map(|i| {
                // (d3 joins nothing, which sorts last.)
                row(&[
                    (0, DbType::STRING, format!("{i}").as_bytes()),
                    (1, DbType::STRING, format!("n{}", i * 13 % 500).as_bytes()),
                    (2, DbType::STRING, format!("d{}", i % 3 + 1).as_bytes()),
                ])
            })
            .collect();
        for order_by in [
            vec![(0, name.clone(), false)],
            vec![(1, domain.clone(), true), (0, name.clone(), false)],
            vec![(1, domain, false)],
        ] {
            plan.order_by = order_by;
            (plan.limit, plan.offset) = (None, None);
            let scanned = sets(vec![people.clone(), domains()]);
            let whole = rendered(&project(&plan, combine(&plan, &scanned).expect("join")).expect("project"));
            assert_eq!(whole.len(), 500);
            for (limit, offset) in [(0u64, 0u64), (1, 0), (10, 3), (33, 100), (400, 99), (5, 498), (5, 600), (499, 0), (500, 0)] {
                (plan.limit, plan.offset) = (Some(limit), Some(offset));
                let page = rendered(&project(&plan, combine(&plan, &scanned).expect("join")).expect("project"));
                let from = (offset as usize).min(500);
                assert_eq!(page, whole[from..(from + limit as usize).min(500)], "LIMIT {limit} OFFSET {offset}");
            }
        }
    }

    #[test]
    fn an_empty_left_side_yields_no_rows() {
        let plan = two_relation_plan(JoinKind::Inner);
        let out = project(
            &plan,
            combine(&plan, &sets(vec![Vec::new(), domains()])).expect("join"),
        )
        .expect("project");
        assert!(out.is_empty());
    }

    /// PostgreSQL's NULL placement, decided by the cell's type and never by
    /// its bytes.
    #[test]
    fn projected_sort_treats_null_as_larger_than_every_value() {
        use std::cmp::Ordering::*;
        let cell = |ty: DbType, bytes: &[u8]| Column {
            schema_id: 0,
            data: mb(bytes),
            column_type: ty,
        };
        let zero = cell(DbType::I64, &0i64.to_le_bytes());
        let minus = cell(DbType::I64, &(-5i64).to_le_bytes());
        // A matched row's NULL: zero bytes, typed NULL from its companion.
        let null_zeros = cell(DbType::NULL, &0i64.to_le_bytes());
        // An unmatched outer side: no bytes at all.
        let null_empty = cell(DbType::NULL, &[]);
        let ty = DbType::I64;
        for null in [&null_zeros, &null_empty] {
            assert_eq!(compare_projected(Some(null), Some(&zero), &ty, false), Greater);
            assert_eq!(compare_projected(Some(&zero), Some(null), &ty, false), Less);
            assert_eq!(compare_projected(Some(null), Some(&minus), &ty, true), Less);
            assert_eq!(compare_projected(Some(&minus), Some(null), &ty, true), Greater);
        }
        assert_eq!(compare_projected(Some(&null_zeros), Some(&null_empty), &ty, false), Equal);
        assert_eq!(compare_projected(None, Some(&zero), &ty, false), Greater);
        assert_eq!(compare_projected(Some(&minus), Some(&zero), &ty, false), Less);
        assert_eq!(compare_projected(Some(&minus), Some(&zero), &ty, true), Greater);

        // Text: '' is a value, smaller than other strings, and not a NULL.
        let empty = cell(DbType::STRING, b"");
        let a = cell(DbType::STRING, b"a");
        let null_text = cell(DbType::NULL, b"");
        let ty = DbType::STRING;
        assert_eq!(compare_projected(Some(&empty), Some(&a), &ty, false), Less);
        assert_eq!(compare_projected(Some(&null_text), Some(&empty), &ty, false), Greater);
        assert_eq!(compare_projected(Some(&null_text), Some(&empty), &ty, true), Less);
    }

    /// The unmatched rows of a LEFT JOIN sort last ascending, first descending.
    #[test]
    fn left_join_ordering_puts_unmatched_rows_where_postgres_does() {
        let mut plan = two_relation_plan(JoinKind::Left);
        let domain = plan.relations[1].fetch_columns[1].clone();
        let name = plan.relations[0].fetch_columns[1].clone();
        let only_globex = vec![domains()[1].clone()];
        plan.order_by = vec![(1, domain.clone(), false), (0, name.clone(), false)];
        let out = project(
            &plan,
            combine(&plan, &sets(vec![users(), only_globex.clone()])).expect("join"),
        )
        .expect("project");
        assert_eq!(rendered(&out), vec!["Carol|Globex", "Alice|", "Bob|"]);

        plan.order_by = vec![(1, domain, true), (0, name, false)];
        plan.limit = Some(2);
        let out = project(&plan, combine(&plan, &sets(vec![users(), only_globex])).expect("join")).expect("project");
        assert_eq!(rendered(&out), vec!["Alice|", "Bob|"]);
    }

    /// A left join whose right side is empty still returns every left row.
    #[test]
    fn left_join_against_an_empty_relation_keeps_every_left_row() {
        let plan = two_relation_plan(JoinKind::Left);
        let out = project(&plan, combine(&plan, &sets(vec![users(), Vec::new()])).expect("join")).expect("project");
        assert_eq!(rendered(&out), vec!["Alice|", "Bob|", "Carol|"]);
    }

    /// Statements the text-scan fast paths were checked against: quotes,
    /// parentheses, case, non-ASCII text and keywords as substrings.
    const SCAN_CORPUS: &[&str] = &[
        "UPDATE acc SET balance = 70 WHERE id = 10",
        "update acc set balance = 70 where id = 10",
        "SELECT a FROM t WHERE b IN (SELECT c FROM u)",
        "select a from t where b in (select c from u) order by a",
        "SELECT 'FROM' FROM t",
        "SELECT \"from\" FROM t WHERE x = ')'",
        "SELECT a\nFROM t\nWHERE x = 1\nORDER BY a",
        "INSERT INTO t (a, b) VALUES (1, 'x FROM y') RETURNING a",
        "SELECT (SELECT max(a) FROM t) FROM u WHERE EXISTS (SELECT 1 FROM v)",
        "SELECT ünïcödé, 'ß' FROM tëst WHERE naïve = 'FROM'",
        "WITH x AS (SELECT 1) SELECT * FROM x",
        "DELETE FROM t WHERE a = 1",
        "",
        "FROM",
        "from(",
        "SELECT a,FROM b",
    ];

    /// `find_keyword` as it was, uppercasing the whole text per call: the
    /// in-place comparison must answer exactly as it did.
    fn find_keyword_reference(sql: &str, keyword: &str, start: usize) -> Option<usize> {
        let upper = sql.to_ascii_uppercase();
        let bytes = upper.as_bytes();
        let kw = keyword.as_bytes();
        let mut quote: Option<u8> = None;
        let mut depth = 0usize;
        let mut i = start;
        while i + kw.len() <= bytes.len() {
            let c = bytes[i];
            match quote {
                Some(q) => {
                    if c == q {
                        quote = None;
                    }
                }
                None => {
                    if c == b'\'' || c == b'"' {
                        quote = Some(c);
                    } else if c == b'(' {
                        depth += 1;
                    } else if c == b')' {
                        depth = depth.saturating_sub(1);
                    } else if depth == 0
                        && &bytes[i..i + kw.len()] == kw
                        && (i == 0 || bytes[i - 1].is_ascii_whitespace() || bytes[i - 1] == b')' || bytes[i - 1] == b',')
                        && bytes.get(i + kw.len()).is_none_or(|n| n.is_ascii_whitespace() || *n == b'(')
                    {
                        return Some(i);
                    }
                }
            }
            i += 1;
        }
        None
    }

    /// `split_top_level` as it was, pushing every character.
    fn split_top_level_reference(list: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut current = String::new();
        let mut depth = 0usize;
        let mut quote: Option<char> = None;
        for c in list.chars() {
            match quote {
                Some(q) => {
                    current.push(c);
                    if c == q {
                        quote = None;
                    }
                }
                None => match c {
                    '\'' | '"' => {
                        quote = Some(c);
                        current.push(c);
                    }
                    '(' => {
                        depth += 1;
                        current.push(c);
                    }
                    ')' => {
                        depth = depth.saturating_sub(1);
                        current.push(c);
                    }
                    ',' if depth == 0 => out.push(std::mem::take(&mut current)),
                    _ => current.push(c),
                },
            }
        }
        if !current.trim().is_empty() {
            out.push(current);
        }
        out
    }

    #[test]
    fn split_top_level_answers_as_the_pushing_split_did() {
        let lists = [
            "a, b, c",
            "count(*), coalesce(a, 0) AS x, 'a,b', \"q,\"",
            "f(g(1, 2), 3), ', ', ü, 'ß,'",
            "a,,b,",
            ",",
            "",
            "  ",
            "(a, b",
            "a), b",
        ];
        for list in lists.iter().chain(SCAN_CORPUS) {
            assert_eq!(super::split_top_level(list), split_top_level_reference(list), "{list:?}");
        }
    }

    #[test]
    fn find_keyword_answers_as_the_uppercasing_scan_did() {
        for sql in SCAN_CORPUS {
            // Never an empty keyword: both versions index past the end for
            // one, and no caller passes it.
            for kw in ["FROM", "WHERE", "ORDER BY", "RETURNING", "SELECT", "from", "F"] {
                for start in [0, 1, 5, sql.len()] {
                    assert_eq!(
                        super::find_keyword(sql, kw, start),
                        find_keyword_reference(sql, kw, start),
                        "{sql:?} {kw:?} {start}"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod quoted_join_keys {
    use super::*;

    /// An ORM quotes every identifier it emits, so the join key arrives as
    /// `"users"."domain_id" = "domain"."id"`.
    ///
    /// Treating a leading `"` as a string literal made every sea-orm join fail
    /// with *"join condition must contain an equality between two columns"* —
    /// about a condition that is exactly that. In PostgreSQL single quotes
    /// delimit strings and double quotes delimit identifiers; the two are not
    /// interchangeable and a parser that conflates them rejects the ORM's normal
    /// output.
    #[test]
    fn a_quoted_qualified_column_is_a_join_key_not_a_literal() {
        let (left, right, extra) =
            split_on_condition(r#""users"."domain_id" = "domain"."id""#).expect("quoted key");
        assert_eq!(left, r#""users"."domain_id""#);
        assert_eq!(right, r#""domain"."id""#);
        assert!(extra.is_empty());
    }

    /// The unquoted form must keep working, and both must reach the same key.
    #[test]
    fn quoting_does_not_change_which_term_is_the_key() {
        let (l1, r1, e1) =
            split_on_condition(r#""u"."did" = "d"."id" AND "d"."nm" = 'x'"#).expect("quoted");
        let (l2, r2, e2) = split_on_condition("u.did = d.id AND d.nm = 'x'").expect("bare");

        assert_eq!(
            e1.len(),
            1,
            "the literal comparison is an extra, not the key"
        );
        assert_eq!(e2.len(), 1);
        assert!(l1.contains("did") && r1.contains("id"));
        assert!(l2.contains("did") && r2.contains("id"));
    }

    /// The property the double-quote check was reaching for: a comparison
    /// against a literal must never be mistaken for the join key, or the real
    /// key would be pushed down as a filter and the join would be silently
    /// wrong. Single quotes are what actually mark one.
    #[test]
    fn a_string_literal_is_still_never_the_key() {
        let (left, right, extra) =
            split_on_condition(r#""d"."nm" = 'admin' AND "u"."did" = "d"."id""#)
                .expect("literal first");
        assert!(
            left.contains("did") && right.contains("id"),
            "{} = {}",
            left,
            right
        );
        assert_eq!(extra.len(), 1);
        assert!(extra[0].contains("'admin'"));

        // An unqualified double-quoted value is not a column reference either,
        // so it cannot become a key by losing the literal test. It yields no
        // key at all, which the planner turns into a filtered cross join for an
        // inner join and refuses for an outer one.
        let (l, r, extra) = split_on_condition(r#""d"."nm" = "Alice""#).unwrap();
        assert!(
            l.is_empty() && r.is_empty(),
            "must not become a key: {} = {}",
            l,
            r
        );
        assert_eq!(extra.len(), 1);
    }
}

#[cfg(test)]
mod planning_order_tests {
    use super::*;

    fn order(from: &str) -> Vec<(String, usize, Option<JoinKind>)> {
        planning_order(from).unwrap().into_iter().map(|r| (r.label, r.written, r.join.map(|j| j.kind))).collect()
    }

    fn expected(rows: &[(&str, usize, Option<JoinKind>)]) -> Vec<(String, usize, Option<JoinKind>)> {
        rows.iter().map(|(l, w, k)| (l.to_string(), *w, *k)).collect()
    }

    #[test]
    fn an_item_with_an_outer_join_is_joined_before_its_comma_siblings() {
        use JoinKind::*;
        assert_eq!(
            order("a, b RIGHT JOIN c ON c.id = b.id"),
            expected(&[("b", 1, None), ("c", 2, Some(Right)), ("a", 0, Some(Cross))])
        );
        // Where the order as written is right, it stays.
        assert_eq!(
            order("b FULL JOIN c ON c.id = b.id, a"),
            expected(&[("b", 0, None), ("c", 1, Some(Full)), ("a", 2, Some(Cross))])
        );
        assert_eq!(
            order("a, b LEFT JOIN c ON c.id = b.id"),
            expected(&[("a", 0, None), ("b", 1, Some(Cross)), ("c", 2, Some(Left))])
        );
    }

    #[test]
    fn a_second_such_item_is_turned_round_or_refused() {
        use JoinKind::*;
        assert_eq!(
            order("a RIGHT JOIN b ON a.id = b.id, c RIGHT JOIN d ON c.id = d.id"),
            expected(&[("a", 0, None), ("b", 1, Some(Right)), ("d", 3, Some(Cross)), ("c", 2, Some(Left))])
        );
        assert_eq!(
            order("a RIGHT JOIN b ON a.id = b.id, c FULL JOIN d ON c.id = d.id"),
            expected(&[("c", 2, None), ("d", 3, Some(Full)), ("b", 1, Some(Cross)), ("a", 0, Some(Left))])
        );
        let e = planning_order("a FULL JOIN b ON a.id = b.id, c FULL JOIN d ON c.id = d.id").unwrap_err();
        assert!(e.contains("is not supported"), "{e}");
    }
}

#[cfg(test)]
mod relation_size_tests {
    use super::*;

    fn field(name: &str, size: u32, order: u64) -> SchemaField {
        SchemaField::new(name.to_string(), DbType::I32, size, 0, order, false)
    }

    #[test]
    fn a_whole_relation_size_becomes_a_row_width() {
        let relations = vec![RelationRef {
            table: "case".to_string(),
            label: "c".to_string(),
            join: None,
            written: 0,
        }];
        let schemas = vec![smallvec::smallvec![field("id", 4, 0), field("n", 8, 1)]];
        assert_eq!(
            rewrite_relation_size(
                "COALESCE(SUM(pg_column_size(c)), 0) AS total_bytes",
                &relations,
                &schemas
            ),
            "COALESCE(COUNT(*) * 12, 0) AS total_bytes"
        );
    }
}

#[cfg(test)]
mod constant_term_tests {
    use super::is_constant_term;

    /// The `AND` of a `BETWEEN` joins its bounds; every other top-level one
    /// separates two terms.
    #[test]
    fn a_between_keeps_its_and_when_a_where_is_split() {
        let split = |text: &str| crate::core::rql::join::split_conjuncts(text);
        assert_eq!(split("c.p_id = p.id AND qty BETWEEN 1 AND 2"), vec!["c.p_id = p.id", "qty BETWEEN 1 AND 2"]);
        assert_eq!(split("a between 1 and 2 and b = 3"), vec!["a between 1 and 2", "b = 3"]);
        assert_eq!(
            split("a NOT BETWEEN SYMMETRIC 9 AND 1 AND b BETWEEN 'x' AND 'y' AND c = 1"),
            vec!["a NOT BETWEEN SYMMETRIC 9 AND 1", "b BETWEEN 'x' AND 'y'", "c = 1"]
        );
        // Not the keyword: a name holding it, a string, a group's own.
        assert_eq!(split("in_between = 1 AND b = 2"), vec!["in_between = 1", "b = 2"]);
        assert_eq!(split("t.between = 1 AND b = 2"), vec!["t.between = 1", "b = 2"]);
        assert_eq!(split("s = 'between' AND b = 2"), vec!["s = 'between'", "b = 2"]);
        assert_eq!(split("(a BETWEEN 1 AND 2) AND b = 2"), vec!["(a BETWEEN 1 AND 2)", "b = 2"]);
    }

    /// `AND` binds tighter than `OR`, a `CASE` keeps its own of both, and an
    /// `OR` put beside another condition is in parentheses.
    #[test]
    fn a_top_level_or_is_one_conjunct() {
        use crate::core::rql::join::{all_of, is_disjunction};
        let split = |text: &str| crate::core::rql::join::split_conjuncts(text);
        for whole in ["a = 1 OR b = 2 AND c = 3", "a = 1 and b = 2\nor c = 3", "(a = 1) OR(b = 2) AND c = 3", "a BETWEEN 1 AND 2 OR b = 1 AND c = 2"] {
            assert_eq!(split(whole), vec![whole]);
            assert!(is_disjunction(whole));
        }
        assert_eq!(split("(a = 1 OR b = 2) AND c = 3"), vec!["(a = 1 OR b = 2)", "c = 3"]);
        assert_eq!(split("s = 'x or y' AND t.or = 1 AND \"or\" = 2 AND major = 3"), vec!["s = 'x or y'", "t.or = 1", "\"or\" = 2", "major = 3"]);
        let case = "CASE WHEN a = 1 AND b = 2 OR c = 3 THEN CASE WHEN d AND e THEN 1 END ELSE 0 END = 1";
        assert_eq!(split(&format!("{case} AND x.end = 2 AND f = 3")), vec![case, "x.end = 2", "f = 3"]);
        assert_eq!(split("é = 'ü' AND b = 2"), vec!["é = 'ü'", "b = 2"]);
        let terms = ["a OR b".to_string(), "c".to_string(), format!("{case}")];
        assert_eq!(all_of(&terms), format!("(a OR b) AND c AND {case}"));
        assert_eq!(all_of(&terms[..1]), "a OR b");
        assert_eq!(super::squashed(" a  =\n 'x  y'  AND \"p  q\" = 1 "), "a = 'x  y' AND \"p  q\" = 1");
    }

    #[test]
    fn a_null_test_is_of_all_before_it() {
        use super::null_test_of_all;
        assert_eq!(null_test_of_all("o.x between 1 and 2 is null").as_deref(), Some("(o.x between 1 and 2) IS NULL"));
        assert_eq!(null_test_of_all("o.t LIKE 'q%'  IS NULL").as_deref(), Some("(o.t LIKE 'q%') IS NULL"));
        assert_eq!(null_test_of_all("(o.x, o.y + 1) IS NULL").as_deref(), Some("(o.x) IS NULL AND (o.y + 1) IS NULL"));
        for as_written in ["o.x IS NULL", "NOT o.x IS NULL", "o.y = 1 OR o.x IS NULL", "(o.x = 1) IS NULL", "o.x IS NOT NULL", "o.x = 1"] {
            assert_eq!(null_test_of_all(as_written), None, "{as_written}");
        }
    }

    /// A branch no row meets does not hide the key beside it, nor do branches
    /// that repeat it.
    #[test]
    fn an_or_in_a_join_gives_its_required_terms() {
        use super::{required_terms, split_on_condition};
        for (text, terms) in [
            ("a.k = b.k AND b.x = 1 OR 1 = 0", vec!["a.k = b.k", "b.x = 1"]),
            ("((a.k = b.k AND b.x = 1)) OR FALSE OR (NULL)", vec!["a.k = b.k", "b.x = 1"]),
            ("a.k = b.k OR 'x' = 'y' AND b.x = 1 OR 5 IS NULL", vec!["a.k = b.k"]),
            ("a.k = b.k AND b.x = 1 OR a.k = b.k AND b.x = 2", vec!["a.k = b.k", "((b.x = 1) OR (b.x = 2))"]),
            ("a.k = b.k OR b.x = 1 OR 1 = 0", vec!["a.k = b.k OR b.x = 1"]),
        ] {
            assert_eq!(required_terms(text), terms, "{text}");
        }
        for whole in [
            "a.k = b.k OR 1 = 1", "a.k = b.k OR 1 = 01", "a.k = b.k OR 'x' = 'X '", "a.k = b.k OR 1 = '2'", "a.k = b.k OR 5 IS NOT NULL",
            "a.k = b.k OR b.x = 0", "a.k = b.k OR NOT FALSE", "a.k = b.k OR (1 = 0 OR b.x = 1)", "1 = 0 OR FALSE",
        ] {
            assert_eq!(required_terms(whole), vec![whole]);
        }
        let key = ("a.k".to_string(), "b.k".to_string());
        for (on, extra) in [
            ("a.k = b.k AND b.x = 1 OR 1 = 0", vec!["b.x = 1"]),
            ("(a.k = b.k OR 1 = 0)", vec![]),
            ("((a.k = b.k AND b.x = 1) OR (a.k = b.k AND b.x = 2))", vec!["(b.x = 1) OR (b.x = 2)"]),
        ] {
            let (left, right, rest) = split_on_condition(on).unwrap();
            assert_eq!(((left, right), rest), (key.clone(), extra.iter().map(|t| t.to_string()).collect::<Vec<_>>()), "{on}");
        }
    }

    /// A term of pure literals is constant even when the operator joining them
    /// is a word. `'' ILIKE '%x%'` is false for every row, and rejecting it as
    /// a column reference stopped a real application's query outright.
    #[test]
    fn a_word_operator_between_literals_is_still_constant() {
        for term in [
            "'' ILIKE '%4806fcdf%'",
            "'' LIKE '%x%'",
            "'a' IS NOT NULL",
            "1 = 1",
            "'a' = 'b' AND 'c' != 'd'",
            "TRUE",
            "'x' CONTAINS 'y'",
            "pg_catalog.pg_relation_is_publishable('16384')",
            "strpos('abc', 'b') = 2",
        ] {
            assert!(is_constant_term(term), "{} should be constant", term);
        }
    }

    /// The reason this is a list and not "does it look like a column": a
    /// misspelled name has to keep raising an error rather than being waved
    /// through as a constant that quietly matches nothing.
    #[test]
    fn a_name_is_not_constant() {
        for term in [
            "nam ILIKE '%x%'",
            "id = 1",
            "'a' = other_column",
            "pg_catalog.pg_relation_is_publishable(c.oid)",
            "strpos(name, 'b') = 2",
            "no_such_function('a')",
            "lower(name) = 'x'",
            "CASE WHEN id = 1 THEN 1 END = 1",
        ] {
            assert!(!is_constant_term(term), "{} should not be constant", term);
        }
    }

    /// A call the expression evaluator answers, over literals, is constant
    /// (protocheck: `ABS(3) IN ((-7), 3)` beside a join was refused as naming
    /// no column), and so is a CASE over literals.
    #[test]
    fn evaluated_calls_over_literals_are_constant() {
        for term in ["ABS(3) IN ((-7), 3)", "lower('X') = 'x'", "COALESCE(NULL, 1) = 2", "CASE WHEN 1 = 1 THEN 2 ELSE 3 END = 2"] {
            assert!(is_constant_term(term), "{} should be constant", term);
        }
    }
}

#[cfg(test)]
mod join_bench {
    use super::*;
    use crate::memory_pool::MEMORY_POOL;

    fn field(name: &str, ty: DbType, write_order: u64) -> SchemaField {
        SchemaField::new(
            name.to_string(),
            ty.clone(),
            ty.get_size(),
            0,
            write_order,
            false,
        )
    }

    fn row(cells: &[(u64, i64)]) -> Row {
        let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
        for (schema_id, v) in cells {
            let mut m = MEMORY_POOL.acquire(8);
            m.into_slice_mut().copy_from_slice(&v.to_le_bytes());
            columns.push(Column {
                schema_id: crate::core::row::row::schema_id_of(*schema_id),
                data: m,
                column_type: DbType::I64,
            });
        }
        Row {
            position: 0,
            columns,
            length: 0,
        }
    }

    fn peak_rss_kb() -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("VmHWM:"))
                    .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
            })
            .unwrap_or(0)
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored
    /// join_bench --nocapture`: a hash join of 100k x 100k rows, 1:1, and a
    /// 10k x 100k fan-out, timing `combine` + `project`.
    #[test]
    #[ignore]
    fn join_bench() {
        let schema_of = |name: &str| -> Option<SmallVec<[SchemaField; 20]>> {
            match name {
                "a" => Some(
                    [field("id", DbType::I64, 0), field("val", DbType::I64, 1)]
                        .into_iter()
                        .collect(),
                ),
                "b" => Some(
                    [
                        field("id", DbType::I64, 0),
                        field("a_id", DbType::I64, 1),
                        field("val", DbType::I64, 2),
                    ]
                    .into_iter()
                    .collect(),
                ),
                _ => None,
            }
        };
        let which = std::env::var("JOIN_BENCH_CASE").ok();
        let cases: [(&str, &str, u64, u64, u64); 3] = [
            ("inner_1to1", "a JOIN b ON b.a_id = a.id", 100_000, 100_000, 100_000),
            ("left_half", "a LEFT JOIN b ON b.a_id = a.id", 100_000, 100_000, 200_000),
            ("inner_fanout", "a JOIN b ON b.a_id = a.id", 10_000, 100_000, 10_000),
        ];
        for (name, from, left_n, right_n, key_space) in cases {
            if which.as_deref().is_some_and(|w| w != name) {
                continue;
            }
            let relations = parse_from_clause(from).unwrap();
            let plan = plan(
                relations,
                "a.id, a.val, b.val",
                "",
                None,
                None,
                Vec::new(),
                None,
                None,
                &schema_of,
            )
            .unwrap();
            let mut rng = fastrand::Rng::with_seed(7);
            let a: Vec<Row> = (0..left_n as i64).map(|i| row(&[(0, i), (1, i * 3)])).collect();
            let b: Vec<Row> = (0..right_n as i64)
                .map(|i| {
                    let key = if name == "inner_1to1" {
                        i
                    } else {
                        (rng.u64(..) % key_space) as i64
                    };
                    row(&[(0, i), (1, key), (2, i * 7)])
                })
                .collect();
            // The production form; `JOIN_BENCH_ROWS=1` keeps them decoded.
            let scanned = if std::env::var_os("JOIN_BENCH_ROWS").is_some() {
                vec![RowSet::Rows(a), RowSet::Rows(b)]
            } else {
                let sets = vec![RowSet::serialize(&a).unwrap(), RowSet::serialize(&b).unwrap()];
                drop(a);
                drop(b);
                sets
            };
            let base = peak_rss_kb();
            let mut times = Vec::new();
            let mut out_len = 0;
            for _ in 0..5 {
                let t = std::time::Instant::now();
                let out = project(&plan, combine(&plan, &scanned).unwrap()).unwrap();
                times.push(t.elapsed().as_secs_f64() * 1000.0);
                out_len = out.len();
            }
            times.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!(
                "join_bench case={} out={} min={:.1}ms median={:.1}ms peak_rss_delta={}MB",
                name,
                out_len,
                times[0],
                times[2],
                (peak_rss_kb().saturating_sub(base)) / 1024
            );
        }
    }
}

/// A join step over packed keys makes the tuples the step over keys read
/// from their rows makes, in the same order: every join kind, one key column
/// and several, NULL keys of both kinds, the `ON` terms' row and tuple
/// masks, few tuples beside a large relation, and cells of another width
/// than the rest on either side.
#[cfg(test)]
mod packed_key_tests {
    use super::*;
    use crate::memory_pool::MEMORY_POOL;

    fn mb(bytes: &[u8]) -> crate::memory_pool::MemoryBlock {
        let mut m = MEMORY_POOL.acquire(bytes.len());
        if !bytes.is_empty() {
            m.into_slice_mut().copy_from_slice(bytes);
        }
        m
    }

    /// Rows with one cell per key column (ids 0..), each with a NULL flag
    /// (ids 10..). Values come from three per column, so keys meet; about a
    /// fifth of the cells are NULL, by flag or by type; with `odd`, some
    /// cells are a byte longer or shorter than the column's width.
    fn relation(rng: &mut fastrand::Rng, n: usize, widths: &[usize], odd: bool) -> Vec<Row> {
        (0..n)
            .map(|_| {
                let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
                for (c, width) in widths.iter().enumerate() {
                    let mut width = *width;
                    if odd && rng.u8(..) < 30 {
                        width = if rng.bool() { width + 1 } else { width.saturating_sub(1) };
                    }
                    let fill = [0u8, 1, 0xfe][rng.usize(..3)];
                    let mut bytes = vec![fill; width];
                    if let Some(last) = bytes.last_mut() {
                        *last = c as u8;
                    }
                    let (flagged, typed) = match rng.u8(..10) {
                        0 => (true, false),
                        1 => (false, true),
                        _ => (false, false),
                    };
                    columns.push(Column {
                        schema_id: c as u32,
                        data: mb(&bytes),
                        column_type: if typed { DbType::NULL } else { DbType::I64 },
                    });
                    columns.push(Column {
                        schema_id: 10 + c as u32,
                        data: mb(&[u8::from(flagged)]),
                        column_type: DbType::BOOL,
                    });
                }
                Row { position: 0, columns, length: 0 }
            })
            .collect()
    }

    fn keys(columns: usize) -> Vec<KeyColumn> {
        (0..columns as u64)
            .map(|c| KeyColumn {
                write_order: c,
                flag: Some(10 + c),
                document: false,
                blank_padded: false,
                legacy_char: false,
                number: None,
                valued: None,
            })
            .collect()
    }

    #[test]
    fn packed_keys_join_the_same_tuples() {
        let shapes: [&[usize]; 9] = [&[8], &[4], &[1], &[4, 4], &[8, 8], &[4, 8, 2], &[16], &[2, 2, 2, 2], &[9, 8]];
        let (mut packed_steps, mut refused) = (0, 0);
        for seed in 0..400u64 {
            let mut rng = fastrand::Rng::with_seed(seed);
            let widths = shapes[rng.usize(..shapes.len())];
            let (left_odd, right_odd) = (rng.u8(..4) == 0, rng.u8(..6) == 0);
            let rows = rng.usize(..60);
            let left = relation(&mut rng, rows, widths, left_odd);
            let rows = rng.usize(..60);
            let right = relation(&mut rng, rows, widths, right_odd);
            let (left_n, right_n) = (left.len(), right.len());
            let scanned = if rng.bool() {
                vec![RowSet::serialize(&left).unwrap(), RowSet::serialize(&right).unwrap()]
            } else {
                vec![RowSet::Rows(left), RowSet::Rows(right)]
            };
            // Tuples over the left relation: every row, or a few of them
            // (some twice, some with no row), so the left keys are read
            // ahead in one case and as they are asked for in the other.
            let mut combined: Vec<u32> = Vec::new();
            let few = rng.bool();
            for l in 0..left_n as u32 {
                if few && rng.u8(..8) != 0 {
                    continue;
                }
                for _ in 0..rng.usize(1..3) {
                    combined.extend_from_slice(&[l, NO_ROW]);
                }
            }
            if rng.u8(..4) == 0 {
                combined.extend_from_slice(&[NO_ROW, NO_ROW]);
            }
            let tuples = combined.len() / 2;
            let eligible: Option<Vec<bool>> = rng.bool().then(|| (0..right_n).map(|_| rng.u8(..4) != 0).collect());
            let left_ok: Option<Vec<bool>> = rng.bool().then(|| (0..tuples).map(|_| rng.u8(..4) != 0).collect());
            let (lk, rk) = (keys(widths.len()), keys(widths.len()));
            for (kind, anti) in [
                (JoinKind::Inner, false),
                (JoinKind::Left, false),
                (JoinKind::Left, true),
                (JoinKind::Right, false),
                (JoinKind::Full, false),
            ] {
                let step = |packed: bool| {
                    keyed_step(kind, 1, 0, 2, &scanned, &combined, eligible.as_deref(), left_ok.as_deref(), anti, &lk, &rk, packed)
                        .unwrap()
                };
                assert_eq!(step(true), step(false), "seed {seed}, {kind:?}, anti {anti}, widths {widths:?}");
            }
            // Which of the two the packed call was: every key of the joined
            // relation at the widths of its first, sixteen bytes or fewer.
            let Some(found) = packed_widths(&scanned[1], &rk) else {
                refused += 1;
                continue;
            };
            let fits = found.iter().sum::<usize>() <= 8;
            let step = if fits {
                packed_step::<u64>(JoinKind::Inner, 1, 0, 2, &scanned, &combined, None, None, false, &lk, &rk, &found).is_some()
            } else {
                packed_step::<u128>(JoinKind::Inner, 1, 0, 2, &scanned, &combined, None, None, false, &lk, &rk, &found).is_some()
            };
            if !right_odd {
                assert!(step, "seed {seed}: keys of widths {widths:?} were not packed");
                assert_eq!(found.as_slice(), widths, "seed {seed}");
            }
            packed_steps += usize::from(step);
            refused += usize::from(!step);
        }
        // Both happened: most steps packed, and some relations refused (a
        // key past sixteen bytes, a cell of another width, no key at all).
        assert!(packed_steps > 200 && refused > 20, "{packed_steps} packed, {refused} refused");
    }

    /// A key that is not matched by bytes of one width is never packed.
    #[test]
    fn keys_read_another_way_are_not_packed() {
        let plain = keys(1);
        assert!(matched_by_fixed_bytes(&plain));
        for change in 0..5 {
            let mut key = plain.clone();
            match change {
                0 => key[0].document = true,
                1 => key[0].blank_padded = true,
                2 => key[0].legacy_char = true,
                3 => key[0].valued = Some(DbType::ARRAY.to_byte()),
                _ => key[0].number = Some(KeyNumber::Exact { scale: 2 }),
            }
            assert!(!matched_by_fixed_bytes(&key), "change {change}");
        }
    }

    /// Equal intervals and arrays stored as different bytes meet, in every
    /// join kind, alone and beside a key matched by its bytes; a NULL and a
    /// tuple with no row on this side meet nothing.
    #[test]
    fn a_key_of_equal_values_in_other_bytes_meets() {
        let interval = |t: &str| {
            crate::core::pg_types::encode_interval(crate::core::pg_types::parse_interval(t).expect("an interval"))
        };
        let array = |t: &str| crate::core::value_codec::parse_array_literal_as(t, 1700).expect("an array");
        // Three classes of `=`, in other bytes on each side; row 3 is NULL.
        let sides: [[(Vec<u8>, Vec<u8>); 4]; 2] = [
            [
                (interval("1 day"), array("{1.0}")),
                (interval("1 mon"), array("{2}")),
                (interval("5 days"), array("{}")),
                (interval("0"), array("{}")),
            ],
            [
                (interval("24:00:00"), array("{1.00}")),
                (interval("30 days"), array("{2.0}")),
                (interval("6 days"), array("{NULL}")),
                (interval("0"), array("{}")),
            ],
        ];
        let relation = |side: &[(Vec<u8>, Vec<u8>)]| -> Vec<Row> {
            side.iter()
                .enumerate()
                .map(|(i, (a, b))| {
                    let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
                    for (c, bytes) in [a, b].into_iter().enumerate() {
                        columns.push(Column { schema_id: c as u32, data: mb(bytes), column_type: DbType::STRING });
                        columns.push(Column {
                            schema_id: 10 + c as u32,
                            data: mb(&[u8::from(i == 3)]),
                            column_type: DbType::BOOL,
                        });
                    }
                    Row { position: 0, columns, length: 0 }
                })
                .collect()
        };
        let scanned = sets(vec![relation(&sides[0]), relation(&sides[1])]);
        let combined = [0, NO_ROW, 1, NO_ROW, 2, NO_ROW, 3, NO_ROW, NO_ROW, NO_ROW];
        let mut both = keys(2);
        both[0].valued = Some(DbType::INTERVAL.to_byte());
        both[1].valued = Some(DbType::ARRAY.to_byte());
        let mut mixed = both.clone();
        mixed[1].valued = None;
        let pairs = |kind: JoinKind, anti: bool, keys: &[KeyColumn]| -> Vec<(u32, u32)> {
            let made = keyed_step(kind, 1, 0, 2, &scanned, &combined, None, None, anti, keys, keys, true).unwrap();
            let mut pairs: Vec<(u32, u32)> = made.chunks_exact(2).map(|t| (t[0], t[1])).collect();
            pairs.sort_unstable();
            pairs
        };
        const NO: u32 = NO_ROW;
        for keys in [&both[..1], &both[1..], &both[..]] {
            assert_eq!(pairs(JoinKind::Inner, false, keys), [(0, 0), (1, 1)]);
            assert_eq!(pairs(JoinKind::Left, false, keys), [(0, 0), (1, 1), (2, NO), (3, NO), (NO, NO)]);
            assert_eq!(pairs(JoinKind::Left, true, keys), [(2, NO), (3, NO), (NO, NO)]);
            assert_eq!(pairs(JoinKind::Right, false, keys), [(0, 0), (1, 1), (NO, 2), (NO, 3)]);
            assert_eq!(
                pairs(JoinKind::Full, false, keys),
                [(0, 0), (1, 1), (2, NO), (3, NO), (NO, 2), (NO, 3), (NO, NO)]
            );
        }
        // The array by its bytes: `{1.0}` is not `{1.00}`.
        assert!(pairs(JoinKind::Inner, false, &mixed).is_empty());
    }
}

/// The hash join checked against a nested-loop reference that follows
/// PostgreSQL's outer-join rules directly, over generated relations with NULL
/// keys (typed NULL and companion-flagged), duplicate keys on both sides,
/// empty sides, composite keys, `ON` terms on a preserved side, and three-way
/// chains.
#[cfg(test)]
mod outer_join_reference {
    use super::*;
    use crate::memory_pool::MEMORY_POOL;

    fn field(name: &str, ty: DbType, write_order: u64) -> SchemaField {
        SchemaField::new(
            name.to_string(),
            ty.clone(),
            ty.get_size(),
            0,
            write_order,
            false,
        )
    }

    fn schema_of(name: &str) -> Option<SmallVec<[SchemaField; 20]>> {
        let fields = match name {
            "ta" => vec![
                field("id", DbType::I64, 0),
                field("k", DbType::I64, 1),
                field("__null_k", DbType::BOOL, 2),
            ],
            "tb" => vec![
                field("id", DbType::I64, 0),
                field("k", DbType::I64, 1),
                field("__null_k", DbType::BOOL, 2),
                field("s", DbType::STRING, 3),
            ],
            "tc" => vec![
                field("id", DbType::I64, 0),
                field("bk", DbType::I64, 1),
                field("__null_bk", DbType::BOOL, 2),
            ],
            _ => return None,
        };
        Some(fields.into_iter().collect())
    }

    fn mb(bytes: &[u8]) -> crate::memory_pool::MemoryBlock {
        let mut m = MEMORY_POOL.acquire(bytes.len());
        if !bytes.is_empty() {
            m.into_slice_mut().copy_from_slice(bytes);
        }
        m
    }

    /// A generated row: `id`, a key that may be NULL, and a text column.
    #[derive(Clone, Debug)]
    struct Gen {
        id: i64,
        key: Option<i64>,
        s: &'static str,
    }

    /// The row as the scan would hand it over. A NULL key is stored as its
    /// type's zeroes with the companion set — or, every third time, as a cell
    /// typed NULL, which is what a rebuilt row carries.
    fn scanned(rows: &[Gen], with_text: bool) -> Vec<Row> {
        rows.iter()
            .map(|g| {
                let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
                columns.push(Column {
                    schema_id: 0,
                    data: mb(&g.id.to_le_bytes()),
                    column_type: DbType::I64,
                });
                let typed_null = g.key.is_none() && g.id % 3 == 0;
                columns.push(Column {
                    schema_id: 1,
                    data: mb(&g.key.unwrap_or(0).to_le_bytes()),
                    column_type: if typed_null { DbType::NULL } else { DbType::I64 },
                });
                columns.push(Column {
                    schema_id: 2,
                    data: mb(&[u8::from(g.key.is_none())]),
                    column_type: DbType::BOOL,
                });
                if with_text {
                    columns.push(Column {
                        schema_id: 3,
                        data: mb(g.s.as_bytes()),
                        column_type: DbType::STRING,
                    });
                }
                Row {
                    position: 0,
                    columns,
                    length: 0,
                }
            })
            .collect()
    }

    fn generate(rng: &mut fastrand::Rng, n: usize, keys: i64, id_base: i64) -> Vec<Gen> {
        (0..n)
            .map(|i| Gen {
                id: id_base + i as i64,
                // Zero is a real key here, so a NULL stored as zeroes would
                // match it if NULL-ness were read from the bytes.
                key: if rng.u8(..) < 40 {
                    None
                } else {
                    Some(rng.i64(0..keys))
                },
                s: ["x", "y", ""][rng.usize(..3)],
            })
            .collect()
    }

    type Out = Vec<Vec<Option<i64>>>;

    fn render(rows: &[Row]) -> Out {
        let mut out: Out = rows
            .iter()
            .map(|r| {
                r.columns
                    .iter()
                    .map(|c| {
                        if c.column_type == DbType::NULL {
                            None
                        } else {
                            Some(i64::from_le_bytes(
                                c.data.into_slice().try_into().expect("8 bytes"),
                            ))
                        }
                    })
                    .collect()
            })
            .collect();
        out.sort();
        out
    }

    /// One left-deep outer-join step over tuples of row indices, by the
    /// definition: pair what matches, then pad what did not.
    fn reference_step(
        kind: JoinKind,
        tuples: Vec<Vec<Option<usize>>>,
        width: usize,
        right_len: usize,
        matches: impl Fn(&[Option<usize>], usize) -> bool,
    ) -> Vec<Vec<Option<usize>>> {
        let mut out = Vec::new();
        let mut right_hit = vec![false; right_len];
        for t in &tuples {
            let mut any = false;
            for r in 0..right_len {
                if matches(t, r) {
                    any = true;
                    right_hit[r] = true;
                    let mut e = t.clone();
                    e.push(Some(r));
                    out.push(e);
                }
            }
            if !any && matches!(kind, JoinKind::Left | JoinKind::Full) {
                let mut e = t.clone();
                e.push(None);
                out.push(e);
            }
        }
        if matches!(kind, JoinKind::Right | JoinKind::Full) {
            for (r, hit) in right_hit.iter().enumerate() {
                if !hit {
                    let mut e = vec![None; width];
                    e.push(Some(r));
                    out.push(e);
                }
            }
        }
        out
    }

    fn kind_sql(kind: JoinKind) -> &'static str {
        match kind {
            JoinKind::Inner => "JOIN",
            JoinKind::Left => "LEFT JOIN",
            JoinKind::Right => "RIGHT OUTER JOIN",
            JoinKind::Full => "FULL JOIN",
            JoinKind::Cross => unreachable!(),
        }
    }

    fn run(sql_from: &str, select: &str, rels: &[Vec<Row>]) -> Out {
        let plan = plan(
            parse_from_clause(sql_from).expect("from"),
            select,
            "",
            None,
            None,
            Vec::new(),
            None,
            None,
            &schema_of,
        )
        .unwrap_or_else(|e| panic!("plan {}: {}", sql_from, e));
        render(&project(&plan, combine(&plan, &sets(rels.to_vec())).expect("join")).expect("project"))
    }

    fn cell(rows: &[Gen], at: Option<usize>, f: impl Fn(&Gen) -> Option<i64>) -> Option<i64> {
        at.and_then(|i| f(&rows[i]))
    }

    #[test]
    fn two_way_joins_of_every_kind_match_the_definition() {
        let mut rng = fastrand::Rng::with_seed(0x0a17);
        let kinds = [JoinKind::Inner, JoinKind::Left, JoinKind::Right, JoinKind::Full];
        for round in 0..120 {
            let (na, nb) = match round % 8 {
                0 => (0, rng.usize(0..20)),
                1 => (rng.usize(0..20), 0),
                2 => (0, 0),
                _ => (rng.usize(1..40), rng.usize(1..40)),
            };
            let keys = [1i64, 3, 10][round % 3];
            let a = generate(&mut rng, na, keys, 0);
            // Ids overlap a's, so the composite variant has pairs to find.
            let b = generate(&mut rng, nb, keys, 0);
            let rels = vec![scanned(&a, false), scanned(&b, true)];
            for kind in kinds {
                // A single key, a composite key, and a single key with an ON
                // term on the joined relation (match-time for RIGHT/FULL).
                for variant in 0..3 {
                    if variant == 2 && !kind.nulls_earlier() {
                        // INNER/LEFT push that term into the scan, which this
                        // test does not run.
                        continue;
                    }
                    let on = match variant {
                        0 => "b.k = a.k",
                        1 => "a.k = b.k AND b.id = a.id",
                        _ => "a.k = b.k AND b.s = 'x'",
                    };
                    let from = format!("ta a {} tb b ON {}", kind_sql(kind), on);
                    let got = run(&from, "a.id, a.k, b.id, b.k", &rels);

                    let matches = |t: &[Option<usize>], r: usize| -> bool {
                        let Some(l) = t[0] else { return false };
                        let (x, y) = (&a[l], &b[r]);
                        let key = matches!((x.key, y.key), (Some(p), Some(q)) if p == q);
                        key && match variant {
                            0 => true,
                            1 => y.id == x.id,
                            _ => y.s == "x",
                        }
                    };
                    let start: Vec<Vec<Option<usize>>> = (0..a.len()).map(|i| vec![Some(i)]).collect();
                    let tuples = reference_step(kind, start, 1, b.len(), matches);
                    let mut want: Out = tuples
                        .iter()
                        .map(|t| {
                            let (l, r) = (t[0], t[1]);
                            vec![
                                cell(&a, l, |g| Some(g.id)),
                                cell(&a, l, |g| g.key),
                                cell(&b, r, |g| Some(g.id)),
                                cell(&b, r, |g| g.key),
                            ]
                        })
                        .collect();
                    want.sort();
                    assert_eq!(got, want, "round {} {:?} variant {}: {}", round, kind, variant, from);
                }
            }
        }
    }

    fn run_where(sql_from: &str, select: &str, where_clause: &str, rels: &[Vec<Row>]) -> Out {
        let plan = plan(
            parse_from_clause(sql_from).expect("from"),
            select,
            where_clause,
            None,
            None,
            Vec::new(),
            None,
            None,
            &schema_of,
        )
        .unwrap_or_else(|e| panic!("plan {} WHERE {}: {}", sql_from, where_clause, e));
        render(&project(&plan, combine(&plan, &sets(rels.to_vec())).expect("join")).expect("project"))
    }

    /// The pre-rewrite `project`'s sort, DISTINCT and paging, over a
    /// materialised `Vec<Row>` — the reference `project_serialized` must
    /// reproduce row for row.
    fn project_reference(plan: &JoinPlan, combined: &Joined<'_>) -> Vec<Row> {
        let mut projector = Projector::new(plan);
        let mut out: Vec<Row> = combined.iter().map(|t| projector.row(t)).collect();
        let sort_keys: Vec<(usize, bool, DbType)> = plan
            .order_by
            .iter()
            .filter_map(|(rel, field, descending)| {
                let idx = plan
                    .items
                    .iter()
                    .position(|i| i.rel == *rel && i.field.write_order == field.write_order)?;
                Some((idx, *descending, field.db_type.clone()))
            })
            .collect();
        if !plan.order_exprs.is_empty() {
            if let Some(layout) = plan.order_layout.as_ref() {
                let directions: Vec<(bool, Option<bool>)> = plan
                    .order_exprs
                    .iter()
                    .map(|(_, d, n)| (*d, *n))
                    .collect();
                let companions = Companions::new(plan, &layout.columns);
                let mut keyed: Vec<(Vec<crate::core::rql::expr::Value>, Row)> = Vec::new();
                for (index, row) in out.into_iter().enumerate() {
                    let synthetic =
                        combined_row_with(plan, &layout.columns, &companions, combined.tuple(index));
                    let values = plan
                        .order_exprs
                        .iter()
                        .map(|(e, _, _)| {
                            crate::core::rql::expr::eval(e, &synthetic, &layout.schema)
                                .expect("a reference sort key")
                        })
                        .collect();
                    keyed.push((values, row));
                }
                keyed.sort_by(|a, b| {
                    crate::core::rql::expr::compare_key_values(&a.0, &b.0, &directions)
                });
                out = keyed.into_iter().map(|(_, r)| r).collect();
            }
        } else if !sort_keys.is_empty() {
            out.sort_by(|a, b| {
                for (idx, descending, ty) in sort_keys.iter() {
                    let ord =
                        compare_projected(a.columns.get(*idx), b.columns.get(*idx), ty, *descending);
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            });
        }
        if plan.distinct {
            let mut seen = std::collections::HashSet::new();
            out.retain(|row| {
                let mut key: Vec<u8> = Vec::new();
                for column in row.columns.iter() {
                    let bytes = column.data.into_slice();
                    key.push(column.column_type.to_byte());
                    key.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                    key.extend_from_slice(bytes);
                }
                seen.insert(key)
            });
        }
        if let Some(off) = plan.offset {
            out = out.into_iter().skip(off as usize).collect();
        }
        if let Some(limit) = plan.limit {
            out.truncate(limit as usize);
        }
        out
    }

    fn exact(rows: &[Row]) -> Vec<Vec<(u64, u8, Vec<u8>)>> {
        rows.iter()
            .map(|r| {
                r.columns
                    .iter()
                    .map(|c| (u64::from(c.schema_id), c.column_type.to_byte(), c.data.into_slice().to_vec()))
                    .collect()
            })
            .collect()
    }

    /// `project_serialized` — sorting indices, DISTINCT by row hash, paging
    /// without copies — against the row-moving implementation it replaced, in
    /// order and byte for byte, over NULL keys, duplicate rows, ties, column
    /// and expression sorts, and every page shape.
    #[test]
    fn serialized_projection_matches_the_row_projection() {
        let mut rng = fastrand::Rng::with_seed(0x9a0e);
        let orders = [
            "",
            "a.k",
            "b.k DESC, a.id",
            "a.k + b.k DESC, a.id",
            "COALESCE(b.k, a.k) NULLS FIRST, b.id DESC",
        ];
        let pages = [(None, None), (Some(5u64), None), (Some(3), Some(2u64)), (None, Some(4)), (Some(0), None)];
        let mut checked = 0usize;
        for round in 0..30 {
            let keys = [1i64, 3, 6][round % 3];
            let na = rng.usize(0..30);
            let a = generate(&mut rng, na, keys, 0);
            let nb = rng.usize(0..30);
            let b = generate(&mut rng, nb, keys, 1000);
            let rels = sets(vec![scanned(&a, false), scanned(&b, true)]);
            for kind in ["JOIN", "LEFT JOIN", "FULL JOIN"] {
                let from = format!("ta a {} tb b ON b.k = a.k", kind);
                for (select, distinct) in [("a.id, a.k, b.id, b.k", false), ("a.k, b.k", true), ("b.k", true)] {
                    for order in orders {
                        for (limit, offset) in pages {
                            let mut sql = format!(
                                "SELECT {}{} FROM {}",
                                if distinct { "DISTINCT " } else { "" },
                                select,
                                from
                            );
                            if !order.is_empty() {
                                sql.push_str(&format!(" ORDER BY {}", order));
                            }
                            if let Some(l) = limit {
                                sql.push_str(&format!(" LIMIT {}", l));
                            }
                            if let Some(o) = offset {
                                sql.push_str(&format!(" OFFSET {}", o));
                            }
                            // A DISTINCT whose ORDER BY is not in the select
                            // list is refused, as in PostgreSQL.
                            let Ok(p) = plan_statement(&sql, &schema_of) else {
                                continue;
                            };
                            assert_eq!(p.distinct, distinct, "{}", sql);
                            let joined = combine(&p, &rels).expect("join");
                            let want = project_reference(&p, &joined);
                            let mut bytes = Vec::new();
                            project_serialized(&p, &joined, &mut bytes).expect("project");
                            // And some at a time.
                            let mut pieces = Pieces::of(&p, &joined).expect("pieces");
                            let mut parts: Vec<u8> = Vec::new();
                            let mut room = crate::core::large_memory::Growth::in_engine();
                            loop {
                                let size = parts.len() + 100;
                                if !pieces.fill(&joined, &mut parts, size, &mut room).expect("fill") {
                                    break;
                                }
                            }
                            assert!(parts == bytes);
                            let got = crate::core::row::row::vec_into_rows(&bytes).expect("rows");
                            assert_eq!(exact(&got), exact(&want), "round {}: {}", round, sql);
                            checked += 1;
                        }
                    }
                }
            }
        }
        // Every shape planned except the refused DISTINCT/ORDER BY pairs.
        assert!(checked > 30 * 3 * 3 * 2 * 5, "only {} shapes planned", checked);
    }

    /// `LEFT JOIN … WHERE r.k IS NULL` on the nullable join key — the
    /// presence-only probe — against the definition: every tuple of the
    /// ordinary join, then the WHERE applied to it. Chained with a further
    /// join of every kind, since a later RIGHT/FULL join is what makes the
    /// early drop unsound (and must fall back to the fan-out path).
    #[test]
    fn anti_joins_on_a_nullable_key_match_the_definition() {
        let mut rng = fastrand::Rng::with_seed(0xa471);
        let kinds = [JoinKind::Inner, JoinKind::Left, JoinKind::Right, JoinKind::Full];
        for round in 0..60 {
            let keys = [1i64, 3, 8][round % 3];
            let na = rng.usize(0..25);
            let a = generate(&mut rng, na, keys, 0);
            let nb = rng.usize(0..25);
            let b = generate(&mut rng, nb, keys, 1000);
            let nc = rng.usize(0..15);
            let c = generate(&mut rng, nc, keys, 2000);
            let rels2 = vec![scanned(&a, false), scanned(&b, true)];
            let rels3 = vec![scanned(&a, false), scanned(&b, true), scanned(&c, false)];
            let key_eq = |p: Option<i64>, q: Option<i64>| matches!((p, q), (Some(p), Some(q)) if p == q);

            // Two-way.
            let got = run_where("ta a LEFT JOIN tb b ON b.k = a.k", "a.id, a.k", "b.k IS NULL", &rels2);
            let start: Vec<Vec<Option<usize>>> = (0..a.len()).map(|i| vec![Some(i)]).collect();
            let t = reference_step(JoinKind::Left, start.clone(), 1, b.len(), |t, r| {
                t[0].is_some_and(|l| key_eq(a[l].key, b[r].key))
            });
            let mut want: Out = t
                .iter()
                .filter(|t| t[1].is_none_or(|r| b[r].key.is_none()))
                .map(|t| vec![cell(&a, t[0], |g| Some(g.id)), cell(&a, t[0], |g| g.key)])
                .collect();
            want.sort();
            assert_eq!(got, want, "round {} two-way", round);

            // Followed by a join of every kind onto `a`.
            for k2 in kinds {
                let from = format!(
                    "ta a LEFT JOIN tb b ON b.k = a.k {} tc c ON c.bk = a.k",
                    kind_sql(k2)
                );
                let got = run_where(&from, "a.id, c.id", "b.k IS NULL", &rels3);
                let t1 = reference_step(JoinKind::Left, start.clone(), 1, b.len(), |t, r| {
                    t[0].is_some_and(|l| key_eq(a[l].key, b[r].key))
                });
                let t2 = reference_step(k2, t1, 2, c.len(), |t, r| {
                    t[0].is_some_and(|l| key_eq(a[l].key, c[r].key))
                });
                let mut want: Out = t2
                    .iter()
                    .filter(|t| t[1].is_none_or(|r| b[r].key.is_none()))
                    .map(|t| vec![cell(&a, t[0], |g| Some(g.id)), cell(&c, t[2], |g| Some(g.id))])
                    .collect();
                want.sort();
                assert_eq!(got, want, "round {}: {}", round, from);
            }
        }
    }

    /// NULL-keyed rows are dropped in the scan of every side that is not
    /// preserved, and of no side that is.
    #[test]
    fn null_keys_are_filtered_only_on_unpreserved_sides() {
        let planned = |from: &str| {
            plan(
                parse_from_clause(from).expect("from"),
                "a.id",
                "",
                None,
                None,
                Vec::new(),
                None,
                None,
                &schema_of,
            )
            .unwrap_or_else(|e| panic!("plan {}: {}", from, e))
        };
        let filtered = |p: &JoinPlan, rel: usize| p.relations[rel].predicate.contains("__null_");
        for (from, want) in [
            ("ta a JOIN tb b ON b.k = a.k", [true, true]),
            ("ta a LEFT JOIN tb b ON b.k = a.k", [false, true]),
            ("ta a RIGHT JOIN tb b ON b.k = a.k", [false, false]),
            ("ta a FULL JOIN tb b ON b.k = a.k", [false, false]),
        ] {
            let p = planned(from);
            assert_eq!([filtered(&p, 0), filtered(&p, 1)], want, "{}", from);
        }
        // Three-way: c's key reads b; b is LEFT-joined (null-supplying) but the
        // INNER join onto it drops every tuple whose b key is NULL anyway.
        let p = planned("ta a LEFT JOIN tb b ON b.k = a.k JOIN tc c ON c.bk = b.k");
        assert_eq!(
            [filtered(&p, 0), filtered(&p, 1), filtered(&p, 2)],
            [false, true, true]
        );
        let p = planned("ta a LEFT JOIN tb b ON b.k = a.k LEFT JOIN tc c ON c.bk = b.k");
        assert_eq!(
            [filtered(&p, 0), filtered(&p, 1), filtered(&p, 2)],
            [false, true, true]
        );
    }

    #[test]
    fn three_way_chains_match_the_definition() {
        let mut rng = fastrand::Rng::with_seed(0x3a3);
        let kinds = [JoinKind::Inner, JoinKind::Left, JoinKind::Right, JoinKind::Full];
        for round in 0..40 {
            let keys = [2i64, 6][round % 2];
            let na = rng.usize(0..15);
            let a = generate(&mut rng, na, keys, 0);
            let nb = rng.usize(0..15);
            let b = generate(&mut rng, nb, keys, 1000);
            let nc = rng.usize(0..15);
            let c = generate(&mut rng, nc, keys, 2000);
            let rels = vec![scanned(&a, false), scanned(&b, true), scanned(&c, false)];
            for k1 in kinds {
                for k2 in kinds {
                    // c joins on b's key: when b is absent the key is NULL.
                    let from = format!(
                        "ta a {} tb b ON b.k = a.k {} tc c ON c.bk = b.k",
                        kind_sql(k1),
                        kind_sql(k2)
                    );
                    let got = run(&from, "a.id, b.id, c.id, c.bk", &rels);

                    let start: Vec<Vec<Option<usize>>> = (0..a.len()).map(|i| vec![Some(i)]).collect();
                    let t1 = reference_step(k1, start, 1, b.len(), |t, r| {
                        t[0].is_some_and(|l| matches!((a[l].key, b[r].key), (Some(p), Some(q)) if p == q))
                    });
                    let t2 = reference_step(k2, t1, 2, c.len(), |t, r| {
                        t[1].is_some_and(|m| matches!((b[m].key, c[r].key), (Some(p), Some(q)) if p == q))
                    });
                    let mut want: Out = t2
                        .iter()
                        .map(|t| {
                            vec![
                                cell(&a, t[0], |g| Some(g.id)),
                                cell(&b, t[1], |g| Some(g.id)),
                                cell(&c, t[2], |g| Some(g.id)),
                                cell(&c, t[2], |g| g.key),
                            ]
                        })
                        .collect();
                    want.sort();
                    assert_eq!(got, want, "round {}: {}", round, from);
                }
            }
        }
    }

    #[test]
    fn a_right_join_onto_an_empty_left_side_returns_every_right_row() {
        let b = vec![
            Gen { id: 1000, key: Some(0), s: "x" },
            Gen { id: 1001, key: None, s: "y" },
        ];
        let rels = vec![Vec::new(), scanned(&b, true)];
        let got = run("ta a RIGHT JOIN tb b ON b.k = a.k", "a.id, a.k, b.id, b.k", &rels);
        assert_eq!(
            got,
            vec![
                vec![None, None, Some(1000), Some(0)],
                vec![None, None, Some(1001), None],
            ]
        );
    }

    /// RIGHT and FULL plan where they used to be refused by name, and a
    /// `WHERE` term on a side they make nullable is still refused rather than
    /// pushed into that side's scan.
    #[test]
    fn right_and_full_plan_and_guard_their_null_supplying_sides() {
        for from in [
            "ta a RIGHT JOIN tb b ON b.k = a.k",
            "ta a RIGHT OUTER JOIN tb b ON b.k = a.k",
            "ta a FULL JOIN tb b ON b.k = a.k",
            "ta a FULL OUTER JOIN tb b ON b.k = a.k",
        ] {
            let refs = parse_from_clause(from).expect(from);
            assert_eq!(refs.len(), 2, "{}", from);
            assert_eq!(refs[1].table, "tb", "{}", from);
        }
        let planned = |from: &str, where_clause: &str| {
            plan(
                parse_from_clause(from).unwrap(),
                "a.id, b.id",
                where_clause,
                None,
                None,
                Vec::new(),
                None,
                None,
                &schema_of,
            )
        };
        // The preserved side of a RIGHT JOIN filters its own scan.
        let p = planned("ta a RIGHT JOIN tb b ON b.k = a.k", "b.id > 3").expect("preserved side");
        assert!(!p.relations[1].predicate.is_empty());
        // The null-supplying side's terms are not pushed into its scan, which
        // runs before the join and would change which rows count as
        // unmatched: they filter the joined rows, as PostgreSQL applies a
        // WHERE (checked against PostgreSQL 17 in `pg17_differential_findings`).
        for (from, term) in [
            ("ta a RIGHT JOIN tb b ON b.k = a.k", "a.id > 3"),
            ("ta a FULL JOIN tb b ON b.k = a.k", "a.id > 3"),
            ("ta a FULL JOIN tb b ON b.k = a.k", "b.id > 3"),
        ] {
            let p = planned(from, term).expect(term);
            assert!(p.relations.iter().all(|r| r.predicate.is_empty()), "{from} WHERE {term}: pushed into a scan");
            assert!(p.post_join.is_some(), "{from} WHERE {term}: not applied after the join");
        }
        // An anti-join on a non-nullable column is still the one form allowed.
        let p = planned("ta a RIGHT JOIN tb b ON b.k = a.k", "a.id IS NULL").expect("anti-join");
        assert!(p.relations[0].require_unmatched);
        // A later RIGHT JOIN makes an earlier preserved side nullable too.
        let p = planned("ta a LEFT JOIN tb b ON b.k = a.k RIGHT JOIN tc c ON c.bk = b.k", "a.id > 3").expect("later right");
        assert!(p.relations[0].predicate.is_empty() && p.post_join.is_some());
        // An ON term on a RIGHT JOIN's own relation is a match condition, not
        // a scan predicate.
        let p = planned("ta a RIGHT JOIN tb b ON b.k = a.k AND b.s = 'x'", "").expect("on term");
        assert!(p.relations[1].predicate.is_empty());
        assert!(p.relations[1].match_condition.is_some());
        let p = planned("ta a LEFT JOIN tb b ON b.k = a.k AND b.s = 'x'", "").expect("on term");
        assert!(!p.relations[1].predicate.is_empty());
        assert!(p.relations[1].match_condition.is_none());
    }

    /// `infer_join_constants`, by join kind: which relation's scan gains the
    /// constant its equalities imply.
    #[test]
    fn join_constants_are_carried_only_where_sound() {
        let planned = |from: &str, where_clause: &str| {
            plan(
                parse_from_clause(from).unwrap(),
                "a.id",
                where_clause,
                None,
                None,
                Vec::new(),
                None,
                None,
                &schema_of,
            )
            .expect(from)
        };
        // The scan's rewrite may wrap the terms in parentheses: every
        // conjunct, at any depth of `AND`.
        fn flat(text: &str, out: &mut Vec<String>) {
            for t in split_conjuncts(text) {
                let t = t.trim();
                if t.starts_with('(') && t.ends_with(')') && wraps_whole(t) {
                    flat(&t[1..t.len() - 1], out);
                } else {
                    out.push(t.to_string());
                }
            }
        }
        let pins = |p: &JoinPlan, rel: usize, column: &str, v: &str| {
            let mut terms = Vec::new();
            flat(&p.relations[rel].predicate, &mut terms);
            terms.iter().any(|t| split_equality(t).is_some_and(|(l, r)| l == column && r.replace(" ", "") == v))
        };
        // INNER: both ways.
        let p = planned("ta a JOIN tb b ON b.k = a.k", "a.k = 5");
        assert!(pins(&p, 1, "k", "5"), "{:?}", p.relations[1].predicate);
        let p = planned("ta a JOIN tb b ON b.k = a.k", "b.k = 5");
        assert!(pins(&p, 0, "k", "5"), "{:?}", p.relations[0].predicate);
        // A chain reaches the third relation; a negative constant rides along.
        let p = planned("ta a JOIN tb b ON b.k = a.k JOIN tc c ON c.bk = b.k", "a.k = -5");
        assert!(pins(&p, 2, "bk", "-5"), "{:?}", p.relations[2].predicate);
        // LEFT: preserved to joined only.
        let p = planned("ta a LEFT JOIN tb b ON b.k = a.k", "a.k = 5");
        assert!(pins(&p, 1, "k", "5"), "{:?}", p.relations[1].predicate);
        let p = planned("ta a LEFT JOIN tb b ON b.k = a.k AND b.k = 5", "");
        assert!(!pins(&p, 0, "k", "5"), "a LEFT JOIN's joined pin narrowed the preserved side");
        // RIGHT and FULL: never.
        for from in ["ta a RIGHT JOIN tb b ON b.k = a.k", "ta a FULL JOIN tb b ON b.k = a.k"] {
            for (rel, term) in [(0, "b.k = 5"), (1, "a.k = 5")] {
                let p = planned(from, term);
                assert!(!pins(&p, rel, "k", "5"), "{from} WHERE {term}: carried");
            }
        }
        // A WHERE equality across a comma join: both ways.
        let p = planned("ta a, tb b", "a.k = b.k AND b.k = 7");
        assert!(pins(&p, 0, "k", "7"), "{:?}", p.relations[0].predicate);
        // Not a plain equality, so no fact: arithmetic, a range, a cast.
        for term in ["a.k + 0 = 5", "a.k > 5", "a.k = 5::bigint", "a.k = 5 OR a.k = 6"] {
            let p = planned("ta a JOIN tb b ON b.k = a.k", term);
            assert!(!p.relations[1].predicate.contains('5') && !p.relations[1].predicate.contains('6'), "{term}: carried");
        }
        // Not across types: an integer key onto a text column.
        let p = planned("ta a JOIN tb b ON b.s = a.id", "a.id = 5");
        assert!(!pins(&p, 1, "s", "5"), "carried an integer onto text");
    }

    /// TPC-H Q19: an `OR` of branches sharing terms keeps them as
    /// conjuncts, so its join key is a key.
    #[test]
    fn shared_terms_of_an_or_are_conjuncts() {
        assert_eq!(
            factor_common_disjunct_terms("(a.k = b.k AND b.s = 'x' AND a.id > 1) OR (a.k = b.k AND b.s = 'y')"),
            vec!["a.k = b.k".to_string(), "((b.s = 'x' AND a.id > 1) OR (b.s = 'y'))".to_string()]
        );
        // A branch of nothing else: the shared terms alone.
        assert_eq!(factor_common_disjunct_terms("(a.k = b.k) OR (a.k = b.k AND b.s = 'y')"), vec!["a.k = b.k".to_string()]);
        // Nothing shared, an `OR` inside a string or parentheses: as written.
        for text in ["a.k = 1 OR b.k = 2", "a.s = 'x OR y'", "(a.k = 1 OR a.k = 2) AND b.k = 3", "a.k = b.k"] {
            assert_eq!(factor_common_disjunct_terms(text), vec![text.to_string()], "{text}");
        }
        let planned = plan(
            parse_from_clause("ta a, tb b").unwrap(),
            "a.id",
            "(a.k = b.k AND b.s = 'x') OR (a.k = b.k AND b.s = 'y')",
            None,
            None,
            Vec::new(),
            None,
            None,
            &schema_of,
        )
        .expect("planned");
        assert_eq!(planned.relations[1].join.as_ref().map(|j| j.kind), Some(JoinKind::Inner));
    }

    /// `lift_where_equalities`: a comma join's `WHERE` equalities become
    /// its keys, as `JOIN … ON` would have them.
    #[test]
    fn a_comma_join_hashes_on_its_where_equalities() {
        let planned = |from: &str, where_clause: &str| {
            plan(
                parse_from_clause(from).unwrap(),
                "a.id",
                where_clause,
                None,
                None,
                Vec::new(),
                None,
                None,
                &schema_of,
            )
            .expect(from)
        };
        let join = |p: &JoinPlan, rel: usize| p.relations[rel].join.clone().expect("joined");
        let p = planned("ta a, tb b", "a.k = b.k");
        let j = join(&p, 1);
        assert_eq!((j.kind, j.left_rel, j.keys.clone()), (JoinKind::Inner, 0, vec![("k".to_string(), "k".to_string())]));
        assert!(p.post_join.is_none(), "the equality is still a filter too");
        // Written either way round; a second equality joins the key; a
        // third relation keyed to the first.
        let p = planned("ta a, tb b, tc c", "b.k = a.k AND b.id = a.id AND c.bk = a.k");
        let j = join(&p, 1);
        assert_eq!(j.keys, vec![("k".to_string(), "k".to_string()), ("id".to_string(), "id".to_string())]);
        let j = join(&p, 2);
        assert_eq!((j.kind, j.left_rel, j.keys.clone()), (JoinKind::Inner, 0, vec![("k".to_string(), "bk".to_string())]));
        // A relation tied only to a later one is keyed to it, and joins
        // after it, never crossed with everything before (TPC-H Q2's
        // `part, supplier, partsupp`).
        let p = planned("ta a, tb b, tc c", "c.bk = a.k AND b.k = c.bk");
        let j = join(&p, 1);
        assert_eq!((j.kind, j.left_rel, j.keys.clone()), (JoinKind::Inner, 2, vec![("bk".to_string(), "k".to_string())]));
        assert!(p.post_join.is_none());
        assert_eq!(execution_order(&p), vec![0, 2, 1]);
        // The leading inner run is reordered before an outer join after it
        // (a correlated scalar subquery's `LEFT JOIN LATERAL`, TPC-H Q2).
        // The first relation too, tied only to a relation keyed elsewhere
        // (TPC-H Q9's `part, supplier, lineitem`): the plan starts from
        // what its keys lead back to.
        let p = planned("ta a, tb b, tc c", "c.bk = b.k AND a.k = c.bk");
        assert_eq!(join(&p, 0).left_rel, 2);
        assert_eq!(execution_order(&p), vec![1, 2, 0]);
        let p = planned("ta a, tb b, tc c LEFT JOIN ta d ON d.k = a.k", "c.bk = a.k AND b.k = c.bk");
        assert_eq!(join(&p, 1).left_rel, 2);
        assert_eq!(execution_order(&p), vec![0, 2, 1, 3]);
        // Never into a cycle: c is keyed to b, so b stays crossed rather
        // than keyed back to c.
        let p = planned("ta a, tb b, tc c", "c.bk = b.k");
        assert_eq!(join(&p, 2).left_rel, 1);
        assert_eq!(join(&p, 1).kind, JoinKind::Cross);
        // A CROSS JOIN is a comma join.
        assert_eq!(join(&planned("ta a CROSS JOIN tb b", "a.k = b.k"), 1).kind, JoinKind::Inner);
        // Not before a RIGHT or FULL join, whose padded tuples the WHERE
        // equality must still see.
        for from in ["ta a, tb b RIGHT JOIN tc c ON c.bk = b.k", "ta a, tb b FULL JOIN tc c ON c.bk = b.k"] {
            let p = planned(from, "a.k = b.k");
            assert_eq!(join(&p, 1).kind, JoinKind::Cross, "{from}");
            assert!(p.post_join.is_some(), "{from}");
        }
        // Not an equality between two columns: still a filter.
        for term in ["a.k < b.k", "a.k = b.k + 1", "(a.k = b.k OR a.k = 0)"] {
            let p = planned("ta a, tb b", term);
            assert_eq!(join(&p, 1).kind, JoinKind::Cross, "{term}");
        }
        // A branch no row meets leaves the equality.
        assert_eq!(join(&planned("ta a, tb b", "(a.k = b.k OR 1 = 0)"), 1).kind, JoinKind::Inner);
    }
}

#[cfg(test)]
mod replace_qualified_tests {
    use super::replace_qualified;

    /// Every spelling of a qualified reference is renamed; a longer name, a
    /// third part, a string literal and another qualifier are not.
    #[test]
    fn quoted_spellings_are_renamed() {
        let r = |s: &str| replace_qualified(s, "d.c", "d__c");
        assert_eq!(r("COALESCE(d.c, 0)"), "COALESCE(d__c, 0)");
        assert_eq!(r(r#"COALESCE("d"."c", 0)"#), "COALESCE(d__c, 0)");
        assert_eq!(r(r#"d."c" + "d".c"#), "d__c + d__c");
        assert_eq!(r(r#""D"."C""#), "d__c");
        assert_eq!(r(r#""d"."cc" + "dd"."c" + "x"."d"."c""#), r#""d"."cc" + "dd"."c" + "x"."d"."c""#);
        assert_eq!(r(r#"'"d"."c"' || d.c"#), r#"'"d"."c"' || d__c"#);
        assert_eq!(r(r#""é"."c" || "d"."c""#), r#""é"."c" || d__c"#);
    }
}

#[cfg(test)]
mod column_name_tests {
    use super::pg_column_name;

    #[test]
    fn a_refused_column_is_named_after_its_table_in_lower_case() {
        for (written, told) in [("X", "x"), ("A.X", "a.x"), ("A.\"x\"", "a.x"), ("\"Q r\".X", "Q r.x"), ("public.A.X", "a.x"), ("__cte_a_0_6b93394e905b8a9d.X", "a.x")] {
            assert_eq!(super::named_with_table(written, "x"), told, "{written}");
        }
    }

    /// PostgreSQL 18's names for select items without an alias.
    #[test]
    fn a_comparison_of_casts_is_not_named_by_the_last_type() {
        for (item, name) in [
            ("'1'::int = '2'::int", "?column?"),
            ("1::int + 2::bigint", "?column?"),
            ("a::text = b::text", "?column?"),
            ("'a'::text || 'b'::text", "?column?"),
            ("a::int IN (1, 2::int)", "?column?"),
            ("'1'::int", "int4"),
            ("'1'::text::int", "int4"),
            ("1::pg_catalog.int4", "int4"),
            ("('1'::int)", "int4"),
            ("a::numeric(10,2)", "a"),
            ("a::text::varchar(3)", "a"),
            ("(a + 1)::int", "int4"),
            ("true", "?column?"),
            ("not (a)", "?column?"),
            ("NOT a", "?column?"),
            ("exists (SELECT 1)", "exists"),
            ("(EXISTS (SELECT 1))::int", "exists"),
            ("B'1010'::int", "int4"),
            ("'a'::\"char\"", "char"),
            ("'20240101'::timestamptz AT TIME ZONE 'UTC'", "timezone"),
            ("(ts AT TIME ZONE 'UTC')::date", "timezone"),
            ("a + ts AT TIME ZONE 'UTC'", "?column?"),
            ("ARRAY[1, 2]", "array"),
            ("(ARRAY[1, 2])[1]", "array"),
            ("ia[1]", "ia"),
            ("t.ia[1:2]", "ia"),
            ("(ia)[1]", "ia"),
            ("ia[1] + ia[2]", "?column?"),
            ("ia[1]::text", "ia"),
            ("(f(x)).n", "n"),
            ("trim(a)", "btrim"),
            ("trim(LEADING 'x' FROM a)", "ltrim"),
            ("trim(trailing from a)", "rtrim"),
            ("(SELECT count(*) FROM b)::int", "count"),
            ("(SELECT a.id FROM a)", "id"),
            ("CASE WHEN a THEN 1 ELSE b END", "b"),
            ("CASE WHEN a THEN 1 END", "case"),
        ] {
            assert_eq!(pg_column_name(item), name, "{item}");
        }
    }
}

#[cfg(test)]
mod long_statement_readers {
    use super::*;

    /// `union_pieces` as it was, looking for every word again at each branch.
    fn reference(sql: &str) -> Vec<(String, Option<(SetKind, bool)>)> {
        let (mut out, mut rest) = (Vec::new(), sql);
        loop {
            let next = [("UNION", SetKind::Union), ("INTERSECT", SetKind::Intersect), ("EXCEPT", SetKind::Except)]
                .into_iter()
                .filter_map(|(word, kind)| find_keyword(rest, word, 0).map(|at| (at, word, kind)))
                .min_by_key(|(at, _, _)| *at);
            let Some((at, word, kind)) = next else {
                out.push((rest.trim().to_string(), None));
                return out;
            };
            let after = rest[at + word.len()..].trim_start();
            let (all, tail) = match (find_keyword(after, "ALL", 0), find_keyword(after, "DISTINCT", 0)) {
                (Some(0), _) => (true, &after["ALL".len()..]),
                (_, Some(0)) => (false, &after["DISTINCT".len()..]),
                _ => (false, after),
            };
            out.push((rest[..at].trim().to_string(), Some((kind, all))));
            rest = tail;
        }
    }

    #[test]
    fn the_branches_are_those_of_the_reader_that_looked_again() {
        let joins = [
            " UNION ", " union all ", " UNION ALL(", " UNION DISTINCT ", " INTERSECT ", " INTERSECT ALL ", " EXCEPT ",
            " EXCEPT\nALL\n", ") UNION (", " UNION allies ", " UNION ALL UNION ", " UNION é ", "",
        ];
        let parts = ["SELECT 1", "SELECT 'a UNION b'", "(SELECT 1 EXCEPT SELECT 2)", "SELECT \"union\" FROM t", "SELECT 'é'", ""];
        // Every pair of operators around every part, by counting.
        for n in 0..joins.len() * joins.len() * parts.len() {
            let (a, b, p) = (n % joins.len(), n / joins.len() % joins.len(), n / joins.len() / joins.len());
            let sql = format!("{}{}{}{}SELECT 9", parts[(p + 1) % parts.len()], joins[a], parts[p], joins[b]);
            let was = reference(&sql);
            let Some((branches, prefix, _, ops)) = union_pieces(&sql) else {
                assert_eq!(was.len(), 1, "{sql:?}");
                continue;
            };
            let expected: Vec<String> = was.iter().map(|(b, _)| unwrap_parentheses(b).to_string()).collect();
            assert_eq!(branches, expected, "{sql:?}");
            let was_ops: Vec<(SetKind, bool)> = was.iter().filter_map(|(_, op)| *op).collect();
            assert_eq!(ops.iter().map(|op| (op.kind, op.all)).collect::<Vec<_>>(), was_ops, "{sql:?}");
            let last = was_ops.iter().rposition(|(kind, all)| *kind == SetKind::Union && !all);
            assert_eq!(prefix, last.map_or(0, |at| at + 2), "{sql:?}");
        }
    }

    #[test]
    fn a_chain_of_casts_keeps_its_name() {
        for (text, name) in [
            ("a::int::text", "a"),
            ("1::int::text", "text"),
            ("(a)::int::text", "a"),
            ("f(x)::int::text", "f"),
            ("a + b::int::text", "?column?"),
            ("a::int + b::text", "?column?"),
            ("(a + b)::int::text", "text"),
            ("(a::int + 1)::text::int", "int4"),
        ] {
            assert_eq!(pg_column_name(text), name, "{text}");
        }
    }
}
