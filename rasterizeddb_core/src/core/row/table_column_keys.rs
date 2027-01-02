//! The unique keys of a column-only table, as its writes check them.
//!
//! A child of `table.rs`, whose key locks, index probe and messages it
//! shares. Its rows are looked for in the row files and in the row groups
//! ([`crate::core::columnar::store::keys`]), by one rule for both.

use super::*;
use crate::core::columnar::store::keys::{self, Found, Shape, Slots};

/// What a uniqueness check calls a row it has no id for: one of a row group.
pub(super) const NO_ID: u64 = u64::MAX;

impl<S: StorageIO> Table<S> {
    /// Whether a write has a key to check.
    #[inline]
    pub(crate) fn has_keys(&self) -> bool {
        self.has_unique
    }

    /// Every stripe of the key locks: no other write adds a key meanwhile.
    pub(crate) async fn lock_every_key(&self) -> crate::core::row::key_locks::KeyGuard<'_> {
        self.unique_lock.lock_all().await
    }

    /// The constraint whose stripes and claims these columns' key is under is
    /// the caller's; this says whether another row holds the key: which (or
    /// [`NO_ID`]), and whether that is open still, in which case the
    /// transaction to wait for is noted. The answer
    /// [`Self::find_row_with_tuple`] gives for a table of rows, but for a
    /// row another transaction is deleting, which is waited for here.
    pub(super) async fn column_only_holder(
        &self,
        tuple: &[(&SchemaField, &[u8])],
        exclude_id: Option<u64>,
        stale: Option<&std::collections::HashSet<u64>>,
        visibility: &Visibility,
        written_by: TxId,
    ) -> Result<Option<Holder>> {
        self.data()?;
        let fields: Vec<&SchemaField> = tuple.iter().map(|(f, _)| *f).collect();
        let shape = StdArc::new(Shape::new(&fields, &self.schema.fields));
        let cells: Vec<Vec<u8>> = tuple.iter().map(|(_, v)| v.to_vec()).collect();
        let passed = |id: u64| Some(id) == exclude_id || stale.is_some_and(|s| s.contains(&id));
        Ok(match keys::find(self, &shape, &cells, written_by, &passed).await? {
            Found::Free => None,
            Found::Held(_, by) => {
                let unseen = visibility.hides(by, crate::core::mvcc::transaction::NO_TX);
                Some(Holder { row: NO_ID, in_flight: false, unseen })
            }
            Found::Open(by) => {
                crate::core::rql::conflict_wait::note_blocker(by);
                Some(Holder { row: NO_ID, in_flight: true, unseen: false })
            }
        })
    }

    /// The slots of the row files that may hold this key.
    pub(crate) async fn slots_of_key(&self, shape: &Shape, cells: &[Vec<u8>]) -> Slots {
        let tuple: Vec<(&SchemaField, &[u8])> = shape.fields().zip(cells.iter().map(Vec::as_slice)).collect();
        let Ok(d) = self.data() else { return Slots::All };
        // (A legacy `CHAR` has cells of one value the index keeps apart.)
        if !self.legacy_keys_canonical && tuple.iter().any(|(f, _)| f.db_type == DbType::CHAR) {
            return Slots::All;
        }
        match self.index_probe(d, &tuple).await {
            Some((slots, from)) => Slots::Listed(slots, from),
            None => Slots::All,
        }
    }

    /// The table's keys that every row is checked against, each as its
    /// columns, their names and the constraint's, as an error shows them. The
    /// NULL flags follow the columns of one whose NULLs are equal.
    pub(crate) fn keys_checked(&self) -> Vec<(Vec<&SchemaField>, Vec<String>, String)> {
        let own = self
            .schema
            .fields
            .iter()
            .filter(|f| f.is_unique && !f.is_deleted)
            .map(|f| (vec![f], vec![f.name.clone()], self.column_constraint_name(&f.name)));
        let declared = self
            .schema
            .unique_keys
            .iter()
            .filter_map(|key| {
                let mut fields = self.unique_key_fields(key)?.into_vec();
                if key.nulls_equal {
                    let flags: Vec<&SchemaField> = fields.iter().filter_map(|f| self.null_companion(f)).collect();
                    fields.extend(flags);
                }
                Some((fields, key.columns.clone(), self.shown_key_name(key)))
            });
        own.chain(declared).collect()
    }

    /// The columns of each key, for a load. An error where a key is one a
    /// load does not know how to check.
    pub(crate) fn key_shapes(&self) -> std::io::Result<Vec<StdArc<Shape>>> {
        self.data()?;
        if self.schema.unique_keys.iter().any(|k| !k.is_whole()) {
            return Err(column_only_refusal(&self.schema.name, "a partial unique index"));
        }
        Ok(self.keys_checked().iter().map(|(fields, ..)| StdArc::new(Shape::new(fields, &self.schema.fields))).collect())
    }

    /// The violation of the key at `place` of [`Self::key_shapes`] by a
    /// loaded row whose values `cells` are.
    pub(crate) fn loaded_twice(&self, place: usize, cells: &[Vec<u8>]) -> std::io::Error {
        let keys = self.keys_checked();
        let (fields, columns, name) = &keys[place];
        let key: Vec<(&SchemaField, &[u8])> = fields.iter().copied().zip(cells.iter().map(Vec::as_slice)).collect();
        let message = self.duplicate_key(name, &key, None);
        std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            UniqueViolation {
                keys: vec![columns.clone()],
                names: vec![name.clone()],
                unseen: vec![false],
                message,
            },
        )
    }
}
