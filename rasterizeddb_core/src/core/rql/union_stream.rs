//! The rows of a `UNION ALL` on their way to the client while its branches
//! are read, one after the other (`row::row_stream`).
//!
//! Every branch's rows were put together before the first was sent, so a read
//! of a partitioned table, which is the union of its partitions, held all of
//! them. Each branch is read under a stream of its own now. What arrives
//! there is made into the union's rows and handed on; what the client is not
//! given stays in [`Combined`], as all of it did.

use std::future::Future;
use std::sync::Arc;

use super::set_ops::Combined;
use crate::core::row::row_stream::{Offered, RowStream, Statement};

/// Makes a branch's rows into the union's, before [`Combined`] sees them.
pub(crate) type Moved<'a> = &'a (dyn Fn(Vec<u8>) -> Result<Vec<u8>, String> + Send + Sync);

/// Where the union's rows go.
pub(crate) struct Onward {
    to: Arc<RowStream>,
    /// Some rows stay in the answer, and so do all after them.
    stays: bool,
}

/// One branch being read.
pub(crate) struct Branch<'a> {
    pub onward: &'a mut Onward,
    pub combined: &'a mut Combined,
    pub moved: Moved<'a>,
    /// Neither `moved` nor `combined` changes a row of it.
    pub as_it_is: bool,
    pub at: usize,
}

impl Onward {
    pub(crate) fn new(to: Arc<RowStream>) -> Onward {
        Onward { to, stays: false }
    }

    /// All of them stay: some may be left out of the answer.
    pub(crate) fn kept(to: Arc<RowStream>) -> Onward {
        Onward { to, stays: true }
    }

    /// Adds `rows` of branch `at`, and hands on what is there once enough
    /// were made.
    pub(crate) async fn put(&mut self, combined: &mut Combined, rows: &[u8], at: usize) -> Result<(), String> {
        let before = combined.held();
        combined.push(rows, false, at)?;
        let enough = self.to.gathered((combined.held() - before) as u64);
        if self.stays || !enough {
            return Ok(());
        }
        let ready = combined.take_rows();
        if ready.is_empty() {
            return Ok(());
        }
        // (Of a client that is gone nobody reads the answer.)
        if let Offered::Kept(rows) = self.to.offer(ready).await {
            combined.give_back(rows);
            self.stays = true;
        }
        Ok(())
    }
}

impl Branch<'_> {
    /// Runs `read`, the read of the statement `text`; its answer, with the
    /// rows that were not handed on. The error is one of putting the others
    /// to the union's.
    pub(crate) async fn over<F>(self, text: String, read: F) -> Result<Vec<u8>, String>
    where
        F: Future<Output = Vec<u8>>,
    {
        let Branch { onward, combined, moved, as_it_is, at } = self;
        let (rows, chunks) = RowStream::new(Statement::Text(text));
        if as_it_is {
            // For a scan that may not wait: past the union's own client too.
            let to = onward.to.clone();
            rows.rest_to(Box::new(move |chunk: &[u8]| to.put_aside(chunk)));
        }
        let put = async {
            // Dropped with the first error: the scan ends at its next chunk.
            let mut chunks = chunks;
            while let Some(chunk) = chunks.recv().await {
                onward.put(combined, &moved(chunk)?, at).await?;
            }
            Ok::<(), String>(())
        };
        let read = async { rows.settle(read.await) };
        let (answer, put) = tokio::join!(rows.clone().over(read), put);
        put?;
        Ok(answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;
    use crate::core::row::row::{Column, Row, RowColumns};

    fn row(n: i32) -> Vec<u8> {
        let mut data = crate::memory_pool::MEMORY_POOL.acquire(4);
        data.into_slice_mut().copy_from_slice(&n.to_le_bytes());
        let mut columns = RowColumns::new();
        columns.push(Column { schema_id: 0, data, column_type: DbType::I32 });
        let mut out = Vec::new();
        Row { position: 0, columns, length: 0 }.extend_serialized(&mut out);
        out
    }

    fn union_of(sql: &str) -> Combined {
        let parts = crate::core::rql::join::split_union(sql).unwrap().unwrap();
        Combined::new(&parts, Vec::new(), Vec::new(), &[Some("a".to_string())], vec![2u8]).unwrap()
    }

    /// Rows go on in the order of the branches; all after one the client was
    /// not given are in the answer.
    #[tokio::test]
    async fn rows_go_on_or_stay_in_the_answer() {
        let mut all = union_of("SELECT a FROM t UNION ALL SELECT a FROM u");
        assert!(all.passes_on());
        assert!(!union_of("SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY a").passes_on());
        assert!(!union_of("SELECT a FROM t UNION ALL SELECT a FROM u LIMIT 3").passes_on());

        let (to, mut client) = RowStream::new(Statement::Learned);
        let mut onward = Onward::new(to.clone());
        to.gathered(crate::core::row::row_stream::threshold());
        onward.put(&mut all, &[row(1), row(2)].concat(), 0).await.unwrap();
        assert_eq!(client.try_recv().unwrap(), [row(1), row(2)].concat());
        to.wait_no_more();
        onward.put(&mut all, &row(3), 1).await.unwrap();
        onward.put(&mut all, &row(4), 1).await.unwrap();
        assert!(client.try_recv().is_err());
        assert_eq!(all.finish().unwrap(), [vec![2u8], row(3), row(4)].concat());

        // Under a limit they are counted here.
        let mut some = union_of("SELECT a FROM t UNION ALL SELECT a FROM u LIMIT 3");
        assert!(some.is_unsorted());
        let (to, mut client) = RowStream::new(Statement::Learned);
        to.gathered(crate::core::row::row_stream::threshold());
        let mut onward = Onward::kept(to);
        onward.put(&mut some, &[row(1), row(2)].concat(), 0).await.unwrap();
        assert!(!some.is_full());
        onward.put(&mut some, &[row(3), row(4)].concat(), 1).await.unwrap();
        assert!(some.is_full() && client.try_recv().is_err());
        assert_eq!(some.finish().unwrap(), [vec![2u8], row(1), row(2), row(3)].concat());
    }

    /// A branch whose rows cannot be put to the others fails the union.
    #[tokio::test]
    async fn a_row_of_another_type_fails_the_read() {
        let mut all = union_of("SELECT a FROM t UNION ALL SELECT a FROM u");
        let (to, _client) = RowStream::new(Statement::Learned);
        let mut onward = Onward::new(to);
        let moved = |_: Vec<u8>| -> Result<Vec<u8>, String> { Err("no such row".to_string()) };
        let branch = Branch { onward: &mut onward, combined: &mut all, moved: &moved, as_it_is: false, at: 0 };
        let read = async {
            crate::core::row::row_stream::claim(|of| *of == Statement::Text("SELECT a FROM t".into()));
            let stream = crate::core::row::row_stream::take_claimed().expect("the branch's own");
            assert!(matches!(stream.offer(row(1)).await, Offered::Sent));
            vec![2u8]
        };
        assert_eq!(branch.over("SELECT a FROM t".to_string(), read).await, Err("no such row".to_string()));
    }
}
