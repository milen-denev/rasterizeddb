use std::fmt;

use rastcp::error::RastcpError;

/// Everything a call can fail with.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The connection failed: it could not be opened, it closed, or the answer
    /// did not come within the timeout. The statement may or may not have
    /// run; nothing is sent again.
    Transport(RastcpError),
    /// The server ran the statement, or tried to, and refused it. The text is
    /// the server's own message.
    Server(String),
    /// The server's answer could not be read: an unknown result tag, or row
    /// bytes whose lengths do not add up.
    Protocol(String),
    /// A statement's parameters could not be rendered: a placeholder with no
    /// value, or a value no literal can carry (text holding a NUL).
    Param(String),
    /// A column could not be read as the type asked for.
    Column {
        /// The column's position, from 0.
        index: usize,
        /// What was wrong with it.
        message: String,
    },
    /// Refused before anything was sent: a statement the native protocol
    /// cannot run as written (a second statement in one text, transaction
    /// control), or an operation the model or argument does not allow.
    Unsupported(String),
    /// A statement expected to return exactly one row, or at most one,
    /// returned some other number of rows.
    RowCount {
        /// How many were expected: `"exactly 1"` or `"at most 1"`.
        expected: &'static str,
        /// How many there were.
        got: usize,
    },
    /// A [`Transaction`](crate::Transaction)'s connection failed, was closed
    /// by the server (it closes a connection idle for 30 s), or was left
    /// unusable by a statement whose future was dropped before its answer
    /// came. The transaction is over and nothing is sent again: the server
    /// rolls a transaction back when its connection ends, so it did not
    /// commit, unless `commit_outcome_unknown` says the failure came during
    /// COMMIT, after which it may or may not have.
    TransactionLost {
        /// The connection failed while COMMIT was in flight: the server may
        /// have committed before it went, and nothing on this side can tell.
        commit_outcome_unknown: bool,
        /// What happened.
        message: String,
    },
    /// A write lost a race it was told to detect: an ORM write of a model
    /// with a `#[rdb(version)]` column found the row at another version
    /// than the one it was read at, or an `update_many` found a row gone.
    /// Nothing was written. Read the rows again and retry, or give up.
    Conflict(String),
    /// A model's [`ModelHooks::validate`](crate::orm::ModelHooks::validate)
    /// refused the row: nothing was sent. The text names the table and says
    /// what was wrong.
    Invalid(String),
    /// A shard a router needs is marked down by its health check, or could
    /// not be reached. Nothing was sent to it.
    ShardDown {
        /// The shard's id in the map.
        shard: u32,
        /// What failed.
        message: String,
    },
    /// The router's shard map is older than a shard's: a tenant may have
    /// moved. Reload the map (`Router::reload`) and retry.
    MapStale(String),
    /// A server behind a shard's address is not that shard: its identity
    /// row names another cluster or shard, or another map at the same
    /// epoch. Nothing is routed to it.
    IdentityMismatch(String),
    /// A write or delete sent to several shards failed on some after
    /// committing on others: each shard's part commits on its own.
    FanOutPartial {
        /// The shards whose part committed.
        applied: Vec<u32>,
        /// The shards whose part failed, with why.
        failed: Vec<(u32, String)>,
    },
    /// The call would touch rows on more than one shard, or rows of models
    /// that do not live on one shard together: refused before anything was
    /// sent.
    CrossShard(String),
    /// A router was given a query with no shard key it can route by: filter
    /// on the model's shard column, or say `on_shard(key)` or
    /// `all_shards()`.
    NeedsRouteKey(String),
    /// A file on this side could not be read or written, or is not what it
    /// should be (a `.crdb` file whose hash does not match). The text names
    /// the file.
    File(String),
}

impl Error {
    pub(crate) fn column(index: usize, message: impl Into<String>) -> Self {
        Error::Column {
            index,
            message: message.into(),
        }
    }

    /// Whether the connection failed, as opposed to the server answering with
    /// an error. Only then can the statement's fate be unknown. A
    /// transaction whose connection failed ([`Error::TransactionLost`]) is
    /// one too.
    pub fn is_transport(&self) -> bool {
        matches!(self, Error::Transport(_) | Error::TransactionLost { .. })
    }

    /// Whether a transaction's connection was lost ([`Error::TransactionLost`]).
    pub fn is_transaction_lost(&self) -> bool {
        matches!(self, Error::TransactionLost { .. })
    }

    /// Whether a COMMIT's connection failed before its answer came, so the
    /// transaction may or may not have committed. Never retried by
    /// [`Client::transaction`](crate::Client::transaction).
    pub fn is_commit_outcome_unknown(&self) -> bool {
        matches!(
            self,
            Error::TransactionLost {
                commit_outcome_unknown: true,
                ..
            }
        )
    }

    /// Whether the server abandoned the statement at its request timeout
    /// (`--rdb-request-timeout`, 30 s by default) without stopping it.
    /// Whether a write had taken effect is unknown, as for any
    /// [`Error::Transport`]. A server that stops its statements itself
    /// answers [`Error::is_statement_timeout`] instead.
    pub fn is_server_timeout(&self) -> bool {
        matches!(self, Error::Transport(RastcpError::HandlerTimeout))
    }

    /// Whether the server stopped the statement at its statement timeout
    /// (SQLSTATE `57014`): its request timeout, `--rdb-request-timeout`
    /// (30 s by default), or a transaction's `SET statement_timeout`.
    /// Nothing of it took effect, and the connection goes on; inside a
    /// transaction the transaction is failed, as by any failed statement
    /// (later statements `25P02` until it rolls back).
    pub fn is_statement_timeout(&self) -> bool {
        self.sqlstate() == Some("57014")
    }

    /// Whether nothing came back in time on this side: the connection could
    /// not be opened, logged in to, or answered within
    /// [`Options::timeout`](crate::Options::timeout) (or the 10 s a login
    /// has). The statement may or may not have run, and if it did it may
    /// still be running on the server: a timeout here does not stop it. See
    /// [`Error::is_server_timeout`] for the server's own timeout.
    pub fn is_timeout(&self) -> bool {
        matches!(self, Error::Transport(RastcpError::ConnectionTimeout))
    }

    /// Whether an answer was longer than
    /// [`Options::max_message_size`](crate::Options::max_message_size). The
    /// statement ran; its answer was not read, and the connection it came on
    /// was closed (the next statement opens another). Select fewer rows or
    /// columns at once, page with `LIMIT`, or raise the limit.
    pub fn is_message_too_large(&self) -> bool {
        matches!(self, Error::Transport(RastcpError::MessageTooLarge { .. }))
    }

    /// Whether a ledger table or vault refused the statement because a
    /// row is still within its retention, a legal hold stands, or a vault
    /// secret is disabled, expired or purge-protected (SQLSTATE 55000).
    pub fn is_ledger_locked(&self) -> bool {
        self.sqlstate() == Some("55000")
    }

    /// Whether a ledger table, a vault, or the ledger's chain failed its own
    /// checks: a policy, a keyring or a sealed value that does not verify
    /// (SQLSTATE XX001, `data_corrupted`). Not a statement to retry.
    pub fn is_ledger_tampered(&self) -> bool {
        self.sqlstate() == Some("XX001")
    }

    /// Whether the connection closed or broke under the statement, rather
    /// than timing out or being refused: the server restarted or dropped
    /// it, or another request's failure ended the connection they shared.
    /// The statement may or may not have run. A lost transaction
    /// ([`Error::TransactionLost`]) is one too.
    pub fn is_connection_lost(&self) -> bool {
        matches!(
            self,
            Error::Transport(RastcpError::ConnectionClosed | RastcpError::Io(_))
                | Error::TransactionLost { .. }
        )
    }

    /// Whether [`connect`](crate::Client::connect) failed because it named a
    /// database ([`Options::database`](crate::Options::database)) and the
    /// server may predate database selection over the native protocol. Such
    /// a server serves only its default database there; a caller that can
    /// live with that may connect again naming none, and check which
    /// database it got (`SELECT current_database()`).
    pub fn may_predate_database_selection(&self) -> bool {
        match self {
            Error::Transport(RastcpError::AuthenticationError(message)) => {
                message.contains(crate::login::PREDATES_DATABASE_SELECTION)
            }
            _ => false,
        }
    }

    /// The SQLSTATE the server gave, when it gave one.
    ///
    /// The server ends each error message with `(SQLSTATE xxxxx)`, the
    /// code PostgreSQL's protocol would carry for it (`23505` for a unique
    /// violation, `42P01` for a missing table); that code is returned. A
    /// server older than 1.3 coded only errors inside a transaction and a
    /// few others, and this is `None` for the rest.
    pub fn sqlstate(&self) -> Option<&str> {
        let message = self.server_message()?;
        let rest = message.strip_suffix(')')?;
        let at = rest.rfind("(SQLSTATE ")?;
        let code = &rest[at + "(SQLSTATE ".len()..];
        (code.len() == 5 && code.bytes().all(|b| b.is_ascii_alphanumeric())).then_some(code)
    }

    /// Whether the server refused a statement for a conflict with a
    /// concurrent transaction (`40001`, serialization_failure): the whole
    /// transaction may succeed if run again.
    pub fn is_serialization_failure(&self) -> bool {
        self.sqlstate() == Some("40001")
    }

    /// Whether the server chose this transaction as a deadlock's victim
    /// (`40P01`): the whole transaction may succeed if run again.
    pub fn is_deadlock(&self) -> bool {
        self.sqlstate() == Some("40P01")
    }

    /// Whether running the whole transaction again may succeed: a
    /// serialization failure or a deadlock. What
    /// [`Client::transaction`](crate::Client::transaction) retries on.
    pub fn is_retryable(&self) -> bool {
        self.is_serialization_failure() || self.is_deadlock()
    }

    /// The server's message, when the server refused the statement.
    pub fn server_message(&self) -> Option<&str> {
        match self {
            Error::Server(message) => Some(message),
            _ => None,
        }
    }

    /// Whether the server refused a write for breaking a unique or primary
    /// key. The native protocol carries no SQLSTATE, so this reads the
    /// server's message.
    pub fn is_unique_violation(&self) -> bool {
        self.server_message().is_some_and(|m| {
            let m = m.to_ascii_lowercase();
            m.contains("duplicate") && (m.contains("unique") || m.contains("primary key"))
        })
    }

    /// Whether a versioned write found the row changed: [`Error::Conflict`].
    pub fn is_conflict(&self) -> bool {
        matches!(self, Error::Conflict(_))
    }

    /// Whether a model's validation refused the row: [`Error::Invalid`].
    pub fn is_invalid(&self) -> bool {
        matches!(self, Error::Invalid(_))
    }

    /// Whether a `fetch_one` found no row.
    pub fn is_no_rows(&self) -> bool {
        matches!(self, Error::RowCount { got: 0, .. })
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Transport(e) => write!(f, "transport: {e}"),
            Error::Server(message) => write!(f, "server: {message}"),
            Error::Protocol(message) => write!(f, "protocol: {message}"),
            Error::Param(message) => write!(f, "parameter: {message}"),
            Error::Column { index, message } => write!(f, "column {index}: {message}"),
            Error::Unsupported(message) => write!(f, "unsupported: {message}"),
            Error::TransactionLost {
                commit_outcome_unknown,
                message,
            } => {
                if *commit_outcome_unknown {
                    write!(
                        f,
                        "transaction lost during COMMIT, which may or may not have committed: {message}"
                    )
                } else {
                    write!(f, "transaction lost (the server rolled it back): {message}")
                }
            }
            Error::Conflict(message) => write!(f, "conflict: {message}"),
            Error::Invalid(message) => write!(f, "invalid: {message}"),
            Error::ShardDown { shard, message } => write!(f, "shard {shard} is down: {message}"),
            Error::MapStale(message) => write!(f, "shard map is stale: {message}"),
            Error::IdentityMismatch(message) => write!(f, "shard identity mismatch: {message}"),
            Error::FanOutPartial { applied, failed } => {
                write!(f, "applied on shards {applied:?}; failed on")?;
                for (shard, why) in failed {
                    write!(f, " {shard} ({why})")?;
                }
                Ok(())
            }
            Error::CrossShard(message) => write!(f, "cross-shard: {message}"),
            Error::NeedsRouteKey(message) => write!(f, "no route key: {message}"),
            Error::File(message) => write!(f, "{message}"),
            Error::RowCount { expected, got } => {
                write!(
                    f,
                    "expected {expected} row(s), the statement returned {got}"
                )
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Transport(e) => Some(e),
            _ => None,
        }
    }
}

impl From<RastcpError> for Error {
    fn from(e: RastcpError) -> Self {
        Error::Transport(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_transport_failure_answers_one_question() {
        let timeout = Error::Transport(RastcpError::ConnectionTimeout);
        let large = Error::Transport(RastcpError::MessageTooLarge { len: 9, max: 8 });
        let closed = Error::Transport(RastcpError::ConnectionClosed);
        let lost = Error::TransactionLost {
            commit_outcome_unknown: false,
            message: String::new(),
        };
        let server = Error::Server("no".into());

        assert!(timeout.is_timeout() && !timeout.is_message_too_large() && !timeout.is_connection_lost());
        assert!(large.is_message_too_large() && !large.is_timeout() && !large.is_connection_lost());
        assert!(closed.is_connection_lost() && !closed.is_timeout());
        assert!(lost.is_connection_lost());
        assert!(!server.is_timeout() && !server.is_message_too_large() && !server.is_connection_lost());
    }
}
