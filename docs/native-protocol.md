# The native protocol

What a client of the native listener (`--rdb-addr`/`--rdb-port`, default 61170, or `--rdb-socket`) puts
on the wire. Two clients are written against this page: [`rasterizeddb_client`](../rasterizeddb_client/README.md)
(Rust) and [`RasterizedDb.Data`](../dotnet/README.md) (.NET). The transport underneath is
[rastcp](../rastcp/README.md); the sources named in each section are the authority.

## Transport

| | TCP | unix socket |
|---|---|---|
| encryption | TLS 1.3 | none (the socket file's permissions decide who connects) |
| protocol name | ALPN `rastcp/1` or `rastcp/2` | the same eight bytes, sent first |
| channel binding | RFC 9266 `tls-exporter`: 32 bytes, label `EXPORTER-Channel-Binding`, empty context | the 32 bytes `rastcp unix socket: no exporter.` |

**`rastcp/1`** — a frame is `[u32 length][payload]`, little endian. Requests are answered one at a
time, in order. The connection can hold a transaction block, temporary tables and sequence state.

**`rastcp/2`** — a frame is `[u32 length][u32 id][u8 kind][payload]`; the length counts the payload
only. The client chooses `id`, the answer returns it, and answers come in any order. Kind 0 is a
request or its answer, 1 "the handler timed out", 2 "the handler failed" (the payload is a message).
Transaction control is refused on it (`0A000`): its requests come from unrelated callers.

The server never sends a frame nobody asked for. It closes a connection that has been quiet for its
request timeout (30 s).

## Login

Runs once per connection, before any request, in plain `[u32 length][payload]` frames on either
protocol (at most 64 KiB each). A listener under `trust` runs no exchange: the client sends nothing.

```
client: [0x01][version][u16 user length][user]            version 1
        [0x01][2][u16 user][user][u16 database][database]  version 2: names the database
server: [0x00]            let in (peer login)
        [0x01]            a password exchange follows
        [0xFF][message]   refused
```

A password login is SCRAM-SHA-256 with `p=tls-exporter` and the channel binding above:

```
client: [0x02][client-first]      p=tls-exporter,,n=<user>,r=<nonce>
server: [0x02][server-first]      r=<nonce>,s=<salt>,i=<iterations>
client: [0x03][client-final]      c=<base64(gs2 header + binding)>,r=<nonce>,p=<proof>
server: [0x00][server-final]      v=<server signature>, which the client must check
```

## A statement and its answer

A request is a statement's UTF-8 text: one statement (a second, after a `;`, is refused whole). There
is no Bind message, so values are written into the text as literals by the client.

An answer's first byte says what follows:

| byte | |
|---|---|
| 0 | done; optionally a `u64` count |
| 1 | a `u64` count of rows affected |
| 2 | rows, back to back |
| 3 | an error: its message, ending in ` (SQLSTATE xxxxx)` when the server knew a code. A gateway's own errors begin with the code instead: `57P03: message` |
| 4 | PostgreSQL backend messages (the simple-query form, below) |
| 5 | notices, then one of 0 to 3 (only on a connection that asked for them) |

The message of a broken key or check ends with the key or the row, as much of it as the role may
read: `…"t_pkey": key (id)=(1) already exists (SQLSTATE 23505)`,
`…"t_n_check": failing row contains (3, -1) (SQLSTATE 23514)`.

A row is `[u32 payload length]`, then per column `[u64 size][u64 schema id][data][u8 type tag]`.
There are **no column names**: column *i* is item *i* of the select list. Tags and their data, all
little endian unless said: 2/3/4 `smallint`/`integer`/`bigint`; 9 unsigned 64-bit; 5 128-bit; 11/12
`real`/`double precision`; 14 text; 16 `boolean`; 17 `uuid` (16 bytes, network order); 19 `numeric`
(`i128` unscaled value, then one byte of scale); 20 `bytea`; 21 an array (PostgreSQL's binary array
framing around text elements); 23 `jsonb` and 47 `json` as JSON text; 15 `timestamptz` and 46
`timestamp` (`i64` microseconds since the Unix epoch); 29 `date` (big-endian `i32` days since
2000-01-01); 30 `time` (big-endian `i64` microseconds); 24 `interval` (big-endian microseconds, days,
months); 253 NULL (trust the tag: the data may not be empty).

## Marked requests

A request whose first byte is `0x01` is not a statement. Each was chosen so that a server without it
refuses it and runs nothing: an older server reads the `;` as two statements (answer 3), a newer one
that lacks the request answers `0A000` in the simple-query form. A client treats either as "not
supported" and carries on as before.

| request | answer | |
|---|---|---|
| `\x01DATABASE;<name>` | simple-query form | Selects the database of a connection that ran no login exchange. Only before the connection's first statement. |
| `\x01ROLE;<role>[\x1f<database>]` | simple-query form | Names the role a trust connection runs as (and optionally its database). Only before the first statement. |
| `\x01NOTICES;` | simple-query form | From here on, an answer that has notices carries them (answer 5). |
| `\x01APPLICATION;<name>` | simple-query form | What the client calls itself: the connection's `application_name` in `pg_stat_activity`, its first 63 bytes, until a `SET` (`rastcp` when it never says). Once, before the first statement. New in 1.3.0; `Client::connect_named` in the Rust client. |
| `\x01EXEC;…` | as a statement | A statement's text and its values apart (below). |
| `\x01SIMPLE[:options];<statements>` | answer 4 | The simple-query form (below). |
| `\x01CANCEL;<token>` | simple-query form, tag `CANCEL 1` or `CANCEL 0` | Stops the statement running under `<token>` (a simple query's `cancel=<token>`, or a cancelable request's), for the same user. |
| `\x01CANCELABLE:<token>;<request>` | as the request it wraps | A statement, or its `EXEC` form, that a `CANCEL` can stop (below). |
| `\x01DESCRIBE;<statement>` | simple-query form | Names a statement's result columns without running it (below). |

Setup requests (`DATABASE` or `ROLE`, then `APPLICATION` if the client was given a name, then `NOTICES`) go out after the login and before anything else,
on every connection a client opens, reconnects included. On `rastcp/2` they are ordinary frames with id 0.

### `\x01EXEC;` — text and values apart

```
u32 sql length, sql (UTF-8, with its $n placeholders)
u16 literal count, per literal: u32 length, bytes     parameter n is literal n-1, as the SQL literal
                                                       the client would have written; empty = unused
u16 span count, per span: u32 start, u32 end, u16 literal     where each placeholder sits in the sql
```

Spans are ascending, disjoint, on character boundaries, each naming a non-empty literal. The server
splices the literals in, so what runs is the text the client would have sent; what it gains is the
statement's shape, ready made, to answer from a parse it has learned. A bare `5` is an `integer` to the
server, so a client that knows a value's type writes the cast on the placeholder in the sql
(`$1::numeric / 2`) where no column says the type, and leaves it bare beside a column, where a key lookup
reads it. A client asks once whether the
server knows the form (an `EXEC` of `SELECT 1` answers 2) and otherwise sends text. A statement that
would render past 8 MiB is sent as text.

### `\x01SIMPLE;` — the simple-query form

The statements run as a PostgreSQL client's simple query does (several are one implicit transaction;
`WITH` and derived tables work) and the answer is byte 4 followed by the messages pgwire would send:
`T` RowDescription (names, type OIDs), `D` DataRow (every cell as text), `C` CommandComplete, `E`
ErrorResponse, `N` NoticeResponse, and a final `Z` ReadyForQuery whose status byte is `I`, `T` (a
block is open) or `E` (a failed block). Options go between `SIMPLE` and `;`, comma separated:
`cancel=<token>` (1 to 64 of `[A-Za-z0-9_-]`, unique per running query) and `rows=<n>` (at most *n*
rows of each result are sent; the command tag still counts them all). An option the server does not
know refuses the request.

On `rastcp/1` a block opened here, or by a native `BEGIN`, lasts until it is ended: native statements
and simple queries on the connection all run inside it. On `rastcp/2` a block must end in the request
that began it.

A message `S` (ParameterStatus: a name and a value, each ending in a NUL) may stand anywhere in an
answer of this form, the answers to `NOTICES`, `DATABASE` and `ROLE` included, and holds for the
connection. A client ignores a name it does not know. One is defined: `rdb.refusals` = `exact`, from a
gateway whose `57P03` always means that nothing of the statement ran. Without it `57P03` may also
stand for a statement whose fate is not known, so a client runs it again only when it saw the message
(the clients' "safe to retry": `safeToRetry`, `IsSafeToRetry`, `is_safe_to_retry()`).

### The session

A `rastcp/1` connection is one session: settings, a role taken with `SET ROLE`, prepared statements,
advisory locks and temporary tables last from one request to the next, in either form of request. They
end with `RESET`, `DISCARD ALL` or the connection. A `SET` made inside a block ends with the block, even
on `COMMIT`; a prepared statement, a temporary table and a session's advisory lock do not. So a pool
sends `DISCARD ALL`, or closes the connection, when a statement changed the session, before it lends the
connection to another caller. The Rust, JavaScript and .NET clients close it.

A `rastcp/2` connection keeps nothing but its temporary tables between requests. A request whose one
statement would only matter to the next (`SET`, `PREPARE`, `pg_advisory_lock`) is refused with `0A000`,
and nothing is kept of it. `EXPLAIN` answers on both.

`LISTEN` and `COPY … FROM STDIN` are refused with `0A000` on both. A session ended by
`pg_terminate_backend` answers `57P01` to every request; the client opens a new connection.

Behind a gateway a connection outlives a restart of its shard, with its settings and its `PREPARE`d
statements. One that had a temporary table or sequence, an advisory lock or a `WITH HOLD` cursor is closed instead
(`57P01`; `session_state_lost`, [gateway.md](gateway.md)).

### `\x01CANCELABLE:` — a native statement that can be stopped

```
request:  \x01CANCELABLE:<token>;SELECT …          or   \x01CANCELABLE:<token>;\x01EXEC;…
answer:   what the wrapped request answers alone
cancel:   \x01CANCEL;<token>      on another connection (or another id of a rastcp/2 one), same user
```

The token is the simple query's: 1 to 64 of `[A-Za-z0-9_-]`, unique among the user's running
statements (a second request under a token still running is refused, `08P01`, and not run). It names
the statement from the moment the server starts it until it has answered. A `CANCEL` in that window
answers `CANCEL 1` and the statement ends with answer 3, its message ending in ` (SQLSTATE 57014)`;
the connection, and a transaction block it holds, go on (the block as after any failed statement). A
`CANCEL` before the statement has started, or after it has answered, answers `CANCEL 0` and stops
nothing, so a client that wants a statement stopped asks again until it is answered. A malformed token
is refused with `22023`.

A client asks once whether the server knows the form (`\x01CANCELABLE:<token>;SELECT 1` answers 2);
a server without it refuses the request as it refuses any marked request it does not know.

### Limits on a running statement (1.2.7)

A native statement is held to the same limits a PostgreSQL one is:

- **`--statement-timeout-ms`** (and a role's or session's `statement_timeout`) ends a native
  statement past its deadline, with answer 3 and `57014`, as over the PostgreSQL protocol. It holds
  on sessions a gateway opens to a shard too. Before 1.2.7 a native statement ran to the end.
- **A client that goes away stops its statement.** The server notices the connection close while
  the statement runs and cancels it, as PostgreSQL does at its next check: a `CREATE INDEX` or a
  scan left behind by a killed client no longer holds its table's lock until it finishes. A shard
  told by the gateway that a session closed (`CloseSession`) stops that session's statement the
  same way.
- **The log says what overran.** A statement still running 10 s past its deadline, or 30 minutes
  into one with no deadline, is logged once at `warn`: its pid, protocol, role, database, how long
  it has run and its limit, and the first 300 characters of its text with every literal blanked. A
  shutdown that cannot drain logs every statement still running the same way.

### `\x01DESCRIBE;` — column names for a native answer

Native rows carry no names, so a client that needs them (reading by name, a schema table) asks:

```
request:  \x01DESCRIBE;SELECT id, "Label", price AS cost FROM t WHERE id = $1
answer:   [4] T(RowDescription: id, Label, cost with their type OIDs)  Z(status)
```

The statement is sent with its `$n` placeholders as written; no values are needed. The answer is the
RowDescription pgwire sends when the same statement is prepared and described, followed by
ReadyForQuery with the connection's transaction status, and no rows. A statement that returns no rows
answers `C` with the tag `DESCRIBE` and no description, and so may one the server cannot describe (a
table that does not exist): its error is the statement's own, when it is run. A write with `RETURNING`
is described by the columns it returns.

Nothing runs: a write with `RETURNING` is as safe to describe as a `SELECT`, and an open block, failed
or not, is neither read nor changed. A client describes a statement once and keeps the names by
statement text. Against a server without the request (see the fallbacks above) there are no names,
which is what such a client had before.
