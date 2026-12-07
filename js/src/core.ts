/**
 * The runtime-neutral part of the package: everything but the socket. Use it
 * with a transport of your own (`new Client(config, transport)`, or
 * `createOrm(config, transport)`).
 */
export {
  Client, Transaction,
  type Executor, type QueryOptions, type QueryResult, type TransactionOptions, type StreamOptions, type BulkInsertOptions, type ServerVersion,
} from './core/client.js';
export type { ClientConfig, PoolOptions, QueryEvent, HostAddress } from './core/config.js';
export { RasterizedDbError, NotFoundError, type ErrorKind } from './core/errors.js';
export { sql, raw, join, empty, Sql } from './core/sql.js';
export { IntervalValue } from './core/literals.js';
export type { Interval, BigIntMode, DecodeOptions } from './core/values.js';
export type { Notice, Statement } from './core/protocol.js';
export type { Transport, Channel, ConnectTarget, TlsOptions } from './transport/types.js';
export { UNIX_BINDING } from './transport/types.js';

export {
  model, one, many, Model, Column, Relation,
  int, smallint, bigint, real, float, double, decimal, text, varchar, boolean, uuid,
  timestamp, timestampNoTz, date, time, interval, json, jsonb, bytes, enumType, enumColumn, EnumType,
  type AnySchema, type ModelOptions, type JsonValue, type ColumnKind,
} from './orm/schema.js';
export {
  createOrm, QueryPromise,
  type OrmClient, type OrmMethods, type OrmOptions, type Delegate, type Extension, type Middleware, type QueryHook, type ComputedField,
} from './orm/client.js';
export type { DiffOptions, SchemaDiff, Migration } from './orm/migrate.js';
export type * from './orm/types.js';
export { streamChannel } from './transport/streams.js';
export { websocketTransport } from './transport/websocket.js';
