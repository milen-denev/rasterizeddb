/**
 * The types of the query API, worked out from the models: what a `where`
 * may say, what `data` must hold, and what each call returns given its
 * `select` and `include`.
 */
import type { AnySchema, Column, Model, ModelDefinition, Relation } from './schema.js';

export type Simplify<T> = { [K in keyof T]: T[K] } & {};

type Def<M> = M extends Model<infer D> ? D : never;

/** The scalar fields of a model. */
export type FieldsOf<M> = { [K in keyof Def<M> as Def<M>[K] extends Column<any, any, any> ? K : never]: Def<M>[K] };
/** The relations of a model. */
export type RelationsOf<M> = { [K in keyof Def<M> as Def<M>[K] extends Relation<any, any, any> ? K : never]: Def<M>[K] };

export type ValueOf<C> = C extends Column<infer T, infer N, any> ? (N extends true ? T | null : T) : never;
type BaseOf<C> = C extends Column<infer T, any, any> ? T : never;

/** A row of a model: every scalar field. */
export type Row<M> = Simplify<{ -readonly [K in keyof FieldsOf<M>]: ValueOf<FieldsOf<M>[K]> }>;

type TargetOf<S extends AnySchema, R> = R extends Relation<any, infer T, any> ? (T extends keyof S ? S[T] : never) : never;

// ----------------------------------------------------------------- where

type StringFilter = {
  contains?: string;
  startsWith?: string;
  endsWith?: string;
  /** `insensitive` compares without regard to case. */
  mode?: 'default' | 'insensitive';
};

type ArrayFilter<E> = {
  has?: E | null;
  hasEvery?: readonly E[];
  hasSome?: readonly E[];
  isEmpty?: boolean;
};

export type ScalarFilter<T> = {
  equals?: T | null;
  not?: T | null | ScalarFilter<T>;
  in?: readonly T[];
  notIn?: readonly T[];
  lt?: T;
  lte?: T;
  gt?: T;
  gte?: T;
} & ([T] extends [string] ? StringFilter : {}) & ([T] extends [readonly (infer E)[]] ? ArrayFilter<E> : {});

type FieldWhere<C> = ValueOf<C> | ScalarFilter<BaseOf<C>>;

type RelationWhere<S extends AnySchema, R> =
  R extends Relation<'many', any, any>
    ? { some?: Where<S, TargetOf<S, R>>; every?: Where<S, TargetOf<S, R>>; none?: Where<S, TargetOf<S, R>> }
    : Where<S, TargetOf<S, R>> | null | { is?: Where<S, TargetOf<S, R>> | null; isNot?: Where<S, TargetOf<S, R>> | null };

export type Where<S extends AnySchema, M> = {
  [K in keyof FieldsOf<M>]?: FieldWhere<FieldsOf<M>[K]>;
} & {
  [K in keyof RelationsOf<M>]?: RelationWhere<S, RelationsOf<M>[K]>;
} & {
  AND?: Where<S, M> | readonly Where<S, M>[];
  OR?: readonly Where<S, M>[];
  NOT?: Where<S, M> | readonly Where<S, M>[];
};

// ------------------------------------------------------------- ordering

export type SortOrder = 'asc' | 'desc';
export type OrderBy<M> =
  | { [K in keyof FieldsOf<M>]?: SortOrder | { sort: SortOrder; nulls?: 'first' | 'last' } }
  | readonly { [K in keyof FieldsOf<M>]?: SortOrder | { sort: SortOrder; nulls?: 'first' | 'last' } }[];

// ------------------------------------------------------ select & include

type CountSelect<M> = { [K in keyof RelationsOf<M> as RelationsOf<M>[K] extends Relation<'many', any, any> ? K : never]?: boolean };

export type Select<S extends AnySchema, M> = {
  [K in keyof FieldsOf<M>]?: boolean;
} & {
  [K in keyof RelationsOf<M>]?: boolean | RelationArgs<S, RelationsOf<M>[K]>;
} & { _count?: boolean | { select: CountSelect<M> } };

export type Include<S extends AnySchema, M> = {
  [K in keyof RelationsOf<M>]?: boolean | RelationArgs<S, RelationsOf<M>[K]>;
} & { _count?: boolean | { select: CountSelect<M> } };

type RelationArgs<S extends AnySchema, R> =
  R extends Relation<'many', any, any>
    ? {
        select?: Select<S, TargetOf<S, R>>;
        include?: Include<S, TargetOf<S, R>>;
        where?: Where<S, TargetOf<S, R>>;
        orderBy?: OrderBy<TargetOf<S, R>>;
        take?: number;
        skip?: number;
        distinct?: readonly (keyof FieldsOf<TargetOf<S, R>>)[];
      }
    : { select?: Select<S, TargetOf<S, R>>; include?: Include<S, TargetOf<S, R>> };

// --------------------------------------------------------------- results

type Truthy<V> = V extends false | undefined | null ? false : true;

type RelationPayload<S extends AnySchema, R, A> =
  R extends Relation<'many', any, any>
    ? Payload<S, TargetOf<S, R>, A extends object ? A : {}>[]
    : R extends Relation<'one', any, infer Opt>
      ? Payload<S, TargetOf<S, R>, A extends object ? A : {}> | (Opt extends true ? null : never)
      : never;

type CountPayload<M, A> = A extends { select: infer C } ? { -readonly [K in keyof C as Truthy<C[K]> extends true ? K : never]-?: number } : { -readonly [K in keyof CountSelect<M>]-?: number };

type SelectPayload<S extends AnySchema, M, Sel> = {
  -readonly [K in keyof Sel as Truthy<Sel[K]> extends true ? K : never]: K extends keyof FieldsOf<M>
    ? ValueOf<FieldsOf<M>[K]>
    : K extends keyof RelationsOf<M>
      ? RelationPayload<S, RelationsOf<M>[K], Sel[K]>
      : K extends '_count'
        ? CountPayload<M, Sel[K]>
        : never;
};

type IncludePayload<S extends AnySchema, M, Inc> = {
  -readonly [K in keyof Inc as Truthy<Inc[K]> extends true ? K : never]: K extends keyof RelationsOf<M>
    ? RelationPayload<S, RelationsOf<M>[K], Inc[K]>
    : K extends '_count'
      ? CountPayload<M, Inc[K]>
      : never;
};

/** What a read returns for these arguments. */
export type Payload<S extends AnySchema, M, A> = Simplify<
  A extends { select: infer Sel }
    ? Sel extends object
      ? SelectPayload<S, M, Sel>
      : Row<M>
    : A extends { include: infer Inc }
      ? Inc extends object
        ? Row<M> & IncludePayload<S, M, Inc>
        : Row<M>
      : Row<M>
>;

// --------------------------------------------------------------- inputs

type OptionalKeys<M> = {
  [K in keyof FieldsOf<M>]: FieldsOf<M>[K] extends Column<any, infer N, infer D> ? (N extends true ? K : D extends true ? K : never) : never;
}[keyof FieldsOf<M>];
type RequiredKeys<M> = Exclude<keyof FieldsOf<M>, OptionalKeys<M>>;

type NestedCreate<S extends AnySchema, R> =
  R extends Relation<'many', any, any>
    ? { create?: CreateInput<S, TargetOf<S, R>> | readonly CreateInput<S, TargetOf<S, R>>[]; connect?: Where<S, TargetOf<S, R>> | readonly Where<S, TargetOf<S, R>>[] }
    : { create?: CreateInput<S, TargetOf<S, R>>; connect?: Where<S, TargetOf<S, R>> };

/** `data` of a create: required fields, optional ones, and nested writes. */
export type CreateInput<S extends AnySchema, M> = {
  [K in RequiredKeys<M>]: ValueOf<FieldsOf<M>[K]>;
} & {
  [K in OptionalKeys<M>]?: ValueOf<FieldsOf<M>[K]>;
} & {
  [K in keyof RelationsOf<M>]?: NestedCreate<S, RelationsOf<M>[K]>;
};

/** `data` of createMany: scalar fields only. */
export type CreateManyInput<M> = {
  [K in RequiredKeys<M>]: ValueOf<FieldsOf<M>[K]>;
} & {
  [K in OptionalKeys<M>]?: ValueOf<FieldsOf<M>[K]>;
};

type NumberOps<T> = { set?: T; increment?: T; decrement?: T; multiply?: T; divide?: T };
type FieldUpdate<C> =
  | ValueOf<C>
  | { set?: ValueOf<C> }
  | (BaseOf<C> extends number | bigint ? NumberOps<BaseOf<C>> : never)
  | (BaseOf<C> extends readonly (infer E)[] ? { push?: E | readonly E[] } : never);

export type UpdateInput<M> = { [K in keyof FieldsOf<M>]?: FieldUpdate<FieldsOf<M>[K]> };

// ---------------------------------------------------------------- args

export interface FindManyArgs<S extends AnySchema, M> {
  where?: Where<S, M>;
  select?: Select<S, M>;
  include?: Include<S, M>;
  orderBy?: OrderBy<M>;
  /** Rows to return; negative takes from the end of the order. */
  take?: number;
  skip?: number;
  /** Starts at this row, in the order of `orderBy` (Prisma's cursor pagination). */
  cursor?: Where<S, M>;
  distinct?: readonly (keyof FieldsOf<M>)[];
}

export type FindFirstArgs<S extends AnySchema, M> = FindManyArgs<S, M>;

export interface FindUniqueArgs<S extends AnySchema, M> {
  where: Where<S, M>;
  select?: Select<S, M>;
  include?: Include<S, M>;
}

export interface CreateArgs<S extends AnySchema, M> {
  data: CreateInput<S, M>;
  select?: Select<S, M>;
  include?: Include<S, M>;
}

export interface CreateManyArgs<M> {
  data: CreateManyInput<M> | readonly CreateManyInput<M>[];
  /** Rows that would break a unique key are skipped (ON CONFLICT DO NOTHING). */
  skipDuplicates?: boolean;
}

export interface CreateManyAndReturnArgs<S extends AnySchema, M> extends CreateManyArgs<M> {
  select?: Select<S, M>;
}

export interface UpdateArgs<S extends AnySchema, M> {
  where: Where<S, M>;
  data: UpdateInput<M>;
  select?: Select<S, M>;
  include?: Include<S, M>;
}

export interface UpdateManyArgs<S extends AnySchema, M> {
  where?: Where<S, M>;
  data: UpdateInput<M>;
}

export interface UpsertArgs<S extends AnySchema, M> {
  /** Fields of a unique key: the row that is updated when it exists. */
  where: Where<S, M>;
  create: CreateManyInput<M>;
  update: UpdateInput<M>;
  select?: Select<S, M>;
  include?: Include<S, M>;
}

export interface DeleteArgs<S extends AnySchema, M> {
  where: Where<S, M>;
  select?: Select<S, M>;
  include?: Include<S, M>;
}

export interface DeleteManyArgs<S extends AnySchema, M> {
  where?: Where<S, M>;
}

type FieldFlags<M> = { [K in keyof FieldsOf<M>]?: boolean };
type NumericFields<M> = { [K in keyof FieldsOf<M> as BaseOf<FieldsOf<M>[K]> extends number | bigint | string ? K : never]?: boolean };

export interface CountArgs<S extends AnySchema, M> {
  where?: Where<S, M>;
  select?: { _all?: boolean } & FieldFlags<M>;
}

export interface AggregateArgs<S extends AnySchema, M> {
  where?: Where<S, M>;
  _count?: true | ({ _all?: boolean } & FieldFlags<M>);
  _sum?: NumericFields<M>;
  _avg?: NumericFields<M>;
  _min?: FieldFlags<M>;
  _max?: FieldFlags<M>;
}

export interface GroupByArgs<S extends AnySchema, M> extends AggregateArgs<S, M> {
  by: readonly (keyof FieldsOf<M>)[] | keyof FieldsOf<M>;
  orderBy?: OrderBy<M>;
  take?: number;
  skip?: number;
}

type ValueOrNull<M, K> = K extends keyof FieldsOf<M> ? BaseOf<FieldsOf<M>[K]> | null : never;
type SumType<M, K> = K extends keyof FieldsOf<M> ? (BaseOf<FieldsOf<M>[K]> extends bigint ? bigint | null : BaseOf<FieldsOf<M>[K]> extends string ? string | null : number | null) : never;

export type AggregatePayload<M, A> = Simplify<
  (A extends { _count: infer C } ? { _count: C extends true ? number : { -readonly [K in keyof C as Truthy<C[K]> extends true ? K : never]: number } } : {}) &
    (A extends { _sum: infer F } ? { _sum: { -readonly [K in keyof F as Truthy<F[K]> extends true ? K : never]: SumType<M, K> } } : {}) &
    (A extends { _avg: infer F } ? { _avg: { -readonly [K in keyof F as Truthy<F[K]> extends true ? K : never]: number | null } } : {}) &
    (A extends { _min: infer F } ? { _min: { -readonly [K in keyof F as Truthy<F[K]> extends true ? K : never]: ValueOrNull<M, K> } } : {}) &
    (A extends { _max: infer F } ? { _max: { -readonly [K in keyof F as Truthy<F[K]> extends true ? K : never]: ValueOrNull<M, K> } } : {})
>;

type ByKeys<A> = A extends { by: infer B } ? (B extends readonly (infer K)[] ? K : B) : never;

export type GroupByPayload<M, A> = Simplify<{ [K in ByKeys<A> & keyof FieldsOf<M>]: ValueOf<FieldsOf<M>[K]> } & AggregatePayload<M, A>>;

export type CountPayloadOf<M, A> = A extends { select: infer Sel } ? Simplify<{ -readonly [K in keyof Sel as Truthy<Sel[K]> extends true ? K : never]: number }> : number;

export type { ModelDefinition };
