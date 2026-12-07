// Compile-time checks of the inferred types (`npm run check:types`); never run.
import { createClient, model, int, text, timestamp, many, one, jsonb, bigint, decimal, boolean } from '../src/index.js';

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
function expect<T extends true>(_: T) {}

const schema = {
  user: model('users', {
    id: int().id().autoincrement(),
    email: text().unique(),
    name: text().optional(),
    createdAt: timestamp().defaultNow(),
    meta: jsonb<{ tags: string[] }>().optional(),
    points: bigint().default(0n),
    balance: decimal(10, 2).default('0'),
    posts: many('post', { fields: ['id'], references: ['authorId'] }),
  }),
  post: model('posts', {
    id: int().id().autoincrement(),
    title: text(),
    published: boolean().default(false),
    authorId: int(),
    author: one('user', { fields: ['authorId'], references: ['id'] }),
    editor: one('user', { fields: ['authorId'], references: ['id'] }).optional(),
  }),
};

const db = createClient({ url: 'rasterizeddb://x', schema });

async function checks() {
  const all = await db.user.findMany();
  expect<Equal<typeof all, { id: number; email: string; name: string | null; createdAt: Date; meta: { tags: string[] } | null; points: bigint; balance: string }[]>>(true);

  const picked = await db.user.findMany({ select: { id: true, email: true } });
  expect<Equal<typeof picked, { id: number; email: string }[]>>(true);

  const withPosts = await db.user.findFirst({ include: { posts: { select: { title: true } } } });
  expect<Equal<NonNullable<typeof withPosts>['posts'], { title: string }[]>>(true);

  const nested = await db.post.findUniqueOrThrow({ where: { id: 1 }, select: { title: true, author: { select: { email: true } }, editor: true } });
  expect<Equal<typeof nested.author, { email: string }>>(true);
  expect<Equal<NonNullable<typeof nested.editor>['email'], string>>(true);
  expect<Equal<null extends typeof nested.editor ? true : false, true>>(true);

  const counted = await db.user.findMany({ include: { _count: true } });
  expect<Equal<(typeof counted)[number]['_count'], { posts: number }>>(true);

  // A create needs email (required, no default) and nothing else.
  await db.user.create({ data: { email: 'a' } });
  // @ts-expect-error: email is required
  await db.user.create({ data: { name: 'a' } });
  // @ts-expect-error: points is a bigint
  await db.user.create({ data: { email: 'a', points: 'x' } });

  await db.user.update({ where: { id: 1 }, data: { points: { increment: 1n }, name: null } });
  // @ts-expect-error: no such field
  await db.user.findMany({ where: { nope: 1 } });
  await db.user.findMany({ where: { email: { contains: 'x', mode: 'insensitive' }, posts: { some: { published: true } } } });
  // @ts-expect-error: contains is for text
  await db.user.findMany({ where: { id: { contains: 'x' } } });

  const n = await db.user.count();
  expect<Equal<typeof n, number>>(true);
  const agg = await db.user.aggregate({ _count: true, _sum: { points: true }, _avg: { id: true } });
  expect<Equal<typeof agg, { _count: number; _sum: { points: bigint | null }; _avg: { id: number | null } }>>(true);

  const groups = await db.post.groupBy({ by: ['published'], _count: { _all: true } });
  expect<Equal<(typeof groups)[number]['published'], boolean>>(true);

  const [users, posts] = await db.$transaction([db.user.findMany({ select: { id: true } }), db.post.count()]);
  expect<Equal<typeof users, { id: number }[]>>(true);
  expect<Equal<typeof posts, number>>(true);

  const fromTx = await db.$transaction(async (tx) => tx.user.findFirstOrThrow({ select: { email: true } }));
  expect<Equal<typeof fromTx, { email: string }>>(true);
}
void checks;
