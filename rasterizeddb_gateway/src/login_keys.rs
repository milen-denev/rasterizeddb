//! A login's keys, asked for the same way by every front end (PostgreSQL,
//! native, `POST /v1/sql`).
//!
//! How long the answer takes must tell a stranger nothing about the names:
//! - a name no route knows is asked for like one that has a route: one
//!   request, on a shard that has customers, that looks a role up in a
//!   database that is there ([`KeysFrom::of`]);
//! - the shard is asked at every login. Kept keys ([`crate::state::AuthCache`])
//!   answer only when it does not, so a login does not show by its speed
//!   that the role logged in a moment ago;
//! - no answer is acted on before [`LEAST`].

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use rasterizeddb_router::rshard::{AuthKeys, Request};
use rasterizeddb_router::shard_map::ShardMap;

use crate::config::UserRoutingMode;
use crate::hooks::Pin as UserPin;
use crate::state::Shared;

/// The least time a login's keys take. A lookup that finds nothing is
/// quicker than one that does; both are usually done within this.
pub const LEAST: Duration = Duration::from_millis(1);

/// How long a login whose keys are kept waits for the shard before it goes
/// on with those: a shard that restarts does not hold it up for longer.
pub const PATIENCE: Duration = Duration::from_secs(1);

/// How long a login waits for an answer of a shard that took its request (the
/// keys, the session it opens), besides `shard_down_wait_secs` for one that
/// is away: a shard that never answers holds no login for longer.
pub const ANSWERED_IN: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 30 });

/// A login's refusal by its shard that is the client's to hear, with the
/// shard's code: its database's or role's number of connections, a role that
/// is gone, may not connect or whose password is over, a database that is
/// gone, a parameter that is refused. After any other the login goes on, and
/// its first statement opens the session.
pub fn is_refusal(sqlstate: &str) -> bool {
    matches!(sqlstate, "53300" | "28000" | "28P01" | "42501" | "3D000" | "22023")
}

/// Whether a refusal says that the keys the login was proven against are no
/// longer the role's: none are kept for the next one.
pub fn ends_keys(sqlstate: &str) -> bool {
    matches!(sqlstate, "28000" | "28P01")
}

/// Where one login's keys are asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeysFrom {
    /// All are asked at once; the first of them that has the role answers.
    pub shards: Vec<u32>,
    /// The request, encoded.
    pub ask: Vec<u8>,
    database: String,
    role: String,
    /// The request is only for the time it takes: the login has no keys.
    stand_in: bool,
}

/// The keys of a role that is not there.
fn nobody() -> AuthKeys {
    AuthKeys { role_epoch: 0, found: false, can_login: false, iterations: 0, salt: Vec::new(), stored_key: [0; 32], server_key: [0; 32] }
}

impl KeysFrom {
    pub fn of(shared: &Shared, map: &ShardMap, database: &str, role: &str) -> KeysFrom {
        let cfg = &shared.cfg;
        let home = shared.home(map);
        let operators = cfg.api_shard_database.as_str();
        let from = |shards: Vec<u32>, asked: &str, stand_in: bool| KeysFrom {
            shards,
            ask: Request::AuthFetch { database: asked.to_string(), role: role.to_string() }.encode(),
            database: database.to_string(),
            role: role.to_string(),
            stand_in,
        };
        if cfg.user_routing == UserRoutingMode::Off {
            return from(vec![home], database, false);
        }
        let routing = &shared.hooks.user_routing;
        match routing.pin(database, role) {
            // A pinned login proves itself against its shard's roles: its
            // database may live nowhere else.
            UserPin::Shard(id) | UserPin::Paused(id) => from(vec![id], database, false),
            UserPin::None if cfg.user_routing != UserRoutingMode::Require => from(vec![home], database, false),
            // Every shard has the operator's database, routed or not.
            _ if database == operators => from(vec![home], database, false),
            // The operator refused this login by name. Its shard is not known
            // here: all are asked, so that a right password hears the refusal.
            UserPin::Refuse(_) if routing.watch(database, role).is_some() => {
                let mut shards = vec![home];
                shards.extend(map.shards().iter().map(|s| s.id).filter(|id| *id != home));
                from(shards, database, false)
            }
            // No route: no login, whatever a shard says. One shard is asked
            // for the role in the operator's database, which costs it what a
            // customer's costs. A database name keeps its shard, as a real
            // one does, and which it is follows from the gateways' secret.
            _ => {
                let mut used = routing.shards();
                used.retain(|id| map.shard(*id).is_some());
                // (No salt is made of a text that begins with a NUL and holds a second.)
                let shard = if used.is_empty() {
                    home
                } else {
                    let h = crate::scram::hmac(&shared.salt_secret, format!("\0shard\0{database}").as_bytes());
                    let n = u64::from_le_bytes([h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]]);
                    used[(n % used.len() as u64) as usize]
                };
                from(vec![shard], operators, true)
            }
        }
    }

    /// The keys, from what `asking` brings (one answer per shard, in the
    /// order of [`KeysFrom::shards`]), or the kept ones when it brings none.
    pub async fn read<F>(&self, shared: &Shared, asking: F) -> Result<AuthKeys, String>
    where
        F: Future<Output = Vec<Result<AuthKeys, String>>>,
    {
        let least = tokio::time::Instant::now() + LEAST;
        let kept = shared.auth.get(&self.database, &self.role);
        let patience = if kept.is_some() { PATIENCE } else { ANSWERED_IN + shared.cfg.shard_down_wait };
        let answers = match tokio::time::timeout(patience, asking).await {
            Ok(a) => a,
            Err(_) => vec![Err("the shard does not answer".to_string())],
        };
        let keys = match self.pick(answers) {
            Ok(k) => {
                shared.auth.put(&self.database, &self.role, k.clone());
                Ok(k)
            }
            Err(e) => kept.ok_or(e),
        };
        tokio::time::sleep_until(least).await;
        keys
    }

    /// The first answer that has the role, else the last.
    fn pick(&self, answers: Vec<Result<AuthKeys, String>>) -> Result<AuthKeys, String> {
        let mut last = Err("the map has no shards".to_string());
        for a in answers {
            let found = matches!(&a, Ok(k) if k.found);
            last = a;
            if found {
                break;
            }
        }
        // The operator's role is not the one that was asked for.
        if self.stand_in { last.map(|_| nobody()) } else { last }
    }
}

/// Every future's result, in order, all of them run at once.
pub async fn all<F: Future>(calls: Vec<F>) -> Vec<F::Output> {
    let mut running: Vec<Pin<Box<F>>> = Vec::with_capacity(calls.len());
    let mut done: Vec<Option<F::Output>> = Vec::with_capacity(calls.len());
    for c in calls {
        running.push(Box::pin(c));
        done.push(None);
    }
    std::future::poll_fn(|cx| {
        let mut waiting = false;
        for (call, out) in running.iter_mut().zip(done.iter_mut()) {
            if out.is_none() {
                match call.as_mut().poll(cx) {
                    Poll::Ready(v) => *out = Some(v),
                    Poll::Pending => waiting = true,
                }
            }
        }
        if waiting { Poll::Pending } else { Poll::Ready(()) }
    })
    .await;
    done.into_iter().flatten().collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Instant;

    use rasterizeddb_router::ShardInfo;

    use super::*;
    use crate::config::Config;
    use crate::hooks::{RouteWatch, UserRouting};

    /// `shop` is on shard 2 and `barred` is refused by name; nothing else
    /// has a route. Customers are on shards 1 and 2.
    struct Some2;

    impl UserRouting for Some2 {
        fn pin(&self, database: &str, _role: &str) -> UserPin {
            match database {
                "shop" => UserPin::Shard(2),
                "barred" => UserPin::Refuse("kept out".into()),
                _ => UserPin::None,
            }
        }
        fn watch(&self, database: &str, _role: &str) -> Option<Arc<RouteWatch>> {
            matches!(database, "shop" | "barred").then(RouteWatch::new)
        }
        fn shards(&self) -> Vec<u32> {
            vec![1, 2]
        }
    }

    fn shared(mode: UserRoutingMode) -> Shared {
        let mut cfg = Config::default();
        cfg.user_routing = mode;
        let mut s = crate::probe_shared(cfg);
        s.hooks.user_routing = Arc::new(Some2);
        s
    }

    fn map() -> ShardMap {
        let shard = |id: u32| ShardInfo { id, addr: format!("127.0.0.1:{}", 7700 + id), standbys: vec![] };
        ShardMap::initial(1, vec![shard(0), shard(1), shard(2)]).unwrap()
    }

    fn keys(role_epoch: u64) -> AuthKeys {
        AuthKeys { role_epoch, found: true, can_login: true, iterations: 4096, salt: vec![1; 16], stored_key: [3; 32], server_key: [4; 32] }
    }

    fn asked(from: &KeysFrom) -> (String, String) {
        match Request::decode(&from.ask).unwrap() {
            Request::AuthFetch { database, role } => (database, role),
            _ => panic!("another request"),
        }
    }

    #[test]
    fn a_name_without_a_route_costs_one_request_where_customers_are() {
        let (s, m) = (shared(UserRoutingMode::Require), map());
        let known = KeysFrom::of(&s, &m, "shop", "ana");
        assert_eq!((known.shards.clone(), known.stand_in, asked(&known)), (vec![2], false, ("shop".into(), "ana".into())));
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..64 {
            let name = format!("made_up_{i}");
            let from = KeysFrom::of(&s, &m, &name, "ana");
            assert_eq!(from.shards.len(), 1, "one request, as for a known name");
            assert!(from.stand_in);
            assert_eq!(asked(&from), ("postgres".into(), "ana".into()), "a database that is there");
            assert_eq!(from, KeysFrom::of(&s, &m, &name, "ana"), "the same at each try");
            assert_eq!(from.shards, KeysFrom::of(&s, &m, &name, "bob").shards, "one database, one shard");
            seen.extend(from.shards);
        }
        assert_eq!(seen.into_iter().collect::<Vec<_>>(), [1, 2], "never the shard that has no customer");
        // The operator's own database is asked for as itself, and a login
        // refused by name wherever its database may be.
        let own = KeysFrom::of(&s, &m, "postgres", "ana");
        assert_eq!((own.shards.clone(), own.stand_in), (vec![0], false));
        let barred = KeysFrom::of(&s, &m, "barred", "ana");
        assert_eq!((barred.shards.clone(), barred.stand_in), (vec![0, 1, 2], false));
        // Where an unmapped login is routed by statement, the home shard has it.
        let prefer = KeysFrom::of(&shared(UserRoutingMode::Prefer), &m, "made_up", "ana");
        assert_eq!((prefer.shards.clone(), prefer.stand_in), (vec![0], false));
    }

    #[tokio::test]
    async fn a_stand_ins_answer_is_never_the_logins_keys() {
        let (s, m) = (shared(UserRoutingMode::Require), map());
        let from = KeysFrom::of(&s, &m, "made_up", "rasterized");
        let k = from.read(&s, async { vec![Ok(keys(7))] }).await.unwrap();
        assert_eq!(k, nobody());
        assert_eq!(s.auth.get("made_up", "rasterized"), Some(nobody()), "kept as a known role's are");
        assert!(s.auth.get("postgres", "rasterized").is_none());
    }

    #[tokio::test]
    async fn a_login_asks_the_shard_whether_or_not_its_keys_are_kept() {
        let (s, m) = (shared(UserRoutingMode::Require), map());
        let from = KeysFrom::of(&s, &m, "shop", "ana");
        s.auth.put("shop", "ana", keys(1));
        // A quick shard: neither answer is acted on before `LEAST`.
        let began = Instant::now();
        assert_eq!(from.read(&s, async { vec![Ok(keys(2))] }).await.unwrap().role_epoch, 2, "the shard's, not the kept");
        assert!(began.elapsed() >= LEAST);
        s.auth.forget("shop", "ana");
        let began = Instant::now();
        assert_eq!(from.read(&s, async { vec![Ok(keys(3))] }).await.unwrap().role_epoch, 3);
        assert!(began.elapsed() >= LEAST);
        // A slow one is waited for with kept keys as without.
        let slow = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            vec![Ok(keys(4))]
        };
        let began = Instant::now();
        assert_eq!(from.read(&s, slow).await.unwrap().role_epoch, 4);
        assert!(began.elapsed() >= Duration::from_millis(50));
    }

    #[tokio::test]
    async fn kept_keys_serve_when_the_shard_does_not_answer() {
        let (s, m) = (shared(UserRoutingMode::Require), map());
        let from = KeysFrom::of(&s, &m, "shop", "ana");
        assert!(from.read(&s, async { vec![Err("down".to_string())] }).await.is_err());
        s.auth.put("shop", "ana", keys(1));
        assert_eq!(from.read(&s, async { vec![Err("down".to_string())] }).await.unwrap().role_epoch, 1);
    }

    #[tokio::test]
    async fn all_runs_at_once_and_keeps_the_order() {
        let mut calls = Vec::new();
        for i in 0..3u64 {
            calls.push(async move {
                tokio::time::sleep(Duration::from_millis(300 - 100 * i)).await;
                i
            });
        }
        let began = Instant::now();
        assert_eq!(all(calls).await, [0, 1, 2]);
        assert!(began.elapsed() < Duration::from_millis(590), "not one after the other");
    }

    /// A shard that takes the request and never answers holds nobody for ever.
    #[tokio::test]
    async fn a_shard_that_does_not_answer_is_given_up() {
        let (s, m) = (shared(UserRoutingMode::Require), map());
        let from = KeysFrom::of(&s, &m, "shop", "ana");
        let began = Instant::now();
        let got = from.read(&s, std::future::pending()).await;
        assert_eq!(got, Err("the shard does not answer".to_string()));
        assert!(began.elapsed() >= ANSWERED_IN);
    }
}
