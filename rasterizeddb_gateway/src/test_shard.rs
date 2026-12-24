//! A shard for the tests: it opens sessions, or refuses them, or does not
//! answer, as it is told.

#![allow(dead_code)] // Which tests there are is the features' to say.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rasterizeddb_router::rshard::{AuthKeys, Refusal, Request, Response};

use crate::state::Shared;

#[derive(Default)]
pub(crate) struct TestShard {
    /// The code every session is refused with.
    pub refuses: Mutex<Option<[u8; 5]>>,
    /// Sessions are asked for and never answered.
    pub mute: AtomicBool,
    /// Sessions open now.
    pub open: AtomicUsize,
    /// ...and which.
    sessions: Mutex<HashSet<u64>>,
    /// What it says of every role.
    pub keys: Mutex<Option<AuthKeys>>,
    /// Statements wait for [`Self::go`] while this is set.
    pub busy: AtomicBool,
    /// ...and the rows of a COPY while this is.
    pub copies_wait: AtomicBool,
    /// The COPYs of the last Query that have not begun.
    copies: AtomicUsize,
    pub go: tokio::sync::Notify,
    /// Statements that wait.
    pub waiting: AtomicUsize,
}

impl TestShard {
    /// Shard 0 of `shared`'s map, serving from now on.
    pub fn serve(shared: &Shared) -> Arc<TestShard> {
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let info = rasterizeddb_router::ShardInfo { id: 0, addr: socket.local_addr().unwrap().to_string(), standbys: vec![] };
        shared.map.install(shared.map.get().with_shard_info(info).unwrap()).unwrap();
        let cluster_id = shared.map.get().cluster_id();
        let server = rastcp::server::TcpServerBuilder::from_listener(socket).unwrap().handler_timeout(None).max_in_flight(1 << 16).build_sync().unwrap();
        let shard: Arc<TestShard> = Arc::default();
        let me = shard.clone();
        tokio::spawn(async move {
            let answer = move |req: Vec<u8>| {
                let me = me.clone();
                async move { me.answer(cluster_id, req).await.encode() }
            };
            let _ = server.run(answer).await;
        });
        shard
    }

    /// From now on sessions are refused with `code`, or opened again.
    pub fn refuse(&self, code: Option<&[u8; 5]>) {
        *self.refuses.lock().unwrap() = code.copied();
    }

    /// As a restart does.
    pub fn forget_sessions(&self) {
        self.sessions.lock().unwrap().clear();
        self.open.store(0, Ordering::SeqCst);
    }

    fn opens(&self, session: u64) {
        self.sessions.lock().unwrap().insert(session);
        self.open.fetch_add(1, Ordering::SeqCst);
    }

    async fn answer(&self, cluster_id: u128, req: Vec<u8>) -> Response {
        let refuses = *self.refuses.lock().unwrap();
        let refused = |sqlstate: [u8; 5]| {
            Response::Refused(Refusal { sqlstate, before_effect: true, map_epoch: 0, message: "refused by the shard".to_string() })
        };
        match Request::decode(&req).unwrap() {
            Request::Hello { map_epoch, map_digest, .. } => Response::HelloOk { cluster_id, shard_id: 0, map_epoch, map_digest, schema_epoch: 1 },
            Request::AuthFetch { .. } => Response::AuthKeys(self.keys.lock().unwrap().clone().expect("a test with keys")),
            Request::OpenSession { .. } | Request::NativeOpen { .. } if self.mute.load(Ordering::SeqCst) => std::future::pending().await,
            Request::OpenSession { .. } | Request::NativeOpen { .. } | Request::Reserve { bytes: 0, .. } if refuses.is_some() => refused(refuses.unwrap()),
            Request::OpenSession { session, .. } => {
                self.opens(session);
                Response::SessionOpened { session, backend_key: 7, map_epoch: 0, bytes: Vec::new() }
            }
            Request::NativeOpen { session, .. } => {
                self.opens(session);
                Response::Done
            }
            Request::CloseSession { session } => {
                if self.sessions.lock().unwrap().remove(&session) {
                    self.open.fetch_sub(1, Ordering::SeqCst);
                }
                Response::Closed { session }
            }
            // A COPY's start, and its rows.
            Request::Pg { session, bytes, .. } if bytes.starts_with(b"d") || bytes.get(5..).is_some_and(|b| b.starts_with(b"COPY")) => {
                if bytes[0] == b'd' && self.copies_wait.load(Ordering::SeqCst) {
                    self.wait().await;
                }
                let mut answer = Vec::new();
                if bytes[0] == b'Q' {
                    self.copies.store(bytes.split(|b| *b == b';').count() - 1, Ordering::SeqCst);
                    crate::pg::put(&mut answer, b'G', &[0, 0, 0]);
                }
                Response::PgReply { session, map_epoch: 0, more: false, status: 0, bytes: answer }
            }
            Request::Pg { session, bytes, .. } if bytes[0] == b'c' && self.copies.load(Ordering::SeqCst) > 0 => {
                self.copies.fetch_sub(1, Ordering::SeqCst);
                let mut answer = Vec::new();
                crate::pg::command_complete(&mut answer, "COPY 1");
                crate::pg::put(&mut answer, b'G', &[0, 0, 0]);
                Response::PgReply { session, map_epoch: 0, more: false, status: 0, bytes: answer }
            }
            Request::Pg { session, bytes, .. } => {
                if bytes[0] != b'c' {
                    self.held().await;
                }
                let mut bytes = Vec::new();
                crate::pg::command_complete(&mut bytes, "SELECT 0");
                crate::pg::ready(&mut bytes, b'I');
                Response::PgReply { session, map_epoch: 0, more: false, status: b'I', bytes }
            }
            Request::Native { session, .. } if !self.sessions.lock().unwrap().contains(&session) => Response::Refused(Refusal {
                sqlstate: rasterizeddb_router::rshard::SESSION_GONE,
                before_effect: true,
                map_epoch: 0,
                message: format!("native session {session} is gone"),
            }),
            Request::Native { .. } => {
                self.held().await;
                let mut bytes = vec![4u8];
                crate::pg::command_complete(&mut bytes, "SELECT 0");
                crate::pg::ready(&mut bytes, b'I');
                Response::NativeReply { map_epoch: 0, in_block: false, bytes }
            }
            _ => Response::Done,
        }
    }

    async fn held(&self) {
        if self.busy.load(Ordering::SeqCst) {
            self.wait().await;
        }
    }

    async fn wait(&self) {
        self.waiting.fetch_add(1, Ordering::SeqCst);
        self.go.notified().await;
        self.waiting.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The keys of `password`, as a shard would give them.
pub(crate) fn keys(password: &str) -> AuthKeys {
    use crate::scram::{hmac, sha256};
    let salt = vec![9; 16];
    let mut last = hmac(password.as_bytes(), &[&salt[..], &1u32.to_be_bytes()].concat());
    let mut salted = last;
    for _ in 1..4096 {
        last = hmac(password.as_bytes(), &last);
        salted.iter_mut().zip(last).for_each(|(s, l)| *s ^= l);
    }
    AuthKeys {
        role_epoch: 5,
        found: true,
        can_login: true,
        iterations: 4096,
        salt,
        stored_key: sha256(&hmac(&salted, b"Client Key")),
        server_key: hmac(&salted, b"Server Key"),
    }
}
