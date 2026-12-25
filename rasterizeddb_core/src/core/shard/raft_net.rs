//! The transport between a shard's Raft replicas (sharding-plan.md B3):
//! rastcp/2, mTLS-only, one request per message. The reply is empty;
//! delivery is best effort, which Raft's retries make enough.
//!
//! `--raft-listen ADDR:PORT` with `--raft-peer ID=ADDR` per other replica,
//! this replica's certificate (`--shard-cert`/`--shard-key`) as both its
//! server and its client identity, and `--peer-ca` as the authority every
//! replica's certificate is signed by.

use std::collections::BTreeMap;
use std::sync::Arc;

use rasterizeddb_raft::codec::{decode_message, encode_message};
use rasterizeddb_raft::{Message, NodeId};

use super::raft_group::{Group, Transport};

/// Where each peer listens.
#[derive(Clone, Debug)]
pub struct RaftNet {
    pub listen_addr: String,
    pub listen_port: u16,
    pub peers: BTreeMap<NodeId, String>,
    pub cert: String,
    pub key: String,
    pub ca: String,
}

/// The addresses of members learned at run time, one `ID ADDR` a line,
/// under the group's directory.
const MEMBERS_FILE: &str = "members";

static INSTALLED: std::sync::OnceLock<Arc<RastcpTransport>> = std::sync::OnceLock::new();

/// This node's transport, once its group runs.
pub fn transport() -> Option<&'static Arc<RastcpTransport>> {
    INSTALLED.get()
}

/// Sends through one lazily dialled mux client per peer; a send that fails
/// drops the client, so the next one dials again.
pub struct RastcpTransport {
    net: RaftNet,
    /// Members that joined after the start (`SHARD MEMBER ADD`), or moved,
    /// and the file they are kept in.
    learned: std::sync::Mutex<BTreeMap<NodeId, String>>,
    file: std::path::PathBuf,
    clients: std::sync::Mutex<BTreeMap<NodeId, Arc<rastcp::mux::MuxClient>>>,
}

impl RastcpTransport {
    /// `dir`: the group's own directory, where learned addresses are kept.
    pub fn new(net: RaftNet, dir: &std::path::Path) -> Result<Arc<RastcpTransport>, String> {
        let file = dir.join(MEMBERS_FILE);
        let mut learned = BTreeMap::new();
        match std::fs::read_to_string(&file) {
            Ok(text) => {
                for line in text.lines().filter(|l| !l.is_empty()) {
                    let (id, addr) = line
                        .split_once(' ')
                        .and_then(|(id, a)| Some((id.parse::<NodeId>().ok()?, a.to_string())))
                        .ok_or_else(|| format!("{}: malformed line {line:?}", file.display()))?;
                    learned.insert(id, addr);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("{}: {e}", file.display())),
        }
        let t = Arc::new(RastcpTransport {
            net,
            learned: std::sync::Mutex::new(learned),
            file,
            clients: std::sync::Mutex::new(BTreeMap::new()),
        });
        let _ = INSTALLED.set(t.clone());
        Ok(t)
    }

    /// Where `id` is reached.
    pub fn address(&self, id: NodeId) -> Option<String> {
        self.learned.lock().unwrap().get(&id).or_else(|| self.net.peers.get(&id)).cloned()
    }

    /// Learns where `id` is reached, durably.
    pub fn learn(&self, id: NodeId, addr: &str) -> Result<(), String> {
        use std::io::Write;
        let mut learned = self.learned.lock().unwrap();
        let mut next = learned.clone();
        next.insert(id, addr.to_string());
        let io = |e: std::io::Error| format!("{}: {e}", self.file.display());
        let tmp = self.file.with_extension("tmp");
        let mut f = std::fs::File::create(&tmp).map_err(io)?;
        for (id, addr) in &next {
            writeln!(f, "{id} {addr}").map_err(io)?;
        }
        f.sync_all().map_err(io)?;
        drop(f);
        std::fs::rename(&tmp, &self.file).map_err(io)?;
        if let Some(dir) = self.file.parent() {
            crate::core::sync_path::sync_dir(dir).map_err(io)?;
        }
        *learned = next;
        drop(learned);
        self.clients.lock().unwrap().remove(&id);
        super::members::forget(id);
        Ok(())
    }

    async fn client(self: &Arc<Self>, to: NodeId) -> Result<Arc<rastcp::mux::MuxClient>, String> {
        if let Some(c) = self.clients.lock().unwrap().get(&to) {
            return Ok(c.clone());
        }
        let addr = &self.address(to).ok_or_else(|| format!("raft peer {to} has no address"))?;
        let e = |x: rastcp::error::RastcpError| x.to_string();
        let client = rastcp::client::TcpClientBuilder::new(addr)
            .no_timeout()
            .trust(rastcp::tls::Trust::RootCa(rastcp::tls::load_certificates(&self.net.ca).map_err(e)?))
            .identity(rastcp::tls::ClientIdentity::load(&self.net.cert, &self.net.key).map_err(e)?)
            .build_multiplexed()
            .await
            .map_err(e)?;
        let client = Arc::new(client);
        self.clients.lock().unwrap().insert(to, client.clone());
        Ok(client)
    }
}

impl RastcpTransport {
    /// One request to `to` and its answer (a snapshot chunk), bounded.
    pub async fn request(self: &Arc<Self>, to: NodeId, bytes: Vec<u8>) -> Result<Vec<u8>, String> {
        let answer = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            let c = self.client(to).await?;
            c.send(&bytes).await.map_err(|e| e.to_string())
        })
        .await
        .unwrap_or_else(|_| Err("timed out".to_string()));
        if answer.is_err() {
            self.clients.lock().unwrap().remove(&to);
        }
        answer
    }
}

/// How long one message may take to reach a peer.
const SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// The transport handed to the group: sends never block the group's loop.
pub struct Sender(pub Arc<RastcpTransport>);

impl Transport for Sender {
    fn send(&self, to: NodeId, message: Message) {
        let t = self.0.clone();
        tokio::spawn(async move {
            let bytes = encode_message(&message);
            // Bounded: a peer that never answers must not hold a send (and
            // its cached client) for ever; the next send dials again. A
            // large entry has the time its bytes take: given up on halfway,
            // it was sent again from its start, and never arrived.
            let most = SEND_TIMEOUT + std::time::Duration::from_secs((bytes.len() >> 22) as u64);
            let sent = tokio::time::timeout(most, async {
                let c = t.client(to).await?;
                c.send(&bytes).await.map(|_| ()).map_err(|e| e.to_string())
            })
            .await
            .unwrap_or_else(|_| Err("timed out".to_string()));
            if let Err(e) = sent {
                t.clients.lock().unwrap().remove(&to);
                log::debug!("raft: a message to peer {to} was not delivered: {e}");
            }
        });
    }
}

/// Binds the peers' listener: before the server says it serves, for the
/// reason `rshard::bind` gives.
pub async fn bind(net: &RaftNet) -> std::io::Result<rastcp::server::TcpServer> {
    use rastcp::tls::{ClientAuth, load_certificates, load_private_key};
    let io = |e: rastcp::error::RastcpError| std::io::Error::other(e.to_string());
    let server = rastcp::server::TcpServerBuilder::new(&net.listen_addr, net.listen_port)
        .client_auth(ClientAuth::RequireCa(load_certificates(&net.ca).map_err(io)?))
        .with_certificates(load_certificates(&net.cert).map_err(io)?, load_private_key(&net.key).map_err(io)?)
        .handler_timeout(None)
        .max_message_size((1 << 30) + 64)
        .build()
        .await
        .map_err(io)?;
    log::info!("raft listening on {}:{}", net.listen_addr, net.listen_port);
    Ok(server)
}

/// Serves peers' messages into `group` until the process ends.
pub async fn serve(server: rastcp::server::TcpServer, group: Group) -> std::io::Result<()> {
    server
        .run_with_context(group, |group: Group, data: Vec<u8>| async move {
            // A peer fetching a snapshot this node built.
            if data.starts_with(super::raft_snapshot::CHUNK_MAGIC) {
                return tokio::task::spawn_blocking(move || super::raft_snapshot::serve_chunk(&data)).await.unwrap_or_default();
            }
            if data.starts_with(super::members::QUESTION) {
                return super::members::answer();
            }
            match decode_message(&data) {
                Ok(m) => group.deliver(m).await,
                Err(e) => log::warn!("raft: a peer sent an unreadable message: {e}"),
            }
            Vec::new()
        })
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))
}
