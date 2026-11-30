//! One broker port serving every database: a login `role@database` works on
//! that database's broker, and nothing of one database is reachable from
//! another (docs/broker.md).

use std::time::Duration;

use rasterizeddb_mq::wire::{self, F_ERROR, F_REPLY, Reader, TopicConfig, op};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::core::listen::{Served, test_served};

/// A minimal `rdbmq/1` client: one request, one reply.
struct Native {
    sock: TcpStream,
    corr: u32,
}

impl Native {
    async fn connect(port: u16) -> Native {
        Native { sock: TcpStream::connect(("127.0.0.1", port)).await.expect("connect"), corr: 0 }
    }

    /// The reply's flags and body.
    async fn call(&mut self, opcode: u8, body: impl FnOnce(&mut wire::Writer<'_>)) -> (u8, Vec<u8>) {
        self.corr += 1;
        let mut out = Vec::new();
        wire::frame(&mut out, opcode, 0, self.corr, body);
        self.sock.write_all(&out).await.unwrap();
        let mut head = [0u8; wire::FRAME_HEADER];
        tokio::time::timeout(Duration::from_secs(10), self.sock.read_exact(&mut head)).await.expect("a reply").unwrap();
        let len = u32::from_le_bytes(head[0..4].try_into().unwrap()) as usize;
        let mut frame = head.to_vec();
        frame.resize(4 + len, 0);
        self.sock.read_exact(&mut frame[wire::FRAME_HEADER..]).await.unwrap();
        let h = wire::parse_header(&frame).unwrap().expect("a whole frame");
        let body = frame[wire::FRAME_HEADER..].to_vec();
        assert_eq!(h.corr, self.corr);
        assert!(h.flags & F_REPLY != 0);
        (h.flags, body)
    }

    /// `Ok(())`, or the error's message.
    async fn auth(&mut self, user: &str, password: &str) -> Result<(), String> {
        let (flags, body) = self
            .call(op::AUTH, |w| {
                w.str(user);
                w.str(password);
            })
            .await;
        if flags & F_ERROR != 0 {
            let e = wire::ErrorBody::decode(&mut Reader::new(&body)).unwrap();
            return Err(format!("{:?}: {}", e.code, e.message));
        }
        Ok(())
    }

    async fn create_topic(&mut self, name: &str) {
        let (flags, body) = self
            .call(op::TOPIC_CREATE, |w| {
                w.str(name);
                TopicConfig::default().encode(w);
                w.bool(false);
            })
            .await;
        assert_eq!(flags & F_ERROR, 0, "create {name}: {}", String::from_utf8_lossy(&body));
    }

    /// The names of the topics the connection sees.
    async fn topics(&mut self) -> Vec<String> {
        let (flags, body) = self.call(op::TOPIC_LIST, |_| {}).await;
        assert_eq!(flags & F_ERROR, 0);
        let mut r = Reader::new(&body);
        let n = r.u32().unwrap();
        let mut names = Vec::new();
        for _ in 0..n {
            r.u32().unwrap();
            names.push(r.string().unwrap());
            TopicConfig::decode(&mut r).unwrap();
            r.bool().unwrap();
            r.u64().unwrap();
            r.u64().unwrap();
        }
        names
    }
}

async fn native_port(served: Served) -> u16 {
    let config = super::net::NativeConfig {
        addr: "127.0.0.1".into(),
        port: Some(0),
        socket: None,
        auth: super::net::NativeAuth::Roles,
        threads: Some(2),
        tls: None,
    };
    let listeners = super::net::bind(&config).await.expect("bind");
    let port = listeners.tcp_port().unwrap();
    tokio::spawn(super::net::serve(listeners, served, config));
    port
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenants_native_login_selects_the_database_broker() {
    let served = test_served().await;
    let acme = served.catalog.as_ref().unwrap().get("acme").unwrap();
    let default = served.default.clone();
    let port = native_port(served).await;

    let mut op = Native::connect(port).await;
    op.auth("root", "rootpw").await.unwrap();
    let mut tenant = Native::connect(port).await;
    tenant.auth("root@acme", "rootpw").await.unwrap();
    tenant.create_topic("acme_orders").await;
    op.create_topic("operator_jobs").await;

    let seen_by_tenant = tenant.topics().await;
    let seen_by_operator = op.topics().await;
    assert!(seen_by_tenant.contains(&"acme_orders".to_string()), "{seen_by_tenant:?}");
    assert!(!seen_by_tenant.contains(&"operator_jobs".to_string()), "{seen_by_tenant:?}");
    assert!(seen_by_operator.contains(&"operator_jobs".to_string()), "{seen_by_operator:?}");
    assert!(!seen_by_operator.contains(&"acme_orders".to_string()), "{seen_by_operator:?}");
    // On the engines themselves too.
    assert!(acme.broker.get().unwrap().topic("acme_orders").is_some());
    assert!(acme.broker.get().unwrap().topic("operator_jobs").is_none());
    assert!(default.broker.get().unwrap().topic("acme_orders").is_none());

    // A plain role of acme sees acme's, by its ACL (it owns nothing).
    let mut clerk = Native::connect(port).await;
    clerk.auth("clerk@acme", "clerkpw").await.unwrap();
    assert!(!clerk.topics().await.contains(&"operator_jobs".to_string()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenants_native_unknown_database_reads_as_a_wrong_password() {
    let port = native_port(test_served().await).await;
    let mut c = Native::connect(port).await;
    let wrong_password = c.auth("root@acme", "nope").await.unwrap_err();
    let no_database = c.auth("root@nosuch", "rootpw").await.unwrap_err();
    let elsewhere = c.auth("clerk", "clerkpw").await.unwrap_err();
    assert!(wrong_password.starts_with("AuthFailed"), "{wrong_password}");
    assert_eq!(no_database, wrong_password);
    assert_eq!(elsewhere, wrong_password);
}

#[cfg(feature = "broker_mqtt")]
mod mqtt {
    use super::*;

    /// An MQTT 3.1.1 CONNECT with a clean session; the CONNACK's return code.
    async fn connect(port: u16, client: &str, user: &str, password: &str) -> (TcpStream, u8) {
        fn str(out: &mut Vec<u8>, s: &str) {
            out.extend_from_slice(&(s.len() as u16).to_be_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        let mut body = Vec::new();
        str(&mut body, "MQTT");
        body.push(4);
        body.push(0x80 | 0x40 | 0x02);
        body.extend_from_slice(&60u16.to_be_bytes());
        str(&mut body, client);
        str(&mut body, user);
        str(&mut body, password);
        assert!(body.len() < 128);
        let mut packet = vec![0x10, body.len() as u8];
        packet.extend_from_slice(&body);
        let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        sock.write_all(&packet).await.unwrap();
        let mut ack = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(10), sock.read_exact(&mut ack)).await.expect("a CONNACK").unwrap();
        assert_eq!(ack[0], 0x20);
        (sock, ack[3])
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tenants_mqtt_user_role_at_database_selects_its_sessions() {
        let served = test_served().await;
        let acme = served.catalog.as_ref().unwrap().get("acme").unwrap();
        let default = served.default.clone();
        let config = crate::core::broker::mqtt::MqttConfig {
            addr: "127.0.0.1".into(),
            port: Some(0),
            socket: None,
            auth: crate::core::broker::mqtt::MqttAuth::Roles,
            threads: Some(2),
            tls: None,
            durability: rasterizeddb_mq::wire::Durability::Memory,
            max_packet: 1 << 20,
        };
        let listeners = crate::core::broker::mqtt::bind(&config).await.unwrap();
        let port = listeners.tcp_port().unwrap();
        tokio::spawn(crate::core::broker::mqtt::serve(listeners, served, config));

        // One client id in two databases: two sessions, neither taking the
        // other over.
        let (mut a, rc) = connect(port, "sensor-1", "root@acme", "rootpw").await;
        assert_eq!(rc, 0);
        let (_d, rc) = connect(port, "sensor-1", "root", "rootpw").await;
        assert_eq!(rc, 0);
        let queue = "$mqtt.s.sensor-1";
        assert!(acme.broker.get().unwrap().queue(queue).is_ok(), "acme's session is in acme's broker");
        assert!(default.broker.get().unwrap().queue(queue).is_ok());
        // Acme's connection was not taken over by the default database's.
        a.write_all(&[0xC0, 0]).await.unwrap(); // PINGREQ
        let mut pong = [0u8; 2];
        tokio::time::timeout(Duration::from_secs(10), a.read_exact(&mut pong)).await.expect("a PINGRESP").unwrap();
        assert_eq!(pong, [0xD0, 0]);

        let (_, wrong_password) = connect(port, "x", "root@acme", "nope").await;
        let (_, no_database) = connect(port, "y", "root@nosuch", "rootpw").await;
        assert_eq!(wrong_password, 4, "bad user name or password");
        assert_eq!(no_database, wrong_password);
    }
}
