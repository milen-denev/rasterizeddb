//! What management tools ask of the Kafka and AMQP ports, over a socket, with
//! the answers of the reference servers (docs/broker.md §7).

use std::time::Duration;

use rasterizeddb_mq::batch::BatchBuilder;
use rasterizeddb_mq::wire::{QueueConfig, Range, SubConfig, SubMode, TopicConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::Broker;
use crate::core::listen::test_served;

fn timed(records: &[(&str, i64)]) -> Vec<u8> {
    let mut b = BatchBuilder::new();
    for (v, t) in records {
        b.push_at(None, v.as_bytes(), &[], *t).unwrap();
    }
    b.finish()
}

/// Breaks when a time past the last record answers the end of the log again
/// (a seek went there without a word), or the record's own time is lost.
#[test]
fn a_time_finds_the_record_and_its_time_or_nothing() {
    let b = Broker::open(None, "t").unwrap();
    let t = b.create_topic("times", TopicConfig::default(), false).unwrap();
    let p = t.partition(0).unwrap();
    assert_eq!(p.offset_for_time(1).unwrap(), None, "an empty log");
    b.produce(&t, 0, &mut timed(&[("a", 1_000_000), ("b", 2_000_000)]), true).unwrap();
    b.produce(&t, 0, &mut timed(&[("c", 3_000_000)]), true).unwrap();
    assert_eq!(p.offset_for_time(0).unwrap(), Some((0, 1_000_000)));
    assert_eq!(p.offset_for_time(1_500_000).unwrap(), Some((1, 2_000_000)));
    assert_eq!(p.offset_for_time(3_000_000).unwrap(), Some((2, 3_000_000)));
    assert_eq!(p.offset_for_time(3_000_001).unwrap(), None);
    b.shutdown();
}

/// Breaks when a record handed back counts as new: `take` is `basic.get`.
#[test]
fn a_record_taken_again_knows_it_was_delivered() {
    let b = Broker::open(None, "t").unwrap();
    let t = b.declare_queue("q", QueueConfig::default(), false).unwrap();
    let (_, sub) = b.queue("q").unwrap();
    b.produce(&t, 0, &mut timed(&[("a", 1_000_000)]), true).unwrap();
    for before in 0..3 {
        let got = sub.take(1, false, 0).unwrap();
        assert_eq!(got[0].delivered_before, before);
        sub.nack(&[Range { partition: 0, offset: 0, count: 1 }], 0).unwrap();
    }
    b.shutdown();
}

#[cfg(feature = "broker_kafka")]
mod kafka {
    use super::*;
    use crate::core::broker::kafka::codec::{In, Out};
    use crate::core::broker::kafka::{KafkaAuth, KafkaConfig, bind, serve};

    async fn connect() -> (TcpStream, std::sync::Arc<Broker>) {
        let served = test_served().await;
        let broker = served.default.broker.get().unwrap();
        let config = KafkaConfig {
            addr: "127.0.0.1".into(),
            port: Some(0),
            socket: None,
            advertised_host: "127.0.0.1".into(),
            advertised_port: None,
            auth: KafkaAuth::Trust,
            threads: Some(2),
            tls: None,
            auto_create: false,
            default_partitions: 1,
        };
        let listeners = bind(&config).await.unwrap();
        let port = listeners.tcp_port().unwrap();
        tokio::spawn(serve(listeners, served, config));
        (TcpStream::connect(("127.0.0.1", port)).await.unwrap(), broker)
    }

    /// One request and the body of its reply.
    async fn call(sock: &mut TcpStream, key: i16, version: i16, body: impl FnOnce(&mut Out<'_>)) -> Vec<u8> {
        let mut request = Vec::new();
        {
            let mut w = Out(&mut request);
            w.i16(key);
            w.i16(version);
            w.i32(7);
            w.nstr(Some("tool"));
            body(&mut w);
        }
        sock.write_all(&(request.len() as i32).to_be_bytes()).await.unwrap();
        sock.write_all(&request).await.unwrap();
        let mut size = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(10), sock.read_exact(&mut size)).await.expect("a reply").unwrap();
        let mut reply = vec![0u8; i32::from_be_bytes(size) as usize];
        sock.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply[..4], &7i32.to_be_bytes());
        reply.split_off(4)
    }

    /// CreateTopics v2 of one topic with one setting: the error code.
    async fn create(sock: &mut TcpStream, name: &str, key: &str, value: &str) -> i16 {
        let reply = call(sock, 19, 2, |w| {
            w.array(1);
            w.str(name);
            w.i32(1);
            w.i16(1);
            w.array(0);
            w.array(1);
            w.str(key);
            w.nstr(Some(value));
            w.i32(1000);
            w.bool(false);
        })
        .await;
        let mut r = In::new(&reply);
        r.i32().unwrap();
        assert_eq!(r.array().unwrap(), 1);
        assert_eq!(r.str().unwrap(), name);
        r.i16().unwrap()
    }

    /// Breaks when a setting that cannot be kept is dropped without a word:
    /// a `compact` topic was made and its records deleted by age.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn kafka_tools_a_topic_setting_that_cannot_be_kept_is_refused() {
        const INVALID_CONFIG: i16 = 40;
        let (mut sock, broker) = connect().await;
        for (key, value) in [
            ("cleanup.policy", "compact"),
            ("cleanup.policy", "compact,delete"),
            ("no.such.key", "1"),
            ("retention.ms", "a week"),
            ("retention.ms", "-2"),
            ("min.insync.replicas", "2"),
            ("rasterizeddb.durability", "sometimes"),
        ] {
            assert_eq!(create(&mut sock, "bad", key, value).await, INVALID_CONFIG, "{key}={value}");
            assert!(broker.topic("bad").is_none(), "{key}={value} made the topic");
        }
        assert_eq!(create(&mut sock, "plain", "cleanup.policy", "delete").await, 0);
        assert_eq!(create(&mut sock, "hint", "segment.ms", "60000").await, 0);
        assert_eq!(create(&mut sock, "hour", "retention.ms", "3600000").await, 0);
        assert_eq!(broker.topic("hour").unwrap().config().retention_ms, 3_600_000);

        // DescribeConfigs says of each setting that it cannot be changed.
        let reply = call(&mut sock, 32, 0, |w| {
            w.array(1);
            w.i8(2);
            w.str("hour");
            w.array(0);
        })
        .await;
        let mut r = In::new(&reply);
        r.i32().unwrap();
        r.array().unwrap();
        assert_eq!(r.i16().unwrap(), 0);
        r.nstr().unwrap();
        r.i8().unwrap();
        r.str().unwrap();
        for _ in 0..r.array().unwrap() {
            let name = r.str().unwrap().to_string();
            r.nstr().unwrap();
            assert!(r.bool().unwrap(), "{name} reads as changeable");
            r.bool().unwrap();
            r.bool().unwrap();
        }
    }

    /// ListOffsets by time. Breaks when the time is always -1 (Java clients
    /// throw "Invalid negative timestamp"), or no match answers the end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn kafka_tools_a_seek_to_a_time_gets_the_records_time() {
        let (mut sock, broker) = connect().await;
        let t = broker.create_topic("times", TopicConfig::default(), false).unwrap();
        broker.produce(&t, 0, &mut timed(&[("a", 1_000_000), ("b", 2_000_000)]), true).unwrap();
        for (asked, time, offset) in [(1500, 2000, 1), (0, 1000, 0), (2001, -1, -1), (-1, -1, 2), (-2, -1, 0)] {
            let reply = call(&mut sock, 2, 1, |w| {
                w.i32(-1);
                w.array(1);
                w.str("times");
                w.array(1);
                w.i32(0);
                w.i64(asked);
            })
            .await;
            let mut r = In::new(&reply);
            r.array().unwrap();
            r.str().unwrap();
            r.array().unwrap();
            assert_eq!(r.i32().unwrap(), 0);
            assert_eq!(r.i16().unwrap(), 0);
            assert_eq!((r.i64().unwrap(), r.i64().unwrap()), (time, offset), "asked for {asked}");
        }
    }

    /// The names ListGroups gives.
    async fn groups(sock: &mut TcpStream) -> Vec<String> {
        let reply = call(sock, 16, 0, |_| {}).await;
        let mut r = In::new(&reply);
        assert_eq!(r.i16().unwrap(), 0);
        (0..r.array().unwrap())
            .map(|_| {
                let name = r.str().unwrap().to_string();
                r.str().unwrap();
                name
            })
            .collect()
    }

    /// `(state, members)` of DescribeGroups.
    async fn describe(sock: &mut TcpStream, group: &str) -> (String, usize) {
        let reply = call(sock, 15, 0, |w| {
            w.array(1);
            w.str(group);
        })
        .await;
        let mut r = In::new(&reply);
        assert_eq!(r.array().unwrap(), 1);
        assert_eq!(r.i16().unwrap(), 0);
        assert_eq!(r.str().unwrap(), group);
        let state = r.str().unwrap().to_string();
        r.str().unwrap();
        r.str().unwrap();
        (state, r.array().unwrap())
    }

    async fn delete(sock: &mut TcpStream, group: &str) -> i16 {
        let reply = call(sock, 42, 0, |w| {
            w.array(1);
            w.str(group);
        })
        .await;
        let mut r = In::new(&reply);
        r.i32().unwrap();
        r.array().unwrap();
        assert_eq!(r.str().unwrap(), group);
        r.i16().unwrap()
    }

    /// Breaks when a group's offsets are not a group in the listing, a
    /// shared subscription is one, or a delete leaves the offsets.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn kafka_tools_groups_are_listed_described_and_deleted() {
        let (mut sock, broker) = connect().await;
        let t = broker.create_topic("orders", TopicConfig::default(), false).unwrap();
        let ordered = SubConfig { mode: SubMode::Ordered, ..SubConfig::default() };
        broker.subscription(&t, "billing", ordered).unwrap().commit(0, 0).unwrap();
        let shared = SubConfig { mode: SubMode::Shared, ..SubConfig::default() };
        broker.subscription(&t, "workers", shared).unwrap();

        assert_eq!(groups(&mut sock).await, ["billing"]);
        assert_eq!(describe(&mut sock, "billing").await, ("Empty".into(), 0));
        assert_eq!(describe(&mut sock, "nope").await, ("Dead".into(), 0));
        assert_eq!(delete(&mut sock, "nope").await, 69, "GROUP_ID_NOT_FOUND");
        assert_eq!(delete(&mut sock, "workers").await, 69, "a shared subscription is no group");
        assert_eq!(delete(&mut sock, "billing").await, 0);
        assert!(t.subscription("billing").is_none());
        assert!(t.subscription("workers").is_some());
        assert!(groups(&mut sock).await.is_empty());

        // A group with a member is described with it, and kept.
        let join = |member: String| {
            move |w: &mut Out<'_>| {
                w.str("live");
                w.i32(10_000);
                w.i32(10_000);
                w.str(&member);
                w.str("consumer");
                w.array(1);
                w.str("range");
                w.bytes(b"meta");
            }
        };
        let reply = call(&mut sock, 11, 2, join(String::new())).await;
        let mut r = In::new(&reply);
        r.i32().unwrap();
        assert_eq!(r.i16().unwrap(), 0);
        assert_eq!(groups(&mut sock).await, ["live"]);
        assert_eq!(describe(&mut sock, "live").await, ("CompletingRebalance".into(), 1));
        assert_eq!(delete(&mut sock, "live").await, 68, "NON_EMPTY_GROUP");
    }
}

#[cfg(feature = "broker_amqp")]
mod amqp {
    use super::*;
    use crate::core::broker::amqp::codec::{self, In, Out};
    use crate::core::broker::amqp::{AmqpAuth, AmqpConfig, bind, serve};

    struct Client {
        sock: TcpStream,
        buf: Vec<u8>,
    }

    impl Client {
        async fn send(&mut self, channel: u16, class: u16, method: u16, args: impl FnOnce(&mut Out<'_>)) {
            let mut out = Vec::new();
            codec::method(&mut out, channel, class, method, args);
            self.sock.write_all(&out).await.unwrap();
        }

        /// The arguments of the next method, which must be this one; content
        /// frames before it are passed over.
        async fn expect(&mut self, class: u16, method: u16) -> Vec<u8> {
            loop {
                let parsed = codec::parse_frame(&self.buf, 1 << 20)
                    .unwrap_or_else(|e| panic!("{}", e.0))
                    .map(|(kind, _, payload, used)| (kind, payload.to_vec(), used));
                let Some((kind, payload, used)) = parsed else {
                    let n = tokio::time::timeout(Duration::from_secs(10), self.sock.read_buf(&mut self.buf))
                        .await
                        .expect("a frame")
                        .unwrap();
                    assert!(n > 0, "closed while waiting for {class}.{method}");
                    continue;
                };
                self.buf.drain(..used);
                if kind == codec::FRAME_METHOD {
                    let mut r = In::new(&payload);
                    assert_eq!((r.u16().unwrap(), r.u16().unwrap()), (class, method));
                    return payload[4..].to_vec();
                }
            }
        }

        async fn channel(&mut self, channel: u16) {
            self.send(channel, 20, 10, |w| w.shortstr("")).await;
            self.expect(20, 11).await;
        }

        /// `basic.get`: the delivery tag and the redelivered flag.
        async fn get(&mut self, channel: u16) -> (u64, bool) {
            self.send(channel, 60, 70, |w| {
                w.u16(0);
                w.shortstr("q");
                w.bit(false);
            })
            .await;
            let args = self.expect(60, 71).await;
            let mut r = In::new(&args);
            (r.u64().unwrap(), r.bit().unwrap())
        }
    }

    /// Breaks when `get-ok` always says a message is new: after a nack, and
    /// after the channel that had it closed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn amqp_tools_a_message_got_again_says_redelivered() {
        let served = test_served().await;
        let config = AmqpConfig {
            addr: "127.0.0.1".into(),
            port: Some(0),
            socket: None,
            auth: AmqpAuth::Trust,
            threads: Some(2),
            tls: None,
            frame_max: 131_072,
            heartbeat: 0,
            consumer_timeout_ms: 60_000,
        };
        let listeners = bind(&config).await.unwrap();
        let port = listeners.tcp_port().unwrap();
        tokio::spawn(serve(listeners, served, config));
        let mut c = Client { sock: TcpStream::connect(("127.0.0.1", port)).await.unwrap(), buf: Vec::new() };
        c.sock.write_all(codec::PROTOCOL_HEADER).await.unwrap();
        c.expect(10, 10).await;
        c.send(0, 10, 11, |w| {
            w.table(&[]);
            w.shortstr("PLAIN");
            w.longstr(b"\0guest\0guest");
            w.shortstr("en_US");
        })
        .await;
        c.expect(10, 30).await;
        c.send(0, 10, 31, |w| {
            w.u16(0);
            w.u32(131_072);
            w.u16(0);
        })
        .await;
        c.send(0, 10, 40, |w| {
            w.shortstr("/");
            w.shortstr("");
            w.bit(false);
        })
        .await;
        c.expect(10, 41).await;
        c.channel(1).await;
        c.send(1, 50, 10, |w| {
            w.u16(0);
            w.shortstr("q");
            for _ in 0..5 {
                w.bit(false);
            }
            w.table(&[]);
        })
        .await;
        c.expect(50, 11).await;
        c.send(1, 60, 40, |w| {
            w.u16(0);
            w.shortstr("");
            w.shortstr("q");
            w.bit(false);
            w.bit(false);
        })
        .await;
        let mut content = Vec::new();
        codec::content(&mut content, 1, &[], b"hello", 131_072);
        c.sock.write_all(&content).await.unwrap();

        let (tag, again) = c.get(1).await;
        assert!(!again, "the first delivery");
        c.send(1, 60, 120, |w| {
            w.u64(tag);
            w.bit(false);
            w.bit(true);
        })
        .await;
        assert!(c.get(1).await.1, "after a nack");
        c.send(1, 20, 40, |w| {
            w.u16(200);
            w.shortstr("bye");
            w.u16(0);
            w.u16(0);
        })
        .await;
        c.expect(20, 41).await;
        c.channel(2).await;
        assert!(c.get(2).await.1, "after its channel closed");
    }
}
