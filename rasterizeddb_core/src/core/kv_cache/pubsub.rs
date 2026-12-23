//! `PUBLISH` / `SUBSCRIBE`: messages fanned out to connections.
//!
//! A subscriber is a connection's bounded queue. `PUBLISH` takes a read lock on
//! the channel map, clones two `Arc`s per subscriber and `try_send`s. It never
//! waits on a slow reader. A subscriber whose queue is full is marked
//! overflowed and its connection closes itself, which is what Redis does to a
//! pub/sub client past its output-buffer limit. A publisher is never stalled
//! by the slowest subscriber, and a subscriber that falls behind is never
//! quietly sent a stream with holes in it.
//!
//! Where customers share the server a queue is bounded in bytes too, and so
//! is what all of a database's subscribers have waiting: 65,536 messages of
//! 64 MB are anybody's memory but the subscriber's.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::RwLock;
use tokio::sync::mpsc;

/// Messages a subscriber may have queued before it is cut off.
pub const QUEUE: usize = 65_536;
/// And bytes of them under a tenancy policy (Redis's own limit). One message
/// of any size is taken by a subscriber with nothing waiting.
const QUEUE_BYTES: usize = 32 << 20;

/// What may wait: for one subscriber, and for all of a database's.
#[derive(Clone, Copy)]
struct Most {
    each: usize,
    all: usize,
}

fn most() -> Most {
    if crate::core::policy_hooks::installed() {
        let all = crate::core::large_memory::limit().map_or(256 << 20, |l| (l / 8).max(256 << 20) as usize);
        Most { each: QUEUE_BYTES, all }
    } else {
        Most { each: usize::MAX, all: usize::MAX }
    }
}

/// A published message's bytes, counted in its database while any queue
/// holds them.
#[derive(Debug)]
pub struct Data {
    bytes: Box<[u8]>,
    all: Arc<AtomicUsize>,
}

impl std::ops::Deref for Data {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for Data {
    fn drop(&mut self) {
        self.all.fetch_sub(self.bytes.len(), Ordering::AcqRel);
    }
}

#[derive(Debug, Clone)]
pub enum Message {
    Message {
        channel: Arc<[u8]>,
        data: Arc<Data>,
    },
    PMessage {
        pattern: Arc<[u8]>,
        channel: Arc<[u8]>,
        data: Arc<Data>,
    },
}

impl Message {
    /// The bytes it brings its reader.
    pub fn bytes(&self) -> usize {
        match self {
            Message::Message { channel, data } => channel.len() + data.len(),
            Message::PMessage { pattern, channel, data } => pattern.len() + channel.len() + data.len(),
        }
    }
}

#[derive(Clone)]
pub struct Subscriber {
    pub id: u64,
    tx: mpsc::Sender<Message>,
    /// Bytes in the queue.
    waiting: Arc<AtomicUsize>,
    pub overflowed: Arc<AtomicBool>,
    /// Told when it overflows: its connection may be waiting for a client
    /// that does not read.
    pub cut: Arc<tokio::sync::Notify>,
}

impl Subscriber {
    pub fn new(id: u64) -> (Subscriber, mpsc::Receiver<Message>) {
        let (tx, rx) = mpsc::channel(QUEUE);
        let sub = Subscriber { id, tx, waiting: Arc::default(), overflowed: Arc::default(), cut: Arc::default() };
        (sub, rx)
    }

    /// Its connection took `message` from the queue.
    pub fn took(&self, message: &Message) {
        self.waiting.fetch_sub(message.bytes(), Ordering::AcqRel);
    }

    fn deliver(&self, message: Message, most: usize) -> bool {
        let bytes = message.bytes();
        // Counted first, so that a fast reader does not take off what was
        // not added yet.
        let before = self.waiting.fetch_add(bytes, Ordering::AcqRel);
        let sent = if before > 0 && before.saturating_add(bytes) > most {
            self.cut_off();
            false
        } else {
            match self.tx.try_send(message) {
                Ok(()) => true,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    self.cut_off();
                    false
                }
                Err(mpsc::error::TrySendError::Closed(_)) => false,
            }
        };
        if !sent {
            self.waiting.fetch_sub(bytes, Ordering::AcqRel);
        }
        sent
    }

    fn cut_off(&self) {
        self.overflowed.store(true, Ordering::Release);
        self.cut.notify_one();
    }
}

#[derive(Default)]
pub struct PubSub {
    channels: RwLock<HashMap<Box<[u8]>, Vec<Subscriber>, ahash::RandomState>>,
    patterns: RwLock<Vec<(Box<[u8]>, Subscriber)>>,
    pattern_count: AtomicUsize,
    /// Bytes of the messages some queue holds, each counted once.
    waiting: Arc<AtomicUsize>,
}

impl PubSub {
    /// Delivers `data` on `channel`; how many subscribers received it.
    pub fn publish(&self, channel: &[u8], data: &[u8]) -> usize {
        self.publish_within(channel, data, most())
    }

    fn publish_within(&self, channel: &[u8], data: &[u8], most: Most) -> usize {
        let mut delivered = 0;
        let channel_arc: Arc<[u8]> = Arc::from(channel);
        let before = self.waiting.fetch_add(data.len(), Ordering::AcqRel);
        let data_arc = Arc::new(Data { bytes: data.into(), all: self.waiting.clone() });
        // Past what the database may have waiting, a subscriber takes it
        // only with nothing in its queue, and nobody one that is large.
        let full = before > 0 && before.saturating_add(data.len()) > most.all;
        let each = match full {
            false => most.each,
            true => 0,
        };
        if full && data.len() >= crate::core::large_memory::LARGE {
            self.cut_off(channel);
            return 0;
        }
        if let Some(subs) = self.channels.read().get(channel) {
            for sub in subs {
                let message = Message::Message { channel: channel_arc.clone(), data: data_arc.clone() };
                if sub.deliver(message, each) {
                    delivered += 1;
                }
            }
        }
        if self.pattern_count.load(Ordering::Acquire) > 0 {
            for (pattern, sub) in self.patterns.read().iter() {
                if super::glob::matches(pattern, channel)
                    && sub.deliver(
                        Message::PMessage {
                            pattern: Arc::from(&**pattern),
                            channel: channel_arc.clone(),
                            data: data_arc.clone(),
                        },
                        each,
                    )
                {
                    delivered += 1;
                }
            }
        }
        delivered
    }

    /// Cuts off every subscriber of `channel`: a message on it finds no room.
    #[cold]
    fn cut_off(&self, channel: &[u8]) {
        for sub in self.channels.read().get(channel).into_iter().flatten() {
            sub.cut_off();
        }
        for (pattern, sub) in self.patterns.read().iter() {
            if super::glob::matches(pattern, channel) {
                sub.cut_off();
            }
        }
    }

    /// `true` when this subscriber was not already on `channel`.
    pub fn subscribe(&self, channel: &[u8], sub: &Subscriber) -> bool {
        let mut map = self.channels.write();
        let subs = map.entry(channel.into()).or_default();
        if subs.iter().any(|s| s.id == sub.id) {
            return false;
        }
        subs.push(sub.clone());
        true
    }

    pub fn unsubscribe(&self, channel: &[u8], id: u64) -> bool {
        let mut map = self.channels.write();
        let Some(subs) = map.get_mut(channel) else {
            return false;
        };
        let before = subs.len();
        subs.retain(|s| s.id != id);
        let removed = subs.len() != before;
        if subs.is_empty() {
            map.remove(channel);
        }
        removed
    }

    pub fn psubscribe(&self, pattern: &[u8], sub: &Subscriber) -> bool {
        let mut patterns = self.patterns.write();
        if patterns.iter().any(|(p, s)| s.id == sub.id && **p == *pattern) {
            return false;
        }
        patterns.push((pattern.into(), sub.clone()));
        self.pattern_count.store(patterns.len(), Ordering::Release);
        true
    }

    pub fn punsubscribe(&self, pattern: &[u8], id: u64) -> bool {
        let mut patterns = self.patterns.write();
        let before = patterns.len();
        patterns.retain(|(p, s)| !(s.id == id && **p == *pattern));
        self.pattern_count.store(patterns.len(), Ordering::Release);
        patterns.len() != before
    }

    /// Drops every subscription `id` holds, when its connection goes.
    pub fn forget(&self, id: u64, channels: &[Vec<u8>], patterns: &[Vec<u8>]) {
        for c in channels {
            self.unsubscribe(c, id);
        }
        for p in patterns {
            self.punsubscribe(p, id);
        }
    }

    /// `PUBSUB CHANNELS [pattern]`.
    pub fn channels(&self, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
        self.channels
            .read()
            .keys()
            .filter(|c| pattern.is_none_or(|p| super::glob::matches(p, c)))
            .map(|c| c.to_vec())
            .collect()
    }

    pub fn numsub(&self, channel: &[u8]) -> usize {
        self.channels.read().get(channel).map_or(0, Vec::len)
    }

    pub fn numpat(&self) -> usize {
        self.pattern_count.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NO_LIMIT: Most = Most { each: usize::MAX, all: usize::MAX };

    #[test]
    fn a_subscriber_that_does_not_read_is_cut_off_at_its_bytes() {
        let ps = PubSub::default();
        let ((slow, mut slow_rx), (fast, mut fast_rx)) = (Subscriber::new(1), Subscriber::new(2));
        ps.subscribe(b"news", &slow);
        ps.subscribe(b"news", &fast);
        let most = Most { each: 100, all: usize::MAX };
        // Larger than a queue may be, and nothing waits: taken.
        assert_eq!(ps.publish_within(b"news", &[0; 200], most), 2);
        fast.took(&fast_rx.try_recv().unwrap());
        assert_eq!(ps.publish_within(b"news", &[0; 10], most), 1, "the one that reads");
        assert!(slow.overflowed.load(Ordering::Acquire) && !fast.overflowed.load(Ordering::Acquire));
        assert_eq!(ps.waiting.load(Ordering::Acquire), 210, "each message once, whoever holds it");
        slow.took(&slow_rx.try_recv().unwrap());
        fast.took(&fast_rx.try_recv().unwrap());
        assert_eq!(slow.waiting.load(Ordering::Acquire) + fast.waiting.load(Ordering::Acquire), 0);
        assert_eq!(ps.waiting.load(Ordering::Acquire), 0);
    }

    #[test]
    fn a_databases_waiting_messages_have_a_total() {
        let ps = PubSub::default();
        let subs: Vec<_> = (0..3u8).map(|i| (i, Subscriber::new(u64::from(i)))).collect();
        for (i, (sub, _)) in &subs {
            ps.subscribe(&[*i], sub);
        }
        const MB: usize = 1 << 20;
        let most = Most { each: usize::MAX, all: 3 * MB };
        assert_eq!(ps.publish_within(&[0], &vec![0; 2 * MB], most), 1);
        assert_eq!(ps.publish_within(&[1], &vec![0; 2 * MB], most), 0, "no room for another");
        assert!(subs[1].1.0.overflowed.load(Ordering::Acquire), "closed, and not sent a stream with a hole");
        assert_eq!(ps.publish_within(&[2], b"small", most), 1);
        assert_eq!(ps.waiting.load(Ordering::Acquire), 2 * MB + 5);
        drop(subs);
        assert_eq!(ps.publish_within(&[0], b"x", NO_LIMIT), 0, "its connection is gone");
        assert_eq!(ps.waiting.load(Ordering::Acquire), 0);
    }
}
