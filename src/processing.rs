//! Bounded replay suppression and per-connection processing metrics.
use serde::{Deserialize, Serialize};

/// Optional diagnostic traffic. Named events and lifecycle/error events are
/// always emitted; opt in to full raw/decoded copies only when needed.
#[derive(Clone, Debug, Default)]
pub struct EventOptions {
    pub raw_data: bool,
    pub decoded_data: bool,
    pub websocket_data: bool,
}
use std::{
    collections::{HashSet, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

/// Suppress exact replays of identified messages. Changed payloads (including
/// gift streak updates) and messages without a usable ID are always retained.
#[derive(Clone, Debug)]
pub struct DeduplicationConfig {
    pub enabled: bool,
    pub capacity: usize,
    /// Maximum retained payload/key bytes, excluding bounded container overhead.
    pub max_bytes: usize,
    pub ttl: Duration,
}
impl Default for DeduplicationConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 4096,
            max_bytes: 8 * 1024 * 1024,
            ttl: Duration::from_secs(300),
        }
    }
}

/// Cumulative counters for the lifetime of a connection object.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ConnectionStats {
    pub connection_attempts: u64,
    pub frames_received: u64,
    pub bytes_received: u64,
    pub messages_received: u64,
    pub messages_emitted: u64,
    pub duplicates_suppressed: u64,
    pub decode_errors: u64,
    pub unknown_messages: u64,
    pub filtered_messages: u64,
    pub wrong_room_messages: u64,
}

#[derive(Eq, PartialEq, Hash)]
struct MessageKey {
    room: String,
    method: String,
    id: String,
    payload: Vec<u8>,
}
impl MessageKey {
    fn bytes(&self) -> usize {
        self.room.len() + self.method.len() + self.id.len() + self.payload.len()
    }
}

/// Processing context shared by the initial fetch and subsequent socket frames.
#[derive(Default)]
pub struct MessageProcessor {
    seen: HashSet<Arc<MessageKey>>,
    order: VecDeque<(Instant, Arc<MessageKey>)>,
    retained_bytes: usize,
    pub(crate) stats: ConnectionStats,
}
impl MessageProcessor {
    pub fn process(
        &mut self,
        fetch: &crate::protocol::ProtoMessageFetchResult,
        events: &tokio::sync::broadcast::Sender<crate::Event>,
        state: &std::sync::Arc<std::sync::RwLock<crate::ConnectionState>>,
        options: &crate::ConnectionOptions,
    ) -> bool {
        crate::client::process_fetch_result_with_processor(fetch, events, state, options, self)
    }
    pub fn stats(&self) -> ConnectionStats {
        self.stats.clone()
    }
    pub fn clear_cache(&mut self) {
        self.seen.clear();
        self.order.clear();
        self.retained_bytes = 0;
    }
    pub fn cached_messages(&self) -> usize {
        self.seen.len()
    }
    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }
    pub(crate) fn is_duplicate(
        &mut self,
        config: &DeduplicationConfig,
        room: &str,
        method: &str,
        id: &str,
        payload: &[u8],
    ) -> bool {
        self.is_duplicate_at(config, room, method, id, payload, Instant::now())
    }
    fn is_duplicate_at(
        &mut self,
        config: &DeduplicationConfig,
        room: &str,
        method: &str,
        id: &str,
        payload: &[u8],
        now: Instant,
    ) -> bool {
        if !config.enabled
            || config.capacity == 0
            || config.max_bytes == 0
            || config.ttl.is_zero()
            || id.is_empty()
            || id == "0"
        {
            return false;
        }
        while self
            .order
            .front()
            .is_some_and(|(time, _)| now.duration_since(*time) >= config.ttl)
        {
            self.evict();
        }
        let bytes = room
            .len()
            .saturating_add(method.len())
            .saturating_add(id.len())
            .saturating_add(payload.len());
        if bytes > config.max_bytes {
            return false;
        }
        let key = Arc::new(MessageKey {
            room: room.into(),
            method: method.into(),
            id: id.into(),
            payload: payload.to_vec(),
        });
        if self.seen.contains(&key) {
            return true;
        }
        while self.seen.len() >= config.capacity
            || self.retained_bytes.saturating_add(bytes) > config.max_bytes
        {
            self.evict();
        }
        self.retained_bytes += bytes;
        self.seen.insert(key.clone());
        self.order.push_back((now, key));
        false
    }
    fn evict(&mut self) {
        if let Some((_, key)) = self.order.pop_front() {
            self.retained_bytes -= key.bytes();
            self.seen.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cache_is_bounded_and_expires_without_merging_updates() {
        let mut p = MessageProcessor::default();
        let c = DeduplicationConfig {
            capacity: 2,
            max_bytes: 100,
            ttl: Duration::from_secs(1),
            ..Default::default()
        };
        let t = Instant::now();
        assert!(!p.is_duplicate_at(&c, "1", "gift", "7", b"streak-1", t));
        assert!(p.is_duplicate_at(&c, "1", "gift", "7", b"streak-1", t));
        assert!(!p.is_duplicate_at(&c, "1", "gift", "7", b"streak-2", t));
        assert!(!p.is_duplicate_at(&c, "2", "gift", "7", b"streak-1", t));
        assert!(p.cached_messages() <= 2 && p.retained_bytes() <= 100);
        assert!(!p.is_duplicate_at(
            &c,
            "1",
            "gift",
            "7",
            b"streak-1",
            t + Duration::from_secs(2)
        ));
        assert!(!p.is_duplicate_at(&c, "1", "gift", "0", b"same", t + Duration::from_secs(2)));
    }
}
