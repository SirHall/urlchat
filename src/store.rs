//! Rooms and messages in memory, under one byte budget.
//!
//! Every stored byte is counted in `used` (message text and names, a fixed
//! overhead per message, room and remembered address), and nothing is stored
//! past `max_memory`: the oldest messages go first, then idle rooms, and if
//! that is not enough the write is refused.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::watch;

use crate::config::Config;
use crate::limit::Bucket;

const ROOM_COST: usize = 512;
const MESSAGE_COST: usize = 96;
const ORDER_COST: usize = 32;
const IP_COST: usize = 48;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub id: u64,
    /// Unix seconds.
    pub time: u64,
    pub name: Arc<str>,
    /// Sender tag, when the post carried a secret.
    pub tag: Option<Arc<str>>,
    pub text: Arc<str>,
}

impl Message {
    fn cost(&self) -> usize {
        MESSAGE_COST
            .saturating_add(self.name.len())
            .saturating_add(self.tag_len())
            .saturating_add(self.text.len())
    }

    fn tag_len(&self) -> usize {
        self.tag.as_ref().map_or(0, |t| t.len().saturating_add(16))
    }

    /// Bytes this message can take in either output format.
    pub fn output_bound(&self) -> usize {
        self.name
            .len()
            .saturating_add(self.tag_len())
            .saturating_add(self.text.len().saturating_mul(2))
            .saturating_add(96)
    }
}

/// Clock readings passed in by the caller, so tests can move time.
#[derive(Clone, Copy, Debug)]
pub struct Now {
    /// Monotonic seconds, for expiry.
    pub mono: u64,
    /// Unix seconds, shown with messages.
    pub unix: u64,
}

struct Room {
    messages: VecDeque<Message>,
    last_active: u64,
    /// Hashed client address -> last monotonic second it touched the room.
    ips: HashMap<u64, u64>,
    tx: watch::Sender<u64>,
    posts: Bucket,
}

#[derive(Debug, PartialEq, Eq)]
pub enum StoreError {
    TooManyRooms,
    MemoryFull,
    /// The room's post rate is used up; seconds to wait.
    RoomBusy(u64),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::TooManyRooms => {
                f.write_str("server full: every room slot is in use by listeners, try again later")
            }
            StoreError::MemoryFull => f.write_str(
                "server full: the memory budget is held by rooms with listeners, try again later",
            ),
            StoreError::RoomBusy(s) => write!(
                f,
                "this room is receiving too many messages, retry in {s} s"
            ),
        }
    }
}

pub struct Batch {
    pub messages: Vec<Message>,
    /// Cursor for the next read: the last id returned, or the newest id the
    /// server has handed out when nothing was returned.
    pub next: u64,
    /// True when the limit or the response size cut the batch short.
    pub more: bool,
    pub ips: usize,
}

pub struct Store {
    cfg: Config,
    rooms: HashMap<Arc<str>, Room>,
    /// Every stored message in posting order, for expiry and eviction. Entries
    /// of messages already gone are skipped when popped.
    order: VecDeque<(Arc<str>, u64, u64)>,
    last_id: u64,
    used: usize,
}

impl Store {
    pub fn new(cfg: Config) -> Store {
        Store {
            cfg,
            rooms: HashMap::new(),
            order: VecDeque::new(),
            last_id: 0,
            used: 0,
        }
    }

    pub fn used(&self) -> usize {
        self.used
    }

    pub fn rooms(&self) -> usize {
        self.rooms.len()
    }

    pub fn messages(&self) -> usize {
        self.rooms.values().map(|r| r.messages.len()).sum()
    }

    /// Records a client's visit and returns the room's unique-address count,
    /// creating the room if needed.
    pub fn touch(&mut self, room: &str, ip: u64, now: Now) -> Result<usize, StoreError> {
        let key = self.ensure_room(room, now)?;
        self.record_ip(&key, ip, now);
        Ok(self.ip_count(&key, now))
    }

    pub fn post(
        &mut self,
        room: &str,
        ip: u64,
        name: &str,
        tag: Option<&str>,
        text: &str,
        now: Now,
    ) -> Result<(u64, usize), StoreError> {
        let key = self.ensure_room(room, now)?;
        self.record_ip(&key, ip, now);
        let (per_minute, burst) = (self.cfg.room_post_per_minute, self.cfg.room_post_burst);
        if let Some(r) = self.rooms.get_mut(&key) {
            r.posts
                .take(now.mono as f64, per_minute, burst)
                .map_err(StoreError::RoomBusy)?;
        }
        let msg = Message {
            id: self.last_id.saturating_add(1),
            time: now.unix,
            name: Arc::from(name),
            tag: tag.map(Arc::from),
            text: Arc::from(text),
        };
        let cost = msg.cost().saturating_add(ORDER_COST);
        // The room's own oldest message makes way first when it is at its cap.
        if let Some(r) = self.rooms.get_mut(&key)
            && r.messages.len() >= self.cfg.room_messages
            && let Some(old) = r.messages.pop_front()
        {
            self.used = self.used.saturating_sub(old.cost());
        }
        self.make_space(cost, &key)?;
        let id = msg.id;
        self.last_id = id;
        let r = self.rooms.get_mut(&key).ok_or(StoreError::MemoryFull)?;
        r.messages.push_back(msg);
        r.last_active = now.mono;
        r.tx.send_replace(id);
        self.order.push_back((key.clone(), id, now.mono));
        self.used = self.used.saturating_add(cost);
        Ok((id, self.ip_count(&key, now)))
    }

    /// Messages after `since` (oldest first), or the newest `limit` messages
    /// when `since` is `None`, up to about `max_bytes` of output.
    pub fn read(
        &self,
        room: &str,
        since: Option<u64>,
        limit: usize,
        max_bytes: usize,
        now: Now,
    ) -> Batch {
        let Some(r) = self.rooms.get(room) else {
            return Batch {
                messages: Vec::new(),
                next: self.last_id,
                more: false,
                ips: 0,
            };
        };
        // A cursor beyond every id handed out comes from before a restart.
        let since = since.map(|s| if s > self.last_id { 0 } else { s });
        let start = match since {
            Some(s) => r.messages.partition_point(|m| m.id <= s),
            None => r.messages.len().saturating_sub(limit),
        };
        let mut messages = Vec::new();
        let mut bytes = 0usize;
        let mut more = false;
        for m in r.messages.iter().skip(start) {
            let b = m.output_bound();
            if messages.len() >= limit
                || (bytes.saturating_add(b) > max_bytes && !messages.is_empty())
            {
                more = true;
                break;
            }
            bytes = bytes.saturating_add(b);
            messages.push(m.clone());
        }
        let next = messages.last().map_or(self.last_id, |m| m.id);
        Batch {
            messages,
            next,
            more,
            ips: self.ip_count(room, now),
        }
    }

    /// A receiver that changes whenever the room gets a message. Holding it
    /// keeps the room from being evicted.
    pub fn subscribe(&self, room: &str) -> Option<watch::Receiver<u64>> {
        self.rooms.get(room).map(|r| r.tx.subscribe())
    }

    pub fn exists(&self, room: &str) -> bool {
        self.rooms.contains_key(room)
    }

    pub fn last_id(&self) -> u64 {
        self.last_id
    }

    /// Drops expired messages, addresses and rooms.
    pub fn sweep(&mut self, now: Now) {
        let ttl = self.cfg.message_ttl.as_secs();
        while let Some((_, _, t)) = self.order.front() {
            if now.mono.saturating_sub(*t) < ttl {
                break;
            }
            self.pop_oldest();
        }
        let window = self.cfg.ip_window.as_secs();
        let room_ttl = self.cfg.room_ttl.as_secs();
        let mut freed = 0usize;
        self.rooms.retain(|name, r| {
            let before = r.ips.len();
            r.ips
                .retain(|_, seen| now.mono.saturating_sub(*seen) < window);
            freed =
                freed.saturating_add(before.saturating_sub(r.ips.len()).saturating_mul(IP_COST));
            let idle = now.mono.saturating_sub(r.last_active);
            let listened = r.tx.receiver_count() > 0;
            let expired =
                !listened && (idle >= room_ttl || (r.messages.is_empty() && idle >= window));
            if expired {
                freed = freed.saturating_add(room_cost(name, r));
            }
            !expired
        });
        self.used = self.used.saturating_sub(freed);
    }

    fn ensure_room(&mut self, room: &str, now: Now) -> Result<Arc<str>, StoreError> {
        if let Some((k, r)) = self.rooms.get_key_value(room) {
            let k = k.clone();
            let _ = r;
            if let Some(r) = self.rooms.get_mut(room) {
                r.last_active = now.mono;
            }
            return Ok(k);
        }
        if self.rooms.len() >= self.cfg.max_rooms && !self.evict_idle_room(None) {
            return Err(StoreError::TooManyRooms);
        }
        let cost = ROOM_COST.saturating_add(room.len());
        self.make_space(cost, "")?;
        let key: Arc<str> = Arc::from(room);
        let (tx, _) = watch::channel(0);
        self.rooms.insert(
            key.clone(),
            Room {
                messages: VecDeque::new(),
                last_active: now.mono,
                ips: HashMap::new(),
                tx,
                posts: Bucket::full(self.cfg.room_post_burst),
            },
        );
        self.used = self.used.saturating_add(cost);
        Ok(key)
    }

    fn record_ip(&mut self, key: &str, ip: u64, now: Now) {
        let window = self.cfg.ip_window.as_secs();
        let max_ips = self.cfg.room_max_ips;
        let Some(r) = self.rooms.get_mut(key) else {
            return;
        };
        if let Some(seen) = r.ips.get_mut(&ip) {
            *seen = now.mono;
            return;
        }
        if r.ips.len() >= max_ips {
            let before = r.ips.len();
            r.ips
                .retain(|_, seen| now.mono.saturating_sub(*seen) < window);
            let freed = before.saturating_sub(r.ips.len()).saturating_mul(IP_COST);
            self.used = self.used.saturating_sub(freed);
            if r.ips.len() >= max_ips {
                return; // the count saturates at the cap
            }
        }
        if self.make_space(IP_COST, key).is_err() {
            return;
        }
        if let Some(r) = self.rooms.get_mut(key) {
            r.ips.insert(ip, now.mono);
            self.used = self.used.saturating_add(IP_COST);
        }
    }

    fn ip_count(&self, room: &str, now: Now) -> usize {
        let window = self.cfg.ip_window.as_secs();
        self.rooms.get(room).map_or(0, |r| {
            r.ips
                .values()
                .filter(|seen| now.mono.saturating_sub(**seen) < window)
                .count()
        })
    }

    /// Frees memory until `cost` more bytes fit: oldest messages first, then
    /// idle rooms other than `keep`.
    fn make_space(&mut self, cost: usize, keep: &str) -> Result<(), StoreError> {
        while self.used.saturating_add(cost) > self.cfg.max_memory {
            if self.pop_oldest() {
                continue;
            }
            if !self.evict_idle_room(Some(keep)) {
                return Err(StoreError::MemoryFull);
            }
        }
        Ok(())
    }

    /// Removes the oldest entry of the posting order (and its message, if
    /// still stored). False when there is nothing left.
    fn pop_oldest(&mut self) -> bool {
        let Some((room, id, _)) = self.order.pop_front() else {
            return false;
        };
        self.used = self.used.saturating_sub(ORDER_COST);
        if let Some(r) = self.rooms.get_mut(&room)
            && r.messages.front().is_some_and(|m| m.id == id)
            && let Some(m) = r.messages.pop_front()
        {
            self.used = self.used.saturating_sub(m.cost());
        }
        true
    }

    /// Removes the least recently active room nobody is listening to.
    fn evict_idle_room(&mut self, keep: Option<&str>) -> bool {
        let victim = self
            .rooms
            .iter()
            .filter(|(k, r)| r.tx.receiver_count() == 0 && Some(&***k) != keep)
            .min_by_key(|(_, r)| r.last_active)
            .map(|(k, _)| k.clone());
        let Some(victim) = victim else { return false };
        if let Some(r) = self.rooms.remove(&victim) {
            self.used = self.used.saturating_sub(room_cost(&victim, &r));
        }
        true
    }

    /// Recounts every stored byte; equals `used` (tests).
    #[cfg(test)]
    fn recount(&self) -> usize {
        let rooms: usize = self.rooms.iter().map(|(k, r)| room_cost(k, r)).sum();
        rooms + self.order.len() * ORDER_COST
    }
}

/// A room's own bytes, its messages and addresses included.
fn room_cost(name: &str, r: &Room) -> usize {
    let msgs: usize = r.messages.iter().map(Message::cost).sum();
    ROOM_COST
        .saturating_add(name.len())
        .saturating_add(msgs)
        .saturating_add(r.ips.len().saturating_mul(IP_COST))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::time::Duration;

    fn now(t: u64) -> Now {
        Now {
            mono: t,
            unix: 1_700_000_000 + t,
        }
    }

    fn store(f: impl FnOnce(&mut Config)) -> Store {
        let mut c = Config::default();
        f(&mut c);
        Store::new(c)
    }

    #[test]
    fn cursor_reads() {
        let mut s = store(|_| {});
        for i in 0..5 {
            s.post("a", 1, "x", None, &format!("m{i}"), now(0)).unwrap();
        }
        s.post("b", 1, "x", None, "other", now(0)).unwrap();
        let b = s.read("a", None, 2, 1 << 20, now(0));
        assert_eq!(
            b.messages.iter().map(|m| m.id).collect::<Vec<_>>(),
            vec![4, 5]
        );
        assert_eq!(b.next, 5);
        let b = s.read("a", Some(2), 2, 1 << 20, now(0));
        assert_eq!(
            b.messages.iter().map(|m| m.id).collect::<Vec<_>>(),
            vec![3, 4]
        );
        assert!(b.more);
        let b = s.read("a", Some(5), 10, 1 << 20, now(0));
        assert!(b.messages.is_empty());
        assert_eq!(
            b.next, 6,
            "nothing new: cursor moves to the newest id anywhere"
        );
        // A cursor from before a restart reads from the start.
        let b = s.read("a", Some(999), 10, 1 << 20, now(0));
        assert_eq!(b.messages.len(), 5);
    }

    #[test]
    fn response_size_cuts_batches() {
        let mut s = store(|_| {});
        let text = "y".repeat(1000);
        for _ in 0..10 {
            s.post("a", 1, "x", None, &text, now(0)).unwrap();
        }
        let b = s.read("a", Some(0), 100, 5000, now(0));
        assert_eq!(b.messages.len(), 2);
        assert!(b.more);
        // One message is always returned, even over the size.
        let b = s.read("a", Some(0), 100, 10, now(0));
        assert_eq!(b.messages.len(), 1);
    }

    #[test]
    fn room_cap_per_room() {
        let mut s = store(|c| c.room_messages = 3);
        for i in 0..10 {
            s.post("a", 1, "x", None, &format!("{i}"), now(0)).unwrap();
        }
        let b = s.read("a", Some(0), 100, 1 << 20, now(0));
        assert_eq!(
            b.messages.iter().map(|m| m.id).collect::<Vec<_>>(),
            vec![8, 9, 10]
        );
        assert_eq!(s.used(), s.recount());
    }

    #[test]
    fn memory_budget_evicts_oldest_then_refuses() {
        let mut s = store(|c| c.max_memory = 4000);
        for i in 0..100 {
            s.post("a", 1, "x", None, &format!("message {i}"), now(i))
                .unwrap();
            assert!(s.used() <= 4000);
            assert_eq!(s.used(), s.recount());
        }
        let b = s.read("a", Some(0), 1000, 1 << 20, now(100));
        assert_eq!(b.messages.last().map(|m| m.id), Some(100));
        assert!(b.messages.first().map_or(0, |m| m.id) > 1);
        // A listened room is never evicted; with no room left, posting elsewhere fails.
        let _rx = s.subscribe("a");
        let mut s2 = store(|c| c.max_memory = ROOM_COST + 10);
        s2.touch("busy", 1, now(0)).unwrap();
        let _rx2 = s2.subscribe("busy");
        assert_eq!(
            s2.post("other", 1, "x", None, "hi", now(0)),
            Err(StoreError::MemoryFull)
        );
    }

    #[test]
    fn room_limit_evicts_idle_rooms() {
        let mut s = store(|c| c.max_rooms = 2);
        s.post("a", 1, "x", None, "1", now(0)).unwrap();
        s.post("b", 1, "x", None, "1", now(1)).unwrap();
        let _rx = s.subscribe("b");
        s.post("c", 1, "x", None, "1", now(2)).unwrap();
        assert_eq!(s.rooms(), 2);
        assert!(
            s.read("a", Some(0), 10, 1 << 20, now(2))
                .messages
                .is_empty()
        );
        let _rx = s.subscribe("c");
        assert_eq!(s.touch("d", 1, now(3)), Err(StoreError::TooManyRooms));
        assert_eq!(s.used(), s.recount());
    }

    #[test]
    fn unique_ips_in_window() {
        let mut s = store(|c| c.ip_window = Duration::from_secs(100));
        assert_eq!(s.touch("a", 1, now(0)), Ok(1));
        assert_eq!(s.touch("a", 2, now(10)), Ok(2));
        assert_eq!(s.touch("a", 1, now(50)), Ok(2));
        assert_eq!(s.touch("a", 3, now(105)), Ok(3), "ip 2 seen 95 s ago");
        assert_eq!(
            s.touch("a", 3, now(111)),
            Ok(2),
            "ip 2 now outside the window"
        );
        s.sweep(now(111));
        assert_eq!(s.used(), s.recount());
    }

    #[test]
    fn ip_cap_saturates() {
        let mut s = store(|c| c.room_max_ips = 3);
        for ip in 0..10 {
            s.touch("a", ip, now(0)).unwrap();
        }
        assert_eq!(s.touch("a", 99, now(0)), Ok(3));
        assert_eq!(s.used(), s.recount());
    }

    #[test]
    fn sweep_expires() {
        let mut s = store(|c| {
            c.message_ttl = Duration::from_secs(100);
            c.room_ttl = Duration::from_secs(200);
            c.ip_window = Duration::from_secs(50);
        });
        s.post("a", 1, "x", None, "old", now(0)).unwrap();
        s.post("a", 1, "x", None, "new", now(90)).unwrap();
        s.touch("empty", 1, now(0)).unwrap();
        s.sweep(now(120));
        let b = s.read("a", Some(0), 10, 1 << 20, now(120));
        assert_eq!(
            b.messages.iter().map(|m| &*m.text).collect::<Vec<_>>(),
            vec!["new"]
        );
        assert_eq!(s.rooms(), 1, "empty room expired after the address window");
        s.sweep(now(300));
        assert_eq!(s.rooms(), 0);
        assert_eq!(s.used(), 0);
    }

    #[derive(Debug, Clone)]
    enum Op {
        Post(u8, u8, usize),
        Touch(u8, u8),
        Sweep,
        Listen(u8),
        Unlisten,
        Tick(u8),
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => (0u8..12, 0u8..20, 0usize..600).prop_map(|(r, i, n)| Op::Post(r, i, n)),
            2 => (0u8..12, 0u8..20).prop_map(|(r, i)| Op::Touch(r, i)),
            1 => Just(Op::Sweep),
            1 => (0u8..12).prop_map(Op::Listen),
            1 => Just(Op::Unlisten),
            2 => (0u8..60).prop_map(Op::Tick),
        ]
    }

    proptest! {
        #[test]
        fn budget_and_accounting_hold(ops in proptest::collection::vec(op(), 1..300)) {
            let mut s = store(|c| {
                c.max_memory = 6000;
                c.max_rooms = 5;
                c.room_messages = 7;
                c.room_max_ips = 4;
                c.message_ttl = Duration::from_secs(300);
                c.room_ttl = Duration::from_secs(400);
                c.ip_window = Duration::from_secs(100);
            });
            let mut t = 0u64;
            let mut held = Vec::new();
            let mut last = 0u64;
            for op in ops {
                match op {
                    Op::Post(r, ip, n) => {
                        if let Ok((id, _)) = s.post(&format!("r{r}"), ip.into(), "n", None, &"z".repeat(n), now(t)) {
                            prop_assert!(id > last);
                            last = id;
                        }
                    }
                    Op::Touch(r, ip) => { let _ = s.touch(&format!("r{r}"), ip.into(), now(t)); }
                    Op::Sweep => s.sweep(now(t)),
                    Op::Listen(r) => { if let Some(rx) = s.subscribe(&format!("r{r}")) { held.push(rx) } }
                    Op::Unlisten => { held.pop(); }
                    Op::Tick(d) => t += u64::from(d),
                }
                prop_assert!(s.used() <= 6000);
                prop_assert!(s.rooms() <= 5);
                prop_assert_eq!(s.used(), s.recount());
                for r in 0..12 {
                    let b = s.read(&format!("r{r}"), Some(0), 100, 1 << 20, now(t));
                    prop_assert!(b.messages.windows(2).all(|w| w[0].id < w[1].id));
                    prop_assert!(b.messages.len() <= 7);
                }
            }
        }
    }
}
