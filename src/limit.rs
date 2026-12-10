//! Token buckets and the per-client table that holds them.

use std::collections::HashMap;
use std::net::IpAddr;

/// `burst` tokens, refilled at `per_minute`; time in seconds.
#[derive(Clone, Debug)]
pub struct Bucket {
    tokens: f64,
    last: f64,
}

impl Bucket {
    pub fn full(burst: u32) -> Bucket {
        Bucket {
            tokens: f64::from(burst),
            last: 0.0,
        }
    }

    fn refill(&mut self, now: f64, per_minute: u32, burst: u32) {
        let dt = (now - self.last).max(0.0);
        self.last = now;
        self.tokens = (self.tokens + dt * f64::from(per_minute) / 60.0).min(f64::from(burst));
    }

    /// Takes one token, or returns the seconds until one is available.
    pub fn take(&mut self, now: f64, per_minute: u32, burst: u32) -> Result<(), u64> {
        self.refill(now, per_minute, burst);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            Ok(())
        } else if per_minute == 0 {
            Err(3600)
        } else {
            Err(((1.0 - self.tokens) * 60.0 / f64::from(per_minute))
                .ceil()
                .max(1.0) as u64)
        }
    }

    fn is_full(&mut self, now: f64, per_minute: u32, burst: u32) -> bool {
        self.refill(now, per_minute, burst);
        self.tokens >= f64::from(burst)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Rate {
    pub per_minute: u32,
    pub burst: u32,
}

#[derive(Clone, Copy, Debug)]
pub struct Rates {
    pub request: Rate,
    pub post: Rate,
    pub new_room: Rate,
}

pub struct Client {
    request: Bucket,
    post: Bucket,
    new_room: Bucket,
    pub listeners: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// Seconds to wait.
    Requests(u64),
    Posts(u64),
    NewRooms(u64),
    /// The client table is full of active clients.
    Busy,
}

/// Rate limit state per client address. Bounded: when full, clients whose
/// buckets are full and who hold no listeners are forgotten.
pub struct Clients {
    map: HashMap<IpAddr, Client>,
    max: usize,
    rates: Rates,
}

pub enum Kind {
    Request,
    Post,
    NewRoom,
}

impl Clients {
    pub fn new(max: usize, rates: Rates) -> Clients {
        Clients {
            map: HashMap::new(),
            max,
            rates,
        }
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    fn entry(&mut self, ip: IpAddr, now: f64) -> Result<&mut Client, Refused> {
        if !self.map.contains_key(&ip) && self.map.len() >= self.max {
            self.forget_idle(now);
            if self.map.len() >= self.max {
                return Err(Refused::Busy);
            }
        }
        let r = self.rates;
        Ok(self.map.entry(ip).or_insert_with(|| Client {
            request: Bucket::full(r.request.burst),
            post: Bucket::full(r.post.burst),
            new_room: Bucket::full(r.new_room.burst),
            listeners: 0,
        }))
    }

    pub fn take(&mut self, ip: IpAddr, kind: Kind, now: f64) -> Result<(), Refused> {
        let r = self.rates;
        let c = self.entry(ip, now)?;
        match kind {
            Kind::Request => c
                .request
                .take(now, r.request.per_minute, r.request.burst)
                .map_err(Refused::Requests),
            Kind::Post => c
                .post
                .take(now, r.post.per_minute, r.post.burst)
                .map_err(Refused::Posts),
            Kind::NewRoom => c
                .new_room
                .take(now, r.new_room.per_minute, r.new_room.burst)
                .map_err(Refused::NewRooms),
        }
    }

    /// Counts a listener against the client's cap.
    pub fn add_listener(&mut self, ip: IpAddr, cap: usize, now: f64) -> Result<bool, Refused> {
        let c = self.entry(ip, now)?;
        if c.listeners >= cap {
            return Ok(false);
        }
        c.listeners = c.listeners.saturating_add(1);
        Ok(true)
    }

    pub fn remove_listener(&mut self, ip: IpAddr) {
        if let Some(c) = self.map.get_mut(&ip) {
            c.listeners = c.listeners.saturating_sub(1);
        }
    }

    pub fn forget_idle(&mut self, now: f64) {
        let r = self.rates;
        self.map.retain(|_, c| {
            c.listeners > 0
                || !c
                    .request
                    .is_full(now, r.request.per_minute, r.request.burst)
                || !c.post.is_full(now, r.post.per_minute, r.post.burst)
                || !c
                    .new_room
                    .is_full(now, r.new_room.per_minute, r.new_room.burst)
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rates() -> Rates {
        Rates {
            request: Rate {
                per_minute: 60,
                burst: 2,
            },
            post: Rate {
                per_minute: 6,
                burst: 1,
            },
            new_room: Rate {
                per_minute: 1,
                burst: 1,
            },
        }
    }

    #[test]
    fn bucket_refills() {
        let mut b = Bucket::full(2);
        assert_eq!(b.take(0.0, 60, 2), Ok(()));
        assert_eq!(b.take(0.0, 60, 2), Ok(()));
        assert_eq!(b.take(0.0, 60, 2), Err(1));
        assert_eq!(b.take(1.0, 60, 2), Ok(()));
        let mut b = Bucket::full(1);
        assert_eq!(b.take(0.0, 6, 1), Ok(()));
        assert_eq!(b.take(0.0, 6, 1), Err(10));
        assert_eq!(b.take(0.0, 0, 1), Err(3600));
    }

    #[test]
    fn clients_bounded() {
        let ip = |n: u8| IpAddr::from([10, 0, 0, n]);
        let mut c = Clients::new(2, rates());
        assert!(c.take(ip(1), Kind::Request, 0.0).is_ok());
        assert!(c.take(ip(2), Kind::Request, 0.0).is_ok());
        assert_eq!(c.take(ip(3), Kind::Request, 0.0), Err(Refused::Busy));
        // After the buckets refill, idle clients are forgotten.
        assert!(c.take(ip(3), Kind::Request, 10.0).is_ok());
        assert!(c.len() <= 2);
        assert_eq!(c.take(ip(3), Kind::Post, 10.0), Ok(()));
        assert_eq!(c.take(ip(3), Kind::Post, 10.0), Err(Refused::Posts(10)));
        assert_eq!(c.add_listener(ip(3), 1, 10.0), Ok(true));
        assert_eq!(c.add_listener(ip(3), 1, 10.0), Ok(false));
        c.remove_listener(ip(3));
        assert_eq!(c.add_listener(ip(3), 1, 10.0), Ok(true));
    }
}
