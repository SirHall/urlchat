//! Configuration from `URLCHAT_*` environment variables, each with a default.

use std::net::SocketAddr;
use std::time::Duration;

use crate::ident::IdKey;

#[derive(Clone, Debug)]
pub struct Config {
    pub addr: SocketAddr,
    /// Budget for everything the server stores: messages, rooms, IP records.
    pub max_memory: usize,
    pub max_rooms: usize,
    pub max_room_name: usize,
    pub max_message: usize,
    pub max_name: usize,
    pub room_messages: usize,
    pub message_ttl: Duration,
    pub room_ttl: Duration,
    pub ip_window: Duration,
    pub room_max_ips: usize,
    pub max_wait: Duration,
    pub max_stream: Duration,
    pub max_listeners: usize,
    pub max_listeners_per_ip: usize,
    pub max_connections: usize,
    pub max_clients: usize,
    pub max_read: usize,
    pub max_response: usize,
    pub post_per_minute: u32,
    pub post_burst: u32,
    pub request_per_minute: u32,
    pub request_burst: u32,
    pub room_post_per_minute: u32,
    pub room_post_burst: u32,
    pub new_room_per_hour: u32,
    pub new_room_burst: u32,
    /// Base URL shown in the help page and llms.txt examples.
    pub public_url: String,
    pub header_timeout: Duration,
    /// Header holding the client address, set by a trusted reverse proxy.
    pub client_ip_header: Option<String>,
    /// Key for sender tags; random at start when unset.
    pub id_key: Option<IdKey>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            addr: SocketAddr::from(([0, 0, 0, 0], 8080)),
            max_memory: 64 << 20,
            max_rooms: 10_000,
            max_room_name: 128,
            max_message: 4096,
            max_name: 32,
            room_messages: 1000,
            message_ttl: Duration::from_secs(24 * 3600),
            room_ttl: Duration::from_secs(24 * 3600),
            ip_window: Duration::from_secs(3600),
            room_max_ips: 4096,
            max_wait: Duration::from_secs(300),
            max_stream: Duration::from_secs(3600),
            max_listeners: 1000,
            max_listeners_per_ip: 20,
            max_connections: 1024,
            max_clients: 65_536,
            max_read: 500,
            max_response: 32 << 10,
            post_per_minute: 60,
            post_burst: 20,
            request_per_minute: 600,
            request_burst: 120,
            room_post_per_minute: 120,
            room_post_burst: 30,
            new_room_per_hour: 60,
            new_room_burst: 20,
            public_url: "http://localhost:8080".into(),
            header_timeout: Duration::from_secs(10),
            client_ip_header: None,
            id_key: None,
        }
    }
}

/// Per open connection: hyper's read buffer, one response or stream chunks in
/// flight, socket and task overhead.
pub const CONNECTION_COST: usize = 16 << 10;
/// Per remembered client address (rate limiter, listener count).
pub const CLIENT_COST: usize = 96;

impl Config {
    pub fn from_env() -> Result<Config, String> {
        Config::from_lookup(|k| std::env::var(k).ok())
    }

    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Config, String> {
        let d = Config::default();
        let num = |key: &str, default: usize| -> Result<usize, String> {
            match get(key) {
                None => Ok(default),
                Some(v) => parse_size(&v).ok_or_else(|| format!("{key}: not a size: {v:?}")),
            }
        };
        let secs = |key: &str, default: Duration| -> Result<Duration, String> {
            Ok(Duration::from_secs(
                num(key, default.as_secs() as usize)? as u64
            ))
        };
        let rate = |key: &str, default: u32| -> Result<u32, String> {
            u32::try_from(num(key, default as usize)?).map_err(|_| format!("{key}: too large"))
        };
        let addr = match get("URLCHAT_ADDR") {
            None => d.addr,
            Some(v) => v
                .parse()
                .map_err(|_| format!("URLCHAT_ADDR: not an address: {v:?}"))?,
        };
        let c = Config {
            addr,
            max_memory: num("URLCHAT_MAX_MEMORY", d.max_memory)?,
            max_rooms: num("URLCHAT_MAX_ROOMS", d.max_rooms)?,
            max_room_name: num("URLCHAT_MAX_ROOM_NAME", d.max_room_name)?,
            max_message: num("URLCHAT_MAX_MESSAGE", d.max_message)?,
            max_name: num("URLCHAT_MAX_NAME", d.max_name)?,
            room_messages: num("URLCHAT_ROOM_MESSAGES", d.room_messages)?,
            message_ttl: secs("URLCHAT_MESSAGE_TTL", d.message_ttl)?,
            room_ttl: secs("URLCHAT_ROOM_TTL", d.room_ttl)?,
            ip_window: secs("URLCHAT_IP_WINDOW", d.ip_window)?,
            room_max_ips: num("URLCHAT_ROOM_MAX_IPS", d.room_max_ips)?,
            max_wait: secs("URLCHAT_MAX_WAIT", d.max_wait)?,
            max_stream: secs("URLCHAT_MAX_STREAM", d.max_stream)?,
            max_listeners: num("URLCHAT_MAX_LISTENERS", d.max_listeners)?,
            max_listeners_per_ip: num("URLCHAT_MAX_LISTENERS_PER_IP", d.max_listeners_per_ip)?,
            max_connections: num("URLCHAT_MAX_CONNECTIONS", d.max_connections)?,
            max_clients: num("URLCHAT_MAX_CLIENTS", d.max_clients)?,
            max_read: num("URLCHAT_MAX_READ", d.max_read)?,
            max_response: num("URLCHAT_MAX_RESPONSE", d.max_response)?,
            post_per_minute: rate("URLCHAT_POST_PER_MINUTE", d.post_per_minute)?,
            post_burst: rate("URLCHAT_POST_BURST", d.post_burst)?,
            request_per_minute: rate("URLCHAT_REQUEST_PER_MINUTE", d.request_per_minute)?,
            request_burst: rate("URLCHAT_REQUEST_BURST", d.request_burst)?,
            room_post_per_minute: rate("URLCHAT_ROOM_POST_PER_MINUTE", d.room_post_per_minute)?,
            room_post_burst: rate("URLCHAT_ROOM_POST_BURST", d.room_post_burst)?,
            new_room_per_hour: rate("URLCHAT_NEW_ROOM_PER_HOUR", d.new_room_per_hour)?,
            new_room_burst: rate("URLCHAT_NEW_ROOM_BURST", d.new_room_burst)?,
            public_url: get("URLCHAT_PUBLIC_URL")
                .map(|u| u.trim().trim_end_matches('/').to_string())
                .filter(|u| !u.is_empty())
                .unwrap_or(d.public_url),
            header_timeout: secs("URLCHAT_HEADER_TIMEOUT", d.header_timeout)?,
            client_ip_header: get("URLCHAT_CLIENT_IP_HEADER")
                .map(|h| h.trim().to_ascii_lowercase())
                .filter(|h| !h.is_empty()),
            // The value is a secret: the error does not repeat it.
            id_key: match get("URLCHAT_ID_KEY") {
                None => None,
                Some(v) => Some(
                    IdKey::from_hex(&v)
                        .ok_or("URLCHAT_ID_KEY: must be 64 hex digits (32 random bytes)")?,
                ),
            },
        };
        c.check()?;
        Ok(c)
    }

    fn check(&self) -> Result<(), String> {
        let positive = [
            ("URLCHAT_MAX_ROOMS", self.max_rooms),
            ("URLCHAT_MAX_ROOM_NAME", self.max_room_name),
            ("URLCHAT_MAX_MESSAGE", self.max_message),
            ("URLCHAT_MAX_NAME", self.max_name),
            ("URLCHAT_ROOM_MESSAGES", self.room_messages),
            ("URLCHAT_ROOM_MAX_IPS", self.room_max_ips),
            ("URLCHAT_MAX_CONNECTIONS", self.max_connections),
            ("URLCHAT_MAX_CLIENTS", self.max_clients),
            ("URLCHAT_MAX_READ", self.max_read),
            ("URLCHAT_MAX_RESPONSE", self.max_response),
        ];
        for (k, v) in positive {
            if v == 0 {
                return Err(format!("{k} must be at least 1"));
            }
        }
        if self.max_response < self.max_message.saturating_mul(2).saturating_add(256) {
            return Err(
                "URLCHAT_MAX_RESPONSE must hold one message (2 x URLCHAT_MAX_MESSAGE + 256)".into(),
            );
        }
        if !self
            .public_url
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b":/.-_".contains(&b))
        {
            return Err("URLCHAT_PUBLIC_URL may hold only letters, digits and : / . - _".into());
        }
        if self.max_wait > Duration::from_secs(86_400)
            || self.max_stream > Duration::from_secs(7 * 86_400)
        {
            return Err(
                "URLCHAT_MAX_WAIT is at most 86400 and URLCHAT_MAX_STREAM at most 604800".into(),
            );
        }
        if self.ip_window.is_zero() {
            return Err("URLCHAT_IP_WINDOW must be at least 1".into());
        }
        Ok(())
    }

    /// Upper bound of the process's memory use, for sizing a container limit.
    pub fn worst_case_bytes(&self) -> usize {
        // A stream holds one chunk in its channel and one being written.
        let conn = CONNECTION_COST.saturating_add(self.max_response.saturating_mul(2));
        self.max_memory
            .saturating_add(self.max_connections.saturating_mul(conn))
            .saturating_add(self.max_clients.saturating_mul(CLIENT_COST))
            .saturating_add(8 << 20) // binary, runtime, allocator slack
    }
}

/// `1234`, `64K`, `64M`, `1G` (binary units; also `KiB`, `MB`, ...).
pub fn parse_size(s: &str) -> Option<usize> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (digits, unit) = s.split_at(split);
    let n: usize = digits.parse().ok()?;
    let shift = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 0,
        "k" | "kb" | "kib" => 10,
        "m" | "mb" | "mib" => 20,
        "g" | "gb" | "gib" => 30,
        _ => return None,
    };
    n.checked_mul(1usize.checked_shl(shift)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(parse_size("12"), Some(12));
        assert_eq!(parse_size("64K"), Some(64 << 10));
        assert_eq!(parse_size(" 3 MiB "), Some(3 << 20));
        assert_eq!(parse_size("1g"), Some(1 << 30));
        assert_eq!(parse_size(""), None);
        assert_eq!(parse_size("x"), None);
        assert_eq!(parse_size("5T"), None);
        assert_eq!(parse_size("99999999999999999999G"), None);
    }

    #[test]
    fn env_overrides_and_checks() {
        let c = Config::from_lookup(|k| match k {
            "URLCHAT_MAX_MEMORY" => Some("8M".into()),
            "URLCHAT_CLIENT_IP_HEADER" => Some("X-Forwarded-For".into()),
            _ => None,
        });
        let c = c.ok();
        assert_eq!(c.as_ref().map(|c| c.max_memory), Some(8 << 20));
        assert_eq!(
            c.and_then(|c| c.client_ip_header),
            Some("x-forwarded-for".to_string())
        );
        assert!(Config::from_lookup(|k| (k == "URLCHAT_MAX_ROOMS").then(|| "0".into())).is_err());
        assert!(Config::from_lookup(|k| (k == "URLCHAT_ADDR").then(|| "nope".into())).is_err());
        let key = "ab".repeat(32);
        let c = Config::from_lookup(|k| (k == "URLCHAT_ID_KEY").then(|| key.clone()));
        assert_eq!(c.ok().and_then(|c| c.id_key), IdKey::from_hex(&key));
        let e = Config::from_lookup(|k| (k == "URLCHAT_ID_KEY").then(|| "sekrit".into()));
        assert!(e.is_err_and(|e| !e.contains("sekrit")));
    }
}
