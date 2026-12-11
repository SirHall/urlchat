//! Request handling: routing, parameters, limits, long polls and streams.

use std::convert::Infallible;
use std::hash::BuildHasher;
use std::net::{IpAddr, Ipv6Addr};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{self, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use tokio::sync::{mpsc, watch};

use crate::config::Config;
use crate::format::{self, Format, Meta};
use crate::ident::{self, IdKey};
use crate::limit::{Clients, Kind, Rate, Rates, Refused};
use crate::store::{Now, Store, StoreError};
use crate::url;

pub type Body = BoxBody<Bytes, Infallible>;

const HELP_HTML: &str = include_str!("help.html");
const LLMS_TXT: &str = include_str!("llms.txt");
const ROBOTS_TXT: &str = "User-agent: *\nAllow: /$\nAllow: /llms.txt\nDisallow: /\n";
/// Paths that are not rooms.
const RESERVED: [&str; 5] = ["new", "llms.txt", "healthz", "robots.txt", "favicon.ico"];
const PARAMS: &str = "say, name, secret, since, wait, limit, stream, heartbeat, format";

pub struct App {
    pub cfg: Config,
    store: Mutex<Store>,
    clients: Mutex<Clients>,
    listeners: AtomicUsize,
    hasher: std::collections::hash_map::RandomState,
    start: Instant,
    help: Bytes,
    llms: Bytes,
    id_key: IdKey,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Fills `{NAME}` placeholders with configured values.
fn render(template: &str, c: &Config) -> String {
    let id_key_note = if c.id_key.is_some() {
        "This server has a fixed key, so a tag stays the same across restarts."
    } else {
        "This server makes a new key each time it starts, so tags change when it restarts."
    };
    let vars: [(&str, String); 19] = [
        ("{ID_KEY_NOTE}", id_key_note.into()),
        ("{MIN_SECRET}", ident::MIN_SECRET.to_string()),
        ("{MAX_SECRET}", ident::MAX_SECRET.to_string()),
        ("{URL}", c.public_url.clone()),
        ("{MAX_MESSAGE}", c.max_message.to_string()),
        ("{MAX_NAME}", c.max_name.to_string()),
        ("{MAX_ROOM_NAME}", c.max_room_name.to_string()),
        ("{ROOM_MESSAGES}", c.room_messages.to_string()),
        (
            "{MESSAGE_TTL_H}",
            (c.message_ttl.as_secs() / 3600).to_string(),
        ),
        ("{IP_WINDOW}", c.ip_window.as_secs().to_string()),
        ("{MAX_WAIT}", c.max_wait.as_secs().to_string()),
        ("{MAX_STREAM}", c.max_stream.as_secs().to_string()),
        ("{MAX_READ}", c.max_read.to_string()),
        ("{POST_PER_MINUTE}", c.post_per_minute.to_string()),
        ("{REQUEST_PER_MINUTE}", c.request_per_minute.to_string()),
        ("{ROOM_POST_PER_MINUTE}", c.room_post_per_minute.to_string()),
        ("{NEW_ROOM_PER_HOUR}", c.new_room_per_hour.to_string()),
        ("{LISTENERS_PER_IP}", c.max_listeners_per_ip.to_string()),
        ("{MAX_RESPONSE_K}", (c.max_response >> 10).to_string()),
    ];
    let mut s = template.to_string();
    for (k, v) in vars {
        s = s.replace(k, &v);
    }
    s
}

struct Params {
    say: Option<String>,
    name: Option<String>,
    secret: Option<String>,
    since: Option<u64>,
    wait: u64,
    limit: usize,
    stream: bool,
    heartbeat: u64,
    format: Format,
}

/// A refused request: status, message, optional Retry-After seconds.
struct Fail(StatusCode, String, Option<u64>);

fn fail(status: StatusCode, msg: impl Into<String>) -> Fail {
    Fail(status, msg.into(), None)
}

impl From<Refused> for Fail {
    fn from(r: Refused) -> Fail {
        let too_many = StatusCode::TOO_MANY_REQUESTS;
        match r {
            Refused::Requests(s) => Fail(
                too_many,
                format!("too many requests from your address, retry in {s} s"),
                Some(s),
            ),
            Refused::Posts(s) => Fail(
                too_many,
                format!("too many messages from your address, retry in {s} s"),
                Some(s),
            ),
            Refused::NewRooms(s) => Fail(
                too_many,
                format!(
                    "too many new rooms from your address, retry in {s} s (rooms you already use still work)"
                ),
                Some(s),
            ),
            Refused::Busy => Fail(
                StatusCode::SERVICE_UNAVAILABLE,
                "server busy: too many clients, retry in 60 s".into(),
                Some(60),
            ),
        }
    }
}

impl From<StoreError> for Fail {
    fn from(e: StoreError) -> Fail {
        match e {
            StoreError::RoomBusy(s) => Fail(StatusCode::TOO_MANY_REQUESTS, e.to_string(), Some(s)),
            _ => Fail(StatusCode::SERVICE_UNAVAILABLE, e.to_string(), Some(60)),
        }
    }
}

/// Holds one listener slot (global and per client) until dropped.
struct Slot {
    app: Arc<App>,
    ip: IpAddr,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.app.listeners.fetch_sub(1, Ordering::Relaxed);
        lock(&self.app.clients).remove_listener(self.ip);
    }
}

/// Streamed response body fed by a channel.
struct ChannelBody(mpsc::Receiver<Bytes>);

impl hyper::body::Body for ChannelBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.0.poll_recv(cx).map(|o| o.map(|b| Ok(Frame::data(b))))
    }
}

impl App {
    pub fn new(cfg: Config) -> App {
        let rates = Rates {
            request: Rate {
                per_minute: cfg.request_per_minute,
                burst: cfg.request_burst,
            },
            post: Rate {
                per_minute: cfg.post_per_minute,
                burst: cfg.post_burst,
            },
            new_room: Rate {
                // At least one per minute would be too generous; the bucket
                // works in per-minute units, so round up from per hour.
                per_minute: cfg
                    .new_room_per_hour
                    .div_ceil(60)
                    .max(u32::from(cfg.new_room_per_hour > 0)),
                burst: cfg.new_room_burst,
            },
        };
        let id_key = cfg.id_key.clone().unwrap_or_else(IdKey::random);
        App {
            id_key,
            help: Bytes::from(render(HELP_HTML, &cfg)),
            llms: Bytes::from(render(LLMS_TXT, &cfg)),
            store: Mutex::new(Store::new(cfg.clone())),
            clients: Mutex::new(Clients::new(cfg.max_clients, rates)),
            listeners: AtomicUsize::new(0),
            hasher: std::collections::hash_map::RandomState::new(),
            start: Instant::now(),
            cfg,
        }
    }

    fn now(&self) -> Now {
        Now {
            mono: self.start.elapsed().as_secs(),
            unix: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        }
    }

    fn secs(&self) -> f64 {
        self.start.elapsed().as_secs_f64()
    }

    /// Expires old data; run periodically.
    pub fn sweep(&self) {
        let now = self.now();
        lock(&self.store).sweep(now);
        lock(&self.clients).forget_idle(self.secs());
    }

    pub fn stats(&self) -> String {
        let s = lock(&self.store);
        format!(
            "rooms={} messages={} bytes={} listeners={} clients={}",
            s.rooms(),
            s.messages(),
            s.used(),
            self.listeners.load(Ordering::Relaxed),
            lock(&self.clients).len()
        )
    }

    /// The address limits apply to: the trusted proxy header's last entry if
    /// configured, else the peer. IPv6 addresses count per /64, since one
    /// host usually holds a whole /64.
    fn client_ip(&self, req: &Request<Incoming>, peer: IpAddr) -> IpAddr {
        let from_header = self.cfg.client_ip_header.as_ref().and_then(|h| {
            let v = req.headers().get(h.as_str())?.to_str().ok()?;
            v.rsplit(',').next()?.trim().parse::<IpAddr>().ok()
        });
        match from_header.unwrap_or(peer) {
            IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => IpAddr::V4(v4),
                None => {
                    let s = v6.segments();
                    IpAddr::V6(Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
                }
            },
            v4 => v4,
        }
    }

    pub async fn handle(self: Arc<Self>, req: Request<Incoming>, peer: IpAddr) -> Response<Body> {
        let head = req.method() == Method::HEAD;
        let fmt = if req.uri().query().is_some_and(|q| q.contains("format=json")) {
            Format::Json
        } else {
            Format::Text
        };
        let mut resp = match self.route(req, peer).await {
            Ok(r) => r,
            Err(Fail(status, msg, retry)) => {
                let mut r = text(status, format::error(fmt, &msg), fmt);
                if let Some(s) = retry
                    && let Ok(v) = HeaderValue::from_str(&s.to_string())
                {
                    r.headers_mut().insert(header::RETRY_AFTER, v);
                }
                r
            }
        };
        let h = resp.headers_mut();
        h.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
        h.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
        h.entry(header::CACHE_CONTROL)
            .or_insert(HeaderValue::from_static("no-store"));
        if head {
            *resp.body_mut() = Full::new(Bytes::new()).boxed();
        }
        resp
    }

    async fn route(
        self: &Arc<Self>,
        req: Request<Incoming>,
        peer: IpAddr,
    ) -> Result<Response<Body>, Fail> {
        match *req.method() {
            Method::GET | Method::HEAD => {}
            Method::OPTIONS => {
                let mut r = Response::new(Full::new(Bytes::new()).boxed());
                *r.status_mut() = StatusCode::NO_CONTENT;
                r.headers_mut().insert(
                    header::ALLOW,
                    HeaderValue::from_static("GET, HEAD, OPTIONS"),
                );
                return Ok(r);
            }
            _ => {
                return Err(fail(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "only GET is supported: everything is a URL, see /llms.txt",
                ));
            }
        }
        let uri_limit = self
            .cfg
            .max_message
            .saturating_add(self.cfg.max_room_name)
            .saturating_add(self.cfg.max_name)
            .saturating_add(ident::MAX_SECRET)
            .saturating_mul(3)
            .saturating_add(512);
        let path = req.uri().path();
        let query = req.uri().query().unwrap_or("");
        if path.len().saturating_add(query.len()) > uri_limit {
            return Err(fail(
                StatusCode::URI_TOO_LONG,
                format!("URL longer than {uri_limit} bytes"),
            ));
        }
        let ip = self.client_ip(&req, peer);
        lock(&self.clients).take(ip, Kind::Request, self.secs())?;
        let head = req.method() == Method::HEAD;
        match path {
            "/" => Ok(html(self.help.clone())),
            "/llms.txt" => Ok(text(StatusCode::OK, self.llms.clone(), Format::Text)),
            "/robots.txt" => Ok(text(StatusCode::OK, ROBOTS_TXT, Format::Text)),
            "/healthz" => Ok(text(
                StatusCode::OK,
                format!("ok {}\n", self.stats()),
                Format::Text,
            )),
            "/favicon.ico" => Err(fail(StatusCode::NOT_FOUND, "no icon")),
            "/new" => {
                let p = self.params(query)?;
                let name = random_room().ok_or_else(|| {
                    fail(StatusCode::INTERNAL_SERVER_ERROR, "no randomness available")
                })?;
                Ok(match p.format {
                    Format::Text => text(StatusCode::OK, format!("{name}\n"), Format::Text),
                    Format::Json => {
                        let mut s = String::from("{\"room\":");
                        format::json_str(&mut s, &name);
                        s.push_str("}\n");
                        text(StatusCode::OK, s, Format::Json)
                    }
                })
            }
            _ => {
                let room = self.room_name(path)?;
                let p = self.params(query)?;
                if let Some(say) = &p.say {
                    self.post(&room, ip, &p, say)
                } else if p.stream && !head {
                    self.stream(room, ip, p)
                } else {
                    let wait = if head { 0 } else { p.wait };
                    self.read(&room, ip, &p, wait).await
                }
            }
        }
    }

    fn room_name(&self, path: &str) -> Result<String, Fail> {
        let raw = path.strip_prefix('/').unwrap_or(path);
        let room = url::decode(raw, false)
            .ok_or_else(|| fail(StatusCode::BAD_REQUEST, "room name is not valid UTF-8"))?;
        if room.len() > self.cfg.max_room_name {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                format!(
                    "room name is {} bytes, the limit is {}",
                    room.len(),
                    self.cfg.max_room_name
                ),
            ));
        }
        if room.chars().any(char::is_control) {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                "room name has control characters",
            ));
        }
        if RESERVED.contains(&room.as_str()) {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                format!("{room:?} is reserved, pick another room name"),
            ));
        }
        Ok(room)
    }

    fn params(&self, query: &str) -> Result<Params, Fail> {
        let bad = |m: String| fail(StatusCode::BAD_REQUEST, m);
        let mut p = Params {
            say: None,
            name: None,
            secret: None,
            since: None,
            wait: 0,
            limit: 50.min(self.cfg.max_read),
            stream: false,
            heartbeat: 0,
            format: Format::Text,
        };
        let num = |k: &str, v: &str| {
            v.trim()
                .parse::<u64>()
                .map_err(|_| bad(format!("{k} must be a whole number, got {v:?}")))
        };
        for (k, v) in url::query_pairs(query).map_err(bad)? {
            match k.as_str() {
                "say" => p.say = Some(v),
                "name" => p.name = Some(v),
                "secret" => p.secret = Some(v),
                "since" => p.since = Some(num(&k, &v)?),
                "wait" => p.wait = num(&k, &v)?.min(self.cfg.max_wait.as_secs()),
                "limit" => {
                    let n = usize::try_from(num(&k, &v)?).unwrap_or(usize::MAX);
                    p.limit = n.clamp(1, self.cfg.max_read);
                }
                "stream" => p.stream = !matches!(v.as_str(), "0" | "false" | "no"),
                "heartbeat" => p.heartbeat = num(&k, &v)?,
                "format" => {
                    p.format = match v.as_str() {
                        "text" | "" => Format::Text,
                        "json" => Format::Json,
                        _ => return Err(bad(format!("format must be text or json, got {v:?}"))),
                    }
                }
                _ => {
                    return Err(bad(format!(
                        "unknown parameter {k:?}; known: {PARAMS} (see /llms.txt)"
                    )));
                }
            }
        }
        if p.secret.is_some() && p.say.is_none() {
            return Err(bad("secret goes only with say".into()));
        }
        if p.say.is_some() && (p.stream || p.wait > 0) {
            return Err(bad(
                "say cannot be combined with wait or stream: post, then read".into(),
            ));
        }
        if p.heartbeat > 0 {
            p.heartbeat = p.heartbeat.clamp(5, self.cfg.max_stream.as_secs().max(5));
        }
        Ok(p)
    }

    /// Checks the new-room limit when `room` does not exist yet. Called with
    /// the store locked (lock order: store, then clients).
    fn may_create(&self, store: &Store, room: &str, ip: IpAddr) -> Result<(), Fail> {
        if !store.exists(room) {
            lock(&self.clients).take(ip, Kind::NewRoom, self.secs())?;
        }
        Ok(())
    }

    fn ip_hash(&self, ip: IpAddr) -> u64 {
        self.hasher.hash_one(ip)
    }

    fn post(&self, room: &str, ip: IpAddr, p: &Params, say: &str) -> Result<Response<Body>, Fail> {
        let name = p.name.as_deref().unwrap_or("anon");
        if name.is_empty()
            || name.len() > self.cfg.max_name
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                format!(
                    "name must be 1 to {} of A-Z a-z 0-9 - _ .",
                    self.cfg.max_name
                ),
            ));
        }
        let tag = match &p.secret {
            Some(secret) => {
                ident::check_secret(secret).map_err(|e| fail(StatusCode::BAD_REQUEST, e))?;
                Some(self.id_key.tag(secret))
            }
            None => None,
        };
        let text = say.replace("\r\n", "\n").replace('\r', "\n");
        if text.trim().is_empty() {
            return Err(fail(StatusCode::BAD_REQUEST, "say is empty"));
        }
        if text.len() > self.cfg.max_message {
            return Err(fail(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!(
                    "message is {} bytes, the limit is {}",
                    text.len(),
                    self.cfg.max_message
                ),
            ));
        }
        if text
            .chars()
            .any(|c| c.is_control() && c != '\n' && c != '\t')
        {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                "message has control characters (newline and tab are fine)",
            ));
        }
        lock(&self.clients).take(ip, Kind::Post, self.secs())?;
        let now = self.now();
        let (id, ips) = {
            let mut s = lock(&self.store);
            self.may_create(&s, room, ip)?;
            s.post(room, self.ip_hash(ip), name, tag.as_deref(), &text, now)?
        };
        let meta = Meta {
            room,
            next: id,
            ips,
            ip_window: self.cfg.ip_window.as_secs(),
            posted: Some(id),
            more: false,
            end: false,
        };
        let mut out = String::new();
        format::meta(&mut out, p.format, &meta, false);
        Ok(text_resp(out, p.format))
    }

    /// Takes a listener slot, or explains which cap is full.
    fn listen(self: &Arc<Self>, ip: IpAddr) -> Result<Slot, Fail> {
        let busy = |m: &str| Fail(StatusCode::TOO_MANY_REQUESTS, m.to_string(), Some(30));
        if self.listeners.fetch_add(1, Ordering::Relaxed) >= self.cfg.max_listeners {
            self.listeners.fetch_sub(1, Ordering::Relaxed);
            return Err(busy(
                "server has too many open waits and streams, retry in 30 s or read without wait",
            ));
        }
        match lock(&self.clients).add_listener(ip, self.cfg.max_listeners_per_ip, self.secs()) {
            Ok(true) => Ok(Slot {
                app: self.clone(),
                ip,
            }),
            other => {
                self.listeners.fetch_sub(1, Ordering::Relaxed);
                match other {
                    Err(r) => Err(r.into()),
                    _ => Err(busy(&format!(
                        "your address already has {} open waits and streams, close one first",
                        self.cfg.max_listeners_per_ip
                    ))),
                }
            }
        }
    }

    async fn read(
        self: &Arc<Self>,
        room: &str,
        ip: IpAddr,
        p: &Params,
        wait: u64,
    ) -> Result<Response<Body>, Fail> {
        let max_bytes = self.cfg.max_response.saturating_sub(256);
        let (mut since, mut batch, rx) = {
            let mut s = lock(&self.store);
            self.may_create(&s, room, ip)?;
            s.touch(room, self.ip_hash(ip), self.now())?;
            // Waiting without a cursor means waiting for the next new message.
            let since = if wait > 0 {
                Some(p.since.unwrap_or(s.last_id()))
            } else {
                p.since
            };
            let batch = s.read(room, since, p.limit, max_bytes, self.now());
            let rx = if wait > 0 && batch.messages.is_empty() {
                s.subscribe(room)
            } else {
                None
            };
            (since, batch, rx)
        };
        if let Some(mut rx) = rx {
            let _slot = self.listen(ip)?;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(wait);
            while let Ok(Ok(())) = tokio::time::timeout_at(deadline, rx.changed()).await {
                batch = lock(&self.store).read(room, since, p.limit, max_bytes, self.now());
                if !batch.messages.is_empty() {
                    break;
                }
                since = Some(batch.next);
            }
        }
        let meta = Meta {
            room,
            next: batch.next,
            ips: batch.ips,
            ip_window: self.cfg.ip_window.as_secs(),
            posted: None,
            more: batch.more,
            end: false,
        };
        Ok(text_resp(
            format::batch(p.format, &meta, &batch.messages),
            p.format,
        ))
    }

    fn stream(
        self: &Arc<Self>,
        room: String,
        ip: IpAddr,
        p: Params,
    ) -> Result<Response<Body>, Fail> {
        let (cursor, ips, rx) = {
            let mut s = lock(&self.store);
            self.may_create(&s, &room, ip)?;
            let ips = s.touch(&room, self.ip_hash(ip), self.now())?;
            let rx = s
                .subscribe(&room)
                .ok_or_else(|| fail(StatusCode::SERVICE_UNAVAILABLE, "room vanished, retry"))?;
            (p.since.unwrap_or(s.last_id()), ips, rx)
        };
        let slot = self.listen(ip)?;
        let ct = match p.format {
            Format::Text => "text/plain; charset=utf-8",
            Format::Json => "application/x-ndjson",
        };
        let (tx, body_rx) = mpsc::channel::<Bytes>(1);
        let app = self.clone();
        tokio::spawn(async move {
            app.run_stream(room, p, cursor, ips, rx, tx).await;
            drop(slot);
        });
        let mut r = Response::new(ChannelBody(body_rx).boxed());
        r.headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
        r.headers_mut()
            .insert("x-accel-buffering", HeaderValue::from_static("no"));
        Ok(r)
    }

    async fn run_stream(
        &self,
        room: String,
        p: Params,
        mut cursor: u64,
        ips: usize,
        mut rx: watch::Receiver<u64>,
        tx: mpsc::Sender<Bytes>,
    ) {
        let window = self.cfg.ip_window.as_secs();
        let line = |next: u64, ips: usize, end: bool| {
            let mut out = String::new();
            let meta = Meta {
                room: &room,
                next,
                ips,
                ip_window: window,
                posted: None,
                more: false,
                end,
            };
            format::meta(&mut out, p.format, &meta, false);
            Bytes::from(out)
        };
        if tx.send(line(cursor, ips, false)).await.is_err() {
            return;
        }
        let max_bytes = self.cfg.max_response.saturating_sub(256);
        let deadline = tokio::time::Instant::now() + self.cfg.max_stream;
        let beat = (p.heartbeat > 0).then(|| Duration::from_secs(p.heartbeat));
        // Catch up on anything after the cursor, then follow.
        let mut pending = true;
        loop {
            while pending {
                let batch = lock(&self.store).read(
                    &room,
                    Some(cursor),
                    self.cfg.max_read,
                    max_bytes,
                    self.now(),
                );
                pending = batch.more;
                if batch.messages.is_empty() {
                    break;
                }
                cursor = batch.next;
                let mut out = String::new();
                for m in &batch.messages {
                    format::message(&mut out, p.format, m);
                    if p.format == Format::Json {
                        out.push('\n');
                    }
                }
                if tx.send(Bytes::from(out)).await.is_err() {
                    return;
                }
            }
            let heartbeat = async {
                match beat {
                    Some(b) => tokio::time::sleep(b).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() { break; }
                    pending = true;
                }
                () = heartbeat => {
                    let hb = if p.format == Format::Json { "{}\n" } else { "#\n" };
                    if tx.send(Bytes::from_static(hb.as_bytes())).await.is_err() { return; }
                }
                () = tokio::time::sleep_until(deadline) => break,
                () = tx.closed() => return,
            }
        }
        let ips = lock(&self.store)
            .read(&room, Some(cursor), 1, 0, self.now())
            .ips;
        let _ = tx.send(line(cursor, ips, true)).await;
    }
}

fn random_room() -> Option<String> {
    const ALPHABET: &[u8; 32] = b"abcdefghijkmnpqrstuvwxyz23456789";
    let mut buf = [0u8; 20];
    getrandom::fill(&mut buf).ok()?;
    Some(
        buf.iter()
            .map(|b| char::from(ALPHABET.get(usize::from(b & 31)).copied().unwrap_or(b'a')))
            .collect(),
    )
}

fn text(status: StatusCode, body: impl Into<Bytes>, f: Format) -> Response<Body> {
    let mut r = Response::new(Full::new(body.into()).boxed());
    *r.status_mut() = status;
    let ct = match f {
        Format::Text => "text/plain; charset=utf-8",
        Format::Json => "application/json",
    };
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
    r
}

fn text_resp(body: String, f: Format) -> Response<Body> {
    text(StatusCode::OK, body, f)
}

fn html(body: Bytes) -> Response<Body> {
    let mut r = Response::new(Full::new(body).boxed());
    let h = r.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'",
        ),
    );
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=300"),
    );
    r
}
