//! End-to-end tests over real sockets.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::app::App;
use crate::config::Config;

async fn start(f: impl FnOnce(&mut Config)) -> (String, Arc<App>) {
    let mut cfg = Config {
        public_url: "http://test".into(),
        ..Config::default()
    };
    f(&mut cfg);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let app = Arc::new(App::new(cfg));
    tokio::spawn(crate::serve(listener, app.clone()));
    (addr, app)
}

async fn send(addr: &str, target: &str, extra: &str) -> TcpStream {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {target} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{extra}\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    s
}

/// Status code and body (content-length responses only).
async fn get_with(addr: &str, target: &str, extra: &str) -> (u16, String, String) {
    let mut s = send(addr, target, extra).await;
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.unwrap();
    let raw = String::from_utf8(buf).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head[9..12].parse().unwrap();
    (status, head.to_string(), body.to_string())
}

async fn get(addr: &str, target: &str) -> (u16, String) {
    let (s, _, b) = get_with(addr, target, "").await;
    (s, b)
}

/// Reads from a streaming response until `want` appears.
async fn read_until(s: &mut TcpStream, acc: &mut String, want: &str) {
    let mut buf = [0u8; 4096];
    tokio::time::timeout(Duration::from_secs(5), async {
        while !acc.contains(want) {
            let n = s.read(&mut buf).await.unwrap();
            assert!(n > 0, "stream closed before {want:?}; got {acc:?}");
            acc.push_str(&String::from_utf8_lossy(&buf[..n]));
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {want:?}; got {acc:?}"));
}

#[tokio::test]
async fn post_and_read() {
    let (a, _) = start(|_| {}).await;
    let (st, body) = get(&a, "/my%20room?say=hello+there&name=alice").await;
    assert_eq!(st, 200);
    assert_eq!(
        body,
        "#room=my%20room next=1 ips=1 ips_window=3600 posted=1\n"
    );
    get(&a, "/my%20room?say=line1%0Aline2&name=bob").await;
    let (_, body) = get(&a, "/my%20room").await;
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines[0], "#room=my%20room next=2 ips=1 ips_window=3600");
    assert!(lines[1].starts_with("1 ") && lines[1].ends_with(" alice hello there"));
    assert!(lines[2].ends_with(" bob line1\\nline2"));
    let (_, body) = get(&a, "/my%20room?since=1").await;
    assert_eq!(body.lines().count(), 2);
    let (_, body) = get(&a, "/my%20room?since=2&format=json").await;
    assert_eq!(
        body,
        "{\"room\":\"my room\",\"next\":2,\"ips\":1,\"ips_window\":3600,\"messages\":[]}\n"
    );
}

#[tokio::test]
async fn errors_are_clear() {
    let (a, _) = start(|c| c.max_message = 10).await;
    let (st, body) = get(&a, "/r?bogus=1").await;
    assert_eq!(st, 400);
    assert!(body.starts_with("error: unknown parameter \"bogus\""));
    let (st, body) = get(&a, "/r?say=01234567890").await;
    assert_eq!(st, 413);
    assert_eq!(body, "error: message is 11 bytes, the limit is 10\n");
    let (st, _) = get(&a, "/r?say=hi&name=a%20b").await;
    assert_eq!(st, 400);
    let (st, _) = get(&a, "/new?say=x").await;
    assert_eq!(
        st, 200,
        "new ignores nothing but rejects unknown params only"
    );
    let (st, body) = get(&a, "/r?say=x&format=json&name=%00").await;
    assert_eq!(st, 400);
    assert!(body.starts_with("{\"error\":"));
    let (st, _) = get(&a, "/llms.txt?x").await;
    assert_eq!(st, 200);
    let (st, _) = get(&a, "/%FF").await;
    assert_eq!(st, 400);
}

#[tokio::test]
async fn pages() {
    let (a, _) = start(|_| {}).await;
    let (st, head, body) = get_with(&a, "/", "").await;
    assert_eq!(st, 200);
    assert!(head.contains("text/html"));
    assert!(head.contains("content-security-policy"));
    assert!(body.contains("http://test/new") && !body.contains("{URL}"));
    let (_, llms) = get(&a, "/llms.txt").await;
    assert!(llms.contains("PUBLIC") && !llms.contains("{MAX_"));
    for page in [&body, &llms] {
        assert!(!page.contains("{ID_KEY_NOTE}") && !page.contains("SECRET}"));
        assert!(page.contains("tags change when it restarts"));
    }
    let (_, name) = get(&a, "/new").await;
    assert_eq!(name.trim().len(), 20);
    let (_, robots) = get(&a, "/robots.txt").await;
    assert!(robots.contains("Disallow: /"));
}

#[tokio::test]
async fn long_poll_wakes_on_post() {
    let (a, _) = start(|_| {}).await;
    let a2 = a.clone();
    let waiter = tokio::spawn(async move { get(&a2, "/w?wait=10").await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    get(&a, "/w?say=ping").await;
    let (st, body) = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(st, 200);
    assert!(body.contains(" anon ping\n"), "{body}");
    // A wait with nothing new times out with an empty batch.
    let (_, body) = get(&a, "/w?since=1&wait=1").await;
    assert_eq!(body, "#room=w next=1 ips=1 ips_window=3600\n");
}

#[tokio::test]
async fn stream_follows_and_frees_its_slot() {
    let (a, app) = start(|c| c.max_listeners_per_ip = 1).await;
    get(&a, "/s?say=before").await;
    let mut s = send(&a, "/s?stream&since=0", "").await;
    let mut acc = String::new();
    read_until(&mut s, &mut acc, " anon before\n").await;
    assert!(acc.contains("#room=s next=0"));
    // The per-address listener cap applies.
    let (st, body) = get(&a, "/s?wait=5").await;
    assert_eq!(st, 429, "{body}");
    get(&a, "/s?say=after").await;
    read_until(&mut s, &mut acc, " anon after\n").await;
    drop(s);
    // Closing the connection frees the slot.
    let mut ok = false;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if app.stats().contains("listeners=0") {
            ok = true;
            break;
        }
    }
    assert!(ok, "{}", app.stats());
}

#[tokio::test]
async fn rate_limits_say_when_to_retry() {
    let (a, _) = start(|c| {
        c.post_burst = 2;
        c.post_per_minute = 6;
    })
    .await;
    get(&a, "/r?say=1").await;
    get(&a, "/r?say=2").await;
    let (st, head, body) = get_with(&a, "/r?say=3", "").await;
    assert_eq!(st, 429);
    assert!(
        head.to_ascii_lowercase().contains("retry-after: 10"),
        "{head}"
    );
    assert_eq!(
        body,
        "error: too many messages from your address, retry in 10 s\n"
    );
}

#[tokio::test]
async fn new_room_limit_and_proxy_header() {
    let (a, _) = start(|c| {
        c.new_room_burst = 2;
        c.client_ip_header = Some("x-forwarded-for".into());
    })
    .await;
    let xff = |ip: &str| format!("X-Forwarded-For: 1.1.1.1, {ip}\r\n");
    assert_eq!(get_with(&a, "/a1", &xff("9.9.9.9")).await.0, 200);
    assert_eq!(get_with(&a, "/a2", &xff("9.9.9.9")).await.0, 200);
    assert_eq!(get_with(&a, "/a3", &xff("9.9.9.9")).await.0, 429);
    // Existing rooms still work, and other addresses are unaffected.
    assert_eq!(get_with(&a, "/a1", &xff("9.9.9.9")).await.0, 200);
    let (_, _, body) = get_with(&a, "/a3", &xff("8.8.8.8")).await;
    assert!(body.contains("ips=1"));
    let (_, _, body) = get_with(&a, "/a1", &xff("2001:db8::1")).await;
    assert!(body.contains("ips=2"));
    let (_, _, body) = get_with(&a, "/a1", &xff("2001:db8::2")).await;
    assert!(body.contains("ips=2"), "same /64 counts once: {body}");
}

#[tokio::test]
async fn reserved_and_long_names() {
    let (a, _) = start(|c| c.max_room_name = 8).await;
    assert_eq!(get(&a, "/new?say=x").await.0, 200);
    assert_eq!(get(&a, "/123456789").await.0, 400);
    assert_eq!(get(&a, "/a%0Ab").await.0, 400);
    let long = format!("/r?say={}", "x".repeat(100_000));
    let (st, _) = get(&a, &long).await;
    assert!(st == 414 || st == 431, "{st}");
}

#[tokio::test]
async fn secrets_give_tags_and_are_never_echoed() {
    use crate::ident::IdKey;
    let key = IdKey::from_hex(&"5a".repeat(32)).unwrap();
    let (a, app) = start(|c| c.id_key = Some(key.clone())).await;
    let secret = "Zq8vN3xLp0WmR7tYk2HcJ5bFs9DgA4eU";
    let other = "Zq8vN3xLp0WmR7tYk2HcJ5bFs9DgA4eV";
    let tag = key.tag(secret);
    let mut seen = String::new();
    for (q, want) in [
        (format!("say=one&name=alice&secret={secret}"), 200),
        (format!("say=two&name=mallory&secret={secret}"), 200),
        (format!("say=three&name=alice&secret={other}"), 200),
        ("say=four&name=alice".into(), 200),
        (format!("say=x&secret={secret}&wait=5"), 400),
        (format!("secret={secret}"), 400),
        (format!("say=x&secret={secret}&format=json&bogus=1"), 400),
        ("say=x&secret=hunter2".into(), 400),
        (format!("say=x&secret={secret}%00"), 400),
    ] {
        let (st, body) = get(&a, &format!("/t?{q}")).await;
        assert_eq!(st, want, "{body}");
        seen.push_str(&body);
    }
    assert!(seen.contains("error: secret must be 16 to 256 bytes"));
    let (_, text) = get(&a, "/t").await;
    let lines: Vec<&str> = text.lines().collect();
    // Same secret, same tag whatever the name; another secret, another tag.
    assert!(lines[1].ends_with(&format!(" !{tag}/alice one")), "{text}");
    assert!(
        lines[2].ends_with(&format!(" !{tag}/mallory two")),
        "{text}"
    );
    assert!(lines[3].contains(&format!(" !{}/alice three", key.tag(other))));
    assert_ne!(key.tag(other), tag);
    assert!(lines[4].ends_with(" alice four"));
    let (_, json) = get(&a, "/t?format=json").await;
    assert!(json.contains(&format!(
        "\"name\":\"alice\",\"tag\":\"{tag}\",\"text\":\"one\""
    )));
    let mut s = send(&a, "/t?stream&since=0", "").await;
    let mut streamed = String::new();
    read_until(&mut s, &mut streamed, " alice four\n").await;
    for out in [&seen, &text, &json, &streamed, &app.stats()] {
        assert!(!out.contains("Zq8vN3xLp0WmR7tYk2HcJ5bFs9DgA4e"), "{out}");
        assert!(!out.contains("hunter2"), "{out}");
    }
    // A server with another key gives other tags, so tags cannot be
    // computed from a secret without the key.
    let (b, _) = start(|_| {}).await;
    get(&b, &format!("/t?say=one&secret={secret}")).await;
    assert!(!get(&b, "/t").await.1.contains(&tag));
}
