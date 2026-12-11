//! Output: one line per message in plain text, or JSON.

use std::fmt::Write;

use crate::store::Message;
use crate::url::encode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Text,
    Json,
}

/// `2026-12-10T05:01:02Z` from Unix seconds.
pub fn iso_time(unix: u64) -> String {
    let days = unix / 86_400;
    let rem = unix % 86_400;
    let (y, m, d) = civil_from_days(i64::try_from(days).unwrap_or(0));
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Howard Hinnant's days-to-civil algorithm.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Backslash and newline escaped, so a message is one line.
fn escape_text(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
}

pub fn json_str(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            // Line and paragraph separators break some JavaScript readers.
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c => out.push(c),
        }
    }
    out.push('"');
}

pub fn message(out: &mut String, f: Format, m: &Message) {
    match f {
        Format::Text => {
            // A tagged sender is `!<tag>/<name>`; names cannot hold `!`, so
            // an untagged name never looks like a tag.
            let _ = write!(out, "{} {} ", m.id, iso_time(m.time));
            if let Some(t) = &m.tag {
                let _ = write!(out, "!{t}/");
            }
            let _ = write!(out, "{} ", m.name);
            escape_text(out, &m.text);
            out.push('\n');
        }
        Format::Json => {
            let _ = write!(
                out,
                "{{\"id\":{},\"time\":\"{}\",\"name\":",
                m.id,
                iso_time(m.time)
            );
            json_str(out, &m.name);
            if let Some(t) = &m.tag {
                out.push_str(",\"tag\":");
                json_str(out, t);
            }
            out.push_str(",\"text\":");
            json_str(out, &m.text);
            out.push('}');
        }
    }
}

/// Fields of the status line (text) or object (JSON).
pub struct Meta<'a> {
    pub room: &'a str,
    pub next: u64,
    pub ips: usize,
    pub ip_window: u64,
    pub posted: Option<u64>,
    pub more: bool,
    pub end: bool,
}

/// Text: `#room=<encoded> next=N ips=N ips_window=3600 [posted=N] [more=1] [end=1]`.
/// JSON: the same keys, without the closing brace when `open` (so messages
/// can follow).
pub fn meta(out: &mut String, f: Format, m: &Meta, open: bool) {
    match f {
        Format::Text => {
            let _ = write!(
                out,
                "#room={} next={} ips={} ips_window={}",
                encode(m.room),
                m.next,
                m.ips,
                m.ip_window
            );
            if let Some(p) = m.posted {
                let _ = write!(out, " posted={p}");
            }
            if m.more {
                out.push_str(" more=1");
            }
            if m.end {
                out.push_str(" end=1");
            }
            out.push('\n');
        }
        Format::Json => {
            out.push_str("{\"room\":");
            json_str(out, m.room);
            let _ = write!(
                out,
                ",\"next\":{},\"ips\":{},\"ips_window\":{}",
                m.next, m.ips, m.ip_window
            );
            if let Some(p) = m.posted {
                let _ = write!(out, ",\"posted\":{p}");
            }
            if m.more {
                out.push_str(",\"more\":true");
            }
            if m.end {
                out.push_str(",\"end\":true");
            }
            if !open {
                out.push_str("}\n");
            }
        }
    }
}

/// A whole read response.
pub fn batch(f: Format, meta_: &Meta, messages: &[Message]) -> String {
    let mut out = String::new();
    meta(&mut out, f, meta_, true);
    match f {
        Format::Text => {
            for m in messages {
                message(&mut out, f, m);
            }
        }
        Format::Json => {
            out.push_str(",\"messages\":[");
            for (i, m) in messages.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                message(&mut out, f, m);
            }
            out.push_str("]}\n");
        }
    }
    out
}

pub fn error(f: Format, text: &str) -> String {
    match f {
        Format::Text => format!("error: {text}\n"),
        Format::Json => {
            let mut out = String::from("{\"error\":");
            json_str(&mut out, text);
            out.push_str("}\n");
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn times() {
        assert_eq!(iso_time(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso_time(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(iso_time(1_796_860_862), "2026-12-10T00:01:02Z");
    }

    fn msg(text: &str) -> Message {
        Message {
            id: 7,
            time: 0,
            name: Arc::from("bob"),
            tag: None,
            text: Arc::from(text),
        }
    }

    #[test]
    fn text_is_one_line() {
        let mut s = String::new();
        message(&mut s, Format::Text, &msg("a\nb\\c\u{7}"));
        assert_eq!(s, "7 1970-01-01T00:00:00Z bob a\\nb\\\\c\n");
    }

    #[test]
    fn json_escapes() {
        let mut s = String::new();
        message(&mut s, Format::Json, &msg("q\"\n\u{1}"));
        assert_eq!(
            s,
            r#"{"id":7,"time":"1970-01-01T00:00:00Z","name":"bob","text":"q\"\n\u0001"}"#
        );
    }

    #[test]
    fn tagged_sender() {
        let m = Message {
            tag: Some(Arc::from("jkfnqs6aigywxh7q")),
            ..msg("hi")
        };
        let mut s = String::new();
        message(&mut s, Format::Text, &m);
        assert_eq!(s, "7 1970-01-01T00:00:00Z !jkfnqs6aigywxh7q/bob hi\n");
        s.clear();
        message(&mut s, Format::Json, &m);
        assert_eq!(
            s,
            r#"{"id":7,"time":"1970-01-01T00:00:00Z","name":"bob","tag":"jkfnqs6aigywxh7q","text":"hi"}"#
        );
    }

    #[test]
    fn batches() {
        let m = Meta {
            room: "my room",
            next: 7,
            ips: 2,
            ip_window: 3600,
            posted: None,
            more: true,
            end: false,
        };
        assert_eq!(
            batch(Format::Text, &m, &[msg("hi")]),
            "#room=my%20room next=7 ips=2 ips_window=3600 more=1\n7 1970-01-01T00:00:00Z bob hi\n"
        );
        assert_eq!(
            batch(Format::Json, &m, &[]),
            "{\"room\":\"my room\",\"next\":7,\"ips\":2,\"ips_window\":3600,\"more\":true,\"messages\":[]}\n"
        );
    }
}
