//! Percent-decoding of the request target's path and query.

/// Decodes `%XX` escapes; with `plus_is_space`, `+` becomes a space (query
/// strings). A malformed escape is kept as written. `None` if the result is
/// not UTF-8.
pub fn decode(s: &str, plus_is_space: bool) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while let Some(&c) = b.get(i) {
        match c {
            b'%' => match (b.get(i + 1).and_then(hex), b.get(i + 2).and_then(hex)) {
                (Some(h), Some(l)) => {
                    out.push(h << 4 | l);
                    i += 3;
                    continue;
                }
                _ => out.push(c),
            },
            b'+' if plus_is_space => out.push(b' '),
            _ => out.push(c),
        }
        i += 1;
    }
    String::from_utf8(out).ok()
}

fn hex(c: &u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Splits `a=1&b&c=x%20y` into decoded pairs; a bare key has an empty value.
pub fn query_pairs(q: &str) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for part in q.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        let k = decode(k, true).ok_or("parameter name is not UTF-8")?;
        let v = decode(v, true).ok_or_else(|| format!("parameter {k:?} is not UTF-8"))?;
        out.push((k, v));
    }
    Ok(out)
}

/// Percent-encodes everything but unreserved characters, for room names in
/// links.
pub fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s.as_bytes() {
        if c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.' | b'~') {
            out.push(c as char);
        } else {
            out.push('%');
            out.push(HEX.get(usize::from(c >> 4)).copied().unwrap_or('0'));
            out.push(HEX.get(usize::from(c & 15)).copied().unwrap_or('0'));
        }
    }
    out
}

const HEX: [char; 16] = [
    '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F',
];

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn decodes() {
        assert_eq!(decode("my%20room", false).as_deref(), Some("my room"));
        assert_eq!(decode("a+b", false).as_deref(), Some("a+b"));
        assert_eq!(decode("a+b", true).as_deref(), Some("a b"));
        assert_eq!(decode("100%", false).as_deref(), Some("100%"));
        assert_eq!(decode("%zz%4", false).as_deref(), Some("%zz%4"));
        assert_eq!(decode("%C3%A9", false).as_deref(), Some("é"));
        assert_eq!(decode("%FF", false), None);
    }

    #[test]
    fn pairs() {
        let p = query_pairs("say=hi+there&stream&&wait=5").unwrap_or_default();
        assert_eq!(
            p,
            vec![
                ("say".into(), "hi there".into()),
                ("stream".into(), String::new()),
                ("wait".into(), "5".into())
            ]
        );
        assert!(query_pairs("say=%FF").is_err());
    }

    proptest! {
        #[test]
        fn decode_never_panics(s in "\\PC*") {
            let _ = decode(&s, true);
            let _ = query_pairs(&s);
        }

        #[test]
        fn encode_round_trips(s in "\\PC*") {
            prop_assert_eq!(decode(&encode(&s), false), Some(s.clone()));
            prop_assert_eq!(decode(&encode(&s), true), Some(s));
        }

        #[test]
        fn decode_arbitrary_bytes(b in proptest::collection::vec(any::<u8>(), 0..64)) {
            let s = String::from_utf8_lossy(&b);
            let _ = decode(&s, false);
        }
    }
}
