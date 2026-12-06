//! Param tokens (`ptok`): the index behind the compat `/txs/events?param=` seek.
//!
//! The compat `param` filter is a case-sensitive LIKE (`%param%`) over the aeson text of an
//! event's params array (`param_text`), object keys included. A token is recorded at every
//! place in that text where a principal prefix occurs (one of [`PREFIXES`] followed by `:`):
//! the maximal run of [`in_charset`] bytes starting there, cut to [`MAX_TOKEN_LEN`] bytes.
//!
//! Exactness. Let `x` be the literal head of the pattern ([`seek_literal`]): its first two
//! bytes are a prefix and `:`, every other byte is in the charset, and the pattern has no
//! wildcard or escape before its end. Every match of the pattern in the text begins with `x`
//! itself, so it begins at a place where a prefix occurs: a recorded place. All bytes of `x`
//! are in the charset, so the run there covers at least `x.len()` bytes, and `x` is a prefix
//! of that place's token (`x.len() <= MAX_TOKEN_LEN`). So the union of the postings of every
//! token that has `x` as a prefix holds every tx with a matching event; the LIKE stays the
//! final filter.
//!
//! The text is a sequence of JSON strings, numbers, literals and the bytes `[]{},:`. A prefix
//! occurrence needs a letter followed by `:`; outside strings a `:` follows only a closing
//! `"`, and `true`/`false`/`null`/numbers are never followed by `:`. So every place lies inside
//! one encoded string (a key or a value), and a run never leaves it (`"` and `\` are not in
//! the charset). [`param_tokens`] therefore scans each string's encoding by [`write_json_str`],
//! the encoder `param_text` uses, which also covers escapes such as `\r:` and `\u000c:`.

use std::collections::BTreeSet;

use serde_json::Value;

/// The first byte of every Pact principal form (`k:`, `w:`, `r:`, `u:`, `m:`, `p:`, `c:`).
pub const PREFIXES: [u8; 7] = *b"kwrumpc";

/// Tokens are cut to this many bytes; a longer `param` literal head takes no seek.
pub const MAX_TOKEN_LEN: usize = 256;

/// The token charset: printable ASCII except `"` and `\` (the bytes a Pact principal may
/// hold, minus the two that start a JSON quote or escape).
pub fn in_charset(b: u8) -> bool {
    b.is_ascii_graphic() && b != b'"' && b != b'\\'
}

/// aeson's encoding of a JSON string (chainweb-data's `paramtext`): `"` and `\` escaped,
/// `\n`, `\r`, `\t` short forms, other control characters as `\u00XX`, everything else raw.
pub fn write_json_str(s: &str, out: &mut Vec<u8>) {
    out.push(b'"');
    for c in s.chars() {
        match c {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                out.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes())
            }
            c => {
                let mut b = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut b).as_bytes());
            }
        }
    }
    out.push(b'"');
}

/// The tokens of one encoded text (any bytes): at every prefix place, the run of charset
/// bytes, cut to [`MAX_TOKEN_LEN`].
pub fn text_tokens(text: &[u8], out: &mut BTreeSet<String>) {
    for i in 0..text.len().saturating_sub(1) {
        if text[i + 1] != b':' || !PREFIXES.contains(&text[i]) {
            continue;
        }
        let run = text[i..].iter().take_while(|&&b| in_charset(b)).count();
        let tok = &text[i..i + run.min(MAX_TOKEN_LEN)];
        // Charset bytes are ASCII.
        out.insert(String::from_utf8_lossy(tok).into_owned());
    }
}

/// The tokens of an event's params value, as they occur in its `param_text`: every object
/// key and string value at any depth, each in its aeson encoding.
pub fn param_tokens(params: &Value, out: &mut BTreeSet<String>) {
    let mut buf = Vec::new();
    let mut walk = vec![params];
    while let Some(v) = walk.pop() {
        match v {
            Value::String(s) => {
                buf.clear();
                write_json_str(s, &mut buf);
                text_tokens(&buf, out);
            }
            Value::Array(a) => walk.extend(a.iter()),
            Value::Object(m) => {
                for (k, x) in m {
                    buf.clear();
                    write_json_str(k, &mut buf);
                    text_tokens(&buf, out);
                    walk.push(x);
                }
            }
            _ => {}
        }
    }
}

/// The tokens of every event of a CommandResult (`out.events[*].params`, the value the compat
/// rows read; a non-array `params` reads as `[]`).
pub fn output_tokens(out: &Value) -> BTreeSet<String> {
    let mut toks = BTreeSet::new();
    for e in out
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(p @ Value::Array(_)) = e.get("params") {
            param_tokens(p, &mut toks);
        }
    }
    toks
}

/// Token characters after the prefix and `:` an entity holds.
pub const ENTITY_CHARS: usize = 9;

/// The `ptok` entity of a token, order-preserving: the prefix's index in [`PREFIXES`] in the
/// top 3 bits, then the first [`ENTITY_CHARS`] bytes after the `:` as base-95 digits (charset
/// byte `b` is digit `b - 0x20`, a missing byte is 0). Tokens that share the prefix and those
/// bytes share an entity (the LIKE is the final filter), and the entities of every token that
/// starts with a literal `x` form one contiguous range ([`entity_range`]), so the sorted
/// entity lists of the posting files and of the hot table are the token dictionary.
/// `None` for a string that is not a token head (no prefix, a non-charset byte).
pub fn ptok_entity(token: &str) -> Option<u64> {
    let b = token.as_bytes();
    let p = PREFIXES.iter().position(|&c| Some(&c) == b.first())?;
    if b.get(1) != Some(&b':') || !b.iter().all(|&c| in_charset(c)) {
        return None;
    }
    Some(encode(p, &b[2..], 0))
}

fn encode(prefix: usize, rest: &[u8], fill: u64) -> u64 {
    let mut v = 0u64;
    for i in 0..ENTITY_CHARS {
        v = v * 95 + rest.get(i).map_or(fill, |&c| u64::from(c - 0x20));
    }
    (prefix as u64) << 61 | v
}

/// The inclusive range of `ptok` entities of every token that has the seek literal `x`
/// ([`seek_literal`]) as a prefix. A single entity when `x` holds [`ENTITY_CHARS`] bytes or
/// more after the `:`.
pub fn entity_range(x: &str) -> Option<(u64, u64)> {
    let lo = ptok_entity(x)?;
    let b = &x.as_bytes()[2..];
    let p = (lo >> 61) as usize;
    Some((lo, encode(p, b, 94)))
}

/// The literal head of a `param` LIKE pattern that the token seek may use, or `None` (walk):
/// the bytes before the first `%`, `_` or `\`, when they start with a prefix and `:`, hold
/// only charset bytes and are at most [`MAX_TOKEN_LEN`] long. Every token that has it as a
/// prefix is a candidate (module doc).
pub fn seek_literal(param: &str) -> Option<&str> {
    let end = param.find(['%', '_', '\\']).unwrap_or(param.len());
    let x = &param[..end];
    let b = x.as_bytes();
    (b.len() >= 2
        && b.len() <= MAX_TOKEN_LEN
        && PREFIXES.contains(&b[0])
        && b[1] == b':'
        && b.iter().all(|&c| in_charset(c)))
    .then_some(x)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn toks(v: Value) -> Vec<String> {
        let mut s = BTreeSet::new();
        param_tokens(&v, &mut s);
        s.into_iter().collect()
    }

    #[test]
    fn tokens_in_values_keys_memos_and_escapes() {
        let k = format!("k:{}", "a".repeat(64));
        assert_eq!(toks(json!([k])), vec![k.clone()]);
        assert_eq!(toks(json!([format!("pay {k} now")])), vec![k.clone()]);
        assert_eq!(toks(json!([{ k.clone(): 1 }])), vec![k.clone()]);
        assert_eq!(
            toks(json!(["r:ns.ks-2", "r:ns.ks"])),
            vec!["r:ns.ks".to_string(), "r:ns.ks-2".to_string()]
        );
        // `talk:x` holds `k:x`; a run stops at a space, a quote, a backslash.
        assert_eq!(toks(json!(["talk:x y"])), vec!["k:x".to_string()]);
        assert_eq!(toks(json!(["m:a\"b"])), vec!["m:a".to_string()]);
        // Escapes put prefix letters into the text: `\r:` and `\u000c:`.
        assert_eq!(toks(json!(["\r:zz"])), vec!["r:zz".to_string()]);
        assert_eq!(toks(json!(["\u{c}:zz"])), vec!["c:zz".to_string()]);
        // Nothing outside strings, nothing without the colon.
        assert!(toks(json!([true, null, 1.5, {"a": [false]}, "kk"])).is_empty());
        // Overlapping places: `w:` inside a `k:` token.
        assert_eq!(
            toks(json!(["k:w:p"])),
            vec!["k:w:p".to_string(), "w:p".to_string()]
        );
        let long = format!("u:{}", "x".repeat(400));
        assert_eq!(toks(json!([long])), vec![long[..MAX_TOKEN_LEN].to_string()]);
    }

    #[test]
    fn seek_literal_gate() {
        assert_eq!(seek_literal("k:abc"), Some("k:abc"));
        assert_eq!(seek_literal("r:n_x.ks"), Some("r:n"));
        assert_eq!(seek_literal("r:ns%"), Some("r:ns"));
        assert_eq!(seek_literal("k:a\\_b"), Some("k:a"));
        assert_eq!(seek_literal("k:"), Some("k:"));
        assert_eq!(seek_literal("k:a b"), None);
        assert_eq!(seek_literal("k:a\"b"), None);
        assert_eq!(seek_literal("x:abc"), None);
        assert_eq!(seek_literal("%k:abc"), None);
        assert_eq!(seek_literal("K:abc"), None);
        assert_eq!(seek_literal("k:é"), None);
        assert_eq!(seek_literal(&format!("k:{}", "a".repeat(300))), None);
    }

    /// The exactness claim, checked by brute force: for every substring `x` of the text that
    /// passes the gate, some token of the text has `x` as a prefix.
    #[test]
    fn every_gated_substring_is_a_token_prefix() {
        let params = json!([
            "pay k:abc to r:ns.ks-2,ok", {"m:free.x|y": ["\r:q", "w:h:p"]}, "u:f:h c:Z"
        ]);
        let mut text = vec![b'['];
        // Same text as param_text for this value: strings only, keys sorted (one key).
        let mut parts = Vec::new();
        for v in params.as_array().unwrap() {
            let mut b = Vec::new();
            match v {
                Value::String(s) => write_json_str(s, &mut b),
                Value::Object(m) => {
                    b.push(b'{');
                    for (k, x) in m {
                        write_json_str(k, &mut b);
                        b.push(b':');
                        b.push(b'[');
                        let xs: Vec<Vec<u8>> = x
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|s| {
                                let mut e = Vec::new();
                                write_json_str(s.as_str().unwrap(), &mut e);
                                e
                            })
                            .collect();
                        b.extend(xs.join(&b','));
                        b.push(b']');
                    }
                    b.push(b'}');
                }
                _ => unreachable!(),
            }
            parts.push(b);
        }
        text.extend(parts.join(&b','));
        text.push(b']');
        let text = String::from_utf8(text).unwrap();
        let tokens = toks(params);
        let mut gated = 0;
        for i in 0..text.len() {
            for j in i + 1..=text.len() {
                let x = &text[i..j];
                if seek_literal(x) == Some(x) {
                    gated += 1;
                    assert!(
                        tokens.iter().any(|t| t.starts_with(x)),
                        "{x:?} is in the text and no token starts with it"
                    );
                }
            }
        }
        assert!(gated > 20);
    }

    #[test]
    fn output_tokens_reads_every_event() {
        let out = json!({"events": [
            {"params": ["k:1"]}, {"params": "m:not-an-array"}, {"params": [{"r:a": "p:b"}]}
        ]});
        let t: Vec<String> = output_tokens(&out).into_iter().collect();
        assert_eq!(t, vec!["k:1", "p:b", "r:a"]);
        assert_ne!(ptok_entity("k:1"), ptok_entity("k:2"));
    }

    #[test]
    fn entities_keep_token_order_and_ranges_cover_extensions() {
        let toks = [
            "c:",
            "k:",
            "k:!",
            "k:0",
            "k:00",
            "k:0a",
            "k:a",
            "k:abcdefghi",
            "k:abcdefghiZZ",
            "k:~~~~~~~~~~",
            "w:",
            "r:ns.ks",
            "r:ns.ks-2",
            "u:f:h",
            "m:coin",
            "p:x",
        ];
        for a in toks {
            for b in toks {
                let (ea, eb) = (ptok_entity(a).unwrap(), ptok_entity(b).unwrap());
                if a[..1] == b[..1] && a < b {
                    assert!(ea <= eb, "{a} {b}");
                }
                // b starts with a: b's entity is in a's range.
                if b.starts_with(a) {
                    let (lo, hi) = entity_range(a).unwrap();
                    assert!(lo <= eb && eb <= hi, "{b} not in the range of {a}");
                } else if a.len() <= 2 + ENTITY_CHARS && a[..1] == b[..1] {
                    // Short literal: the range holds exactly its extensions.
                    let (lo, hi) = entity_range(a).unwrap();
                    assert!(eb < lo || eb > hi, "{b} in the range of {a}");
                }
            }
        }
        assert_eq!(
            entity_range("k:abcdefghi"),
            entity_range("k:abcdefghi-more").map(|r| (r.0, r.0))
        );
        let (lo, hi) = entity_range("k:abcdefghi").unwrap();
        assert_eq!(lo, hi);
        assert_eq!(ptok_entity("x:a"), None);
        assert_eq!(ptok_entity("k:a b"), None);
        assert_eq!(
            ptok_entity(&format!("m:{}", "~".repeat(9))).unwrap() >> 61,
            4
        );
    }
}
