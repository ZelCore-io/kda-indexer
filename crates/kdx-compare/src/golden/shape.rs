//! Shape catalogue (checker-after-oracles design, E6): per capture shape, the status codes
//! stock answered and, per JSON path, the value types it used and whether a key was always
//! there. Built from the stock answers a golden capture kept ([`super::corpus::classify`]),
//! stored beside the corpus (`shapes.json`), and checked against ours' answers on replay.
//!
//! Paths are JSON pointers with every array index written `[]`, so `/data/block/events/[]/name`
//! stands for the name of every event. A key is **required** under its parent when every
//! object stock answered at the parent path had it. An answer conforms when its status is one
//! stock used for the shape, every path in it is one stock used with a type stock used there
//! (`null` included: a field stock never left null must not be null), and no required key is
//! missing. A raw (non-JSON) answer is checked on its status only.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The catalogue entry of one shape.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Shape {
    pub statuses: BTreeSet<u16>,
    /// Path -> JSON types seen there (`null`, `bool`, `number`, `string`, `array`, `object`).
    pub types: BTreeMap<String, BTreeSet<String>>,
    /// Object path -> answers' objects seen there.
    #[serde(default)]
    pub objects: BTreeMap<String, u64>,
    /// Key path -> how many of the parent's objects had the key.
    #[serde(default)]
    pub keys: BTreeMap<String, u64>,
    /// Answers that were JSON (raw answers only add a status).
    #[serde(default)]
    pub answers: u64,
}

/// Shape name -> its entry.
pub type Catalogue = BTreeMap<String, Shape>;

fn ty(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn child(path: &str, key: &str) -> String {
    format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"))
}

impl Shape {
    /// Adds one stock answer (`body` is `None` for a raw one).
    pub fn learn(&mut self, status: u16, body: Option<&Value>) {
        self.statuses.insert(status);
        if let Some(b) = body {
            self.answers += 1;
            self.walk_learn("", b);
        }
    }

    fn walk_learn(&mut self, path: &str, v: &Value) {
        self.types
            .entry(path.to_string())
            .or_default()
            .insert(ty(v).to_string());
        match v {
            Value::Object(m) => {
                *self.objects.entry(path.to_string()).or_default() += 1;
                for (k, x) in m {
                    let p = child(path, k);
                    *self.keys.entry(p.clone()).or_default() += 1;
                    self.walk_learn(&p, x);
                }
            }
            Value::Array(a) => {
                let p = format!("{path}/[]");
                for x in a {
                    self.walk_learn(&p, x);
                }
            }
            _ => {}
        }
    }

    /// The ways an answer breaks the shape (empty when it conforms), at most `max` of them.
    pub fn check(&self, status: u16, body: Option<&Value>, max: usize) -> Vec<String> {
        let mut out = Vec::new();
        if !self.statuses.contains(&status) {
            out.push(format!(
                "status {status} not in stock's {:?}",
                self.statuses
            ));
        }
        if let Some(b) = body {
            if self.answers == 0 {
                out.push("a JSON answer where stock answered only raw text".into());
            } else {
                self.walk_check("", b, &mut out, max);
            }
        }
        out.truncate(max);
        out
    }

    fn walk_check(&self, path: &str, v: &Value, out: &mut Vec<String>, max: usize) {
        if out.len() >= max {
            return;
        }
        let Some(seen) = self.types.get(path) else {
            out.push(format!("{path}: a path stock never answered"));
            return;
        };
        if !seen.contains(ty(v)) {
            out.push(format!("{path}: {} where stock had {:?}", ty(v), seen));
            return;
        }
        match v {
            Value::Object(m) => {
                let n = self.objects.get(path).copied().unwrap_or(0);
                // Required keys of this object path: a key every stock object here had.
                let prefix = format!("{path}/");
                for (kp, c) in self.keys.range(prefix.clone()..) {
                    if !kp.starts_with(&prefix) {
                        break;
                    }
                    let rest = &kp[prefix.len()..];
                    if rest.contains('/') || rest == "[]" {
                        continue;
                    }
                    let key = rest.replace("~1", "/").replace("~0", "~");
                    if *c == n && n > 0 && !m.contains_key(&key) {
                        out.push(format!("{kp}: a key stock always had is missing"));
                    }
                }
                for (k, x) in m {
                    self.walk_check(&child(path, k), x, out, max);
                }
            }
            Value::Array(a) => {
                let p = format!("{path}/[]");
                for x in a {
                    self.walk_check(&p, x, out, max);
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn learned() -> Shape {
        let mut s = Shape::default();
        s.learn(
            200,
            Some(&json!({"a": 1, "b": "x", "c": null, "l": [{"k": 1}]})),
        );
        s.learn(200, Some(&json!({"a": 2, "b": "y", "c": 3, "l": []})));
        s.learn(400, None);
        s
    }

    #[test]
    fn conforming_answers_pass() {
        let s = learned();
        assert!(s
            .check(
                200,
                Some(&json!({"a": 9, "b": "z", "c": null, "l": [{"k": 2}]})),
                9
            )
            .is_empty());
        assert!(s.check(400, None, 9).is_empty());
    }

    #[test]
    fn violations_are_named() {
        let s = learned();
        let v = s.check(200, Some(&json!({"a": "9", "c": 1, "l": [], "new": 1})), 9);
        let t = v.join("; ");
        assert!(t.contains("/a: string"), "{t}");
        assert!(t.contains("/b: a key stock always had is missing"), "{t}");
        assert!(t.contains("/new: a path stock never answered"), "{t}");
        assert_eq!(s.check(404, None, 9).len(), 1);
        // `b` was never null at stock.
        assert!(!s
            .check(200, Some(&json!({"a": 1, "b": null, "c": 1, "l": []})), 9)
            .is_empty());
    }
}
