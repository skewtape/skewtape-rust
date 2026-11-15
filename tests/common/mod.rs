//! What the golden tests share: a response compared with its golden, but
//! for nulls (the generated types leave a None out) and how a number is
//! written (1 and 1.0), with an integer kept exact.

/// v with every null-valued object member removed and every number as it
/// compares (see number), at any depth.
pub fn without_nulls(v: serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(m) => serde_json::Value::Object(
            m.into_iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k, without_nulls(v)))
                .collect(),
        ),
        serde_json::Value::Array(a) => {
            serde_json::Value::Array(a.into_iter().map(without_nulls).collect())
        }
        serde_json::Value::Number(n) => number(n),
        other => other,
    }
}

/// A number as it compares. An integral value is that integer, exactly,
/// whether the JSON says 25000000 or a float field re-encodes it as
/// 25000000.0: a float field whose golden value is integral (Go writes 1.0
/// as 1) passes, and an integer that lost digits to a float does not
/// (Standing Rule 5: raw amounts stay exact). Any other number is an f64.
fn number(n: serde_json::Number) -> serde_json::Value {
    if n.is_i64() || n.is_u64() {
        return serde_json::Value::Number(n);
    }
    let f = n.as_f64().expect("a JSON number");
    if f.fract() == 0.0 && (0.0..18_446_744_073_709_551_616.0).contains(&f) {
        return serde_json::Value::from(f as u64);
    }
    if f.fract() == 0.0 && (-9_223_372_036_854_775_808.0..0.0).contains(&f) {
        return serde_json::Value::from(f as i64);
    }
    serde_json::Value::from(f)
}
