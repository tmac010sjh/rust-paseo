//! Public item bodies only; reduction, persistence and frozen views keep full content.
use serde_json::Value;

fn units(text: &str) -> usize {
    text.encode_utf16().count()
}

/// Released agent-timeline-content rules: UTF-16 string caps, typed-array
/// admission and depth limits share one budget, independently of wire bytes.
pub fn limit_item_content(item: &mut Value) {
    fn measure(value: &Value, depth: usize, cost: &mut usize, lengths: &mut Vec<usize>) -> bool {
        *cost += 8;
        if depth > 64 {
            return true;
        }
        let mut deep = false;
        match value {
            Value::String(text) => lengths.push(units(text)),
            Value::Array(values) => {
                for value in values {
                    deep |= measure(value, depth + 1, cost, lengths);
                }
            }
            Value::Object(fields) => {
                for (key, value) in fields {
                    *cost += units(key);
                    deep |= measure(value, depth + 1, cost, lengths);
                }
            }
            _ => (),
        }
        deep
    }
    fn marker(length: usize) -> String {
        let size = if length < 1024 {
            format!("{length} B")
        } else {
            let (divisor, suffix) = if length < 1024 * 1024 {
                (1024_u128, "KB")
            } else {
                (1024_u128 * 1024, "MB")
            };
            // ECMAScript toFixed(1) rounds exact positive halves upwards.
            // Both divisors are powers of two; integer arithmetic is exact.
            let tenths = (length as u128 * 10 + divisor / 2) / divisor;
            format!("{}.{:01} {suffix}", tenths / 10, tenths % 10)
        };
        format!("…[truncated {size}]")
    }
    fn cut(value: &mut Value, depth: usize, cap: usize, remaining: &mut i64) {
        *remaining -= 8;
        if depth > 64 {
            *value = Value::String("…[truncated]".into());
            return;
        }
        match value {
            Value::String(text) => {
                let length = units(text);
                if length > cap {
                    *text = if text.starts_with("data:") {
                        marker(length)
                    } else {
                        let prefix: Vec<_> = text.encode_utf16().take(cap).collect();
                        String::from_utf16_lossy(&prefix) + &marker(length - cap)
                    };
                }
                *remaining -= units(text) as i64;
            }
            Value::Array(values) => {
                let mut keep = 0;
                for value in values.iter_mut() {
                    let before = *remaining;
                    cut(value, depth + 1, cap, remaining);
                    if *remaining < 0 {
                        *remaining = before;
                        break;
                    }
                    keep += 1;
                }
                values.truncate(keep);
            }
            Value::Object(fields) => {
                // Object.entries visits canonical array-index keys first,
                // preserving insertion order for all other keys. Traversal
                // order changes the remaining budget of nested arrays.
                let mut keys: Vec<_> = fields.keys().cloned().collect();
                keys.sort_by_key(|key| {
                    key.parse::<u32>()
                        .ok()
                        .filter(|n| *n != u32::MAX && n.to_string() == *key)
                        .map_or((true, 0), |n| (false, n))
                });
                for key in keys {
                    *remaining -= units(&key) as i64;
                    cut(&mut fields[&key], depth + 1, cap, remaining);
                }
            }
            _ => (),
        }
    }
    let budget = if item["type"] == "tool_call" {
        64 * 1024
    } else {
        256 * 1024
    };
    let (mut cost, mut lengths) = (0, Vec::new());
    let deep = measure(item, 0, &mut cost, &mut lengths);
    if !deep && cost + lengths.iter().sum::<usize>() <= budget {
        return;
    }
    let markers = 32 * lengths.iter().filter(|&&length| length > 1024).count();
    let available = (budget * 15 / 16) as i64 - cost.min(budget / 2) as i64 - markers as i64;
    let (mut low, mut high) = (0, lengths.iter().copied().max().unwrap_or(0));
    while low < high {
        let cap = low + (high - low).div_ceil(2);
        if (lengths.iter().map(|&length| length.min(cap)).sum::<usize>() as i64) <= available {
            low = cap;
        } else {
            high = cap - 1;
        }
    }
    cut(item, 0, low.max(1024), &mut (budget as i64));
}
