//! Public item bodies only; reduction, persistence and frozen views keep full content.
use serde_json::Value;

fn units(text: &str) -> usize {
    text.encode_utf16().count()
}

/// Released agent-timeline-content rules: UTF-16 string caps, typed-array
/// admission and depth limits share one budget, independently of wire bytes.
pub(crate) fn limit_item_content(item: &mut Value) {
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
        } else if length < 1024 * 1024 {
            format!("{:.1} KB", length as f64 / 1024.0)
        } else {
            format!("{:.1} MB", length as f64 / (1024.0 * 1024.0))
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
                for (key, value) in fields {
                    *remaining -= units(key) as i64;
                    cut(value, depth + 1, cap, remaining);
                }
            }
            _ => (),
        }
    }
    let budget = if item["type"] == "tool_call" { 64 * 1024 } else { 256 * 1024 };
    let (mut cost, mut lengths) = (0, Vec::new());
    let deep = measure(item, 0, &mut cost, &mut lengths);
    if !deep && cost + lengths.iter().sum::<usize>() <= budget {
        return;
    }
    let markers = 32 * lengths.iter().filter(|&&length| length > 1024).count();
    let available = (budget * 15 / 16).saturating_sub(cost.min(budget / 2) + markers);
    let (mut low, mut high) = (0, lengths.iter().copied().max().unwrap_or(0));
    while low < high {
        let cap = low + (high - low).div_ceil(2);
        if lengths.iter().map(|&length| length.min(cap)).sum::<usize>() <= available {
            low = cap;
        } else {
            high = cap - 1;
        }
    }
    cut(item, 0, low.max(1024), &mut (budget as i64));
}
