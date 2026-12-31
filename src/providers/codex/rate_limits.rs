//! Latest Codex account quota snapshot captured from `codex.rate_limits`.
//! Ingress owns publication: Messages HTTP/WS readers, Native Responses body
//! observer and Chat HTTP readers. Reducers and raw fixture replay only carry
//! per-response telemetry. Published quota and credits are kept verbatim.

use super::events::CodexLimitWindow;
use serde_json::{Value, json};
use std::sync::RwLock;
use std::time::{SystemTime, UNIX_EPOCH};

static LATEST: RwLock<Option<Value>> = RwLock::new(None);

#[cfg(test)]
thread_local! {
    pub(super) static TEST_RECORD_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub fn record_event(payload: &Value) -> bool {
    if payload.get("type").and_then(Value::as_str) != Some("codex.rate_limits") {
        return false;
    }

    let Some(rate_limits) = payload
        .get("rate_limits")
        .filter(|limits| limits.is_object())
    else {
        return false;
    };
    let has_flag = |value: &Value, key| value.get(key).and_then(Value::as_bool).is_some();
    let has_window = |name| {
        rate_limits.get(name).is_some_and(|window| {
            window.get("used_percent").and_then(Value::as_f64).is_some()
                || window
                    .get("window_minutes")
                    .and_then(CodexLimitWindow::from_minutes)
                    .is_some()
                || ["reset_at", "reset_after_seconds"]
                    .into_iter()
                    .any(|key| window.get(key).and_then(Value::as_u64).is_some())
                || has_flag(window, "allowed")
        })
    };
    if !(has_flag(rate_limits, "allowed")
        || has_flag(rate_limits, "limit_reached")
        || has_window("primary")
        || has_window("secondary"))
    {
        return false;
    }

    let Ok(mut guard) = LATEST.write() else {
        return false;
    };
    #[cfg(test)]
    TEST_RECORD_CALLS.with(|calls| calls.set(calls.get() + 1));

    let captured_at_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs());

    *guard = Some(json!({
        "rate_limits": rate_limits.clone(),
        "credits": payload.get("credits").cloned().unwrap_or(Value::Null),
        "captured_at_unix": captured_at_unix,
    }));
    true
}

pub fn latest() -> Option<Value> {
    LATEST.read().ok().and_then(|guard| guard.clone())
}

/// Project the latest Codex quota snapshot into the response headers that
/// Claude Code normally receives from Anthropic subscription responses.
///
/// `used_percent` from Codex is 0..100; Anthropic utilization is 0..1.
pub fn apply_anthropic_headers(headers: &mut http::HeaderMap) {
    let Some(snapshot) = latest() else {
        return;
    };
    apply_snapshot_headers(headers, &snapshot);
}

fn apply_snapshot_headers(headers: &mut http::HeaderMap, snapshot: &Value) {
    // A confirmed request-local rejection must not inherit another turn's
    // reset clock, window status or utilization from the global snapshot.
    if headers
        .get("anthropic-ratelimit-unified-status")
        .is_some_and(|status| status == "rejected")
    {
        return;
    }
    let Some(rate_limits) = snapshot.get("rate_limits") else {
        return;
    };

    fn set(headers: &mut http::HeaderMap, name: &'static str, value: String) {
        if let Ok(value) = http::HeaderValue::from_str(&value) {
            headers
                .entry(http::header::HeaderName::from_static(name))
                .or_insert(value);
        }
    }

    fn project_window(headers: &mut http::HeaderMap, window: &Value, kind: CodexLimitWindow) {
        let (utilization_header, reset_header, status_header) = match kind {
            CodexLimitWindow::FiveHour => (
                "anthropic-ratelimit-unified-5h-utilization",
                "anthropic-ratelimit-unified-5h-reset",
                "anthropic-ratelimit-unified-5h-status",
            ),
            CodexLimitWindow::SevenDay => (
                "anthropic-ratelimit-unified-7d-utilization",
                "anthropic-ratelimit-unified-7d-reset",
                "anthropic-ratelimit-unified-7d-status",
            ),
        };
        if let Some(used) = window.get("used_percent").and_then(Value::as_f64) {
            let utilization = (used / 100.0).clamp(0.0, 1.0);
            set(headers, utilization_header, utilization.to_string());
        }
        if let Some(reset_at) = window.get("reset_at").and_then(Value::as_u64) {
            set(headers, reset_header, reset_at.to_string());
        }
        let allowed = window
            .get("allowed")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        set(
            headers,
            status_header,
            if allowed { "allowed" } else { "rejected" }.to_string(),
        );
    }

    let windows = [
        (rate_limits.get("primary"), CodexLimitWindow::FiveHour),
        (rate_limits.get("secondary"), CodexLimitWindow::SevenDay),
    ];
    for kind in [CodexLimitWindow::FiveHour, CodexLimitWindow::SevenDay] {
        // An explicitly classified window wins against a legacy positional
        // guess. A present but unknown duration is not a legacy window.
        let explicit = windows
            .iter()
            .filter_map(|(window, _)| *window)
            .find(|window| {
                window
                    .get("window_minutes")
                    .and_then(CodexLimitWindow::from_minutes)
                    == Some(kind)
            });
        let legacy = || {
            windows.iter().find_map(|(window, position)| {
                window.filter(|window| *position == kind && window.get("window_minutes").is_none())
            })
        };
        if let Some(window) = explicit.or_else(legacy) {
            project_window(headers, window, kind);
        }
    }

    let allowed = rate_limits
        .get("allowed")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    set(
        headers,
        "anthropic-ratelimit-unified-status",
        if allowed { "allowed" } else { "rejected" }.to_string(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_headers_use_window_duration_before_legacy_position() {
        for (primary, secondary, expected) in [
            (
                json!({"window_minutes":10080,"used_percent":80,"reset_at":800}),
                json!({"window_minutes":"300","used_percent":25,"reset_at":250}),
                [Some("0.25"), Some("0.8")],
            ),
            (
                json!({"used_percent":25}),
                json!({"used_percent":80}),
                [Some("0.25"), Some("0.8")],
            ),
            (
                json!({"window_minutes":60,"used_percent":25}),
                json!({"window_minutes":null,"used_percent":80}),
                [None, None],
            ),
            (
                json!({"used_percent":80}),
                json!({"window_minutes":300,"used_percent":25}),
                [Some("0.25"), None],
            ),
        ] {
            let snapshot = json!({"type":"codex.rate_limits","rate_limits":{
                "primary":primary,"secondary":secondary
            }});
            let mut headers = http::HeaderMap::new();
            apply_snapshot_headers(&mut headers, &snapshot);
            for (window, expected) in ["5h", "7d"].into_iter().zip(expected) {
                assert_eq!(
                    headers
                        .get(format!("anthropic-ratelimit-unified-{window}-utilization"))
                        .map(|value| value.to_str().unwrap()),
                    expected,
                    "{snapshot} for {window}",
                );
            }
        }
    }

    #[test]
    fn global_snapshot_cannot_supplement_authoritative_usage_rejection() {
        let snapshot = json!({"rate_limits":{
            "allowed":true,"primary":{"allowed":true,"used_percent":25,"reset_at":100}
        }});
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "anthropic-ratelimit-unified-status",
            "rejected".parse().unwrap(),
        );
        headers.insert("anthropic-ratelimit-unified-reset", "900".parse().unwrap());
        headers.insert(
            "anthropic-ratelimit-unified-5h-reset",
            "900".parse().unwrap(),
        );
        headers.insert("x-should-retry", "false".parse().unwrap());
        apply_snapshot_headers(&mut headers, &snapshot);
        assert_eq!(headers["anthropic-ratelimit-unified-status"], "rejected");
        assert_eq!(headers["anthropic-ratelimit-unified-reset"], "900");
        assert_eq!(headers["anthropic-ratelimit-unified-5h-reset"], "900");
        assert_eq!(headers["x-should-retry"], "false");
        assert!(!headers.contains_key("anthropic-ratelimit-unified-5h-utilization"));
        assert!(!headers.contains_key("anthropic-ratelimit-unified-5h-status"));
    }
}
