use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

pub const RETRY_INITIAL_DELAY_MS: u64 = 2000;
pub const RETRY_MAX_DELAY_MS: u64 = 30_000;
pub const RETRY_BACKOFF_FACTOR: u64 = 2;
pub const MAX_RATE_LIMIT_RETRIES: u32 = 3;

#[derive(Debug, Clone, Copy)]
pub struct BackoffOutcome {
    pub wait_ms: u64,
    pub exceeds_budget: bool,
}

pub fn should_retry_status(status: u16) -> bool {
    matches!(status, 429 | 500 | 502 | 503 | 504)
}

pub fn compute_backoff_delay(attempt: u32, retry_after: Option<&str>) -> BackoffOutcome {
    compute_backoff_delay_at(attempt, retry_after, SystemTime::now())
}

fn compute_backoff_delay_at(
    attempt: u32,
    retry_after: Option<&str>,
    now: SystemTime,
) -> BackoffOutcome {
    if let Some(raw) = retry_after {
        if let Ok(raw_secs) = raw.parse::<f64>() {
            let target_ms = (raw_secs * 1000.0).ceil() as u64;
            return BackoffOutcome {
                wait_ms: target_ms.min(RETRY_MAX_DELAY_MS),
                exceeds_budget: target_ms > RETRY_MAX_DELAY_MS,
            };
        }
        if let Ok(deadline) = httpdate::parse_http_date(raw)
            && let Ok(wait) = deadline.duration_since(now)
        {
            // Sub-millisecond time still counts against the budget, and the
            // sleep must not fall short of the server's deadline.
            let target_ms = wait.as_nanos().div_ceil(1_000_000);
            let budget_ms = u128::from(RETRY_MAX_DELAY_MS);
            return BackoffOutcome {
                wait_ms: target_ms.min(budget_ms) as u64,
                exceeds_budget: target_ms > budget_ms,
            };
        }
    }

    let mut exp =
        RETRY_INITIAL_DELAY_MS.saturating_mul(RETRY_BACKOFF_FACTOR.saturating_pow(attempt));
    if exp > RETRY_MAX_DELAY_MS {
        exp = RETRY_MAX_DELAY_MS;
    }
    let jitter = exp / 2;
    let wait_ms = (exp / 2) + (jitter / 2);
    BackoffOutcome {
        wait_ms,
        exceeds_budget: false,
    }
}

static ZERO_RETRY_DELAY_FOR_TESTS: AtomicBool = AtomicBool::new(false);

/// Make retry sleeps return immediately so exhaustion paths can be exercised
/// in tests without waiting out the real backoff schedule.
pub fn set_zero_retry_delay_for_tests(enabled: bool) {
    ZERO_RETRY_DELAY_FOR_TESTS.store(enabled, Ordering::SeqCst);
}

pub async fn sleep(ms: u64) {
    if ZERO_RETRY_DELAY_FOR_TESTS.load(Ordering::SeqCst) {
        return;
    }
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

#[cfg(test)]
pub async fn retry_on_statuses<T, E, F>(mut next: F) -> Result<T, E>
where
    E: std::fmt::Debug,
    F: FnMut(u32) -> Result<T, E>,
{
    let mut attempt = 0;
    loop {
        attempt += 1;
        if attempt > MAX_RATE_LIMIT_RETRIES + 1 {
            break;
        }
        match next(attempt) {
            Ok(value) => return Ok(value),
            Err(err) if attempt <= MAX_RATE_LIMIT_RETRIES + 1 => {
                if attempt > MAX_RATE_LIMIT_RETRIES {
                    return Err(err);
                }
                sleep(compute_backoff_delay(attempt, None).wait_ms).await;
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_date_rounds_up_and_respects_budget() {
        let deadline = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let date = httpdate::fmt_http_date(deadline);
        let delay = |remaining| compute_backoff_delay_at(0, Some(&date), deadline - remaining);
        assert_eq!(delay(Duration::from_nanos(1)).wait_ms, 1);
        let budget = Duration::from_millis(RETRY_MAX_DELAY_MS);
        assert_eq!(delay(budget).wait_ms, RETRY_MAX_DELAY_MS);
        assert!(!delay(budget).exceeds_budget);
        assert!(delay(budget + Duration::from_nanos(1)).exceeds_budget);
        assert_eq!(compute_backoff_delay(0, Some("0.0001")).wait_ms, 1);
    }
}
