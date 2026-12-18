//! Process-wide breadbug reporting setup (ECO-68).

use std::sync::{Mutex, OnceLock};

use bread_utils::{
    bread_client::BreadClient,
    bug::{BugGuard, BugOptions},
};

static GUARD: OnceLock<Mutex<Option<BugGuard>>> = OnceLock::new();

/// Install the process panic hook, crash handlers, log forwarder and
/// heartbeat with the released bread-utils client.
pub fn enable(app: &str, options: BugOptions, test_env: &str) {
    let guard = BreadClient::connect_without_bug_reporting(app).enable_bug_reporting(options);
    let slot = GUARD.get_or_init(|| Mutex::new(None));
    *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(guard);
    if let Some(ticks) = parse_test_trigger(std::env::var(test_env).ok().as_deref()) {
        for _ in 0..ticks {
            tick();
        }
        test_panic();
    }
}

/// Tick the heartbeat from the process main loop.
pub fn tick() {
    if let Some(slot) = GUARD.get() {
        let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(guard) = guard.as_ref() {
            guard.tick();
        }
    }
}

pub fn normal_options(version: &str) -> BugOptions {
    BugOptions::new(version)
}

fn parse_test_trigger(value: Option<&str>) -> Option<u64> {
    value?.trim().parse::<u64>().ok().filter(|n| *n > 0)
}

#[inline(never)]
fn test_panic() {
    panic!("breadbug test panic");
}

#[cfg(test)]
mod tests {
    use super::parse_test_trigger;

    #[test]
    fn test_trigger_accepts_positive_counts_only() {
        assert_eq!(parse_test_trigger(Some("3")), Some(3));
        assert_eq!(parse_test_trigger(Some(" 1 ")), Some(1));
        assert_eq!(parse_test_trigger(Some("0")), None);
        assert_eq!(parse_test_trigger(Some("x")), None);
        assert_eq!(parse_test_trigger(None), None);
    }
}
