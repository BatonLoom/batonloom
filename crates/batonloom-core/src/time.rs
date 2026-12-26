use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Double-clock timestamp: `utc_ms` for persistence/audit and `mono_ms`
/// for deadline checks immune to NTP jumps within a single process run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerTime {
    pub utc_ms: i64,
    pub mono_ms: u64,
}

impl ServerTime {
    pub const fn new(utc_ms: i64, mono_ms: u64) -> Self {
        Self { utc_ms, mono_ms }
    }
}

pub trait Clock: Send + Sync {
    fn now(&self) -> ServerTime;
}

/// Production wall + monotonic clock anchored at construction time.
pub struct SystemClock {
    origin: Instant,
}

impl SystemClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn now(&self) -> ServerTime {
        let utc_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let mono_ms = self.origin.elapsed().as_millis() as u64;
        ServerTime { utc_ms, mono_ms }
    }
}

/// Deterministic controllable clock for unit and integration tests.
#[derive(Debug, Clone)]
pub struct ManualClock {
    inner: Arc<Mutex<ServerTime>>,
}

impl ManualClock {
    pub fn new(initial_utc_ms: i64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ServerTime {
                utc_ms: initial_utc_ms,
                mono_ms: 0,
            })),
        }
    }

    pub fn advance_ms(&self, delta_ms: u64) -> ServerTime {
        let mut guard = self.inner.lock().expect("manual clock lock poisoned");
        guard.mono_ms = guard.mono_ms.saturating_add(delta_ms);
        guard.utc_ms = guard.utc_ms.saturating_add(delta_ms as i64);
        *guard
    }

    pub fn set(&self, time: ServerTime) {
        let mut guard = self.inner.lock().expect("manual clock lock poisoned");
        *guard = time;
    }

    pub fn jump_utc_only(&self, delta_utc_ms: i64) -> ServerTime {
        let mut guard = self.inner.lock().expect("manual clock lock poisoned");
        guard.utc_ms = guard.utc_ms.saturating_add(delta_utc_ms);
        *guard
    }
}

impl Clock for ManualClock {
    fn now(&self) -> ServerTime {
        *self.inner.lock().expect("manual clock lock poisoned")
    }
}
