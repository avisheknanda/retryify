//! Jitter strategies to decorrelate retry waves across clients.
//!
//! Uses an inline xorshift64 PRNG seeded from system time — no `rand` dependency.

use std::cell::Cell;
use std::time::Duration;

/// Trait for applying randomized jitter to a base backoff delay.
///
/// Jitter prevents the "thundering herd" problem where many clients
/// that failed simultaneously all retry at the exact same instant.
pub trait Jitter: Send + Sync + 'static {
    /// Transforms a base delay into a jittered delay.
    fn apply(&self, base: Duration) -> Duration;
}

thread_local! {
    static RNG_STATE: Cell<u64> = Cell::new(seed());
}

fn seed() -> u64 {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(Duration::from_nanos(12345))
        .as_nanos() as u64;
    // Mix in thread id for uniqueness across threads
    let tid = std::thread::current().id();
    let tid_bits: u64 = unsafe { std::mem::transmute_copy(&tid) };
    t ^ tid_bits ^ 0x517cc1b727220a95
}

fn xorshift64() -> u64 {
    RNG_STATE.with(|state| {
        let mut s = state.get();
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        state.set(s);
        s
    })
}

/// Returns a value in [0, max) using the thread-local xorshift64 PRNG.
fn random_below(max: u64) -> u64 {
    if max == 0 {
        return 0;
    }
    xorshift64() % max
}

/// Full jitter: `rand(0, base)`.
///
/// Recommended by AWS as the optimal jitter strategy for most use cases.
/// Produces the widest spread of retry times, maximally decorrelating clients.
pub struct FullJitter;

impl Jitter for FullJitter {
    fn apply(&self, base: Duration) -> Duration {
        let nanos = base.as_nanos() as u64;
        Duration::from_nanos(random_below(nanos.saturating_add(1)))
    }
}

/// Equal jitter: `base/2 + rand(0, base/2)`.
///
/// Guarantees at least half the base delay while still providing decorrelation.
/// A good choice when you need a minimum spacing between attempts.
pub struct EqualJitter;

impl Jitter for EqualJitter {
    fn apply(&self, base: Duration) -> Duration {
        let nanos = base.as_nanos() as u64;
        let half = nanos / 2;
        Duration::from_nanos(half + random_below(half.saturating_add(1)))
    }
}

/// No jitter: returns the base delay unchanged.
///
/// Only appropriate for deterministic tests. Do not use in production —
/// correlated retries cause cascading failures.
pub struct NoJitter;

impl Jitter for NoJitter {
    fn apply(&self, base: Duration) -> Duration {
        base
    }
}
