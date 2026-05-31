//! Jitter strategies to decorrelate retry waves across clients.
//!
//! Uses an inline xorshift64 PRNG seeded from system time — no `rand` dependency.

use std::cell::Cell;
use std::time::Duration;

use parking_lot::Mutex;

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

/// One step of the xorshift64 PRNG. Returns the next state, which is also the
/// next pseudo-random value. State must never be zero.
fn xorshift64_step(mut s: u64) -> u64 {
    s ^= s << 13;
    s ^= s >> 7;
    s ^= s << 17;
    s
}

fn xorshift64() -> u64 {
    RNG_STATE.with(|state| {
        let s = xorshift64_step(state.get());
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

/// Scales a base delay by `value / u64::MAX`, yielding a duration in `[0, base]`.
fn scale_full(base: Duration, value: u64) -> Duration {
    let frac = value as f64 / u64::MAX as f64;
    base.mul_f64(frac)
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

/// Full jitter with an explicit seed, producing a deterministic sequence of
/// delays. Intended for tests that need reproducible jitter without giving up
/// the decorrelation behavior of [`FullJitter`].
///
/// Unlike [`FullJitter`], which draws from a thread-local PRNG seeded from the
/// clock, `SeededJitter` owns its own PRNG state. Two instances built with the
/// same seed yield the same sequence regardless of thread or wall-clock time.
///
/// ```no_run
/// use retryify::*;
///
/// # #[tokio::main]
/// # async fn main() {
/// let _ = retry(exponential())
///     .jitter(SeededJitter::new(42))
///     .max_attempts(3)
///     .run(
///         |r: &Result<u32, &str>, _| match r {
///             Ok(_) => RetryDecision::Stop,
///             Err(_) => RetryDecision::Retry,
///         },
///         || async { Ok::<u32, &str>(1) },
///     )
///     .await;
/// # }
/// ```
pub struct SeededJitter {
    state: Mutex<u64>,
}

impl SeededJitter {
    /// Creates a seeded full-jitter source. A seed of 0 is remapped to a
    /// non-zero constant, since xorshift64 cannot escape a zero state.
    pub fn new(seed: u64) -> Self {
        let state = if seed == 0 { 0x9e3779b97f4a7c15 } else { seed };
        Self {
            state: Mutex::new(state),
        }
    }

    fn next_u64(&self) -> u64 {
        let mut s = self.state.lock();
        *s = xorshift64_step(*s);
        *s
    }
}

impl Jitter for SeededJitter {
    fn apply(&self, base: Duration) -> Duration {
        scale_full(base, self.next_u64())
    }
}
