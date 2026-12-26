//! Host trusted wall observation with fail-closed local regression. The
//! selected committed scope floor is still checked by actual typed reads and
//! deterministic apply; this is not a new authority or persisted clock.
use meta_protocol::command::InstantValue;
use meta_raft::replica::TrustedReadClock;
use std::{
    io,
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Shared checked wall-clock addition for operator/runtime deadlines. Returns
/// `None` on overflow or when the result leaves the canonical instant range.
pub fn add_duration(now: InstantValue, cap: Duration) -> Option<InstantValue> {
    now.validate().ok()?;
    let nanos = u64::from(now.nano) + u64::from(cap.subsec_nanos());
    let carry = nanos / 1_000_000_000;
    let nano = (nanos % 1_000_000_000) as u32;
    let seconds = i64::try_from(cap.as_secs())
        .ok()?
        .checked_add(i64::try_from(carry).ok()?)?;
    let value = InstantValue {
        epoch_second: now.epoch_second.checked_add(seconds)?,
        nano,
    };
    value.validate().ok()?;
    Some(value)
}

#[derive(Default)]
pub struct SystemReadClock {
    last: Mutex<Option<InstantValue>>,
}

impl SystemReadClock {
    fn observe(
        &self,
        sample: impl FnOnce() -> io::Result<InstantValue>,
    ) -> io::Result<InstantValue> {
        // Sample under the same lock that orders accepted observations.
        // A preempted caller must not publish an older sample after a newer one.
        let mut last = self
            .last
            .lock()
            .map_err(|_| io::Error::other("trusted host clock state unavailable"))?;
        let value = sample()?;
        value.validate().map_err(io::Error::other)?;
        if last.is_some_and(|v| value < v) {
            return Err(io::Error::other("trusted host wall time regressed"));
        }
        *last = Some(value);
        Ok(value)
    }
}

impl TrustedReadClock for SystemReadClock {
    fn now(&self) -> io::Result<InstantValue> {
        self.observe(|| {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(io::Error::other)?;
            Ok(InstantValue {
                epoch_second: i64::try_from(now.as_secs()).map_err(io::Error::other)?,
                nano: now.subsec_micros() * 1000,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{mpsc, TryLockError};

    fn t(epoch_second: i64, nano: u32) -> InstantValue {
        InstantValue { epoch_second, nano }
    }

    #[test]
    fn concurrent_samples_are_ordered_before_reading_wall_time() {
        let clock = &SystemReadClock::default();
        let (entered, sampling) = mpsc::sync_channel(0);
        let (resume, paused) = mpsc::sync_channel(0);
        std::thread::scope(|scope| {
            let first = scope.spawn(move || {
                clock.observe(|| {
                    entered.send(()).unwrap();
                    paused.recv().unwrap();
                    Ok(t(100, 0))
                })
            });
            sampling.recv().unwrap();
            // Request the lock from a different thread while the first
            // sample is paused. A pre-lock wall read would let us through.
            let blocked = matches!(clock.last.try_lock(), Err(TryLockError::WouldBlock));
            resume.send(()).unwrap();
            assert!(blocked);
            assert_eq!(clock.observe(|| Ok(t(100, 1000))).unwrap(), t(100, 1000));
            assert_eq!(first.join().unwrap().unwrap(), t(100, 0));
        });
        assert!(clock.observe(|| Ok(t(100, 0))).is_err());
        assert_eq!(clock.observe(|| Ok(t(100, 1000))).unwrap(), t(100, 1000));
    }

    #[test]
    fn trusted_system_clock_rejects_backward_samples_and_recovers_monotonic_state() {
        let clock = SystemReadClock::default();
        let observe = |value| clock.observe(|| Ok(value));
        assert_eq!(observe(t(100, 0)).unwrap(), t(100, 0));
        assert_eq!(observe(t(100, 0)).unwrap(), t(100, 0));
        assert_eq!(observe(t(101, 0)).unwrap(), t(101, 0));
        assert!(observe(t(100, 999_998_000))
            .unwrap_err()
            .to_string()
            .contains("regressed"));
        // Neither an unavailable sample nor a rejected regression lowers the floor.
        assert!(clock
            .observe(|| Err(io::Error::other("sample unavailable")))
            .is_err());
        assert!(observe(t(100, 999_999_000)).is_err());
        assert_eq!(observe(t(101, 0)).unwrap(), t(101, 0));
        assert!(observe(t(101, 1_000_000_000)).is_err());
        assert_eq!(observe(t(101, 0)).unwrap(), t(101, 0));
        assert_eq!(observe(t(102, 0)).unwrap(), t(102, 0));
    }
}
