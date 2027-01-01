//! One hard read deadline, shared between barrier and state-machine observation.
//! Used by qualification; production service must provide authenticated actor
//! and qualified authoritative clock, not a client-supplied sample.
use meta_protocol::command::InstantValue;
use std::time::Duration;
use tokio::time::Instant;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeadlineFailure {
    Exceeded,
    ClockRegressed,
}
#[derive(Clone, Copy, Debug)]
pub struct ReadDeadline {
    pub(crate) start_wall: InstantValue,
    pub(crate) absolute: InstantValue,
    pub(crate) end: Instant,
}
/// Local lifetime of one original peer snapshot stream, beginning before
/// the first peer authorization. It does not
/// issue new time or authority; every queue and phase reuses the very same
/// original absolute/monotonic limit and non-regressing trusted clock.
#[derive(Clone)]
pub(crate) struct SnapshotStreamDeadline {
    deadline: ReadDeadline,
    clock: std::sync::Arc<dyn crate::replica::TrustedReadClock>,
    observed: Option<InstantValue>,
}
impl SnapshotStreamDeadline {
    pub(crate) fn new(
        deadline: ReadDeadline,
        clock: std::sync::Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Self {
        Self {
            deadline,
            clock,
            observed: None,
        }
    }
    pub(crate) fn deadline(&self) -> ReadDeadline {
        self.deadline
    }
    // Advance only from the exact same physically owned stream. Never
    // replace its original clock, absolute deadline or monotonic start.
    pub(crate) fn advance_from(&mut self, next: &Self) -> std::io::Result<()> {
        if !std::sync::Arc::ptr_eq(&self.clock, &next.clock)
            || self.deadline.start_wall != next.deadline.start_wall
            || self.deadline.absolute != next.deadline.absolute
            || self.deadline.end != next.deadline.end
            || next.observed.is_none()
            || self
                .observed
                .is_some_and(|prior| next.observed.is_none_or(|v| v < prior))
        {
            return Err(std::io::Error::other(
                "snapshot stream deadline identity or observation changed",
            ));
        }
        self.observed = next.observed;
        Ok(())
    }
    pub(crate) fn check(&mut self) -> std::io::Result<()> {
        let wall = self.clock.now()?;
        if wall.nano % 1000 != 0 {
            return Err(std::io::Error::other(
                "snapshot stream clock is not canonical",
            ));
        }
        self.deadline
            .check(wall, self.observed)
            .map_err(|failure| match failure {
                DeadlineFailure::Exceeded => {
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "snapshot stream deadline")
                }
                DeadlineFailure::ClockRegressed => {
                    std::io::Error::other("snapshot stream clock regressed")
                }
            })?;
        self.observed = Some(wall);
        Ok(())
    }
    /// Only pure asynchronous queue waits use timeout_at. Physical work
    /// carries the same deadline and joins its owned blocking operation.
    pub(crate) async fn wait<T>(
        &mut self,
        future: impl std::future::Future<Output = std::io::Result<T>>,
        message: &'static str,
    ) -> std::io::Result<T> {
        self.check()?;
        let result = tokio::time::timeout_at(self.deadline.end, future)
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, message))??;
        self.check()?;
        Ok(result)
    }
    pub(crate) async fn acquire(
        &mut self,
        semaphore: std::sync::Arc<tokio::sync::Semaphore>,
    ) -> std::io::Result<tokio::sync::OwnedSemaphorePermit> {
        self.check()?;
        let permit = tokio::time::timeout_at(self.deadline.end, semaphore.acquire_owned())
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "snapshot stream permit deadline",
                )
            })?
            .map_err(std::io::Error::other)?;
        self.check()?;
        Ok(permit)
    }
}
/// One configured local maintenance operation and its real polling interval.
/// Bounds scheduling only, never a write/clock/retention authority.
pub const RECOVERY_MAINTENANCE_POLL_MILLIS: u64 = 2_000;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryMaintenanceWindow {
    cap: Duration,
    lead_millis: u64,
}
impl RecoveryMaintenanceWindow {
    pub fn new(cap: Duration) -> Result<Self, DeadlineFailure> {
        let ms = u64::try_from(cap.as_millis()).map_err(|_| DeadlineFailure::Exceeded)?;
        // One poll interval for detection latency and a second explicit
        // interval for positive authorization margin before the old expiry.
        let slack = RECOVERY_MAINTENANCE_POLL_MILLIS
            .checked_mul(2)
            .ok_or(DeadlineFailure::Exceeded)?;
        let lead_millis = ms.checked_add(slack).ok_or(DeadlineFailure::Exceeded)?;
        let two_windows = lead_millis
            .checked_mul(2)
            .ok_or(DeadlineFailure::Exceeded)?;
        // A worst-case successful capture plus its next complete authorized
        // replacement must both fit the original signed maximum anchor lease.
        // A 240s operation fits once but cannot sustain the continuous profile.
        if ms == 0
            || cap != Duration::from_millis(ms)
            || two_windows >= meta_protocol::root::anchor::MAX_ROOT_RECOVERY_LEASE_MILLIS as u64
        {
            return Err(DeadlineFailure::Exceeded);
        }
        Ok(Self { cap, lead_millis })
    }
    pub fn cap(self) -> Duration {
        self.cap
    }
    pub fn due_before(self, now: InstantValue) -> Result<InstantValue, DeadlineFailure> {
        self.extend(now)
    }
    pub fn extend(self, base: InstantValue) -> Result<InstantValue, DeadlineFailure> {
        if base.nano % 1000 != 0 {
            return Err(DeadlineFailure::ClockRegressed);
        }
        meta_protocol::receipt::archive::retention::archive_protection_horizon(
            base,
            self.lead_millis,
        )
        .map_err(|_| DeadlineFailure::Exceeded)
    }
    /// Exact bounded current operation remainder plus one complete next
    /// configured window. Same signed base policy on every selected cut.
    pub fn protection_target(
        self,
        base: InstantValue,
        observed: InstantValue,
        absolute: InstantValue,
    ) -> Result<InstantValue, DeadlineFailure> {
        for v in [base, observed, absolute] {
            if v.validate_micros().is_err() {
                return Err(DeadlineFailure::ClockRegressed);
            }
        }
        let micros =
            |v: InstantValue| i128::from(v.epoch_second) * 1_000_000 + i128::from(v.nano / 1000);
        let remainder = micros(absolute) - micros(observed);
        if remainder <= 0
            || remainder
                > i128::try_from(self.cap.as_micros()).map_err(|_| DeadlineFailure::Exceeded)?
            || base <= observed
        {
            return Err(DeadlineFailure::Exceeded);
        }
        let value = micros(base)
            .checked_add(remainder)
            .ok_or(DeadlineFailure::Exceeded)?;
        let target = InstantValue {
            epoch_second: i64::try_from(value.div_euclid(1_000_000))
                .map_err(|_| DeadlineFailure::Exceeded)?,
            nano: u32::try_from(value.rem_euclid(1_000_000) * 1000)
                .map_err(|_| DeadlineFailure::Exceeded)?,
        };
        self.extend(target)
    }
    /// A fresh external effect needs the original selected owner through
    /// the complete requested operation. Only already-known immutable ACK
    /// custody may reduce the deadline to a shorter current authorization.
    pub fn require_current_authorization(
        self,
        authorized: InstantValue,
        operation_end: InstantValue,
    ) -> Result<(), DeadlineFailure> {
        for v in [authorized, operation_end] {
            if v.validate_micros().is_err() {
                return Err(DeadlineFailure::ClockRegressed);
            }
        }
        if authorized < operation_end {
            return Err(DeadlineFailure::Exceeded);
        }
        Ok(())
    }
    pub fn require_next_authorization(
        self,
        authorized: InstantValue,
        operation_end: InstantValue,
    ) -> Result<(), DeadlineFailure> {
        if authorized.validate_micros().is_err() || authorized <= self.extend(operation_end)? {
            return Err(DeadlineFailure::Exceeded);
        }
        Ok(())
    }
    pub fn requires_refresh(
        self,
        now: InstantValue,
        retained: InstantValue,
        authorized: InstantValue,
        invalidated: bool,
    ) -> Result<bool, DeadlineFailure> {
        let before = self.due_before(now)?;
        Ok(invalidated || retained <= before || authorized <= before)
    }
    /// Bound a caller-supplied manual operation to the same original host
    /// configured cap while preserving its existing absolute/monotonic end.
    pub fn constrain(
        self,
        deadline: ReadDeadline,
        now: InstantValue,
    ) -> Result<ReadDeadline, DeadlineFailure> {
        let operation = meta_protocol::receipt::archive::retention::archive_protection_horizon(
            now,
            self.cap.as_millis() as u64,
        )
        .map_err(|_| DeadlineFailure::Exceeded)?;
        deadline.shorten_recovery_to(now, operation)
    }
}
impl ReadDeadline {
    /// Sample trusted time once for an ordinary user request. Never reset this
    /// deadline when the request passes through additional authority checks.
    pub fn for_request(
        clock: &dyn crate::replica::TrustedReadClock,
        absolute: InstantValue,
    ) -> Result<Self, crate::replica::ReadFailure> {
        use crate::replica::ReadFailure;
        let now = crate::replica::read::checked_clock(clock)?;
        Self::start(now, absolute).map_err(|error| match error {
            DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
            DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
        })
    }

    pub fn start(
        start_wall: InstantValue,
        absolute: InstantValue,
    ) -> Result<Self, DeadlineFailure> {
        Self::start_bounded(start_wall, absolute, Duration::from_secs(5))
    }
    /// Explicit local qualified recovery-operation bound. Same one absolute
    /// wall/monotonic deadline, never reset by provider chunks or peer stages.
    pub fn start_recovery(
        start_wall: InstantValue,
        absolute: InstantValue,
        local_cap: Duration,
    ) -> Result<Self, DeadlineFailure> {
        Self::start_bounded(start_wall, absolute, local_cap)
    }
    /// Explicit finite cache-bootstrap workflow; regular reads remain 5s.
    pub fn start_catalog_workflow(
        start_wall: InstantValue,
        absolute: InstantValue,
        cap_millis: u64,
    ) -> Result<Self, DeadlineFailure> {
        if cap_millis == 0 || cap_millis > 60_000 {
            return Err(DeadlineFailure::Exceeded);
        }
        let cap_wall = meta_protocol::state::plus_millis(start_wall, cap_millis as i64)
            .map_err(|_| DeadlineFailure::ClockRegressed)?;
        Self::start_bounded(
            start_wall,
            absolute.min(cap_wall),
            Duration::from_millis(cap_millis),
        )
    }
    /// Each fresh actual ReadIndex is at most five seconds and cannot extend
    /// the original catalog workflow's monotonic or wall bound.
    pub fn catalog_read_slice(self, wall: InstantValue) -> Result<Self, DeadlineFailure> {
        self.check(wall, None)?;
        let cap_wall = meta_protocol::state::plus_millis(wall, 5000)
            .map_err(|_| DeadlineFailure::ClockRegressed)?;
        let absolute = self.absolute.min(cap_wall);
        let budget = Self::wall_budget(
            wall,
            absolute,
            Duration::from_secs(5).min(self.remaining_monotonic()),
        )?;
        let end = Instant::now()
            .checked_add(budget)
            .ok_or(DeadlineFailure::Exceeded)?
            .min(self.end);
        Ok(Self {
            start_wall: self.start_wall,
            absolute,
            end,
        })
    }
    fn wall_budget(
        wall: InstantValue,
        absolute: InstantValue,
        cap: Duration,
    ) -> Result<Duration, DeadlineFailure> {
        if wall.validate().is_err() || absolute.validate().is_err() {
            return Err(DeadlineFailure::ClockRegressed);
        }
        let n = (i128::from(absolute.epoch_second) - i128::from(wall.epoch_second)) * 1_000_000_000
            + i128::from(absolute.nano)
            - i128::from(wall.nano);
        if n <= 0 || cap.is_zero() {
            return Err(DeadlineFailure::Exceeded);
        }
        let n = (n as u128).min(cap.as_nanos());
        let secs = u64::try_from(n / 1_000_000_000).map_err(|_| DeadlineFailure::Exceeded)?;
        Ok(Duration::new(secs, (n % 1_000_000_000) as u32))
    }
    fn start_bounded(
        start_wall: InstantValue,
        absolute: InstantValue,
        cap: Duration,
    ) -> Result<Self, DeadlineFailure> {
        let budget = Self::wall_budget(start_wall, absolute, cap)?;
        let end = Instant::now()
            .checked_add(budget)
            .ok_or(DeadlineFailure::Exceeded)?;
        Ok(Self {
            start_wall,
            absolute,
            end,
        })
    }
    pub fn shorten_recovery_to(
        self,
        wall: InstantValue,
        upper: InstantValue,
    ) -> Result<Self, DeadlineFailure> {
        self.check(wall, None)?;
        upper
            .validate()
            .map_err(|_| DeadlineFailure::ClockRegressed)?;
        let absolute = self.absolute.min(upper);
        let budget = Self::wall_budget(
            wall,
            absolute,
            self.end.saturating_duration_since(Instant::now()),
        )?;
        let end = Instant::now()
            .checked_add(budget)
            .ok_or(DeadlineFailure::Exceeded)?
            .min(self.end);
        Ok(Self {
            start_wall: self.start_wall,
            absolute,
            end,
        })
    }
    pub fn monotonic_end(self) -> Instant {
        self.end
    }
    pub fn remaining_monotonic(self) -> Duration {
        self.end.saturating_duration_since(Instant::now())
    }
    pub fn absolute_deadline(self) -> InstantValue {
        self.absolute
    }
    pub fn shorten_to(
        self,
        wall: InstantValue,
        upper: InstantValue,
    ) -> Result<Self, DeadlineFailure> {
        self.check(wall, None)?;
        upper
            .validate()
            .map_err(|_| DeadlineFailure::ClockRegressed)?;
        let cap = InstantValue {
            epoch_second: self
                .start_wall
                .epoch_second
                .checked_add(5)
                .ok_or(DeadlineFailure::Exceeded)?,
            nano: self.start_wall.nano,
        };
        let absolute = self.absolute.min(upper).min(cap);
        let n = (i128::from(absolute.epoch_second) - i128::from(wall.epoch_second)) * 1_000_000_000
            + i128::from(absolute.nano)
            - i128::from(wall.nano);
        if n <= 0 {
            return Err(DeadlineFailure::Exceeded);
        }
        let end = Instant::now()
            .checked_add(Duration::from_nanos(n.min(5_000_000_000) as u64))
            .ok_or(DeadlineFailure::Exceeded)?
            .min(self.end);
        Ok(Self {
            start_wall: self.start_wall,
            absolute,
            end,
        })
    }
    pub fn check(
        self,
        wall: InstantValue,
        observed: Option<InstantValue>,
    ) -> Result<(), DeadlineFailure> {
        if wall.validate().is_err() {
            return Err(DeadlineFailure::ClockRegressed);
        }
        if Instant::now() >= self.end || wall >= self.absolute {
            return Err(DeadlineFailure::Exceeded);
        }
        if wall < self.start_wall || observed.is_some_and(|t| wall < t) {
            return Err(DeadlineFailure::ClockRegressed);
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn ordinary_request_distinguishes_invalid_time_from_expiry() {
        use crate::replica::{ReadFailure, TrustedReadClock};
        struct Clock(InstantValue);
        impl TrustedReadClock for Clock {
            fn now(&self) -> std::io::Result<InstantValue> {
                Ok(self.0)
            }
        }
        let start = InstantValue {
            epoch_second: 100,
            nano: 0,
        };
        let future = InstantValue {
            epoch_second: 180,
            nano: 0,
        };
        let valid = Clock(start);
        let deadline = ReadDeadline::for_request(&valid, future).unwrap();
        assert!(deadline.remaining_monotonic() <= Duration::from_secs(5));
        assert_eq!(deadline.absolute_deadline(), future);
        assert_eq!(
            ReadDeadline::for_request(&valid, start).unwrap_err(),
            ReadFailure::DeadlineExceeded
        );
        let invalid = Clock(InstantValue { nano: 1, ..start });
        assert_eq!(
            ReadDeadline::for_request(&invalid, future).unwrap_err(),
            ReadFailure::Unavailable
        );
    }
    #[tokio::test]
    async fn actual_recovery_bound_never_resets_or_widens_ordinary() {
        let start = InstantValue {
            epoch_second: 100,
            nano: 0,
        };
        let absolute = InstantValue {
            epoch_second: 160,
            nano: 0,
        };
        let ordinary = ReadDeadline::start(start, absolute).unwrap();
        let recovery =
            ReadDeadline::start_recovery(start, absolute, Duration::from_secs(30)).unwrap();
        assert!(ordinary.remaining_monotonic() <= Duration::from_secs(5));
        assert!(recovery.remaining_monotonic() > Duration::from_secs(20));
        let shortened = recovery
            .shorten_recovery_to(
                InstantValue {
                    epoch_second: 110,
                    nano: 0,
                },
                InstantValue {
                    epoch_second: 120,
                    nano: 0,
                },
            )
            .unwrap();
        assert!(shortened.monotonic_end() <= recovery.monotonic_end());
        assert!(shortened.remaining_monotonic() <= Duration::from_secs(10));
        assert!(recovery
            .shorten_recovery_to(
                InstantValue {
                    epoch_second: 99,
                    nano: 0
                },
                absolute
            )
            .is_err());
    }
    #[test]
    fn configured_recovery_maintenance_window_preserves_full_next_operation() {
        let t = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let short = RecoveryMaintenanceWindow::new(Duration::from_secs(120)).unwrap();
        let boundary = RecoveryMaintenanceWindow::new(Duration::from_secs(145)).unwrap();
        assert_eq!(short.due_before(t(100)).unwrap(), t(224));
        assert_eq!(boundary.due_before(t(100)).unwrap(), t(249));
        assert!(!short
            .requires_refresh(t(100), t(225), t(225), false)
            .unwrap());
        assert!(short
            .requires_refresh(t(100), t(224), t(400), false)
            .unwrap());
        assert!(short
            .requires_refresh(t(100), t(400), t(224), false)
            .unwrap());
        assert!(short
            .requires_refresh(t(100), t(400), t(400), true)
            .unwrap());
        assert_eq!(
            short.protection_target(t(160), t(100), t(220)).unwrap(),
            t(404)
        );
        assert!(short.require_current_authorization(t(219), t(220)).is_err());
        assert!(short.require_current_authorization(t(220), t(220)).is_ok());
        assert!(short.require_current_authorization(t(300), t(220)).is_ok());
        assert!(short.require_next_authorization(t(344), t(220)).is_err());
        assert!(short.require_next_authorization(t(345), t(220)).is_ok());
        assert!(short.require_next_authorization(t(180), t(220)).is_err());
        assert_eq!(
            short.protection_target(t(160), t(100), t(150)).unwrap(),
            t(334)
        );
        assert!(short.protection_target(t(160), t(100), t(221)).is_err());
        assert!(short.protection_target(t(160), t(100), t(100)).is_err());
        // Two successful worst-case consecutive operations even when the
        // next due check is delayed by the entire configured polling interval.
        for (window, cap, due) in [(short, 120, 176), (boundary, 145, 151)] {
            assert!(!window
                .requires_refresh(t(cap), t(500), t(300), false)
                .unwrap());
            assert!(window
                .requires_refresh(t(due), t(500), t(300), false)
                .unwrap());
            assert!(!window
                .requires_refresh(t(due - 1), t(500), t(300), false)
                .unwrap());
            assert!(due + 2 + cap < 300);
        }
        assert!(RecoveryMaintenanceWindow::new(Duration::from_millis(145_999)).is_ok());
        assert!(RecoveryMaintenanceWindow::new(Duration::from_millis(146_000)).is_err());
        assert!(RecoveryMaintenanceWindow::new(Duration::from_secs(240)).is_err());
        assert!(RecoveryMaintenanceWindow::new(Duration::from_secs(298)).is_err());
        assert!(RecoveryMaintenanceWindow::new(Duration::from_secs(300)).is_err());
        assert!(RecoveryMaintenanceWindow::new(Duration::from_nanos(1)).is_err());
        assert!(short.due_before(t(31556889864403199)).is_err());
    }
    #[tokio::test]
    async fn actual_late_ready_and_clock_regression_rejected() {
        let start = InstantValue {
            epoch_second: 100,
            nano: 0,
        };
        let absolute = InstantValue {
            epoch_second: 100,
            nano: 1_000_000,
        };
        let guard = ReadDeadline::start(start, absolute).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        // Real monotonic time elapsed, while the fixture wall sample was held
        // unchanged. Even a ready result after timeout cannot be published.
        let got = tokio::time::timeout_at(guard.end, std::future::ready(7)).await;
        if let Ok(v) = got {
            assert_eq!(v, 7)
        }
        assert_eq!(guard.check(start, None), Err(DeadlineFailure::Exceeded));
        let guard = ReadDeadline::start(
            start,
            InstantValue {
                epoch_second: 105,
                nano: 0,
            },
        )
        .unwrap();
        assert_eq!(
            guard.check(
                InstantValue {
                    epoch_second: 99,
                    nano: 999_000_000
                },
                None
            ),
            Err(DeadlineFailure::ClockRegressed)
        );
        assert_eq!(
            guard.check(
                start,
                Some(InstantValue {
                    epoch_second: 100,
                    nano: 1
                })
            ),
            Err(DeadlineFailure::ClockRegressed)
        );
        assert_eq!(guard.check(start, Some(start)), Ok(()));
    }
}
