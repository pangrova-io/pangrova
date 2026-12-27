//! Time source for the read barrier and the final publication check.
//! Implementations supply a fresh sample or fail. The same caller-provided
//! deadline covers selection, local waits and publication.
mod operation;
pub use operation::OperationClock;

use super::ReadFailure;
use crate::replica::read::deadline::{DeadlineFailure, ReadDeadline};
use meta_protocol::command::InstantValue;
use std::io;

/// Supplied by the host. A clock fault cannot grant an extended lease.
pub trait TrustedReadClock: Send + Sync + 'static {
    fn now(&self) -> io::Result<InstantValue>;
}
pub(in crate::replica) fn checked_clock(
    clock: &dyn TrustedReadClock,
) -> Result<InstantValue, ReadFailure> {
    let now = clock.now().map_err(|_| ReadFailure::Unavailable)?;
    if now.validate_micros().is_err() {
        return Err(ReadFailure::Unavailable);
    }
    Ok(now)
}
fn checked_at(
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
    observed: Option<InstantValue>,
) -> Result<InstantValue, ReadFailure> {
    let wall = checked_clock(clock)?;
    match deadline.check(wall, observed) {
        Ok(()) => Ok(wall),
        Err(DeadlineFailure::Exceeded) => Err(ReadFailure::DeadlineExceeded),
        Err(DeadlineFailure::ClockRegressed) => Err(ReadFailure::Unavailable),
    }
}
/// Check the same wall and monotonic budget immediately before publishing a
/// result. An available observation also fences clock rollback across encoding.
pub(in crate::replica) fn deadline_check(
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
    observed: Option<InstantValue>,
) -> Result<(), ReadFailure> {
    checked_at(deadline, clock, observed).map(|_| ())
}
/// Timing from the successful authorization of one result. Only the
/// state owner can construct it. Transport checks it again after encoding
/// without extending a lease or acquiring a new authorization.
#[derive(Clone, Copy, Debug)]
pub struct ReadPublication {
    deadline: ReadDeadline,
    reauthorized_at: InstantValue,
    expires_at: InstantValue,
}

impl ReadPublication {
    pub(crate) fn new(
        deadline: ReadDeadline,
        reauthorized_at: InstantValue,
        expires_at: InstantValue,
    ) -> Self {
        Self {
            deadline,
            reauthorized_at,
            expires_at,
        }
    }

    pub fn check(self, clock: &dyn TrustedReadClock) -> Result<(), ReadFailure> {
        self.checked_at(clock).map(|_| ())
    }

    /// Bound the next proof or proposal by the same selected authority.
    /// Preserve both original upper bounds and fence every subsequent sample
    /// at this observation. A new authorization cannot renew the first one.
    pub(crate) fn continuation(
        self,
        clock: &dyn TrustedReadClock,
    ) -> Result<ReadDeadline, ReadFailure> {
        self.continuation_until(clock, self.expires_at)
    }

    /// A mutation must also fit its original intent. A status query has
    /// its own deadline and may resolve a previously expired operation.
    pub(crate) fn continuation_until(
        self,
        clock: &dyn TrustedReadClock,
        original: InstantValue,
    ) -> Result<ReadDeadline, ReadFailure> {
        let latest = self.checked_at(clock)?;
        let bounded = self.narrow(latest, self.expires_at.min(original))?;
        Ok(ReadDeadline {
            start_wall: latest,
            ..bounded
        })
    }

    /// The original intent, caller and validated authority must all still
    /// cover a proposal when it leaves the queue. Narrow only the local
    /// wait and submission bound, never the replicated intent or status read.
    pub(crate) fn proposal_deadline(
        self,
        original: InstantValue,
    ) -> Result<ReadDeadline, ReadFailure> {
        self.narrow(self.reauthorized_at, self.expires_at.min(original))
    }

    fn narrow(
        self,
        observed: InstantValue,
        upper: InstantValue,
    ) -> Result<ReadDeadline, ReadFailure> {
        self.deadline
            .shorten_recovery_to(observed, upper)
            .map_err(|failure| match failure {
                DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
                DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
            })
    }

    /// A result may have an additional, domain-specific lifetime. Compare
    /// both limits against a single trusted sample, in authorization order.
    pub(in crate::replica) fn checked_at(
        self,
        clock: &dyn TrustedReadClock,
    ) -> Result<InstantValue, ReadFailure> {
        let wall = checked_at(self.deadline, clock, Some(self.reauthorized_at))?;
        if wall >= self.expires_at {
            return Err(ReadFailure::PermissionDenied);
        }
        Ok(wall)
    }
}

/// A read can finish after the last ReadIndex observation. Check both
/// bounds at one trusted instant before releasing an authorized result,
/// including after the service waits for a local store lock.
pub fn check_publication(
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
    observed: InstantValue,
    expires: InstantValue,
) -> Result<(), ReadFailure> {
    ReadPublication::new(deadline, observed, expires).check(clock)
}
#[cfg(test)]
mod tests {
    use super::*;

    struct Clock(InstantValue);
    impl TrustedReadClock for Clock {
        fn now(&self) -> io::Result<InstantValue> {
            Ok(self.0)
        }
    }

    #[test]
    fn publication_is_fenced_by_the_latest_authorization_sample() {
        let instant = |us| InstantValue {
            epoch_second: 42,
            nano: us * 1_000u32,
        };
        let deadline = ReadDeadline::start(instant(1), instant(999_999)).unwrap();
        let checked = instant(300);
        let expiry = instant(400);
        assert_eq!(
            check_publication(deadline, &Clock(checked), checked, expiry),
            Ok(())
        );
        assert_eq!(
            deadline_check(deadline, &Clock(instant(299)), Some(checked)),
            Err(ReadFailure::Unavailable)
        );
        assert_eq!(
            check_publication(deadline, &Clock(expiry), checked, expiry),
            Err(ReadFailure::PermissionDenied)
        );
    }

    #[test]
    fn provider_continuation_preserves_the_first_expiry_and_latest_sample() {
        let at = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let d = ReadDeadline::start(at(10), at(15)).unwrap();
        let initial = ReadPublication::new(d, at(11), at(14));
        assert!(matches!(
            initial.continuation(&Clock(at(10))),
            Err(ReadFailure::Unavailable)
        ));
        assert!(matches!(
            initial.continuation(&Clock(at(14))),
            Err(ReadFailure::PermissionDenied)
        ));
        let next = initial.continuation(&Clock(at(12))).unwrap();
        assert!(next.monotonic_end() <= d.monotonic_end());
        assert_eq!(next.absolute_deadline(), at(14));
        assert_eq!(
            next.check(at(11), None),
            Err(DeadlineFailure::ClockRegressed)
        );
        let mutation = initial.continuation_until(&Clock(at(12)), at(13)).unwrap();
        assert_eq!(mutation.absolute_deadline(), at(13));
        assert!(mutation.monotonic_end() <= d.monotonic_end());
        assert_eq!(
            mutation.check(at(11), None),
            Err(DeadlineFailure::ClockRegressed)
        );
        assert!(matches!(
            initial.continuation_until(&Clock(at(12)), at(12)),
            Err(ReadFailure::DeadlineExceeded)
        ));
        let renewed = ReadPublication::new(next, at(13), at(20));
        assert_eq!(renewed.check(&Clock(at(13))), Ok(()));
        assert_eq!(
            renewed.check(&Clock(at(14))),
            Err(ReadFailure::DeadlineExceeded)
        );
        let shorter = ReadPublication::new(d, at(11), at(20))
            .continuation(&Clock(at(12)))
            .unwrap();
        assert_eq!(shorter.absolute_deadline(), at(15));
        assert!(shorter.monotonic_end() <= d.monotonic_end());
    }
}
