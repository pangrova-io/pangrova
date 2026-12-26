//! One non-regressing sample sequence per operation, shared by async calls
//! and any parallel blocking readers. It never grants authority.
use super::TrustedReadClock;
use crate::state_machine::read_deadline::ReadDeadline;
use meta_protocol::command_model::InstantValue;
use std::{
    io,
    sync::{Arc, Mutex},
};

pub struct OperationClock {
    source: Arc<dyn TrustedReadClock>,
    // Cold readers can outlive their caller and need their own hard stop.
    // Ordinary reads check their current (possibly narrowed) deadline at
    // each stage, keeping timeout distinct from a faulty time source.
    hard_stop: Option<ReadDeadline>,
    latest: Mutex<Option<InstantValue>>,
}
impl OperationClock {
    pub fn tracking(source: Arc<dyn TrustedReadClock>, deadline: ReadDeadline) -> Arc<Self> {
        Arc::new(Self {
            source,
            hard_stop: None,
            latest: Mutex::new(Some(deadline.start_wall)),
        })
    }
    pub fn new(
        source: Arc<dyn TrustedReadClock>,
        deadline: ReadDeadline,
        minimum: InstantValue,
    ) -> io::Result<Arc<Self>> {
        let clock = Arc::new(Self {
            source,
            hard_stop: Some(deadline),
            latest: Mutex::new(Some(minimum)),
        });
        clock.now()?;
        Ok(clock)
    }
    pub fn same_source(&self, source: &Arc<dyn TrustedReadClock>) -> bool {
        Arc::ptr_eq(&self.source, source)
    }
}
impl TrustedReadClock for OperationClock {
    fn now(&self) -> io::Result<InstantValue> {
        // Sample while locked. Taking the prior value latches any fault
        // until the whole operation is dropped, including sibling readers.
        let mut state = self
            .latest
            .lock()
            .map_err(|_| io::Error::other("operation clock poisoned"))?;
        let last = state
            .take()
            .ok_or_else(|| io::Error::other("operation clock previously failed"))?;
        let now = self.source.now()?;
        if now.validate_micros().is_err()
            || now < last
            || self
                .hard_stop
                .is_some_and(|deadline| deadline.check(now, Some(last)).is_err())
        {
            return Err(io::Error::other(
                "invalid, regressed or expired operation clock",
            ));
        }
        *state = Some(now);
        Ok(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state_machine::{ReadFailure, ReadPublication};
    use std::sync::atomic::{AtomicI64, Ordering};
    struct Manual(AtomicI64);
    impl TrustedReadClock for Manual {
        fn now(&self) -> io::Result<InstantValue> {
            Ok(t(self.0.load(Ordering::SeqCst)))
        }
    }
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    #[test]
    fn publication_rejects_regression_across_reader_and_preflight() {
        let source = Arc::new(Manual(AtomicI64::new(10)));
        let deadline = ReadDeadline::start(t(10), t(15)).unwrap();
        let clock = OperationClock::tracking(source.clone(), deadline);
        let proof = ReadPublication::new(deadline, t(10), t(15));
        let reader = clock.clone();
        source.0.store(13, Ordering::SeqCst);
        assert_eq!(reader.now().unwrap(), t(13));
        source.0.store(12, Ordering::SeqCst);
        assert_eq!(proof.check(clock.as_ref()), Err(ReadFailure::Unavailable));
        source.0.store(14, Ordering::SeqCst);
        assert!(reader.now().is_err());
    }
    #[test]
    fn caller_deadline_is_distinct_from_a_clock_fault() {
        let source = Arc::new(Manual(AtomicI64::new(15)));
        let deadline = ReadDeadline::start(t(10), t(15)).unwrap();
        let clock = OperationClock::tracking(source, deadline);
        let proof = ReadPublication::new(deadline, t(10), t(15));
        assert_eq!(
            proof.check(clock.as_ref()),
            Err(ReadFailure::DeadlineExceeded)
        );
    }
}
