//! Shared catalog and Worker read positions and one-use continuation cleanup.
use crate::codec::{wire_log, wire_route, wire_time};
use meta_protocol::{rpc as wire, watch::WatchPosition};
use meta_raft::replica::{ReadDeadline, ReadFailure, TrustedReadClock, WorkerReadRevision};
use std::collections::BTreeMap;

/// Reapers and request handlers release the same retained resources. A bad
/// sample must also stop the caller from publishing a new continuation.
pub(super) fn clean_sessions<T>(
    clock: &dyn TrustedReadClock,
    sessions: &mut BTreeMap<[u8; 32], T>,
    deadline: impl Fn(&T) -> ReadDeadline,
) -> Result<(), ReadFailure> {
    let Some(now) = clock.now().ok().filter(|now| now.validate_micros().is_ok()) else {
        sessions.clear();
        return Err(ReadFailure::Unavailable);
    };
    sessions.retain(|_, saved| deadline(saved).check(now, None).is_ok());
    Ok(())
}

pub(super) fn cut(v: WorkerReadRevision) -> wire::WorkerReadCut {
    wire::WorkerReadCut {
        route: Some(wire_route(v.route)),
        generation: Some(v.generation),
        activation_version: Some(v.activation_version),
        applied: Some(wire_log(v.applied)),
        observed_at: Some(wire_time(v.observed_at)),
        expires_at: Some(wire_time(v.expires_at)),
    }
}
pub(super) fn position(v: WatchPosition) -> wire::WorkerWatchPosition {
    wire::WorkerWatchPosition {
        sequence: Some(v.sequence),
        producing_log: Some(wire_log(v.log)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::command::InstantValue;
    use tokio::sync::Semaphore;

    struct Clock(Option<InstantValue>);
    impl TrustedReadClock for Clock {
        fn now(&self) -> std::io::Result<InstantValue> {
            self.0
                .ok_or_else(|| std::io::Error::other("clock unavailable"))
        }
    }

    #[test]
    fn session_cleanup_releases_capacity_and_rejects_an_untrusted_sample() {
        let at = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let slots = Semaphore::new(2);
        for bad in [
            None,
            Some(InstantValue {
                epoch_second: 2,
                nano: 1,
            }),
        ] {
            let mut sessions = BTreeMap::new();
            for (key, end) in [([1; 32], 2), ([2; 32], 3)] {
                let deadline = ReadDeadline::start(at(1), at(end)).unwrap();
                sessions.insert(key, (deadline, slots.try_acquire().unwrap()));
            }
            assert_eq!(slots.available_permits(), 0);
            clean_sessions(&Clock(Some(at(2))), &mut sessions, |s| s.0).unwrap();
            assert_eq!(sessions.len(), 1);
            assert!(sessions.contains_key(&[2; 32]));
            assert_eq!(slots.available_permits(), 1);
            assert_eq!(
                clean_sessions(&Clock(bad), &mut sessions, |s| s.0),
                Err(ReadFailure::Unavailable)
            );
            assert!(sessions.is_empty());
            assert_eq!(slots.available_permits(), 2);
            assert_eq!(
                clean_sessions(&Clock(bad), &mut sessions, |s| s.0),
                Err(ReadFailure::Unavailable)
            );
        }
    }
}
