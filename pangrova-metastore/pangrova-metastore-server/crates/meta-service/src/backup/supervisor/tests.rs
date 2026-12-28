use super::*;
use std::sync::atomic::AtomicI64;

struct Clock(AtomicI64);

impl TrustedReadClock for Clock {
    fn now(&self) -> io::Result<InstantValue> {
        Ok(InstantValue {
            epoch_second: self.0.load(Ordering::Acquire),
            nano: 0,
        })
    }
}

#[test]
fn original_content_stops_before_another_range_after_abort_or_deadline() {
    for abort in [true, false] {
        let slots = Arc::new(Semaphore::new(1));
        let permit = slots.clone().try_acquire_owned().unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let owner = CancelWitness(cancel.clone());
        let clock = Arc::new(Clock(AtomicI64::new(1)));
        let deadline = ReadDeadline::start(
            clock.now().unwrap(),
            InstantValue {
                epoch_second: 5,
                nano: 0,
            },
        )
        .unwrap();
        let check = witness_guard(Arc::new(permit), cancel, clock.clone(), deadline);
        let mut original = Cursor::new(vec![7; CHUNK + 1]);
        {
            let mut reader = original_ranges(&mut original, check);
            let mut bytes = vec![0; CHUNK];
            reader.read_exact(&mut bytes[..1]).unwrap();
            if abort {
                drop(owner);
            } else {
                clock.0.store(6, Ordering::Release);
            }
            // Already charged and authenticated bytes need no more provider I/O.
            reader.read_exact(&mut bytes[1..]).unwrap();
            assert!(bytes.iter().all(|b| *b == 7));
            assert!(reader.read_exact(&mut bytes[..1]).is_err());
            assert_eq!(slots.available_permits(), 0);
        }
        assert_eq!(original.position(), CHUNK as u64);
        assert_eq!(slots.available_permits(), 1);
    }
}
