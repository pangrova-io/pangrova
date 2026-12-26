//! Exact same selected original provider response check before START.
pub(super) fn require_default_protection(
    sampled: meta_protocol::command::InstantValue,
    available: meta_protocol::command::InstantValue,
    requested: meta_protocol::command::InstantValue,
    now: meta_protocol::command::InstantValue,
) -> Result<(), meta_protocol::storage::CodecError> {
    for v in [sampled, available, requested, now] {
        if v.validate().is_err() || v.nano % 1000 != 0 {
            return Err(meta_protocol::storage::CodecError::Inconsistent);
        }
    }
    if sampled > now || available < requested || available <= sampled || requested <= now {
        return Err(meta_protocol::storage::CodecError::Inconsistent);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_bucket_default_protection_must_cover_exact_new_backup_horizon() {
        use meta_protocol::command::InstantValue;
        let t = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        assert!(require_default_protection(t(100), t(400), t(400), t(101)).is_ok());
        assert!(require_default_protection(
            t(100),
            InstantValue {
                epoch_second: 399,
                nano: 999_999_000
            },
            t(400),
            t(101)
        )
        .is_err());
        assert!(require_default_protection(t(102), t(400), t(400), t(101)).is_err());
        assert!(require_default_protection(t(100), t(400), t(100), t(101)).is_err());
    }
}
