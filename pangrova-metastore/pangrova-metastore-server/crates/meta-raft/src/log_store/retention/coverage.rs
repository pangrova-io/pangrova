//! Archive coverage physical capacity arithmetic and persistence.
//! Semantic reservation decisions live in `meta_state_machine::log_budget`.
pub(in crate::log_store) use meta_state_machine::log_budget::CoverageReserve;
use std::io;

pub(in crate::log_store) fn needs_intermediate(
    reserve: &CoverageReserve,
    used: (u64, u64, u64, u64),
    max: usize,
) -> io::Result<bool> {
    Ok(reserve.needs_intermediate
        && !super::coverage_full_fits(used, max, reserve.full_remaining, 0)?)
}
