use std::ops::{Bound, RangeBounds};

pub(crate) fn interval<R: RangeBounds<u64>>(range: &R) -> Option<(u64, u64)> {
    let first = match range.start_bound() {
        Bound::Included(v) => *v,
        Bound::Excluded(v) => v.checked_add(1)?,
        Bound::Unbounded => 0,
    };
    let last = match range.end_bound() {
        Bound::Included(v) => *v,
        Bound::Excluded(v) => v.checked_sub(1)?,
        Bound::Unbounded => u64::MAX,
    };
    (first <= last).then_some((first, last))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn full_unsigned_domain_and_empty_ranges() {
        assert_eq!(interval(&(..)), Some((0, u64::MAX)));
        assert_eq!(interval(&(u64::MAX..=u64::MAX)), Some((u64::MAX, u64::MAX)));
        assert_eq!(interval(&(..0)), None);
        assert_eq!(interval(&(0..0)), None);
        assert_eq!(
            interval(&(Bound::Excluded(u64::MAX), Bound::Unbounded)),
            None
        );
        assert_eq!(interval(&(Bound::Included(5), Bound::Included(4))), None);
        assert_eq!(
            interval(&(Bound::Excluded(0), Bound::Excluded(2))),
            Some((1, 1))
        );
    }
}
