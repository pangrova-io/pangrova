//! One ordered SDK fragment page for the actual legacy and modern roots.
//! The modern accepted session validates once, then uses binary lookup for
//! every bounded page and partition instead of repeated full scans.
use lance_table::format::Fragment;

pub(crate) fn require_ordered_fragments(fragments: &[Fragment]) -> Result<(), String> {
    if fragments.windows(2).any(|pair| pair[0].id >= pair[1].id) {
        return Err("Pinned manifest partition IDs are duplicated or not strictly ordered".into());
    }
    Ok(())
}

pub(crate) fn find_fragment(fragments: &[Fragment], id: u64) -> Option<usize> {
    fragments
        .binary_search_by_key(&id, |fragment| fragment.id)
        .ok()
}

/// The caller has already verified this immutable manifest's order.
pub(crate) fn ordered_fragment_page(
    fragments: &[Fragment],
    after: Option<u64>,
    page_size: usize,
) -> Result<(&[Fragment], bool), String> {
    if page_size == 0 || page_size > 256 {
        return Err("Dataset partition page size violates its bound".into());
    }
    let start = match after {
        Some(id) => find_fragment(fragments, id)
            .map(|index| index + 1)
            .ok_or("Dataset partition cursor is absent from the exact manifest")?,
        None => 0,
    };
    let end = start
        .checked_add(page_size)
        .ok_or("Dataset partition page offset overflow")?
        .min(fragments.len());
    Ok((&fragments[start..end], end < fragments.len()))
}

/// Physical candidate from a bounded prefix of one immutable, ordered manifest.
/// This is not stable-row proof; the accepted carrier must verify the selected row.
#[cfg(feature = "snapshot-reader")]
pub(crate) fn locate_append_only_row(
    fragments: &[Fragment],
    row: u64,
    expected_rows: u64,
    max_fragments: usize,
) -> Result<(&Fragment, u32, usize), String> {
    if row >= expected_rows || max_fragments == 0 {
        return Err("Blob selection is outside its row or fragment budget".into());
    }
    let mut remaining = row;
    let mut prefix_rows = 0u64;
    for (i, fragment) in fragments.iter().take(max_fragments).enumerate() {
        if fragment.deletion_file.is_some() || !fragment.overlays.is_empty() {
            return Err("Blob selection requires append-only fragments".into());
        }
        let rows = fragment.physical_rows
            .filter(|rows| *rows > 0)
            .ok_or("Blob selection needs the original physical row count")? as u64;
        prefix_rows = prefix_rows.checked_add(rows).filter(|total| *total <= expected_rows)
            .ok_or("Blob selection exceeds the accepted table row count")?;
        if remaining < rows {
            let offset = u32::try_from(remaining).map_err(|_| "Blob selection offset exceeds its bound")?;
            return Ok((fragment, offset, i + 1));
        }
        remaining -= rows;
    }
    Err("Blob row is absent within the original manifest fragment budget".into())
}

#[cfg(all(test, feature = "snapshot-reader"))]
mod tests {
    use super::*;

    #[test]
    fn locates_the_same_late_physical_slot_without_allocating_a_page_inventory() {
        let fragments: Vec<_> = (0..700)
            .map(|i| Fragment::new(5 * i + 3).with_physical_rows((i % 3 + 1) as usize))
            .collect();
        let rows = fragments.iter().map(|f| f.physical_rows.unwrap() as u64).sum();
        let row = fragments[..650].iter().map(|f| f.physical_rows.unwrap() as u64).sum::<u64>() + 1;
        let (fragment, offset, inspected) = locate_append_only_row(&fragments, row, rows, 651).unwrap();
        assert_eq!((fragment.id, offset, inspected), (3253, 1, 651));
        assert!(locate_append_only_row(&fragments, row, rows, 650).is_err());
    }

    #[test]
    fn rejects_missing_physical_counts_before_the_candidate() {
        let fragments = [Fragment::new(3), Fragment::new(8).with_physical_rows(2)];
        assert!(locate_append_only_row(&fragments, 1, 3, 2).is_err());
    }
}
