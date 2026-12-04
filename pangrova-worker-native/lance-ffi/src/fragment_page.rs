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
