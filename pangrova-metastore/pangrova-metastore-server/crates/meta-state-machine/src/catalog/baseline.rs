//! Sole bounded canonical catalog-roster digest used both by actual fixed
//! ReadIndex cache baseline and deterministic Coordinator Ready Apply.
use crate::preimage::{err, need, prior};
use meta_protocol::{
    source::budget::{self, SourceDomainBudget},
    source::catalog::{self, CatalogCell, CatalogDescriptor},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use sha2::{Digest, Sha256};
use std::io;
pub struct CatalogRosterScan {
    pub count: u64,
    pub digest: [u8; 32],
}
/// A single selected view and exact canonical current descriptor rows. The
/// callback is called only for validated actual current catalog descriptors;
/// production apply uses a no-op visitor and never retains the roster.
pub fn scan_current_catalogs(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    scan_bytes: usize,
    mut visit: impl FnMut(CatalogDescriptor, Vec<u8>) -> io::Result<()>,
) -> io::Result<CatalogRosterScan> {
    let budget_key = budget::source_domain_budget_key(generation).map_err(err)?;
    let raw = need(view, Family::State, &budget_key)?;
    let (revision, budget) = SourceDomainBudget::decode(&raw).map_err(err)?;
    prior(revision, applied.index)?;
    let prefix = catalog::catalog_current_prefix(generation).map_err(err)?;
    let end = meta_protocol::state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?;
    let mut digest = Sha256::new();
    digest.update(b"PANGROVA-META-CURRENT-CATALOG-ROSTER-V1\0");
    let mut count = 0u64;
    let mut bytes = 0u64;
    let mut last: Option<Vec<u8>> = None;
    loop {
        let page = cursor
            .next_page(crate::source::SOURCE_PAGE_RECORDS, scan_bytes)
            .map_err(err)?;
        if page.has_more && page.records.is_empty() {
            return Err(err("catalog baseline physical cursor made no progress"));
        }
        for record in page.records {
            if !record.key.starts_with(&prefix)
                || last.as_ref().is_some_and(|old| old >= &record.key)
            {
                return Err(err("catalog baseline physical order mismatch"));
            }
            let (record_revision, cell) = CatalogCell::decode(&record.value).map_err(err)?;
            prior(record_revision, applied.index)?;
            let CatalogCell::Current(descriptor) = &cell else {
                return Err(err("catalog baseline non-current row"));
            };
            if cell.key(generation).map_err(err)? != record.key {
                return Err(err("catalog baseline exact current key mismatch"));
            }
            count = count
                .checked_add(1)
                .ok_or_else(|| err("catalog baseline count overflow"))?;
            bytes = bytes
                .checked_add(
                    u64::try_from(
                        record
                            .key
                            .len()
                            .checked_add(record.value.len())
                            .ok_or_else(|| err("catalog baseline byte overflow"))?,
                    )
                    .map_err(err)?,
                )
                .ok_or_else(|| err("catalog baseline byte overflow"))?;
            if count > budget.max_catalog_records || bytes > budget.max_catalog_bytes {
                return Err(err(
                    "catalog baseline exceeds committed complete roster bounds",
                ));
            }
            let relative = record
                .key
                .get(9..)
                .ok_or_else(|| err("catalog baseline relative key truncated"))?;
            digest.update(u32::try_from(relative.len()).map_err(err)?.to_be_bytes());
            digest.update(relative);
            digest.update(
                u32::try_from(record.value.len())
                    .map_err(err)?
                    .to_be_bytes(),
            );
            digest.update(&record.value);
            last = Some(record.key);
            visit(descriptor.clone(), record.value)?;
        }
        if !page.has_more {
            break;
        }
    }
    if count != budget.used_catalog_records || bytes != budget.used_catalog_bytes {
        return Err(err("catalog baseline current exact occupancy mismatch"));
    }
    digest.update(count.to_be_bytes());
    Ok(CatalogRosterScan {
        count,
        digest: digest.finalize().into(),
    })
}
