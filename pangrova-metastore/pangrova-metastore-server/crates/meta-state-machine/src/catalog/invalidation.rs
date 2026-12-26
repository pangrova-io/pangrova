//! One exact bounded original retained catalog event interval. Used by
//! actual read and Apply; no skipped entries, compaction fallback or
//! second invalidation sequence.
use crate::preimage::err;
use meta_protocol::{
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    watch::{self, WatchChange, WatchEvent, WatchPosition, WatchWatermark},
};
use meta_storage::{Family, ReadView};
use sha2::{Digest, Sha256};
use std::io;
pub struct CatalogEventScan {
    pub count: u16,
    pub digest: [u8; 32],
}
pub fn scan_catalog_events(
    view: &ReadView<'_>,
    generation: u64,
    watermark: &WatchWatermark,
    from: Option<WatchPosition>,
    to: Option<WatchPosition>,
    mut visit: impl FnMut(WatchEvent, Vec<u8>) -> io::Result<()>,
) -> io::Result<CatalogEventScan> {
    watermark.validate().map_err(err)?;
    let start = from.map_or(0, |v| v.sequence);
    let end = to.map_or(0, |v| v.sequence);
    if end.checked_sub(start).is_none_or(|n| n > 128)
        || to != watermark.newest
        || watermark
            .compacted
            .is_some_and(|c| start < c.sequence || start == c.sequence && from != Some(c))
    {
        return Err(err("catalog invalidation history requires resync"));
    }
    if let Some(previous) = from {
        if watermark.compacted != Some(previous) {
            let raw = view
                .read(
                    Family::Auxiliary,
                    &watch::event_key(
                        generation,
                        SECURITY_SOURCE_PUBLICATION_SCOPE,
                        previous.sequence,
                    )
                    .map_err(err)?,
                )
                .map_err(err)?
                .ok_or_else(|| err("catalog original prior watch position missing"))?;
            let event = WatchEvent::decode(&raw).map_err(err)?;
            event
                .require_scope(SECURITY_SOURCE_PUBLICATION_SCOPE)
                .map_err(err)?;
            if event.position != previous {
                return Err(err("catalog original prior watch identity mismatch"));
            }
        }
    }
    let mut digest = Sha256::new();
    digest.update(b"PANGROVA-META-CATALOG-INVALIDATION-INTERVAL-V1\0");
    let mut position = from;
    let count = u16::try_from(end - start).map_err(err)?;
    for offset in 1..=u64::from(count) {
        let sequence = start
            .checked_add(offset)
            .ok_or_else(|| err("catalog watch sequence overflow"))?;
        let raw = view
            .read(
                Family::Auxiliary,
                &watch::event_key(generation, SECURITY_SOURCE_PUBLICATION_SCOPE, sequence)
                    .map_err(err)?,
            )
            .map_err(err)?
            .ok_or_else(|| err("catalog committed retained event missing"))?;
        let event = WatchEvent::decode(&raw).map_err(err)?;
        event
            .require_scope(SECURITY_SOURCE_PUBLICATION_SCOPE)
            .map_err(err)?;
        if event.position.sequence != sequence
            || !matches!(&event.change, WatchChange::Catalog { .. })
            || position.is_some_and(|old| {
                event.position.log.index <= old.log.index
                    || !old.log.at_or_before(event.position.log)
            })
        {
            return Err(err("catalog committed event sequence/log mismatch"));
        }
        position = Some(event.position);
        digest.update(u32::try_from(raw.len()).map_err(err)?.to_be_bytes());
        digest.update(&raw);
        visit(event, raw)?;
    }
    if position != to {
        return Err(err("catalog exact current newest event mismatch"));
    }
    digest.update(count.to_be_bytes());
    Ok(CatalogEventScan {
        count,
        digest: digest.finalize().into(),
    })
}
