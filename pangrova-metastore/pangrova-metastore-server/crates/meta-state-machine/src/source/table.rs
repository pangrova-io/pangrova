// SPDX-License-Identifier: Apache-2.0
//! Logical rows in one selected source generation. Domain codecs own the durable
//! identity, scope and ordering. Only the source writer may commit a change set.
pub(super) mod declaration;
pub(super) mod identity;
pub(super) mod names;

use super::{err, prior, Change, Selected};
use meta_protocol::{
    source::{publication::SourceCell, semantic::SemanticCell},
    storage::{CodecError, PersistedLogId},
};
use std::{collections::BTreeMap, io};

pub(super) trait TableCell: Sized {
    fn key_at(&self, generation: u64) -> Result<Vec<u8>, CodecError>;
    fn value_at(&self, revision: u64) -> Result<Vec<u8>, CodecError>;
    fn decode_at(raw: &[u8], applied: PersistedLogId) -> io::Result<(u64, Self)>;
}

impl TableCell for SourceCell {
    fn key_at(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.key(generation)
    }
    fn value_at(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.encode(revision)
    }
    fn decode_at(raw: &[u8], _applied: PersistedLogId) -> io::Result<(u64, Self)> {
        Self::decode(raw).map_err(err)
    }
}

impl TableCell for meta_protocol::source::materialization::MaterializationCell {
    fn key_at(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.key(generation)
    }
    fn value_at(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.encode(revision)
    }
    fn decode_at(raw: &[u8], _applied: PersistedLogId) -> io::Result<(u64, Self)> {
        Self::decode(raw).map_err(err)
    }
}

impl TableCell for meta_protocol::source::lineage::LineageCell {
    fn key_at(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.key(generation)
    }
    fn value_at(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.encode(revision)
    }
    fn decode_at(raw: &[u8], _applied: PersistedLogId) -> io::Result<(u64, Self)> {
        Self::decode(raw).map_err(err)
    }
}
impl TableCell for SemanticCell {
    fn key_at(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.key(generation)
    }
    fn value_at(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.encode(revision)
    }
    fn decode_at(raw: &[u8], applied: PersistedLogId) -> io::Result<(u64, Self)> {
        let (revision, cell) = Self::decode(raw).map_err(err)?;
        match &cell {
            Self::Transfer(t) => t.require_at(applied).map_err(err)?,
            Self::Version(v) => v.require_at(applied).map_err(err)?,
            _ => {}
        }
        Ok((revision, cell))
    }
}

/// Primary record first, then every owned index. A non-unique secondary key
/// includes primary identity. No two records may own the same physical key.
pub(super) trait LogicalRow {
    type Cell: TableCell;
    fn records(&self) -> Vec<Self::Cell>;
}

fn image<R: LogicalRow>(
    row: Option<&R>,
    generation: u64,
) -> io::Result<BTreeMap<Vec<u8>, R::Cell>> {
    let mut entries = BTreeMap::new();
    if let Some(row) = row {
        for cell in row.records() {
            let key = cell.key_at(generation).map_err(err)?;
            if entries.insert(key, cell).is_some() {
                return Err(err("duplicate physical key in logical row"));
            }
        }
        if entries.is_empty() {
            return Err(err("logical row has no primary record"));
        }
    }
    Ok(entries)
}

impl Selected<'_, '_> {
    /// Decode only records matching this pinned generation and applied cut.
    pub(super) fn table_cell<C: TableCell>(
        &mut self,
        key: Vec<u8>,
    ) -> io::Result<Option<(u64, C)>> {
        if self.exhausted {
            return Ok(None);
        }
        let Some(raw) = self.get(key.clone())? else {
            return Ok(None);
        };
        let (revision, cell) = C::decode_at(&raw, self.applied)?;
        prior(revision, self.previous)?;
        if cell.key_at(self.generation).map_err(err)? != key {
            return Err(err("selected logical record key/body mismatch"));
        }
        Ok(Some((revision, cell)))
    }

    /// Compute a complete conditional insert, update, rename or delete. Before
    /// values include every old index at its original revision. Newly occupied
    /// keys must be absent, including when the primary itself does not move.
    /// No partial plan escapes on conflict, corruption or budget exhaustion.
    pub(super) fn plan_row<R: LogicalRow>(
        &mut self,
        before: Option<&R>,
        after: Option<&R>,
        revision: u64,
    ) -> io::Result<Option<Vec<Change>>> {
        if revision == 0 || before.is_none() && after.is_none() {
            return Err(err("invalid logical row transition"));
        }
        let old = image(before, self.generation)?;
        let mut new = image(after, self.generation)?;
        let mut changes = Vec::new();
        let mut original_revision = None;
        for (key, expected) in old {
            let Some((version, actual)) = self.table_cell::<R::Cell>(key.clone())? else {
                return Ok(None);
            };
            if expected.value_at(version).map_err(err)? != actual.value_at(version).map_err(err)? {
                return Ok(None);
            }
            if original_revision
                .replace(version)
                .is_some_and(|prior| prior != version)
            {
                return Err(err("logical row and index revisions differ"));
            }
            if revision <= version {
                return Ok(None);
            }
            changes.push(match new.remove(&key) {
                Some(cell) => Change::Put(key, cell.value_at(revision).map_err(err)?),
                None => Change::Delete(key),
            });
        }
        for (key, cell) in new {
            if self.get(key.clone())?.is_some() || self.exhausted {
                return Ok(None);
            }
            changes.push(Change::Put(key, cell.value_at(revision).map_err(err)?));
        }
        Ok((!self.exhausted).then_some(changes))
    }
}

/// One bounded set of aligned lookups. Repeated inputs share the decoded record.
type TableHit<C> = Option<std::rc::Rc<(u64, C)>>;
pub(super) type TableHits<C> = Vec<TableHit<C>>;
pub(super) type TableIndexHits<C, R> = Vec<(R, TableHit<C>)>;

pub(super) struct TablePage<C> {
    pub rows: Vec<(u64, C)>,
}

impl Selected<'_, '_> {
    /// Preserve missing positions. An exhausted view yields no usable batch at all.
    pub(super) fn table_batch<C: TableCell>(
        &mut self,
        keys: Vec<Vec<u8>>,
    ) -> io::Result<Option<TableHits<C>>> {
        self.table_batch_with::<C, _, _>(keys.into_iter().map(|key| ((), key)), |(), hit| hit)
    }

    /// Keep each already selected business row paired with its index lookup.
    /// Domain-specific association, revision and visibility checks remain
    /// with the caller; neither absent hits nor input rows may be dropped.
    pub(super) fn table_index_batch<C: TableCell, R>(
        &mut self,
        requests: Vec<(R, Vec<u8>)>,
    ) -> io::Result<Option<TableIndexHits<C, R>>> {
        self.table_batch_with::<C, _, _>(requests.into_iter(), |row, hit| (row, hit))
    }

    fn table_batch_with<C: TableCell, R, H>(
        &mut self,
        requests: impl ExactSizeIterator<Item = (R, Vec<u8>)>,
        mut associate: impl FnMut(R, TableHit<C>) -> H,
    ) -> io::Result<Option<Vec<H>>> {
        use std::collections::btree_map::Entry;
        if requests.len() > super::SOURCE_PAGE_RECORDS {
            return Err(err("logical key batch exceeds one page"));
        }
        let mut seen = BTreeMap::new();
        let mut hits = Vec::with_capacity(requests.len());
        for (row, key) in requests {
            let hit = match seen.entry(key) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let hit = self.table_cell::<C>(entry.key().clone())?;
                    if self.exhausted {
                        return Ok(None);
                    }
                    entry.insert(hit.map(std::rc::Rc::new))
                }
            };
            hits.push(associate(row, hit.clone()));
        }
        Ok((!self.exhausted).then_some(hits))
    }

    /// Only the cursor created here can supply rows to the selected cut. No
    /// caller-provided bytes or detached continuation may populate its cache.
    pub(super) fn table_range<C: TableCell>(
        &mut self,
        prefix: &[u8],
        limit: usize,
        consume: impl FnMut(&mut Self, TablePage<C>) -> io::Result<()>,
    ) -> io::Result<bool> {
        self.table_range_after(prefix, None, limit, consume)
    }

    pub(super) fn table_range_after<C: TableCell>(
        &mut self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
        consume: impl FnMut(&mut Self, TablePage<C>) -> io::Result<()>,
    ) -> io::Result<bool> {
        self.table_interval(prefix, after, None, limit, consume)
    }

    /// A pinned inclusive end avoids charging rows outside the caller's finite sweep.
    pub(super) fn table_interval<C: TableCell>(
        &mut self,
        prefix: &[u8],
        after: Option<&[u8]>,
        through: Option<&[u8]>,
        limit: usize,
        mut consume: impl FnMut(&mut Self, TablePage<C>) -> io::Result<()>,
    ) -> io::Result<bool> {
        use meta_storage::{Family, ScanStart, StateFamily};
        if prefix.is_empty() || limit == 0 {
            return Err(err("invalid logical range"));
        }
        let end = match through {
            None => meta_protocol::state::prefix_upper_bound(prefix).map_err(err)?,
            Some(last) if last.starts_with(prefix) && after.is_none_or(|k| k < last) => {
                let mut end = last.to_owned();
                end.push(0);
                end
            }
            Some(_) => return Err(err("logical upper bound outside selected range")),
        };
        let start = match after {
            Some(key) if key.starts_with(prefix) => ScanStart::Exclusive(key),
            Some(_) => return Err(err("logical cursor outside selected prefix")),
            None => ScanStart::Inclusive(prefix),
        };
        let mut cursor = self
            .view
            .state_cursor(StateFamily::State, start, Some(&end))
            .map_err(err)?;
        let mut remaining = limit;
        loop {
            let page = cursor
                .next_page(
                    remaining.min(super::SOURCE_PAGE_RECORDS),
                    super::SOURCE_PAGE_BYTES,
                )
                .map_err(err)?;
            if page.has_more && page.records.is_empty() {
                return Err(err("logical range made no progress"));
            }
            let mut rows = Vec::with_capacity(page.records.len());
            for row in page.records {
                if !row.key.starts_with(prefix) {
                    return Err(err("logical range escaped its prefix"));
                }
                let key = (Family::State, row.key.clone());
                if (!self.raw.contains_key(&key) && !self.has_record_capacity())
                    || self.cache_preimage(key, Some(row.value))?.is_none()
                {
                    return Ok(false);
                }
                let Some(value) = self.table_cell::<C>(row.key)? else {
                    if self.exhausted {
                        return Ok(false);
                    }
                    return Err(err("pinned logical row disappeared"));
                };
                rows.push(value);
            }
            remaining -= rows.len();
            consume(self, TablePage { rows })?;
            if self.exhausted {
                return Ok(false);
            }
            if !page.has_more {
                return Ok(true);
            }
            if remaining == 0 {
                return Ok(false);
            }
        }
    }
}
