// SPDX-License-Identifier: Apache-2.0
//! Resolve a table-local version under the caller's selected read view. The
//! immutable version index names an append, maintenance publication or terminal B-tree DDL.
use super::*;
use meta_protocol::source::{
    compaction::{self, lance::Published},
    lance::official_btree::{claim::Ledger, input::Capture},
    ordinary,
};

pub(in crate::source::apply) enum Record {
    Data(Box<ordinary::PublicationState>),
    Compacted(Box<Published>),
    Index(Box<Ledger>),
}

pub(in crate::source::apply) fn lookup(
    s: &mut Selected<'_, '_>,
    source: &published::SourceIdentity,
    version: u64,
) -> io::Result<Option<Record>> {
    let table = source.table_uuid().map_err(err)?;
    let key = ordinary::version_key(s.generation, table, version).map_err(err)?;
    let Some((published_at, SourceCell::LanceVersion(idx))) = s.table_cell::<SourceCell>(key)?
    else {
        return Ok(None);
    };
    if idx.table != table || idx.version != version || s.exhausted {
        return Ok(None);
    }
    let key = ordinary::publication_key(s.generation, &idx.execution).map_err(err)?;
    match s.table_cell::<SourceCell>(key)? {
        Some((revision, SourceCell::LancePublication(row))) => {
            if revision != published_at
                || row.source != *source
                || row.original.query.expected_head_revision != version
                || ordinary::Version::accepted(&row).map_err(err)? != idx
            {
                return Ok(None);
            }
            let Some(link) = journal::write::committed(s, &idx.execution)? else {
                return Ok(None);
            };
            Ok(
                (link.require_lance_pair(&row).is_ok() && !s.exhausted)
                    .then_some(Record::Data(row)),
            )
        }
        None if !s.exhausted && (2..=256).contains(&version) => {
            let key = compaction::lance::published_key(s.generation, table, &idx.execution)
                .map_err(err)?;
            if let Some((revision, cell)) = s.table_cell::<SourceCell>(key)? {
                let SourceCell::CompactionPage(page) = cell else {
                    return Ok(None);
                };
                let compaction::Cell::LancePublished(p) = *page else {
                    return Ok(None);
                };
                return Ok((!s.exhausted
                    && revision == published_at
                    && p.head.source == *source
                    && p.head.version == version
                    && p.head.head_revision == version + 1
                    && p.head.rows > 0
                    && p.head.accepted.is_none()
                    && p.id.table == table
                    && compaction::uuid(&p.id.run) == idx.execution)
                    .then_some(Record::Compacted(p)));
            }
            if s.exhausted || !source.dataset_uri.starts_with("oss://") {
                return Ok(None);
            }
            let key = Ledger::lookup_key(s.generation, table, &idx.execution).map_err(err)?;
            let Some((revision, SourceCell::LanceOfficialBtree(ledger))) =
                s.table_cell::<SourceCell>(key)?
            else {
                return Ok(None);
            };
            let capture = &ledger.original.intent.source;
            if capture.source != *source
                || ledger.version().as_ref() != Some(&idx)
                || ledger.latest().index != revision
                || ledger.published_at().map(|at| at.index) != Some(published_at)
                || s.exhausted
            {
                return Ok(None);
            }
            Ok(Some(Record::Index(ledger)))
        }
        _ => Ok(None),
    }
}

/// An indexed head can only extend an actual, nonempty DATA publication.
/// An earlier index is never a substitute for the captured native parent.
pub(in crate::source::apply) fn indexed_head(
    ledger: &Ledger,
    parent: &ordinary::OrdinaryRoot,
    rows: u64,
    schema: [u8; 32],
) -> Option<published::SourceHead> {
    let original = &ledger.original;
    if original.schema != schema || original.manifest != parent.manifest.content_sha256 {
        return None;
    }
    let head = ledger.published_head()?;
    inherits_data(&original.intent.source, parent, rows, schema, &head).then_some(head)
}

fn inherits_data(
    capture: &Capture,
    parent: &ordinary::OrdinaryRoot,
    rows: u64,
    schema: [u8; 32],
    head: &published::SourceHead,
) -> bool {
    rows != 0
        && capture.fingerprint == parent.fingerprint
        && head.source == capture.source
        && capture.version.checked_add(1) == Some(head.version)
        && head.version.checked_add(1) == Some(head.head_revision)
        && head.schema_sha256 == schema
        && head.rows == rows
        && head.accepted.is_none()
        && head
            .ordinary
            .as_ref()
            .is_some_and(|root| root.execution == capture.owner.execution_id)
}

/// Indexed versions are terminal and cannot become append or protected DATA parents.
pub(in crate::source::apply) fn committed_data(
    s: &mut Selected<'_, '_>,
    current: &published::SourceHead,
    version: u64,
) -> io::Result<Option<published::SourceHead>> {
    resolve(s, current, version, false)
}

pub(in crate::source::apply) fn committed(
    s: &mut Selected<'_, '_>,
    current: &published::SourceHead,
    version: u64,
) -> io::Result<Option<published::SourceHead>> {
    resolve(s, current, version, true)
}

fn resolve(
    s: &mut Selected<'_, '_>,
    current: &published::SourceHead,
    version: u64,
    allow_index: bool,
) -> io::Result<Option<published::SourceHead>> {
    if version == 0
        || version > current.version
        || current.ordinary.is_none()
        || current.accepted.is_some()
    {
        return Ok(None);
    }
    let head = match lookup(s, &current.source, version)? {
        Some(Record::Data(row)) => published::SourceHead {
            source: current.source.clone(),
            head_revision: version
                .checked_add(1)
                .ok_or_else(|| err("Lance head overflow"))?,
            version,
            rows: row.original.rows,
            schema_sha256: current.schema_sha256,
            ordinary: Some(Box::new(row.root().map_err(err)?)),
            accepted: None,
        },
        Some(Record::Compacted(p)) => {
            if p.head.schema_sha256 != current.schema_sha256 {
                return Ok(None);
            }
            // A run can compact the output of an earlier run. Each link must
            // preserve the exact table, cardinality and schema back to SQL.
            let mut fingerprint = p.parent;
            for v in (1..version).rev() {
                match lookup(s, &current.source, v)? {
                    Some(Record::Data(row))
                        if row.original.rows == p.head.rows
                            && row.root().map_err(err)?.fingerprint == fingerprint =>
                    {
                        break
                    }
                    Some(Record::Compacted(prior))
                        if prior.head.schema_sha256 == p.head.schema_sha256
                            && prior.head.rows == p.head.rows
                            && prior
                                .head
                                .ordinary
                                .as_ref()
                                .is_some_and(|r| r.fingerprint == fingerprint) =>
                    {
                        fingerprint = prior.parent
                    }
                    _ => return Ok(None),
                }
            }
            p.head
        }
        Some(Record::Index(_)) if !allow_index => return Ok(None),
        Some(Record::Index(ledger)) => {
            let Some(Record::Data(parent)) = lookup(s, &current.source, version - 1)? else {
                return Ok(None);
            };
            let Some(head) = indexed_head(
                &ledger,
                &parent.root().map_err(err)?,
                parent.original.rows,
                current.schema_sha256,
            ) else {
                return Ok(None);
            };
            head
        }
        None => return Ok(None),
    };
    Ok((!s.exhausted && (version != current.version || head == *current)).then_some(head))
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::object::{ImmutableObjectRef, ObjectProvider};
    use meta_protocol::source::session::SqlOwner;

    #[test]
    fn immutable_index_rejects_replacement_parent_rows_schema_or_execution() {
        let (_, mut head, _) = crate::source::publication::tests::lance_fixture();
        head.source.dataset_uri = "oss://bucket/events".into();
        let capture = Capture {
            owner: published::DdlExecutionOwner {
                execution_id: "create-index".into(),
                owner_id: "coord".into(),
                owner_incarnation: "one".into(),
                fence: 1,
                coordinator_certificate_sha256: [1; 32],
                coordinator_enrollment_revision: 1,
            },
            acceptance: [2; 32],
            actor: SqlOwner {
                tenant: head.source.table.tenant.clone(),
                principal: "writer".into(),
            },
            authorization_revision: 1,
            source: head.source.clone(),
            index: "events_by_id".into(),
            version: 1,
            fingerprint: [3; 32],
        };
        let file = |key: &str| ImmutableObjectRef {
            provider: ObjectProvider::Oss,
            scope_sha256: head.source.exact_storage_scope_sha256,
            object_key: format!("events/{key}"),
            version_id: "exact".into(),
            size_bytes: 2,
            content_sha256: [7; 32],
        };
        let parent = ordinary::OrdinaryRoot {
            execution: "append".into(),
            fingerprint: capture.fingerprint,
            payload_sha256: [4; 32],
            manifest: file("_versions/1.manifest"),
            transaction: file("_transactions/1.txn"),
        };
        head.ordinary = Some(Box::new(ordinary::OrdinaryRoot {
            execution: capture.owner.execution_id.clone(),
            fingerprint: [5; 32],
            payload_sha256: [6; 32],
            manifest: file("_versions/2.manifest"),
            transaction: file("_transactions/2.txn"),
        }));
        head.version = 2;
        head.head_revision = 3;
        head.rows = 12;
        let schema = head.schema_sha256;
        let matches =
            |c: &Capture, h: &published::SourceHead| inherits_data(c, &parent, 12, schema, h);
        assert!(matches(&capture, &head));
        let mut changed = capture.clone();
        changed.fingerprint = [9; 32];
        assert!(!matches(&changed, &head));
        let mut changed = head.clone();
        changed.rows = 13;
        assert!(!matches(&capture, &changed));
        changed = head.clone();
        changed.schema_sha256 = [9; 32];
        assert!(!matches(&capture, &changed));
        changed = head.clone();
        changed.version = 3;
        assert!(!matches(&capture, &changed));
        changed = head.clone();
        changed.source.generation += 1;
        assert!(!matches(&capture, &changed));
        head.ordinary.as_mut().unwrap().execution = "other".into();
        assert!(!matches(&capture, &head));
    }
}
