// SPDX-License-Identifier: Apache-2.0
//! Known original SQL, current table and actual complete non-Blob ordinary source. Private
//! format metadata only. No contacts with a provider, no assignment, write or publication.
use super::*;
use meta_protocol::source::lance::official_btree::{input::originals, logical::Selection};
use meta_protocol::source::transport::SourceTransportActor;
#[allow(clippy::too_many_arguments)]
pub(super) fn original(
    s: &mut Selected<'_, '_>,
    q: &Query,
    selection: &Selection,
    head: published::SourceHead,
    d: Declaration,
    route: &MetaScopeRoute,
    transport: &SourceTransportActor,
    now: InstantValue,
    horizon: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Observation>> {
    let seed = selection.seed();
    let current = head;
    let Some((frozen, _)) = s.admission_record(seed.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    let Some((published, SourceCell::Head(original))) = s.table_cell::<SourceCell>(
        published::source_head_key(s.generation, &current.source).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if original != current {
        return Ok(None);
    }
    let head = if published <= frozen {
        current
    } else {
        // Only the original DDL may reopen its own prior head for status / SDK retirement.
        // A newer publication by any other request never authorizes this continuation.
        let Some(c) = selection.physical() else {
            return Ok(None);
        };
        let Some(before) = reopen_published(s, c, current, published, frozen)? else {
            return Ok(None);
        };
        before
    };
    let t = &head.source.table;
    let Some(parent) = head.ordinary.as_ref() else {
        return Ok(None);
    };
    if seed.table != *t
        || seed.version != head.version
        || seed.incarnation != head.source.deployment_incarnation
        || seed.catalog_revision != head.source.deployment_revision
        || !head.source.dataset_uri.starts_with("oss://")
        || parent.manifest.provider != meta_protocol::object::ObjectProvider::Oss
        || head.rows == 0
        || head.head_revision != seed.version + 1
        || head.accepted.is_some()
        || seed.actor.principal != q.principal
        || seed.actor.tenant != t.tenant
        || seed.revision != q.authorization_revision
        || seed.owner.owner_id != q.coordinator
        || seed.owner.owner_incarnation != q.incarnation
        || seed.owner.coordinator_certificate_sha256 != transport.certificate_sha256
        || seed.owner.coordinator_enrollment_revision != transport.enrollment_revision
        || d.source != head.source
        || d.schema_sha256 != head.schema_sha256
        || selection
            .physical()
            .is_some_and(|c| c.source != head.source || c.fingerprint != parent.fingerprint)
    {
        return Ok(None);
    }
    // The physical name and business head must already have existed when this very SQL was
    // frozen. Neither CREATE + replace under the same logical name nor a newer version can be substituted.
    let Some((born, SourceCell::LanceDeclaration(doc))) = s.table_cell::<SourceCell>(
        lance::declaration_key(s.generation, head.source.table_uuid().map_err(err)?)
            .map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if born > frozen || *doc != Slot::Document(d.clone()) {
        return Ok(None);
    }
    // This existing gate rejects masked, column-only, protected-row and cross-domain grants.
    if !scalar_read::full_select(s, &q.principal, q.authorization_revision, &head.source)? {
        return Ok(None);
    }
    let Some(subject) = s.subject(seed.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if subject.tenant != t.tenant
        || subject.principal != q.principal
        || subject.query_operation_id != seed.owner.execution_id.as_bytes()
        || seed.statement_sha256().ok() != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    let Some(auth) = statement::authorize(
        s,
        &seed.owner,
        seed.acceptance,
        subject,
        seed.revision,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    // Follow actual native SQL journals, winning tasks, and accepted immutable versions. No fixture,
    // LIST, latest-object access or trust in an asserted closure. All pages must fit this original cut.
    let data = if selection.by_name() {
        Vec::new()
    } else {
        let Some(data) = super::super::lance_ordinary_slot::accepted_members(s, &head, None)?
        else {
            return Ok(None);
        };
        if originals(&head.source, &data).is_none() {
            return Ok(None);
        }
        data
    };
    if s.exhausted {
        return Ok(None);
    }
    Ok(Some(Observation {
        data,
        declaration: d,
        head,
        valid_through: horizon.min(auth.expires_at.unwrap_or(horizon)),
        scalar: None,
        quality: None,
        blob_audit: None,
        custody_counts: None,
        name_revision: None, sql_release: None,
        protected_policy: None,
        positive_blob: None,
    }))
}

fn reopen_published(
    s: &mut Selected<'_, '_>,
    capture: &lance::official_btree::input::Capture,
    current: published::SourceHead,
    published: u64,
    frozen: u64,
) -> io::Result<Option<published::SourceHead>> {
    use meta_protocol::source::{lance::official_btree::claim::Ledger, ordinary};
    let id = capture.source.table_uuid().map_err(err)?;
    let g = s.generation;
    let key = Ledger::lookup_key(g, id, &capture.owner.execution_id).map_err(err)?;
    let Some(SourceCell::LanceOfficialBtree(ledger)) = s.source(key)? else {
        return Ok(None);
    };
    if &ledger.original.intent.source != capture
        || ledger.published_head().as_ref() != Some(&current)
        || ledger.published_at().map(|at| at.index) != Some(published)
    {
        return Ok(None);
    }
    let Some((rev, SourceCell::LanceVersion(after))) =
        s.table_cell::<SourceCell>(ordinary::version_key(g, id, current.version).map_err(err)?)?
    else {
        return Ok(None);
    };
    if rev != published || ledger.version() != Some(after) {
        return Ok(None);
    }
    let Some((rev, SourceCell::LanceVersion(before))) =
        s.table_cell::<SourceCell>(ordinary::version_key(g, id, capture.version).map_err(err)?)?
    else {
        return Ok(None);
    };
    if rev > frozen {
        return Ok(None);
    }
    let Some((accepted, SourceCell::LancePublication(row))) =
        s.table_cell::<SourceCell>(ordinary::publication_key(g, &before.execution).map_err(err)?)?
    else {
        return Ok(None);
    };
    if accepted != rev
        || ordinary::Version::accepted(&row).map_err(err)? != before
        || row.source != current.source
        || row.original.rows != current.rows
    {
        return Ok(None);
    }
    Ok(Some(published::SourceHead {
        source: current.source,
        head_revision: capture.version + 1,
        version: capture.version,
        rows: current.rows,
        schema_sha256: current.schema_sha256,
        ordinary: Some(Box::new(row.root().map_err(err)?)),
        accepted: None,
    }))
}
