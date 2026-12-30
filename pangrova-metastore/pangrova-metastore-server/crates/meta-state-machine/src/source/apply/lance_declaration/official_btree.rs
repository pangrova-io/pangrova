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
    let t = &head.source.table;
    let Some(parent) = head.ordinary.as_ref() else {
        return Ok(None);
    };
    if seed.table != *t
        || seed.version != head.version
        || seed.incarnation != head.source.deployment_incarnation
        || seed.catalog_revision != head.source.deployment_revision
        || !head.source.dataset_uri.starts_with("oss://") || parent.manifest.provider != meta_protocol::object::ObjectProvider::Oss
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
    let Some((frozen, _)) = s.admission_record(seed.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    let Some((born, SourceCell::LanceDeclaration(doc))) = s.table_cell::<SourceCell>(
        lance::declaration_key(s.generation, head.source.table_uuid().map_err(err)?)
            .map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let Some((published, SourceCell::Head(original))) = s.table_cell::<SourceCell>(
        published::source_head_key(s.generation, &head.source).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if born > frozen || published > frozen || original != head || *doc != Slot::Document(d.clone())
    {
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
        scalar: None,quality:None,
        blob_audit: None,
        custody_counts: None,
        sql_release: None,
        protected_policy: None,
        positive_blob: None,
    }))
}
