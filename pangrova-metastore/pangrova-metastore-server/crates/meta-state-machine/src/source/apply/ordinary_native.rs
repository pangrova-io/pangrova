// SPDX-License-Identifier: Apache-2.0
//! Recording the foreground producer's original REDO is not a provider capability.
use super::*;
use meta_protocol::command::InstantValue;
use meta_protocol::managed::format::{
    IcebergHead, ManagedFormat, ManagedFormatAction, ManagedFormatHead, ManagedFormatIntent,
    ManagedFormatJournal, ManagedFormatJournalPhase, OrdinaryNativeAdmission,
    OrdinaryNativeRequest,
};

use meta_protocol::{
    managed::{
        format::{
            ManagedFormatIdentity, ManagedNativeAuthority, NativeProofNamespace,
            OrdinaryNativeQuery,
        },
        iceberg::OrdinaryAppendObservation,
    },
    object::ImmutableObjectRef,
    source::{
        acl::TableIdentity,
        catalog::{CatalogCell, catalog_current_key},
        query::QueryOrigin,
        transport::SourceTransportActor,
    },
    storage::PersistedStoredMembership,
};
struct Original {
    admission: [u8; 32],
    subject: [u8; 32],
    base: IcebergHead,
    proof: NativeProofNamespace,
    redo: ImmutableObjectRef,
    recorded: PersistedLogId,
    event: [u8; 16],
    authority: SourceAuthorization,
}
fn original(
    s: &mut Selected<'_, '_>,
    owner: &meta_protocol::managed::iceberg::OrdinaryAppendOwner,
    route: &MetaScopeRoute,
    now: InstantValue,
    p: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Original>> {
    let Some(authority) = super::iceberg_append::authorize(s, owner, route, now, p)? else {
        return Ok(None);
    };
    let Some((redo, recorded, event)) =
        crate::source::journal::write::original_redo(s, &owner.write)?
    else {
        return Ok(None);
    };
    if !recorded.at_or_before(s.applied) {
        return Ok(None);
    }
    let w = &owner.write;
    let t = &w.scope.target;
    let execution = w.owner.execution_id.as_bytes();
    let Some(a) = s.admission(execution)? else {
        return Ok(None);
    };
    let Some(sub) = s.subject(execution)? else {
        return Ok(None);
    };
    let admission = a.commitment().map_err(err)?;
    let subject = sub.commitment().map_err(err)?;
    if sub.original_query_admission_sha256 != admission
        || a.query_operation_id != execution
        || a.query_operation_id != sub.query_operation_id
        || a.owner.tenant != t.tenant
        || a.owner.principal != w.scope.principal
        || sub.principal != a.owner.principal
        || sub.tenant != a.owner.tenant
        || !matches!(a.origin,QueryOrigin::Session{id,revision}if id==sub.session_id&&revision==sub.session_revision)
        || sub.statement_sha256 != w.statement_sha256().map_err(err)?
    {
        return Ok(None);
    }
    let Some(CatalogCell::Current(c)) =
        s.catalog(catalog_current_key(s.generation, &t.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(ManagedNativeAuthority::InternalMetaManaged { namespace_id }) = &c.native_format_owner
    else {
        return Ok(None);
    };
    let id = ManagedFormatIdentity {
        table: TableIdentity {
            tenant: t.tenant.clone(),
            catalog: t.catalog.clone(),
            schema: t.schema.clone(),
            table: t.table.clone(),
        },
        deployment_incarnation: t.catalog_incarnation.clone(),
        deployment_revision: w.scope.catalog_revision,
        table_uuid: t.table_uuid,
        table_root: owner.table_root.clone(),
        storage_namespace_sha256: owner.base.scope_sha256,
        native_catalog_namespace_id: namespace_id.clone(),
    };
    let Some(policy) = super::native_origin::current_for_identity(s, route, now, p, &id)? else {
        return Ok(None);
    };
    if policy.body.writer.certificate_sha256 != w.owner.coordinator_certificate_sha256
        || policy.body.writer.enrollment_revision != w.owner.coordinator_enrollment_revision
    {
        return Ok(None);
    }
    let proof = policy
        .body
        .namespace(policy.original.clone())
        .map_err(err)?;
    let k =
        published::source_head_identity_key(s.generation, &id.table, &id.deployment_incarnation)
            .map_err(err)?;
    let base = if w.expected_head_revision == 1 {
        let Some(table) = crate::source::iceberg::identity::resolve(
            s,
            &t.tenant,
            &t.catalog,
            &t.catalog_incarnation,
            w.scope.catalog_revision,
            &t.schema,
            &t.table,
            Some(t.table_uuid),
        )?
        else {
            return Ok(None);
        };
        if !owner.matches(&table, owner.policy) || s.get(k)?.is_some() {
            return Ok(None);
        }
        let declaration_sha256 = table.ordinary_native_declaration().map_err(err)?;
        IcebergHead {
            identity: id,
            head_revision: 1,
            metadata: owner.base.clone(),
            previous_metadata: None,
            declaration_sha256,
            accepted: None,
        }
    } else {
        let Some(SourceCell::IcebergHead(h)) = s.source(k)? else {
            return Ok(None);
        };
        if h.identity != id
            || h.head_revision != w.expected_head_revision
            || h.metadata != owner.base
            || h.commitment().map_err(err)? != owner.parent
            || h.accepted.is_none()
        {
            return Ok(None);
        }
        *h
    };
    if s.exhausted {
        return Ok(None);
    }
    Ok(Some(Original {
        admission,
        subject,
        base,
        proof,
        redo,
        recorded,
        event,
        authority,
    }))
}
pub(in crate::source) fn authorize(
    s: &mut Selected<'_, '_>,
    i: &ManagedFormatIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    p: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let ManagedFormatAction::AdmitOrdinary(request) = &i.action else {
        return Ok(None);
    };
    let Some(o) = original(s, &request.owner, route, now, p)? else {
        return Ok(None);
    };
    let w = &i.write;
    if !request.matches(w).map_err(err)?
        || request.original_redo != o.redo
        || request.redo_committed_at != o.recorded.index
        || w.proof_namespace != o.proof
        || w.subject_attestation_sha256 != o.subject
        || w.query_admission_sha256 != o.admission
        || w.require_head(&ManagedFormatHead::Iceberg(o.base)).is_err()
    {
        return Ok(None);
    }
    Ok(Some(o.authority))
}
/// A stored admission can be selected only while this exact original foreground
/// owner, input, signed policy, REDO and immutable base remain valid together.
pub(in crate::source) fn authorize_existing(
    s: &mut Selected<'_, '_>,
    a: &OrdinaryNativeAdmission,
    j: &ManagedFormatJournal,
    route: &MetaScopeRoute,
    now: InstantValue,
    p: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, IcebergHead)>> {
    if a.require_journal(j).is_err() || !j.created.at_or_before(s.applied) {
        return Ok(None);
    }
    let Some(o) = original(s, &a.request.owner, route, now, p)? else {
        return Ok(None);
    };
    let w = &j.write;
    if a.request.original_redo != o.redo
        || a.request.redo_committed_at != o.recorded.index
        || w.proof_namespace != o.proof
        || w.subject_attestation_sha256 != o.subject
        || w.query_admission_sha256 != o.admission
        || w.require_head(&ManagedFormatHead::Iceberg(o.base.clone())).is_err()
        || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some((o.authority,o.base)))
}

#[allow(clippy::too_many_arguments)]
pub fn read_ordinary_native_original(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    q: &OrdinaryNativeQuery,
    actor: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    p: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<OrdinaryAppendObservation>> {
    let producer = &q.owner.write.owner;
    if producer.coordinator_certificate_sha256 != actor.certificate_sha256
        || producer.coordinator_enrollment_revision != actor.enrollment_revision
    {
        return Ok(None);
    }
    let mut s = Selected::at_prior(view, g, applied, membership, limits);
    let Some(ready) = crate::source::read::selected_reader_deadline(&mut s, target, actor, now)?
    else {
        return Ok(None);
    };
    let Some(o) = original(&mut s, &q.owner, target, now, p)? else {
        return Ok(None);
    };
    let Some(until) = o.authority.expires_at else {
        return Ok(None);
    };
    let exact = q
        .observation(
            &o.base,
            &o.proof,
            o.subject,
            o.admission,
            &o.redo,
            o.recorded.index,
            o.event,
        )
        .map_err(err)?;
    Ok(Some(OrdinaryAppendObservation {
        exact,
        valid_through: ready.min(until),
    }))
}
impl Transition<'_> {
    pub(super) fn admit_ordinary_native(
        &mut self,
        s: &mut Selected<'_, '_>,
        i: &ManagedFormatIntent,
        request: &OrdinaryNativeRequest,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let at = self.applied;
        if authorize(s, i, &cmd.route, cmd.observed_at, self.provider)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        let j = ManagedFormatJournal {window_witness:None,
            write: i.write.clone(),
            created: at,
            phase: ManagedFormatJournalPhase::PendingNeverDispatched,
        };
        let a = OrdinaryNativeAdmission {
            request: request.clone(),
            original_write: i.write.commitment().map_err(err)?,
            created: at,
        };
        a.require_journal(&j).map_err(err)?;
        let outcome = SourceOutcome::ManagedFormat {
            format: ManagedFormat::Iceberg,
            action: 4,
            journal_sha256: j.commitment().map_err(err)?,
            head_sha256: i.write.base_head_sha256,
            effect_state_sha256: None,
        };
        self.native_reserve = Some((0, j.future_domain_reserve().map_err(err)?));
        let rows = [
            SourceCell::OrdinaryNativeAdmission(Box::new(a)),
            SourceCell::ManagedFormatJournal(Box::new(j)),
        ];
        let mut changes = Vec::with_capacity(rows.len());
        for row in rows {
            let k = row.key(s.generation).map_err(err)?;
            if s.get(k.clone())?.is_some() || s.exhausted {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
            }
            changes.push(Change::Put(k, row.encode(at.index).map_err(err)?));
        }
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: at.index,
                outcome,
            },
        })
    }
}
