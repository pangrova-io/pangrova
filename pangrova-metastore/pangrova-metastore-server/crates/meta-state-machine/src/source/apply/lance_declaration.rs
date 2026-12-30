// SPDX-License-Identifier: Apache-2.0
//! A declared table, its physical root and its ordered name must be reserved
//! together. The published head starts empty. No manifest is synthesized.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::lance::{self, Command, Declaration, Observation, Query, Slot},
};

pub(super) struct Initial<'a>(pub(super) &'a Declaration);
impl crate::source::table::LogicalRow for Initial<'_> {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        vec![
            SourceCell::Head(self.0.initial()),
            SourceCell::LanceDeclaration(Box::new(Slot::Document(self.0.clone()))),
            SourceCell::LanceDeclaration(Box::new(Slot::Physical(self.0.source.clone()))),
        ]
    }
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Command,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some((auth, current, descriptor)) = statement::admit_table(
        selected,
        statement::TableIntent::Lance(intent),
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let s = &intent.declaration.source;
    if current != intent.authorization_revision
        || descriptor
            .require_lance_source(
                &s.table,
                &s.deployment_incarnation,
                s.deployment_revision,
                &s.dataset_uri,
            )
            .is_err()
    {
        return Ok(None);
    }
    Ok(Some(auth))
}

impl Transition<'_> {
    pub(super) fn lance_declaration(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Command,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?
            .ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let mut changes = self.lance_parent(selected, intent)?;
        changes.extend(selected
            .plan_row(
                None,
                Some(&Initial(&intent.declaration)),
                self.applied.index,
            )?
            .ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))?);
        Ok(Mutation {
            changes,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: self.applied.index,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::LanceDeclaration(
                    intent
                        .operation_id()
                        .map_err(err)?
                        .try_into()
                        .map_err(|_| err("invalid Lance operation id"))?,
                ),
            },
            entered_now: false,
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub fn read_lance_blob_acceptance(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    request: &lance::BlobQuery,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<lance::BlobAcceptance>> {
    use lance::BlobOriginal;
    use meta_protocol::source::publication::{NativeWriteFinalization, WriteState};
    let q = &request.selection;
    if request.version == 0 || !q.by_name() || q.maintenance.is_some() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected.coordinator_owner_purpose(
        transport.certificate_sha256,
        transport.enrollment_revision,
        &q.coordinator,
        &q.incarnation,
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(q.authorization_revision))
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(&mut selected, &q.table.tenant, &q.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    if acl.require_active(&q.principal, &q.table.tenant).is_err()
        || !read::semantic::visible_catalog(&mut selected, &q.table.tenant, &q.table.catalog)?
    {
        return Ok(None);
    }
    if acl.require_scope_privilege(
        &q.principal,
        &q.table.tenant,
        &q.table.catalog,
        Some(&q.table.schema),
        Some(&q.table.table),
        "SELECT",
    ).is_err() {
        return Ok(None);
    }
    let Some(CatalogCell::Current(c)) = selected
        .catalog(catalog::catalog_current_key(generation, &q.table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Head(head)) = selected.source(
        published::source_head_identity_key(generation, &q.table, &q.catalog_incarnation)
            .map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let s = &head.source;
    if s.table != q.table
        || s.deployment_revision != q.catalog_revision
        || s.deployment_incarnation != q.catalog_incarnation
        || c.require_lance_source(
            &q.table,
            &q.catalog_incarnation,
            q.catalog_revision,
            &s.dataset_uri,
        )
        .is_err()
        || !q.by_name()
            && (s.dataset_uri != q.dataset_uri
                || s.table_id != q.physical_id
                || s.table_uuid().map_err(err)? != q.table_uuid)
    {
        return Ok(None);
    }
    // Preserve the rule-free source contract. This selection is metadata, never a signed object-read grant.
    if !selected.lance_rules_absent(s)? {
        return Ok(None);
    }
    let mut authorized_origin = None;
    let fingerprint = match &request.original {
        BlobOriginal::AcceptedVersion => {
            let key = lance::retention::Origin::key_for(generation, s.table_uuid().map_err(err)?,
                request.version).map_err(err)?;
            let Some((revision, SourceCell::BlobRetentionOrigin(origin))) =
                selected.table_cell::<SourceCell>(key)? else { return Ok(None); };
            if origin.accepted_revision != revision || origin.accepted_at > now || origin.version != request.version
                || origin.table != s.table_uuid().map_err(err)? || revision > applied.index {
                return Ok(None);
            }
            let fingerprint = origin.fingerprint;
            authorized_origin = Some(origin);
            fingerprint
        }
        BlobOriginal::Fingerprint(value) => *value,
        BlobOriginal::Execution(id) => {
            let Some(SourceCell::Journal(row)) = selected.source(
                published::original_journal_key(generation, id).map_err(err)?,
            )? else {
                return Ok(None);
            };
            if row.execution_id != *id || row.source != *s || row.principal != q.principal {
                return Ok(None);
            }
            row.fingerprint
        }
    };
    let Some(SourceCell::Reservation(r)) = selected.source(
        published::original_reservation_key(generation, &fingerprint).map_err(err)?,
    )? else {
        return Ok(None);
    };
    let Some(SourceCell::Journal(j)) = selected.source(
        published::original_journal_key(generation, &r.execution_id).map_err(err)?,
    )? else {
        return Ok(None);
    };
    let Some(SourceCell::ObservedStage(stage)) = selected.source(
        published::original_stage_seal_key(generation, &fingerprint).map_err(err)?,
    )? else {
        return Ok(None);
    };
    let root = &r.candidate;
    if selected.exhausted
        || r.source != *s || j.source != *s
        || j.principal != q.principal || j.execution_id != r.execution_id
        || j.fingerprint != fingerprint || r.fingerprint != fingerprint
        || root.membership_id != fingerprint || root.version != request.version
        || root.version > head.version || r.base_head_revision >= head.head_revision
        || r.base_version.checked_add(1) != Some(root.version)
        || j.state != WriteState::Accepted || r.state != WriteState::Accepted
        || r.original_source_hold_sha256 != j.source_hold_sha256
        || r.original_allocation_sha256 != stage.allocation_sha256
        || r.seal_receipt_sha256 != stage.commitment().map_err(err)?
        || r.candidate != stage.candidate
        || r.elected_objects_sha256 != stage.elected_objects_sha256
        || r.original_preparation_sha256 != stage.original_preparation_sha256
        || j.finalization != Some(NativeWriteFinalization {
            published_version: root.version,
            manifest_sha256: root.manifest.content_sha256,
        })
        || root.version == head.version && head.accepted.as_ref() != Some(root)
    {
        return Ok(None);
    }
    let retention = if let Some(origin) = authorized_origin {
        if !origin.matches(&r).map_err(err)? { return Ok(None); }
        if let Some(parent) = origin.parent_fingerprint {
            let Some(SourceCell::Reservation(previous)) = selected.source(
                published::original_reservation_key(generation, &parent).map_err(err)?)? else { return Ok(None); };
            if previous.state != WriteState::Accepted || previous.fingerprint != parent
                || previous.source != r.source || previous.candidate.version != r.base_version
                || root.parent_pack_sha256 != Some(previous.candidate.extent_pack.content_sha256) {
                return Ok(None);
            }
        }
        if selected.exhausted { return Ok(None); }
        Some(lance::BlobOrigin { origin, pack: root.extent_pack.clone(), parent_pack: root.parent_pack_sha256,
            index: root.pack_index_sha256, index_bytes: root.pack_index_bytes })
    } else { None };
    Ok(Some(lance::BlobAcceptance {
        valid_through,
        retention,
        fingerprint,
        execution_id: r.execution_id,
        rows: root.rows,
        blob_field_id: root.blob_field_id,
        dataset_uri: s.dataset_uri.clone(),
        storage_scope_sha256: s.exact_storage_scope_sha256,
        manifest: root.manifest.clone(),
        current_head: root.version == head.version,
    }))
}

#[allow(clippy::too_many_arguments)]
pub fn read_lance_declaration(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    q: &Query,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Observation>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected.coordinator_owner_purpose(
        transport.certificate_sha256,
        transport.enrollment_revision,
        &q.coordinator,
        &q.incarnation,
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(q.authorization_revision))
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(&mut selected, &q.table.tenant, &q.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    if acl.require_active(&q.principal, &q.table.tenant).is_err()
        || !read::semantic::visible_catalog(&mut selected, &q.table.tenant, &q.table.catalog)?
    {
        return Ok(None);
    }
    let valid_through = if let Some(claim) = q.maintenance.as_ref() {
        if q.by_name() || q.original.is_some() || ["SELECT", "ALTER"].iter().any(|privilege| {
            acl.require_scope_privilege(
                &q.principal,
                &q.table.tenant,
                &q.table.catalog,
                Some(&q.table.schema),
                Some(&q.table.table),
                privilege,
            ).is_err()
        }) {
            return Ok(None);
        }
        let Some(expires) = maintenance_term(&mut selected, q, claim, transport, target, now)? else {
            return Ok(None);
        };
        expires.min(valid_through)
    } else {
        if acl.require_insert(&q.principal, &q.table).is_err() {
            return Ok(None);
        }
        valid_through
    };
    let Some(CatalogCell::Current(c)) = selected
        .catalog(catalog::catalog_current_key(generation, &q.table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Head(head)) = selected.source(
        published::source_head_identity_key(generation, &q.table, &q.catalog_incarnation)
            .map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let s = &head.source;
    if s.table != q.table
        || s.deployment_revision != q.catalog_revision
        || s.deployment_incarnation != q.catalog_incarnation
        || c.require_lance_source(
            &q.table,
            &q.catalog_incarnation,
            q.catalog_revision,
            &s.dataset_uri,
        )
        .is_err()
        || !q.by_name()
            && (s.dataset_uri != q.dataset_uri
                || s.table_id != q.physical_id
                || s.table_uuid().map_err(err)? != q.table_uuid)
    {
        return Ok(None);
    }
    let id = s.table_uuid().map_err(err)?;
    let Some(SourceCell::LanceDeclaration(row)) =
        selected.source(lance::declaration_key(generation, id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Slot::Document(declaration) = *row else {
        return Err(err("invalid Lance declaration key"));
    };
    let claim = Slot::Physical(s.clone());
    if declaration.source != *s
        || declaration.schema_sha256 != head.schema_sha256
        || selected.source(claim.key(generation).map_err(err)?)?
            != Some(SourceCell::LanceDeclaration(Box::new(claim)))
        || selected.exhausted
    {
        return Ok(None);
    }
    if head.version == 0 {
        if head != declaration.initial() {
            return Ok(None);
        }
    } else {
        let Some(root) = &head.ordinary else {
            return Ok(None);
        };
        let Some(link) = journal::write::committed(&mut selected, &root.execution)? else {
            return Ok(None);
        };
        let Some(accepted) = link.lance_publication() else {
            return Ok(None);
        };
        if !lance_ordinary_slot::accepted_head(&mut selected, &head)?
            || accepted.next_payload_sha256 != root.payload_sha256
            || selected.exhausted
        {
            return Ok(None);
        }
    }
    let data = if let Some(claim) = &q.maintenance {
        let id = maintenance_page(q, claim);
        let Some(run) = selected.open_compaction(&id)? else {
            return Ok(None);
        };
        let token = format!("{}:{}:{}", s.table_id, head.version, head.head_revision);
        if run.before != token || head.accepted.is_some() {
            return Ok(None);
        }
        let Some(members) = lance_ordinary_slot::accepted_members(&mut selected, &head, None)? else {
            return Ok(None);
        };
        members
    } else if let Some((version, fingerprint)) = q.original {
        // Full files cannot satisfy a restricted projection. Authority to view
        // or append a declaration alone must not expose any member version.
        if q.by_name() || version != head.version || head.accepted.is_some()
            || head.ordinary.as_ref().map(|root| root.fingerprint) != Some(fingerprint)
            || acl.require_scope_privilege(
                &q.principal, &q.table.tenant, &q.table.catalog,
                Some(&q.table.schema), Some(&q.table.table), "SELECT",
            ).is_err()
            || owned.grants.iter().flat_map(|role| &role.grants).any(|grant| {
                grant.column.as_deref().is_some_and(|column| column != "*")
                    && [&grant.catalog, &grant.schema, &grant.table]
                        .into_iter().zip([&q.table.catalog, &q.table.schema, &q.table.table])
                        .all(|(scope, expected)| scope.as_ref().is_none_or(|v| v == "*" || v == expected))
            })
            || selected.acl(AclIdentity::PaimonRead(q.table.clone(), q.principal.clone()))?.is_some()
            || selected.acl(AclIdentity::GeneratedWrite(q.table.clone(), q.principal.clone()))?.is_some()
            || selected.acl(AclIdentity::IcebergRead(q.table.tenant.clone(), id, q.principal.clone()))?.is_some()
        {
            return Ok(None);
        }
        let Some(members) = lance_ordinary_slot::accepted_members(
            &mut selected, &head, Some((&q.principal, q.authorization_revision)),
        )? else {
            return Ok(None);
        };
        members
    } else {
        Vec::new()
    };
    Ok(Some(Observation {
        data,
        valid_through,
        declaration,
        head,
    }))
}

fn maintenance_page(q: &Query, claim: &lance::Maintenance) -> meta_protocol::source::compaction::PageId {
    meta_protocol::source::compaction::PageId {
        table: q.table_uuid,
        run: claim.run,
        epoch: claim.epoch,
        ordinal: 0,
    }
}

fn maintenance_term(
    selected: &mut Selected<'_, '_>,
    q: &Query,
    claim: &lance::Maintenance,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    use meta_common::hex::encode_lower;
    let page = maintenance_page(q, claim);
    let owner = published::DdlExecutionOwner {
        execution_id: meta_protocol::source::compaction::uuid(&claim.run),
        owner_id: q.coordinator.clone(),
        owner_incarnation: q.incarnation.clone(),
        fence: claim.fence,
        coordinator_certificate_sha256: transport.certificate_sha256,
        coordinator_enrollment_revision: transport.enrollment_revision,
    };
    let Some(run) = selected.compaction_run(&page, &owner)? else {
        return Ok(None);
    };
    let Some(ms) = run.detail("compaction_deadline_ms").parse::<i64>().ok().filter(|n| *n > 0) else {
        return Ok(None);
    };
    let deadline = InstantValue {
        epoch_second: ms / 1000,
        nano: (ms % 1000) as u32 * 1_000_000,
    };
    if deadline <= now
        || run.actor != q.principal
        || run.tenant != q.table.tenant
        || run.detail("compaction_catalog_sha256") != encode_lower(&claim.catalog)
        || run.detail("compaction_table_sha256") != encode_lower(&claim.table)
        || run.detail("compaction_security_sha256") != encode_lower(&claim.security)
    {
        return Ok(None);
    }
    let Some(term) = selected.leadership(target, page.term(), claim.epoch, now)? else {
        return Ok(None);
    };
    let process = term.holder.identity;
    if process.coordinator_id != owner.owner_id || process.incarnation != owner.owner_incarnation {
        return Ok(None);
    }
    let Some(anchor) = selected.ddl_owner(&owner, target, now)? else {
        return Ok(None);
    };
    if anchor.anchor.coordinator_work_pending()
        || anchor.anchor.quality_parent.is_some()
        || anchor.anchor.query_tenant.as_deref() != Some(run.tenant.as_str())
    {
        return Ok(None);
    }
    Ok(Some(deadline.min(term.valid_through)
        .min(anchor.member_expires_at).min(anchor.anchor.anchor.expires_at)))
}
