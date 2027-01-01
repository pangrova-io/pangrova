// SPDX-License-Identifier: Apache-2.0
//! A declared table, its physical root and its ordered name must be reserved
//! together. The published head starts empty. No manifest is synthesized.
mod dataset;
pub(super) use dataset::DatasetCut;
pub(in crate::source) use dataset::dataset_pin;
pub(super) mod version;
mod official_btree;
pub(in crate::source) mod scalar_read;
mod physical_audit;
mod released_input;
pub(in crate::source) mod dataset_blob;
pub(in crate::source) mod append;
mod dataset_export;
pub(in crate::source) use dataset_export::grant as dataset_export_grant;
pub(in crate::source) mod positive_blob;
mod protected_preplan;
pub use protected_preplan::read_lance_preplan;
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::lance::{self, Command, Declaration, Observation, Query, Slot},
};

/// A never-published table owns one name, a stable declaration, an exclusive root
/// and its inventory counter. Retirement keeps the latter three for historical tasks.
pub(super) struct Initial<'a> {
    declaration: &'a Declaration,
    coverage: lance::retention::Coverage,
    retired: bool,
}

impl<'a> Initial<'a> {
    pub(super) fn new(declaration: &'a Declaration, revision: u64) -> io::Result<Self> {
        let coverage = lance::retention::Coverage::at_creation(declaration, revision).map_err(err)?;
        Ok(Self { declaration, coverage, retired: false })
    }

    pub(super) fn retired(&self) -> Self {
        Self { declaration: self.declaration, coverage: self.coverage.clone(), retired: true }
    }
}

impl crate::source::table::LogicalRow for Initial<'_> {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        let declaration = self.declaration;
        let slot = if self.retired {
            Slot::RetiredEmpty {
                original: declaration.clone(),
                created: self.coverage.declared_revision,
            }
        } else {
            Slot::Document(declaration.clone())
        };
        let mut cells = vec![
            SourceCell::LanceDeclaration(Box::new(slot)),
            SourceCell::LanceDeclaration(Box::new(Slot::Physical(declaration.source.clone()))),
            SourceCell::BlobRetentionCoverage(self.coverage.clone()),
        ];
        if !self.retired {
            cells.push(SourceCell::Head(declaration.initial()));
        }
        cells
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
        let initial = Initial::new(&intent.declaration, self.applied.index)?;
        changes.extend(selected
            .plan_row(None, Some(&initial), self.applied.index)?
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
    let current_request = matches!(request.original, BlobOriginal::AcceptedCurrent);
    if (request.version == 0) != current_request || !q.by_name() || q.maintenance.is_some() {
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
    if !selected.lance_scope(&acl, &q.table, &q.principal, &["SELECT"])?
        || acl.require_scope_privilege(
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
    if selected.acl(AclIdentity::LanceProtectedRead(q.table.clone(), q.catalog_incarnation.clone()))?.is_some()
        || !selected.lance_rules_absent(s)? {
        return Ok(None);
    }
    let version = if current_request { head.version } else { request.version };
    let retention_head = if current_request {
        if head.version == 0 || head.ordinary.is_some() || !s.dataset_uri.starts_with("s3://")
            || acl.require_scope_privilege(&q.principal,&q.table.tenant,&q.table.catalog,Some(&q.table.schema),
                Some(&q.table.table),"ALTER").is_err() { return Ok(None); }
        let name=lance::namespace::Name::for_source(s);
        let Some(SourceCell::LanceNamespace(ns))=selected.source(name.key(generation).map_err(err)?)?
            else { return Ok(None); };
        let physical=Slot::Physical(s.clone());
        if !ns.live || ns.name!=name || selected.source(physical.key(generation).map_err(err)?)? !=
            Some(SourceCell::LanceDeclaration(Box::new(physical))) { return Ok(None); }
        let Some(SourceCell::LanceDeclaration(row))=selected.source(
            lance::declaration_key(generation,s.table_uuid().map_err(err)?).map_err(err)?)? else {return Ok(None)};
        let Slot::Document(d)=*row else{return Ok(None)};
        if d.source!=*s || d.schema_sha256!=head.schema_sha256
            || !head.accepted.as_ref().is_some_and(|root| root.schema_sha256==d.schema_sha256) {return Ok(None)}
        Some((d,head.head_revision,head.version))
    } else {None};
    let mut authorized_origin = None;
    let fingerprint = match &request.original {
        BlobOriginal::AcceptedVersion | BlobOriginal::AcceptedCurrent => {
            let key = lance::retention::Origin::key_for(generation, s.table_uuid().map_err(err)?,
                version).map_err(err)?;
            let Some((revision, SourceCell::BlobRetentionOrigin(origin))) =
                selected.table_cell::<SourceCell>(key)? else { return Ok(None); };
            if origin.accepted_revision != revision || origin.accepted_at > now || origin.version != version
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
        || root.membership_id != fingerprint || root.version != version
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
        let live_revision=match selected.table_cell::<SourceCell>(lance::retention::Live::key_for(
            generation,origin.table,origin.version).map_err(err)?)? {
            None if !selected.exhausted=>None, // No retroactive LIVE proof for an earlier accepted candidate.
            Some((at,SourceCell::BlobRetentionLive(l))) if at==origin.accepted_revision && l.matches(&origin,&r).map_err(err)?=>{
                let Some(SourceCell::BlobMetadataCustody(custody))=selected.source(lance::retention::Custody::key_for(
                    generation,&origin.fingerprint).map_err(err)?)? else{return Ok(None);};
                if custody.sealed!=l.sealed || custody.manifest!=root.manifest || custody.fingerprint!=origin.fingerprint || selected.exhausted{return Ok(None);}
                Some(at)
            }
            _=>return Ok(None),
        };
        Some(lance::BlobOrigin { live_revision, origin, pack: root.extent_pack.clone(), parent_pack: root.parent_pack_sha256,
            index: root.pack_index_sha256, index_bytes: root.pack_index_bytes })
    } else { None };
    Ok(Some(lance::BlobAcceptance {
        original_stage_proof:matches!(&request.original,BlobOriginal::Execution(_)|BlobOriginal::Fingerprint(_))
            .then_some([stage.original_stage_request_sha256,stage.original_verified_retirement_sha256,
                stage.original_candidate_observation_sha256]),
        valid_through,
        retention, retention_head,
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
    provider: &rustls::crypto::CryptoProvider,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Observation>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    read_selected(&mut selected,target,q,provider,transport,now)
}

/// The typed preflight read and original mutation must use exactly the same
/// active ACL, managed deployment, physical reverse, owner and accepted source.
pub(in crate::source::apply) fn read_selected(
    mut selected:&mut Selected<'_, '_>,target:&MetaScopeRoute,q:&Query,
    provider:&rustls::crypto::CryptoProvider,transport:&meta_protocol::source::transport::SourceTransportActor,
    now:InstantValue,
) -> io::Result<Option<Observation>> {
    let generation=selected.generation;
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
    if q.compaction_candidate && !q.exact_compaction_candidate() {
        return Ok(None);
    }
    if q.official_btree.as_ref().is_some_and(|bt| bt.by_name()!=q.by_name() || !bt.by_name() && (q.table_uuid==[0;16] || q.physical_id.is_empty() || q.dataset_uri.is_empty())
        || q.quality.is_some() || q.scalar.is_some() || q.protected.is_some() || q.reader.is_some() || q.append.is_some()
        || q.original.is_some() || q.maintenance.is_some() || q.dataset.is_some() || q.custody_counts || q.blob_audit.is_some()) {
        return Ok(None);
    }
    if let Some(quality)=&q.quality {
        if q.scalar.is_some() || q.protected.is_some() || q.reader.is_some() || q.append.is_some() || q.original.is_some()
            || q.maintenance.is_some() || q.dataset.is_some() || q.custody_counts || q.blob_audit.is_some(){
            return Ok(None);
        }
        return super::lance_quality_reader::read(&mut selected,q,quality,target,transport,valid_through,now,provider);
    }
    if (q.custody_counts || q.blob_audit.is_some()) && (q.custody_counts && q.blob_audit.is_some() || q.by_name() || q.table_uuid == [0;16] || q.reader.is_some()
        || q.maintenance.is_some() || q.protected.is_some() || q.append.is_some() || q.original.is_some()
        || q.dataset.is_some()) { return Ok(None); }
    if q.scalar.is_some() && (q.protected.is_some() || q.reader.is_some() || q.append.is_some() || q.original.is_some()
        || q.maintenance.is_some() || q.dataset.is_some() || q.custody_counts || q.blob_audit.is_some()) {return Ok(None);}
    if let Some(who)=&q.reader{return super::lance_blob_reader::read(&mut selected,q,who,target,valid_through,now,provider,transport);}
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
    let needed: &[&str] = if q.maintenance.is_some() || q.compaction_candidate
        || q.official_btree.is_some() || q.custody_counts || q.blob_audit.is_some() {
        &["SELECT","ALTER"]
    } else if q.dataset.is_some() || q.protected.is_some() || q.scalar.is_some() {
        &["SELECT"]
    } else if q.original.is_some() {
        &["SELECT","INSERT"]
    } else { &["INSERT"] };
    if !selected.lance_scope(&acl, &q.table, &q.principal, needed)? {return Ok(None);}
    let valid_through = if let Some(claim) = q.maintenance.as_ref() {
        if q.by_name() || q.original.is_some() || q.dataset.is_some() || ["SELECT", "ALTER"].iter().any(|privilege| {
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
    } else if q.compaction_candidate || q.official_btree.is_some() || q.custody_counts || q.blob_audit.is_some() {
        if ["SELECT","ALTER"].iter().any(|p| acl.require_scope_privilege(&q.principal,&q.table.tenant,
            &q.table.catalog,Some(&q.table.schema),Some(&q.table.table),p).is_err()) { return Ok(None); }
        valid_through
    } else if q.dataset.is_some() || q.protected.is_some() || q.scalar.is_some() {
        if acl.require_scope_privilege(&q.principal,&q.table.tenant,&q.table.catalog,Some(&q.table.schema),Some(&q.table.table),"SELECT").is_err() {
            return Ok(None);
        }
        valid_through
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
    let Some(lookup) = lance_namespace::binding::select(&mut selected, &q.table, &q.catalog_incarnation)?
        else {return Ok(None)};
    // An ordinary INSERT planner may read its exact unprotected declaration.
    // No history request, FILE, Blob, maintenance or Dataset grant is implied.
    if lookup.revision.is_some() && q.scalar.is_none() {
        if !q.by_name() || !lookup.current.head.source.dataset_uri.starts_with("s3://")
            || q.original.is_some() || q.append.is_some() || q.compaction_candidate
            || q.dataset.is_some() || q.quality.is_some() || q.maintenance.is_some()
            || q.official_btree.is_some() || q.protected.is_some() || q.reader.is_some()
            || q.blob_audit.is_some() || q.custody_counts || lookup.current.head.accepted.is_some()
            || !lance_namespace::binding::allowed_after_reuse(&acl, &q.table, &q.principal, &["SELECT","ALTER","INSERT"])
            || !scalar_read::full_select(&mut selected, &q.principal, q.authorization_revision,
                &lookup.logical_source())?
        {
            return Ok(None);
        }
    }
    let head = lookup.current.head.clone();
    let s = &head.source;
    if lookup.current.name.table != q.table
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
    if declaration.event_table() || declaration.source != *s
        || declaration.schema_sha256 != head.schema_sha256
        || selected.source(claim.key(generation).map_err(err)?)?
            != Some(SourceCell::LanceDeclaration(Box::new(claim.clone())))
        || selected.exhausted
    {
        return Ok(None);
    }
    if q.compaction_candidate {
        if head.version == 0 || head.rows == 0 || head.ordinary.is_none() || head.accepted.is_some()
            || !scalar_read::full_select(&mut selected, &q.principal, q.authorization_revision, s)?
        {
            return Ok(None);
        }
        let Some(data) = lance_ordinary_slot::accepted_members(&mut selected, &head, None)? else {
            return Ok(None);
        };
        if selected.exhausted || !(1..=256).contains(&data.len()) {
            return Ok(None);
        }
        return Ok(Some(Observation {
            name_revision: None, sql_release: None, blob_audit: None, custody_counts: None, scalar: None, quality: None,
            protected_policy: None, positive_blob: None, data, valid_through, declaration, head,
        }));
    }
    if let Some(request)=&q.official_btree {
        return official_btree::original(&mut selected,q,request,head,declaration,target,transport,now,valid_through,provider);
    }
    if q.custody_counts || q.blob_audit.is_some() {
        use lance::retention::Coverage;
        // The counter must have been created with this exact physical declaration. Absence is unknown.
        let Some((born, SourceCell::LanceDeclaration(row))) = selected.table_cell::<SourceCell>(
            lance::declaration_key(generation,id).map_err(err)?)? else {return Ok(None);};
        let Some((physical_revision,SourceCell::LanceDeclaration(physical)))=selected.table_cell::<SourceCell>(
            claim.key(generation).map_err(err)?)? else{return Ok(None);};
        let Some(SourceCell::BlobRetentionCoverage(c))=selected.source(Coverage::key_for(generation,id).map_err(err)?)?
            else{return Ok(None);};
        if born!=physical_revision || *physical!=claim || *row!=Slot::Document(declaration.clone()) || selected.exhausted
            || c.table!=id || c.declaration!=declaration.declaration_sha256 || c.declared_revision!=born
            || head.ordinary.is_some() || c.accepted!=head.version || c.allocated<c.accepted
            || head.version==0 && head!=declaration.initial() {return Ok(None);}
        if let Some(request)=&q.blob_audit {
            if c.allocated!=c.accepted {return Ok(None);}
            let Some(audit)=physical_audit::select(&mut selected,&head,&declaration,request,&q.principal,target,now)? else {return Ok(None);};
            return Ok(Some(Observation{ name_revision: None, sql_release:None, blob_audit:Some(audit),custody_counts:None,scalar:None,quality:None, protected_policy:None,positive_blob:None,
                data:Vec::new(),head,declaration,valid_through}));
        }
        return Ok(Some(Observation{ name_revision: None, sql_release:None, blob_audit:None,custody_counts:Some([born,c.allocated,c.accepted]),scalar:None,quality:None, protected_policy:None,
            positive_blob:None,data:Vec::new(),head,declaration,valid_through}));
    }
    let restricted=selected.acl(AclIdentity::LanceProtectedRead(q.table.clone(),q.catalog_incarnation.clone()))?;
    if let Some(owner)=&q.scalar {
        return scalar_read::planning(&mut selected,q,owner,lookup,declaration,restricted,valid_through,now,target,transport,provider);
    }
    if let Some(AclCell::LanceProtectedRead(policy))=restricted {
        let Some((query,acceptance,requested))=&q.protected else{return Ok(None);};
        // CURRENT means this Raft-cut positive accepted version. No provider latest-object read.
        let version=if *requested==0 {&head.version} else {requested};
        if q.original.is_some() || q.dataset.is_some() || q.maintenance.is_some() || *version>head.version
            || *version==0 || policy.source!=*s || policy.schema_sha256!=declaration.schema_sha256
            || policy.declaration_sha256!=declaration.declaration_sha256 || policy.expected_authorization_revision>=q.authorization_revision
            || owned.grants.iter().flat_map(|role| &role.grants).any(|grant|grant.column.as_deref().is_some_and(|v|v!="*")
                && [&grant.catalog,&grant.schema,&grant.table].into_iter().zip([&q.table.catalog,&q.table.schema,&q.table.table])
                  .all(|(scope,name)|scope.as_ref().is_none_or(|v|v=="*"||v==name))) {return Ok(None);}
        let Some(admitted)=selected.admission(query.as_bytes())? else{return Ok(None);};
        if admitted.owner.tenant!=q.table.tenant || admitted.owner.principal!=q.principal || admitted.expires_at<=now
            || !matches!(admitted.origin,meta_protocol::source::query::QueryOrigin::Session{..}|meta_protocol::source::query::QueryOrigin::Ordinary)
            || selected.subject(query.as_bytes())?.is_some() {return Ok(None);}
        let Some((issuer,original))=journal::accepted_foreground_original(&mut selected,query,&admitted)? else{return Ok(None);};
        if original!=*acceptance || issuer.coordinator_certificate_sha256!=transport.certificate_sha256
            || issuer.coordinator_enrollment_revision!=transport.enrollment_revision || issuer.owner_id!=q.coordinator
            || issuer.owner_incarnation!=q.incarnation {return Ok(None);}
        let Some(lease)=selected.ddl_owner(&issuer,target,now)? else{return Ok(None);};
        if lease.anchor.query_tenant.as_deref()!=Some(&q.table.tenant) || lease.anchor.coordinator_work.is_some()
            || !journal::permits_ddl_statement(&mut selected,&issuer,original,&admitted,now,provider)? {return Ok(None);}
        let selected_head=if head.ordinary.is_some() {
            let Some(v)=version::committed_data(&mut selected,&head,*version)? else{return Ok(None);};
            if v.schema_sha256!=declaration.schema_sha256 || v.source!=*s {return Ok(None);}
            v
        }else if head.accepted.is_some() && head.version==*version && positive_blob::select(&mut selected,&head,now)?.is_some(){head}
        else{return Ok(None);};
        if selected.exhausted {return Ok(None);}
        let (fingerprint,native_manifest)=match (&selected_head.ordinary,&selected_head.accepted){
            (Some(v),None)=>(v.fingerprint,v.manifest.content_sha256),
            (None,Some(v))=>(v.membership_id,v.manifest.content_sha256),_=>return Ok(None),
        };
        // A digest identifies the selected original, but unlike a URI/version/receipt grants no raw file access.
        let mut evidence=b"PLP1".to_vec();
        let sealed=policy.canonical().map_err(err)?;
        evidence.extend(u16::try_from(sealed.len()).map_err(err)?.to_be_bytes());evidence.extend(sealed);
        evidence.extend(fingerprint);evidence.extend(native_manifest);
        return Ok(Some(Observation{ name_revision: None, sql_release:None, blob_audit:None, custody_counts: None, scalar:None,quality:None, protected_policy:Some(evidence),positive_blob:None,data:Vec::new(),head:selected_head,
            declaration,valid_through:valid_through.min(admitted.expires_at).min(lease.member_expires_at).min(lease.anchor.anchor.expires_at)}));
    }
    if q.protected.is_some() || restricted.is_some() {return Ok(None);}
    if let Some(a)=q.append.as_deref() {
        if q.by_name() || q.protected.is_some() || q.original.is_some() || q.dataset.is_some() || q.maintenance.is_some() ||
             acl.require_insert(&q.principal,&q.table).is_err()
             || !selected.permits_blob_preparation(&head, &a.execution, a.fingerprint, target, now, provider)?
        {
            return Ok(None);
        }
        return append::read(&mut selected,q,a,head,declaration,valid_through,now,transport,target);
    }
    if let Some((held,r))=q.dataset.as_ref().and_then(|h|h.blob_read.as_deref().map(|r|(h,r))) {
        if q.original.is_some() || q.maintenance.is_some() || q.append.is_some() || q.reader.is_some()
            || head.accepted.is_none() || head.ordinary.is_some() { return Ok(None); }
        return dataset_blob::read(&mut selected,q,held,r,head,declaration,valid_through,now);
    }
    let mut positive_blob=None;
    if head.version == 0 {
        if head != declaration.initial() {
            return Ok(None);
        }
    } else if head.accepted.is_some() {
        if q.original.is_some() || q.dataset.is_some() || q.maintenance.is_some() {return Ok(None);}
        let Some(original)=positive_blob::select(&mut selected,&head,now)? else{return Ok(None);};
        positive_blob=Some(original);
    } else if version::committed(&mut selected, &head, head.version)?.is_none() {
        return Ok(None);
    }
    if let Some(held) = &q.dataset {
        return dataset::read(&mut selected, q, held, head, declaration, valid_through, now);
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
         name_revision: lookup.revision, sql_release:None, blob_audit:None, custody_counts: None, scalar:None,quality:None, protected_policy:None,
        positive_blob,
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
