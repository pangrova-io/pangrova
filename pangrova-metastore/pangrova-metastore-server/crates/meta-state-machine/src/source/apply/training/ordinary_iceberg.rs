// SPDX-License-Identifier: Apache-2.0
//! The original ordinary Dataset source is independent of INSERT, generated-column or SQL read grants.
use super::*;
use crate::source::iceberg;
use meta_protocol::managed::{format::{IcebergHead,ManagedFormat},iceberg::{OrdinaryFirstHistory,OrdinaryPositiveHistory}};
use meta_protocol::source::{catalog::{catalog_current_key,CatalogCell},training::ordinary::Receipt};

pub(in crate::source) struct Cut { pub receipt:Receipt, pub head:IcebergHead,
    pub table:meta_protocol::managed::iceberg::ManagedIcebergTable, pub policy:meta_protocol::source::acl::IcebergReadPolicy }

pub(in crate::source) fn selected(s:&mut Selected<'_, '_>,row:&Row,h:&training::Hold,principal:&str)->io::Result<Option<Cut>>{
    let Some(r)=&h.ordinary else{return Ok(None)};
    let names:Vec<_>=h.source.split('.').collect();
    let [name,schema,physical]=names.as_slice() else{return Ok(None)};
    let g=s.generation;
    let Some(CatalogCell::Current(c))=s.catalog(catalog_current_key(g,name).map_err(err)?)? else{return Ok(None)};
    if c.incarnation!=r.incarnation||c.revision!=r.catalog_revision||!iceberg::serving(&c,&row.id.tenant){return Ok(None)}
    let Some(t)=iceberg::identity::resolve(s,&row.id.tenant,name,&r.incarnation,r.catalog_revision,schema,physical,Some(r.table))? else{return Ok(None)};
    if t.head_revision<r.head_revision||t.generated.is_some()||t.ordinary.is_some()||t.format_version!=2
        ||t.column_tags.requires_mask()||crate::source::apply::refresh::reserved(schema,physical){return Ok(None)}
    let Some(owned)=load_acl(s,&row.id.tenant,principal)? else{return Ok(None)};
    let refs=owned.refs();let acl=owned.view(&refs);
    if acl.require_active(principal,&row.id.tenant).is_err()||acl.require_scope_privilege(principal,&row.id.tenant,name,Some(schema),Some(physical),"SELECT").is_err(){return Ok(None)}
    let Some(AclCell::AuthorizationRevision(auth))=s.acl(AclIdentity::AuthorizationRevision)? else{return Ok(None)};
    let Some(policy)=s.table_read_policy(&t,&owned,principal,auth)? else{return Ok(None)};
    if policy.row_filter.is_some()||!policy.members.is_empty()||policy.columns.is_empty()||policy.columns.iter().any(|c|!c.readable||c.mask.is_some()){return Ok(None)}
    let Some(SourceCell::OrdinaryIcebergFirstHistory(first))=s.source(OrdinaryFirstHistory::table_key(g,&t).map_err(err)?)? else{return Ok(None)};
    let Some(seed)=&first.empty.ordinary else{return Ok(None)};
    let Some(SourceCell::IcebergHead(current))=s.source(published::source_head_identity_key(
        g,&t.table_identity(),&r.incarnation).map_err(err)?)? else{return Ok(None)};
    let Some(current_native)=current.accepted.as_ref() else{return Ok(None)};
    let current_snapshot=meta_protocol::managed::iceberg::IcebergSnapshot{head_revision:t.head_revision,
        head_sha256:current.commitment().map_err(err)?,snapshot_id:current_native.snapshot_id};
    if current_snapshot.require_head(&t,&current).is_err() || current.metadata!=policy.metadata
        || policy.snapshot_id!=current_native.snapshot_id || current.identity.table_uuid!=r.table {return Ok(None)}
    for index in meta_protocol::managed::format::NativeNameIndex::for_head(&current.identity,ManagedFormat::Iceberg).map_err(err)?{
        if s.source(published::native_name_index_key(g,&index).map_err(err)?)?!=Some(SourceCell::NativeNameIndex(index)){return Ok(None)}
    }
    if first.empty.table_identity()!=t.table_identity()||first.empty.table_uuid!=t.table_uuid
       ||first.empty.location!=t.location||first.empty.catalog_revision!=t.catalog_revision||first.empty.catalog_incarnation!=t.catalog_incarnation
       ||seed.fields.len()!=policy.columns.len()||policy.columns.iter().any(|c|seed.fields.get(&c.field_id)!=Some(&c.name)){return Ok(None)}
    let later=if r.head_revision==2{None}else{
        let Some(SourceCell::OrdinaryIcebergPositiveHistory(v))=s.source(OrdinaryPositiveHistory::table_key(g,&t,r.head_revision).map_err(err)?)? else{return Ok(None)};
        Some(v)
    };
    let (slot,at)=later.as_ref().map_or((&first.next_slot,first.accepted_at),|v|(&v.slot,v.accepted_at));
    let Some((sr,SourceCell::OrdinaryIcebergAppendSlot(sealed)))=s.table_cell::<SourceCell>(slot.key(g).map_err(err)?)? else{return Ok(None)};
    let Some((jr,SourceCell::ManagedFormatJournal(j)))=s.table_cell::<SourceCell>(
        published::original_journal_key(g,&slot.owner.write.owner.execution_id).map_err(err)?)? else{return Ok(None)};
    if sr!=sealed.last().index||jr!=at.index||!at.at_or_before(s.applied)
       ||s.source(slot.claim_key(g).map_err(err)?)?!=Some(SourceCell::OrdinaryIcebergAppendClaim(Box::new(slot.clone()))){return Ok(None)}
    let head=match later.as_ref(){Some(v)=>v.project(&j,&sealed),None=>first.project(&j,&sealed)}.map_err(err)?;
    let Some(a)=&head.accepted else{return Ok(None)};
    if head.head_revision!=r.head_revision||head.commitment().map_err(err)?!=r.head||head.metadata.content_sha256!=r.metadata
       ||a.snapshot_id!=r.snapshot||a.sequence_number.checked_add(1)!=Some(r.head_revision)||head.identity.table!=t.table_identity()
       ||head.identity.table_uuid!=r.table||head.identity.table_root!=t.location||head.identity.deployment_revision!=c.revision
       ||head.identity.deployment_incarnation!=c.incarnation||j.write.fingerprint!=a.fingerprint{return Ok(None)}
    let Some((ar,SourceCell::IcebergMembershipArchive(archive)))=s.table_cell::<SourceCell>(
        published::iceberg_membership_archive_key(g,&j.write).map_err(err)?)? else{return Ok(None)};
    if ar!=archive.current_applied().index||!archive.current_applied().at_or_before(at)
       ||archive.require_journal(&j).is_err()||archive.slot.require_verified(&j.write).is_err()||s.exhausted{return Ok(None)}
    let membership=a.membership.commitment(&head.identity,ManagedFormat::Iceberg,a.fingerprint).map_err(err)?;
    let receipt=Receipt{dataset:row.id.clone(),source:h.source.clone(),original:(**r).clone(),identity:h.identity,
        accepted_revision:at.index,execution:j.write.owner.execution_id.clone(),commit:a.fingerprint,membership,journal:j.commitment().map_err(err)?};
    Ok(Some(Cut{receipt,head,table:t,policy}))
}

pub(in crate::source) fn held(s:&mut Selected<'_, '_>,r:&Receipt)->io::Result<bool>{
    for reverse in [false,true]{
        let Some((at,SourceCell::TrainingDataset(c)))=s.table_cell::<SourceCell>(r.key(s.generation,reverse).map_err(err)?)? else{return Ok(false)};
        if at<=r.accepted_revision || !matches!((reverse,*c),
            (false,Cell::OrdinaryIceberg(v)) | (true,Cell::OrdinaryIcebergHold(v)) if v.as_ref()==r) {
            return Ok(false)
        }
    }
    Ok(!s.exhausted)
}

pub(super) fn install(s:&mut Selected<'_, '_>,changes:&mut Vec<Change>,r:Receipt,revision:u64)->Result<(),PlanError>{
    if revision<=r.accepted_revision{return Err(PlanError::Denied)}
    for c in [Cell::OrdinaryIceberg(Box::new(r.clone())),Cell::OrdinaryIcebergHold(Box::new(r))]{
        changes.extend(s.plan_row(None,Some(&Reservation(c)),revision)?.ok_or(PlanError::Denied)?)
    }
    Ok(())
}

pub(super) fn release(s:&mut Selected<'_, '_>,changes:&mut Vec<Change>,row:&Row,revision:u64)->Result<(),PlanError>{
    // Irreversible release is tied to the existing Dataset owner and its completed native drain, not to a clock.
    if row.control.stage!=5 || row.control.reads.iter().any(|l|l.status!=3){return Err(PlanError::Denied)}
    for h in row.holds.iter().filter(|h|h.ordinary.is_some()){
        let k=Receipt::forward(s.generation,&row.id,&h.source).map_err(err)?;
        let Some(SourceCell::TrainingDataset(c))=s.source(k)? else{return Err(PlanError::Denied)};
        let Cell::OrdinaryIceberg(r)=*c else{return Err(PlanError::Denied)};
        if r.dataset!=row.id||r.source!=h.source||r.identity!=h.identity||h.ordinary.as_deref()!=Some(&r.original)
            ||!held(s,&r)?{return Err(PlanError::Denied)}
        changes.extend(s.plan_row(Some(&Reservation(Cell::OrdinaryIcebergHold(r))),None,revision)?.ok_or(PlanError::Denied)?);
    }
    Ok(())
}

use meta_protocol::managed::iceberg::{IcebergInput,IcebergInputProvenance,IcebergInputRequest,IcebergSnapshot};
use meta_protocol::source::training::ordinary::{self,Read};
use crate::source::read::IcebergInputContext;
/// Physical roster of the original historical snapshot strictly for the currently preparing/active authenticated Dataset read.
pub(in crate::source) fn dataset_input(s:&mut Selected<'_, '_>,scope:&Read,q:&IcebergInputRequest,
        ctx:&IcebergInputContext<'_>,through:InstantValue)->io::Result<Option<IcebergInput>>{
    read_for_owner(s, scope,q,ctx.transport.certificate_sha256,ctx.transport.enrollment_revision,
            ctx.source_route,ctx.now,ctx.provider,through)
}

// Certificate and enrollment below are from the verified Coordinator channel or from the independently
// verified original signed Worker task. They are not fields copied from an arbitrary scan request.
fn read_for_owner(s:&mut Selected<'_, '_>,scope:&Read,q:&IcebergInputRequest,cert:[u8;32],enrollment:u64,
        route:&meta_protocol::command::MetaScopeRoute,now:InstantValue,
        provider:&rustls::crypto::CryptoProvider,through:InstantValue)->io::Result<Option<IcebergInput>> {
    if scope.validate().is_err() || scope.dataset.tenant!=q.tenant{return Ok(None)}
    let Some((_,row))=lookup(s,&scope.dataset)? else{return Ok(None)};
    if row.control.stage!=1 || row.principal!=q.principal || row.intent.is_empty() || row.expires<=now
       || row.holds.len()!=1 || row.holds.iter().any(|h|h.phase!=3){return Ok(None)}
    let [h]=row.holds.as_slice() else{return Ok(None)};
    if h.source!=format!("{}.{}.{}",q.catalog,q.schema,q.table)||h.identity!=scope.hold{return Ok(None)}
    let leases:Vec<_>=row.control.reads.iter().filter(|l|l.id==scope.execution&&l.identity==scope.lease).collect();
    let [lease]=leases.as_slice() else{return Ok(None)};
    let Some(projection)=ordinary::admission::exact_columns(&row,lease,scope,q.authorization_revision) else{return Ok(None)};
    if projection.verify_inline_edges {
        let Some(release)=row.control.publication.as_ref() else{return Ok(None)};
        if !(1..=2).contains(&release.inputs.len()){return Ok(None)}
        for edge in &release.inputs {
            let Some((_,original))=lookup(s,&edge.key)? else{return Ok(None)};
            let Some(source)=original.control.publication.as_ref() else{return Ok(None)};
            if original.id==row.id||original.id.tenant!=row.id.tenant||original.expires<=now
                || source.release!=edge.release||!ordinary::admission::inline_original(&original){return Ok(None)}
        }
    }
    let columns=projection.columns;
    if !super::read_authorized(s,&row,lease,now)? {return Ok(None)}
    let owner=published::DdlExecutionOwner{execution_id:scope.execution.clone(),owner_id:lease.owner.clone(),
        owner_incarnation:lease.incarnation.clone(),fence:i64::try_from(lease.fence).map_err(err)?,
        coordinator_certificate_sha256:cert,coordinator_enrollment_revision:enrollment};
    let Some(anchor)=s.ddl_owner(&owner,route,now)? else{return Ok(None)};
    let Some((_,admission,frozen))=crate::source::read::live_freeze(s,route,scope.execution.as_bytes(),now)? else{return Ok(None)};
    if !matches!(admission.origin,meta_protocol::source::query::QueryOrigin::Ordinary)||admission.owner.tenant!=q.tenant
        ||admission.owner.principal!=q.principal||admission.raw_request_fingerprint!=scope.request().map_err(err)?
        ||anchor.anchor.query_tenant.as_deref()!=Some(q.tenant.as_str())
        ||crate::source::publication::require_freeze_outcome(&admission,&frozen).is_err()
        ||!journal::permits_ddl_statement(s,&owner,scope.acceptance,&admission,now,provider)? {return Ok(None)}
    let Some(cut)=selected(s,&row,h,&q.principal)? else{return Ok(None)};
    let held_source=&cut.receipt.original;
    if !held(s,&cut.receipt)?|| q.authorization_revision!=cut.policy.authorization_revision
        ||q.table_uuid!=Some(held_source.table)||q.catalog_incarnation!=held_source.incarnation||q.catalog_revision!=held_source.catalog_revision
        || q.snapshot.as_ref()!=Some(&IcebergSnapshot{head_revision:held_source.head_revision,snapshot_id:held_source.snapshot,head_sha256:held_source.head}){return Ok(None)}
    // This full-source Native projection is intentionally narrower than generic Dataset SQL. No unused columns are granted.
    if columns.len()!=cut.policy.columns.len()||!columns.iter().zip(&cut.policy.columns).all(|(a,b)|a==&b.name){return Ok(None)}
    let valid=through.min(row.expires).min(lease.expires).min(anchor.member_expires_at).min(anchor.anchor.anchor.expires_at).min(admission.expires_at);
    if valid<=now||s.exhausted{return Ok(None)}
    let head=&cut.head;
    let mut table=cut.table;
    let mut policy=cut.policy;
    table.head_revision=held_source.head_revision;
    table.metadata_location=head.identity.object_uri(&head.metadata,meta_protocol::managed::format::MAX_NATIVE_METADATA_BYTES).map_err(err)?;
    table.previous_metadata_location=head.previous_metadata.as_ref().map(|r|head.identity.object_uri(r,meta_protocol::managed::format::MAX_NATIVE_METADATA_BYTES)).transpose().map_err(err)?;
    policy.head_revision=held_source.head_revision;policy.metadata=head.metadata.clone();policy.metadata_location=table.metadata_location.clone();policy.snapshot_id=held_source.snapshot;
    let snapshot=IcebergSnapshot{head_revision:held_source.head_revision,snapshot_id:held_source.snapshot,head_sha256:held_source.head};
    snapshot.require_head(&table,head).map_err(err)?;
    let provenance=IcebergInputProvenance::selected_native(head,true).map_err(err)?;
    Ok(Some(IcebergInput{table,snapshot,policy,provenance,valid_through:valid}))
}

/// The actual Worker read returns only a grant expiry, never the Dataset document or archive.
pub(in crate::source) fn worker(s:&mut Selected<'_, '_>, t:&ordinary::scan::Task, owner:&published::DdlExecutionOwner,
    admitted:&meta_protocol::source::query::OriginalQueryAdmission, principal:&str,acceptance:[u8;32], inventory:&[u8],
    route:&meta_protocol::command::MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider)->io::Result<Option<InstantValue>> {
    let scope=t.scope(&owner.execution_id,acceptance);
    if t.canonical().is_err() || meta_common::digest::sha256(inventory)!=t.inventory ||
        scope.request().map_err(err)?!=admitted.raw_request_fingerprint || scope.dataset.tenant!=admitted.owner.tenant
        || principal!=admitted.owner.principal {return Ok(None)}
    let Some((_,row))=lookup(s,&scope.dataset)? else{return Ok(None)};
    let [h]=row.holds.as_slice() else{return Ok(None)};let Some(original)=h.ordinary.as_ref() else{return Ok(None)};
    if h.identity!=scope.hold || original.table!=t.table || original.snapshot!=t.version || original.head_revision!=t.head_revision
        || original.head!=t.head || original.metadata!=t.metadata ||
        !ordinary::admission::original_plan(&row,t.original_plan){return Ok(None)}
    let names:Vec<_>=h.source.split('.').collect();let [catalog,schema,table]=names.as_slice() else{return Ok(None)};
    let Some(AclCell::AuthorizationRevision(rev))=s.acl(AclIdentity::AuthorizationRevision)? else{return Ok(None)};
    let q=IcebergInputRequest{tenant:row.id.tenant.clone(),principal:principal.to_owned(),authorization_revision:rev,catalog:catalog.to_string(),
        schema:schema.to_string(),table:table.to_string(),catalog_incarnation:original.incarnation.clone(),catalog_revision:original.catalog_revision,
        table_uuid:Some(t.table),snapshot:Some(IcebergSnapshot{head_revision:t.head_revision,snapshot_id:t.version,head_sha256:t.head}),
        purpose:meta_protocol::managed::iceberg::IcebergReadPurpose::DatasetSnapshot(Box::new(scope.clone()))};
    let Some(i)=read_for_owner(s,&scope,&q,owner.coordinator_certificate_sha256,owner.coordinator_enrollment_revision,
        route,now,provider,admitted.expires_at)? else{return Ok(None)};
    let IcebergInputProvenance::NativeMembershipEvidence{digest,namespace,..}=&i.provenance else{return Ok(None)};
    let Some(policy)=crate::source::apply::native_origin::current_for_table(s,route,now,provider,&i.table)? else{return Ok(None)};
    if *digest!=t.membership || !crate::source::apply::native_origin::historical::matches(s, &policy, namespace)?
        || s.exhausted {return Ok(None)}
    Ok(Some(i.valid_through))
}

/// An original ordinary snapshot may not retire simply because the controlling SQL has finished.
pub(super) fn original_scan_drained(s:&mut Selected<'_, '_>,row:&Row,lease:&training::Lease)->io::Result<bool>{
    use meta_protocol::task::window::{TaskWindowAttemptState as A,TaskWindowDrainState,TaskWindowIdentity,TaskWindowSinkContract,TaskWindowState as W};
    if !row.holds.iter().any(|h|h.ordinary.is_some()) {return Ok(true)}
    let id=TaskWindowIdentity{execution_id:lease.id.clone(),window_id:ordinary::scan::WINDOW.to_vec(),attempt_number:1};
    let Some(snapshot)=crate::task::window::read_window(s.view,s.generation,&id,s.previous,4,64*1024)? else{
        // An execution that never used this read surface can have its own typed drain.
        // Never infer DSR1 retirement from absence of a one-file window once the public read was accepted.
        let Some(raw)=ordinary::admission::manifest_from_lease(row,lease) else{return Ok(false)};
        let Some(accepted)=s.admission(lease.id.as_bytes())? else{return Ok(false)};
        if accepted.owner.principal!=lease.principal || accepted.owner.tenant!=row.id.tenant{return Ok(false)}
        return Ok(accepted.raw_request_fingerprint!=ordinary::request_fingerprint(&row.id,raw).map_err(err)? && !s.exhausted);
    };
    let root=&snapshot.root;let fence=&root.owner_fence;
    if fence.execution_id!=lease.id||fence.owner_id!=lease.owner||fence.owner_incarnation!=lease.incarnation
        ||i64::try_from(lease.fence).ok()!=Some(fence.fencing_token)||!root.released||root.credits_used!=0||root.roster.expected_slots!=1{return Ok(false)}
    if snapshot.slots.is_empty(){return Ok(root.slots_reserved==0&&root.state==W::Cancelled)}
    let [slot]=snapshot.slots.as_slice() else{return Ok(false)};let [a]=slot.attempts.as_slice() else{return Ok(false)};
    Ok(slot.slot_index==0 && slot.sink==TaskWindowSinkContract::PureIdempotent && a.attempt_number==1 && a.credit_released &&
        root.slots_reserved==1 && matches!((root.state,a.state),(W::Complete,A::Completed)|(W::Cancelled,A::Cancelled)) &&
        a.terminal.as_ref().is_some_and(|v|v.drain_state==TaskWindowDrainState::Drained))
}
