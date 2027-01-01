// SPDX-License-Identifier: Apache-2.0
//! Resolve a particular, still-owned original SDK revision; never search another name or current provider key.
use super::*;
use crate::source::OwnedAcl;
use meta_protocol::managed::{
    format::{ManagedFormat,NativeNameIndex,MAX_NATIVE_METADATA_BYTES},
    iceberg::{IcebergSnapshot,OrdinaryFirstHistory,OrdinaryPositiveHistory,RetainedOriginal,RetainedNativeOriginal,RetainedOriginalQuery},
};
use meta_protocol::source::publication;
use sha2::{Digest,Sha256};

pub(super) fn read(
    s:&mut Selected<'_,'_>, acl:&OwnedAcl, principal:&str, catalog:&CatalogDescriptor,
    current:ManagedIcebergTable,q:&RetainedOriginalQuery,route:&MetaScopeRoute,now:InstantValue,
    crypto:&rustls::crypto::CryptoProvider,
)->io::Result<Option<RetainedOriginal>>{
    if q.validate().is_err() || current.table_uuid!=q.table_uuid || current.catalog_revision!=q.catalog_revision
        || current.head_revision<q.head_revision || current.generated.is_some() || current.column_tags.requires_mask()
        || s.acl(AclIdentity::AuthorizationRevision)?!=Some(AclCell::AuthorizationRevision(q.authorization_revision)) {
        return Ok(None);
    }
    // Recheck permission even when the historical bytes have not changed. The CREATE original has no data.
    if current.head_revision==1 {
        let Some((policy,proof))=s.ordinary_empty_read(&current,acl,principal,q.authorization_revision)? else{return Ok(None)};
        if policy.row_filter.is_some() || policy.columns.is_empty() || policy.columns.iter().any(|v|!v.readable||v.mask.is_some()) {
            return Ok(None);
        }
        return bounded(RetainedOriginal{query:q.clone(),table:current,metadata:policy.metadata,policy:proof,native:None},s);
    }
    let Some(policy)=s.table_read_policy(&current,acl,principal,q.authorization_revision)? else {return Ok(None)};
    if policy.row_filter.is_some() || policy.columns.is_empty() || policy.columns.iter().any(|v|!v.readable||v.mask.is_some()) {
        return Ok(None);
    }
    let g=s.generation;
    let Some(SourceCell::OrdinaryIcebergFirstHistory(first))=s.source(OrdinaryFirstHistory::table_key(g,&current).map_err(err)?)? else {return Ok(None)};
    let Some(initial)=first.empty.ordinary.as_ref() else{return Ok(None)};
    if first.empty.identity()!=current.identity() || first.empty.catalog_revision!=current.catalog_revision
        || initial.fields.len()!=policy.columns.len() || policy.columns.iter().any(|c|initial.fields.get(&c.field_id)!=Some(&c.name)) {
        return Ok(None);
    }
    let policy_hash=Sha256::digest(AclCell::IcebergRead(Box::new(policy)).encode(1).map_err(err)?).into();
    // The first actual successor proves the no-snapshot parent. A positive head must carry its own
    // CAS'ed journal, newly verified metadata slot and independently verified archive envelope.
    let positive=if q.head_revision>2{
        let Some(SourceCell::OrdinaryIcebergPositiveHistory(h))=s.source(OrdinaryPositiveHistory::table_key(g,&current,q.head_revision).map_err(err)?)? else {return Ok(None)};
        Some(h)
    }else{None};
    let(slot,at,base)=match positive.as_ref(){
        Some(h)=>(&h.slot,h.accepted_at,&h.before),None=>(&first.next_slot,first.accepted_at,&first.empty),
    };
    let Some((sr,SourceCell::OrdinaryIcebergAppendSlot(sealed)))=s.table_cell::<SourceCell>(slot.key(g).map_err(err)?)? else{return Ok(None)};
    let Some((jr,SourceCell::ManagedFormatJournal(journal)))=s.table_cell::<SourceCell>(
        publication::original_journal_key(g,&slot.owner.write.owner.execution_id).map_err(err)?)? else{return Ok(None)};
    if sr!=sealed.last().index || jr!=at.index || !at.at_or_before(s.applied)
        || s.source(slot.claim_key(g).map_err(err)?)?!=Some(SourceCell::OrdinaryIcebergAppendClaim(Box::new(slot.clone()))) {
        return Ok(None);
    }
    let candidate=match positive.as_ref(){Some(h)=>h.project(&journal,&sealed),None=>first.project(&journal,&sealed)};
    let Ok(h)=candidate else{return Ok(None)};
    if base.identity()!=current.identity() || h.identity.table!=current.table_identity() || h.identity.table_uuid!=current.table_uuid
        || h.identity.table_root!=current.location || h.identity.require_catalog_projection(ManagedFormat::Iceberg,catalog).is_err(){
        return Ok(None);
    }
    if q.head_revision==1{
        return bounded(RetainedOriginal{query:q.clone(),table:first.empty.clone(),metadata:initial.metadata.clone(),
            policy:policy_hash,native:None},s);
    }
    let Some(a)=&h.accepted else{return Ok(None)};
    let Some((ar,SourceCell::IcebergMembershipArchive(archive)))=s.table_cell::<SourceCell>(
        publication::iceberg_membership_archive_key(g,&journal.write).map_err(err)?)? else{return Ok(None)};
    let Some(installed)=crate::source::apply::native_origin::current_for_table(s,route,now,crypto,&current)? else{return Ok(None)};
    if h.head_revision!=q.head_revision || a.snapshot_id!=q.snapshot as u64
        || a.sequence_number.checked_add(1)!=Some(h.head_revision)
        || !crate::source::apply::native_origin::historical::matches(s, &installed, &a.membership.proof_namespace)?
        || ar!=archive.current_applied().index || !archive.current_applied().at_or_before(at)
        || archive.require_journal(&journal).is_err() || archive.slot.require_verified(&journal.write).is_err() {
        return Ok(None);
    }
    for i in NativeNameIndex::for_head(&h.identity,ManagedFormat::Iceberg).map_err(err)?{
        if s.source(publication::native_name_index_key(g,&i).map_err(err)?)?!=Some(SourceCell::NativeNameIndex(i)){return Ok(None);}
    }
    let actual=ManagedIcebergTable{head_revision:h.head_revision,ordinary:None,metadata_location:h.identity.object_uri(&h.metadata,MAX_NATIVE_METADATA_BYTES).map_err(err)?,
        previous_metadata_location:Some(base.metadata_location.clone()),..base.clone()};
    let snapshot=IcebergSnapshot{head_revision:h.head_revision,snapshot_id:a.snapshot_id,head_sha256:h.commitment().map_err(err)?};
    if snapshot.require_head(&actual,&h).is_err() || q.head_revision==current.head_revision
        && (current.metadata_location!=actual.metadata_location || current.previous_metadata_location!=actual.previous_metadata_location
          || s.source(publication::source_head_identity_key(g,&current.table_identity(),&current.catalog_incarnation).map_err(err)?)?!=Some(SourceCell::IcebergHead(Box::new(h.clone())))) {
        return Ok(None);
    }
    let native=RetainedNativeOriginal{membership:a.membership.commitment(&h.identity,ManagedFormat::Iceberg,a.fingerprint).map_err(err)?,stable:h.identity.stable_identity(ManagedFormat::Iceberg).map_err(err)?,
        fingerprint:a.fingerprint,sequence:a.sequence_number,evidence:a.membership.observation(&h.identity,ManagedFormat::Iceberg,a.fingerprint).map_err(err)?};
    bounded(RetainedOriginal{query:q.clone(),table:actual,metadata:h.metadata,policy:policy_hash,native:Some(native)},s)
}
fn bounded(v:RetainedOriginal,s:&Selected<'_,'_>)->io::Result<Option<RetainedOriginal>>{
    Ok((!s.exhausted && v.validate().is_ok()).then_some(v))
}
