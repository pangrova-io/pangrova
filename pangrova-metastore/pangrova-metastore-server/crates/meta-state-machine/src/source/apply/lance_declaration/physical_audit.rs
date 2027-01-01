// SPDX-License-Identifier: Apache-2.0
//! One bounded Raft cut over the accepted chain, independent verified slots and live reader pairs.
//! An incomplete history or an exhausted scan is unavailable, never a count of zero.
use super::*;
use meta_protocol::source::{lance::reader,stage::inventory::{self,MemberRole}};

pub(super) fn select(s:&mut Selected<'_, '_>, head:&published::SourceHead, declaration:&Declaration,
    request:&lance::BlobAuditRequest, principal:&str, target:&MetaScopeRoute, now:InstantValue) -> io::Result<Option<lance::BlobVersionAudit>> {
    let (expected,fingerprint)=(request.version,request.fingerprint);
    let mut release=None;
    if !(1..=64).contains(&expected) || expected!=head.version || head.source!=declaration.source
        || !head.accepted.as_ref().is_some_and(|v|v.membership_id==fingerprint) {return Ok(None);}
    let g=s.generation;
    let id=head.source.table_uuid().map_err(err)?;
    let mut versions=Vec::new();
    let (mut parent, mut pack, mut retained)=(None,None,0u64);
    for version in 1..=expected {
        let Some(h)=super::super::lance_blob_reader::accepted(s,head,version)? else {return Ok(None);};
        let Some(owner)=positive_blob::original_membership(s,&h,now)? else {return Ok(None);};
        let Some(root)=h.accepted.as_ref() else {return Ok(None);};
        let fp=root.membership_id;
        if h.source!=head.source || h.version!=version || owner.origin.parent_fingerprint!=parent
            || root.parent_pack_sha256!=pack {return Ok(None);}
        let Some(SourceCell::Stage(stage))=s.source(published::original_stage_key(g,&fp).map_err(err)?)? else {return Ok(None);};
        let Some(SourceCell::ObservedStage(seal))=s.source(published::original_stage_seal_key(g,&fp).map_err(err)?)? else {return Ok(None);};
        let (Some(initial),Some(terminal),Some(retired),Some(observer))=
            (&stage.initial,&stage.terminal,&stage.retirement,&stage.observer) else {return Ok(None);};
        if stage.phase()!=6 || stage.fingerprint!=fp || stage.observed_seal_sha256!=Some(seal.commitment().map_err(err)?)
            || seal.allocation_sha256!=stage.issue.allocation_sha256 || seal.original_stage_request_sha256!=stage.issue.request_sha256
            || seal.original_verified_retirement_sha256!=retired.response_sha256 || retired.stage_request_sha256!=stage.issue.request_sha256
            || seal.delta_rows!=initial.delta_rows || seal.delta_data_objects!=initial.data_objects || seal.delta_data_bytes!=initial.data_bytes
            || retired.producer!=stage.issue.producer || retired.producer.fence.identity.worker_id!=seal.producer_worker_id
            || observer.observer.fence.identity.worker_id!=seal.observer_worker_id || seal.candidate!=*root
            || terminal.original_initial_sha256!=initial.original_response_sha256 || usize::from(initial.count)>meta_protocol::source::stage::MAX_PREFIX
        {return Ok(None);}
        let mut slots=Vec::new();
        for ordinal in 0..initial.count {
            let Some(SourceCell::StageSlot(slot))=s.source(published::original_stage_slot_key(g,&fp,ordinal).map_err(err)?)?
                else {return Ok(None);};
            slots.push(slot);
        }
        if inventory::verified_original_prefix(&h.source,fp,initial,&slots).ok()!=Some(terminal.verified_prefix_sha256) {return Ok(None);}
        let media=slots.iter().filter(|slot|slot.member.role==MemberRole::Media).count() as u64;
        let mut valid=true;
        let complete=s.table_range::<SourceCell>(&reader::version_prefix(g,id,version).map_err(err)?,128,|s,page|{
            for (at,cell) in page.rows {
                let SourceCell::LanceBlobReader(cell)=cell else {valid=false;continue;};
                let reader::Cell::Version(pin)=*cell else {valid=false;continue;};
                let i=&pin.intent;
                if i.uuid!=id || i.table!=h.source.table || i.incarnation!=h.source.deployment_incarnation
                    || i.catalog_revision!=h.source.deployment_revision || i.version!=version || !matches!(i.purpose,1|2)
                    || pin.fingerprint!=fp || pin.root!=owner.origin.root || pin.manifest!=root.manifest.content_sha256
                    || pin.declaration!=declaration.declaration_sha256 || pin.schema!=declaration.schema_sha256
                    || pin.accepted_at!=owner.origin.accepted_revision || i.field!=root.blob_field_id {valid=false;continue;}
                let retained_media=i.purpose==2;
                let forward=SourceCell::LanceBlobReader(Box::new(reader::Cell::Owner(pin)));
                if s.table_cell::<SourceCell>(forward.key(g).map_err(err)?)?!=Some((at,forward)){valid=false;continue;}
                retained+=u64::from(retained_media);
            }
            Ok(())
        })?;
        if !valid || !complete || s.exhausted {return Ok(None);}
        if let Some(required)=request.release.as_ref().filter(|r|r.parent.checked_add(1)==Some(version)) {
            if owner.execution!=required.execution {return Ok(None);}
            let Some(parent_head)=super::super::lance_blob_reader::accepted(s,head,required.parent)? else {return Ok(None);};
            let Some(parent_origin)=positive_blob::original_membership(s,&parent_head,now)? else {return Ok(None);};
            if Some(parent_origin.origin.fingerprint)!=parent || parent_origin.origin.accepted_revision>=owner.origin.accepted_revision {
                return Ok(None);
            }
            release=super::released_input::verify(s,&parent_head,&parent_origin.origin,declaration,required,
                owner.origin.accepted_revision,principal,target,now)?;
            if release.is_none(){return Ok(None);}
        }
        parent=Some(fp);pack=Some(root.extent_pack.content_sha256);
        versions.push((version,root.rows,media));
    }
    if release.is_some()!=request.release.is_some() || s.exhausted {return Ok(None);}
    Ok(Some(lance::BlobVersionAudit{head:expected,retained_pins:retained,versions,release}))
}
