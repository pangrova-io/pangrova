// SPDX-License-Identifier: Apache-2.0
//! Recovery keeps an original count/sample's exact version and owner edges.
use super::*;
use meta_protocol::{journal::{acceptance::{query_acceptance_key,QueryJournalRecord},provider::MAX_JOURNAL_EVENT_BYTES},
    source::{ordinary,lance::{self,Slot,quality_read::{Cell,Original}}},state::{authoritative_anchor_key,AnchorState}};

impl SourceSnapshotContext<'_, '_>{
    pub(super) fn check_lance_quality_reader(&mut self,at:u64,cell:&Cell)->io::Result<()>{
        let (p,peer)=match cell{Cell::Owner(p)=>(p,Cell::Version(p.clone())),Cell::Version(p)=>(p,Cell::Owner(p.clone()))};
        let i=&p.intent;let src=&i.source;let g=self.generation;
        let reverse=SourceCell::LanceQualityReader(Box::new(peer));
        let linked=self.optional_record(reverse.key(g).map_err(err)?)?.ok_or_else(||err("missing Lance quality reverse hold"))?;
        if linked.revision!=at || !matches!(linked.value,SourceRelativeValue::Source(other) if other==reverse){
            return Err(err("Lance quality owner/reverse mismatch"));
        }
        self.catalog_revision(src)?;
        let id=src.table_uuid().map_err(err)?;
        let SourceCell::LanceDeclaration(d)=self.source(lance::declaration_key(g,id).map_err(err)?)? else{return Err(err("missing Lance quality declaration"));};
        let Slot::Document(decl)=*d else{return Err(err("invalid Lance quality declaration kind"));};
        let head=if let lance::quality_read::Basis::Blob{commitment}=p.original.basis {
            let SourceCell::Reservation(r)=self.source(source::original_reservation_key(g,&p.original.fingerprint).map_err(err)?)?
                else{return Err(err("missing quality Blob reservation"));};
            let Some(origin_row)=self.optional_record(lance::retention::Origin::key_for(g,id,i.version).map_err(err)?)?
                else{return Err(err("missing quality Blob origin"));};
            let SourceRelativeValue::Source(SourceCell::BlobRetentionOrigin(origin))=origin_row.value
                else{return Err(err("wrong quality Blob origin"));};
            let Some(live_row)=self.optional_record(lance::retention::Live::key_for(g,id,i.version).map_err(err)?)?
                else{return Err(err("lost live quality Blob root"));};
            let SourceRelativeValue::Source(SourceCell::BlobRetentionLive(live))=live_row.value
                else{return Err(err("wrong quality Blob live root"));};
            if r.source!=*src || r.state!=source::WriteState::Accepted || r.fingerprint!=p.original.fingerprint
                || origin.table!=id || origin.version!=i.version || origin.root!=commitment
                || origin.accepted_revision!=origin_row.revision || live_row.revision!=origin_row.revision
                || origin_row.revision>=at || !live.matches(&origin,&r).map_err(err)? {
                return Err(err("quality Blob owner or accepted closure changed"));
            }
            source::SourceHead{source:src.clone(),version:i.version,head_revision:i.version.checked_add(1).ok_or_else(||err("invalid Blob version"))?,
                rows:r.candidate.rows,schema_sha256:decl.schema_sha256,accepted:Some(r.candidate),ordinary:None}
        }else{
        let SourceCell::LanceVersion(v)=self.source(ordinary::version_key(g,id,i.version).map_err(err)?)? else{return Err(err("missing Lance quality version"));};
        let SourceCell::LancePublication(row)=self.source(ordinary::publication_key(g,&v.execution).map_err(err)?)? else{return Err(err("missing original Lance quality publication"));};
        if row.source!=*src || ordinary::Version::accepted(&row).map_err(err)?!=v || v.version!=i.version{
            return Err(err("Lance quality publication crosses table or version"));
        }
        source::SourceHead{source:src.clone(),version:v.version,head_revision:v.version.checked_add(1).ok_or_else(||err("invalid Lance quality version"))?,
            rows:row.original.rows,schema_sha256:decl.schema_sha256,accepted:None,ordinary:Some(Box::new(row.root().map_err(err)?))}
        };
        if Original::selected(i,&decl,&head).map_err(err)?!=p.original{return Err(err("Lance quality original physical root changed"));}
        let owner=&i.parent;
        let (ar,live)=AnchorState::decode(&self.raw(&authoritative_anchor_key(g,&owner.execution_id).map_err(err)?)?).map_err(err)?;
        if ar>self.applied || live.retired || live.query_tenant.as_deref()!=Some(i.actor.tenant.as_str())
            || live.anchor.execution_id!=owner.execution_id || live.anchor.owner_id!=owner.owner_id
            || live.anchor.owner_incarnation!=owner.owner_incarnation || live.anchor.fencing_token!=owner.fence{
            return Err(err("Lance quality hold belongs to a replaced or retired parent"));
        }
        let (_,journal)=QueryJournalRecord::decode(&self.raw(&query_acceptance_key(g,&owner.execution_id).map_err(err)?)?,MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
        journal.require_at(self.applied_log).map_err(err)?;
        let orig=journal.accepted().ok_or_else(||err("Lance quality needs original parent SQL"))?;
        if orig.original_owner!=*owner || orig.subject.tenant!=i.actor.tenant || orig.accepted.acceptance_sha256!=i.acceptance
            || i.write_commit_fingerprint.is_none() && orig.subject.principal!=i.actor.principal{
            return Err(err("Lance quality hold has a different parent acceptance"));
        }
        Ok(())
    }
}
