// SPDX-License-Identifier: Apache-2.0
//! A raw ordinary Lance input may be dispatched only by its own retained Training Dataset export.
use super::*;
use meta_protocol::source::{acl::TableIdentity, generation::{Access,Submission}, lance::DatasetOriginal, training::{Cell,Selection}};

pub(in crate::source) fn grant(s:&mut Selected<'_, '_>,input:&Submission,read:&Access,
    catalog:&meta_protocol::source::catalog::CatalogDescriptor,revision:u64,now:InstantValue)
    ->io::Result<Option<[u8;32]>> {
    if input.execution_kind!="EXPORT" || input.artifact_type!="TABULAR_EXPORT"
        || !input.artifact.starts_with("training-dataset/") || read.privilege!="SELECT" || catalog.provider!="lance"
    { return Ok(None); }
    let table=TableIdentity{tenant:input.tenant.clone(),catalog:read.catalog.clone(),schema:read.schema.clone(),table:read.table.clone()};
    let owner=Selection::Job(input.tenant.clone(),input.job.clone()).key(s.generation).map_err(err)?;
    let Some((at,SourceCell::TrainingDataset(idx)))=s.table_cell::<SourceCell>(owner.clone())? else{return Ok(None)};
    let Cell::Job(key,job)=idx.as_ref() else{return Ok(None)};
    let Some((version,row))=super::super::training::lookup(s,key)? else{return Ok(None)};
    if version!=at || !row.revision_indexes().contains(&idx) || row.id!=*key || key.tenant!=input.tenant || *job!=input.job
        || row.control.job!=input.job || row.control.stage!=2 || row.expires<=now || row.principal!=input.principal
        || !super::super::training::generated::reader_authorized(s,&row,now)?
        || !read::semantic::visible_catalog(s,&table.tenant,&table.catalog)?
    {return Ok(None);}
    let name=format!("{}.{}.{}",read.catalog,read.schema,read.table);
    let Some(hold)=row.holds.iter().find(|h| h.source==name && h.phase==3) else{return Ok(None)};
    let Some(physical)=&hold.lance else{return Ok(None)};
    let Some(SourceCell::Head(head))=s.source(published::source_head_identity_key(s.generation,&table,&catalog.incarnation).map_err(err)?)? else{return Ok(None)};
    let source=&head.source;
    if source.table!=table || source.table_id!=physical.physical_id || source.deployment_revision!=catalog.revision
        || source.deployment_incarnation!=catalog.incarnation || catalog.require_lance_source(&table,&catalog.incarnation,catalog.revision,&source.dataset_uri).is_err()
    {return Ok(None);}
    let table_uuid=source.table_uuid().map_err(err)?;
    let Some(SourceCell::LanceDeclaration(doc))=s.source(lance::declaration_key(s.generation,table_uuid).map_err(err)?)? else{return Ok(None)};
    let Slot::Document(decl)=*doc else{return Ok(None)};
    let reverse=Slot::Physical(source.clone());
    if decl.source!=*source || decl.schema_sha256!=head.schema_sha256
        || s.source(reverse.key(s.generation).map_err(err)?)?!=Some(SourceCell::LanceDeclaration(Box::new(reverse)))
    {return Ok(None);}
    let held=DatasetOriginal{key:key.clone(),owner:physical.owner.clone(),hold:hold.identity,version:physical.snapshot,
        membership:physical.membership,manifest:physical.manifest,include_members:true,blob_read:None};
    let Some(original)=super::dataset::exact(s,&table,table_uuid,&input.principal,revision,&row,&held,head,decl,row.expires,now,super::dataset::Projection::ExportMembers)?
        else{return Ok(None)};
    // Exact SDK object records (including a legitimate zero-object snapshot) were read and checked above.
    // Hash only canonical bounded identities; never insert object data or a current replacement into the lease.
    let mut body=b"PANGROVA-DATASET-LANCE-EXPORT-GRANT-V1\0".to_vec();
    body.extend(meta_common::digest::sha256(&owner));body.extend(meta_common::digest::sha256(&row.intent));
    body.extend(table_uuid);body.extend(catalog.revision.to_be_bytes());body.extend(revision.to_be_bytes());
    body.extend(hold.identity);body.extend(physical.membership);body.extend(physical.manifest);body.extend(original.head.schema_sha256);
    body.extend(original.head.version.to_be_bytes()); body.extend(meta_common::digest::sha256(&input.canonical().map_err(err)?));
    Ok((!s.exhausted).then(||meta_common::digest::sha256(&body)))
}
