// SPDX-License-Identifier: Apache-2.0
//! The public Dataset cannot borrow an APPEND grant or a SQL read pin, even for the same bytes.
use super::*;
use meta_protocol::source::lance::{DatasetOriginal,dataset_blob};
use crate::source::apply::training;

pub(in crate::source) fn read(s:&mut Selected<'_, '_>,q:&Query,held:&DatasetOriginal,req:&dataset_blob::Read,
    current:published::SourceHead,declaration:Declaration,expires:InstantValue,now:InstantValue)
    ->io::Result<Option<Observation>>
{
    let Some((_,row))=training::lookup(s,&held.key)? else{return Ok(None);};
    if q.by_name() || row.id!=held.key || row.id.tenant!=q.table.tenant || row.control.stage!=1
        || row.expires<=now || row.intent.is_empty() || held.include_members || held.version==0
        || current.source.table_uuid().map_err(err)?!=q.table_uuid || current.source.table_id!=q.physical_id
        || current.source.dataset_uri!=q.dataset_uri || declaration.source!=current.source
        || current.source.generation!=1 || !s.lance_rules_absent(&current.source)?
        || !training::physical_read(s,&row,now)?
    {return Ok(None);}
    let name=format!("{}.{}.{}",q.table.catalog,q.table.schema,q.table.table);
    let mut holds=row.holds.iter().filter(|h|h.source==name && h.identity==held.hold && h.phase==3);
    let Some(source)=holds.next().and_then(|h|h.lance.as_ref()) else{return Ok(None)};
    if holds.next().is_some() || source.physical_id!=q.physical_id || source.snapshot!=held.version
        || source.owner!=held.owner || source.membership!=held.membership || source.manifest!=held.manifest
        || source.schema!=declaration.schema_sha256 {return Ok(None);}
    let mut readers=row.control.reads.iter().filter(|r|r.id==req.lease && r.identity==req.identity);
    let Some(original)=readers.next() else{return Ok(None);};
    if readers.next().is_some() || original.principal!=q.principal || original.status!=if req.preparing_plan {0}else{1}
        || original.owner!=q.coordinator || original.incarnation!=q.incarnation || original.expires<=now
        || !dataset_blob::original(&row,original,req) || !training::read_authorized(s,&row,original,now)?
    {return Ok(None);}
    let Some(owned)=load_acl(s,&q.table.tenant,&q.principal)? else{return Ok(None);};
    let refs=owned.refs();let acl=owned.view(&refs);
    if acl.require_scope_privilege(&q.principal,&q.table.tenant,&q.table.catalog,Some(&q.table.schema),
            Some(&q.table.table),"SELECT").is_err()
        || owned.grants.iter().flat_map(|r|&r.grants).any(|p|p.column.as_deref().is_some_and(|v|v!="*")
            && [&p.catalog,&p.schema,&p.table].into_iter().zip([&q.table.catalog,&q.table.schema,&q.table.table])
               .all(|(sc,n)|sc.as_ref().is_none_or(|v|v=="*"||v==n)))
        || s.acl(AclIdentity::PaimonRead(q.table.clone(),q.principal.clone()))?.is_some()
        || s.acl(AclIdentity::GeneratedWrite(q.table.clone(),q.principal.clone()))?.is_some()
        || s.acl(AclIdentity::IcebergRead(q.table.tenant.clone(),q.table_uuid,q.principal.clone()))?.is_some()
        || s.acl(AclIdentity::LanceProtectedRead(q.table.clone(),q.catalog_incarnation.clone()))?.is_some()
    {return Ok(None);}
    let Some(head)=super::super::lance_blob_reader::accepted(s,&current,held.version)? else{return Ok(None);};
    let Some(origin)=positive_blob::select(s,&head,now)? else{return Ok(None);};
    let Some(root)=head.accepted.as_ref() else{return Ok(None);};
    if head.source!=current.source || origin.origin.fingerprint!=held.membership || root.membership_id!=held.membership
        || root.manifest.content_sha256!=held.manifest || root.blob_field_id==0 || req.field.is_some_and(|f|f!=root.blob_field_id)
        || req.field.is_none() && req.exact.is_some() || !dataset_blob::unique_blob(&declaration.document,&req.name)
        || root.schema_sha256!=source.schema || head.version!=held.version || s.exhausted {return Ok(None);}
    let expires=expires.min(original.expires).min(row.expires);
    if let Some((v,exact))=&req.exact {return super::append::exact(s,head,declaration,*v,exact,expires,now);}
    Ok(Some(Observation{name_revision: None, sql_release:None, blob_audit:None, custody_counts: None, scalar:None,quality:None, protected_policy:None,positive_blob:Some(origin),data:Vec::new(),declaration,head,valid_through:expires}))
}
