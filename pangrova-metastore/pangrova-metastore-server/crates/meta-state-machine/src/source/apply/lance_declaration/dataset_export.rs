// SPDX-License-Identifier: Apache-2.0
//! A raw ordinary Lance input may be dispatched only by its own retained Training Dataset export.
use super::*;
use meta_protocol::source::{acl::TableIdentity, generation::{Access,Submission}, lance::DatasetOriginal, training::Selection};
use meta_protocol::object::{ImmutableObjectRef, ObjectProvider};
use meta_protocol::source::{generation::dataset::{LanceInput, LanceSelection}, training::Row};
use super::super::generation::grant::Candidate;

#[allow(clippy::too_many_arguments)]
pub(in crate::source) fn grant(s:&mut Selected<'_, '_>,input:&Submission,read:&Access,
    catalog:&meta_protocol::source::catalog::CatalogDescriptor,revision:u64,now:InstantValue,
    row:&Row, candidate:Option<&mut Candidate<'_>>)
    ->io::Result<Option<[u8;32]>> {
    if input.execution_kind!="EXPORT" || input.artifact_type!="TABULAR_EXPORT"
        || !input.artifact.starts_with("training-dataset/") || read.privilege!="SELECT" || catalog.provider!="lance"
    { return Ok(None); }
    let table=TableIdentity{tenant:input.tenant.clone(),catalog:read.catalog.clone(),schema:read.schema.clone(),table:read.table.clone()};
    let owner=Selection::Job(input.tenant.clone(),input.job.clone()).key(s.generation).map_err(err)?;
    if row.control.stage!=2 || row.expires<=now || row.control.job != input.job
        || row.principal != input.principal || row.id.tenant != input.tenant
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
    if decl.event_table() || decl.source!=*source || decl.schema_sha256!=head.schema_sha256
        || s.source(reverse.key(s.generation).map_err(err)?)?!=Some(SourceCell::LanceDeclaration(Box::new(reverse)))
    {return Ok(None);}
    let held=DatasetOriginal{key:row.id.clone(),owner:physical.owner.clone(),hold:hold.identity,version:physical.snapshot,
        membership:physical.membership,manifest:physical.manifest,include_members:true,blob_read:None};
    let Some(mut original)=super::dataset::exact(s,&table,table_uuid,&input.principal,revision,row,&held,head,decl,row.expires,now,super::dataset::Projection::ExportMembers)?
        else{return Ok(None)};
    if let Some(candidate) = candidate {
        let selection = candidate.request;
        if !physical.co_located || selection.source != hold.source || selection.hold != hold.identity {
            return Ok(None);
        }
        let Some(response) = selected_page(selection, &mut original)? else { return Ok(None) };
        if candidate.response.as_ref().is_some_and(|prior| prior != &response) {
            return Ok(None);
        }
        candidate.response = Some(response);
    }
    // Exact SDK object records (including a legitimate zero-object snapshot) were read and checked above.
    // Hash only canonical bounded identities; never insert object data or a current replacement into the lease.
    let mut body=b"PANGROVA-DATASET-LANCE-EXPORT-GRANT-V1\0".to_vec();
    body.extend(meta_common::digest::sha256(&owner));body.extend(meta_common::digest::sha256(&row.intent));
    body.extend(table_uuid);body.extend(catalog.revision.to_be_bytes());body.extend(revision.to_be_bytes());
    body.extend(hold.identity);body.extend(physical.membership);body.extend(physical.manifest);body.extend(original.head.schema_sha256);
    body.extend(original.head.version.to_be_bytes()); body.extend(meta_common::digest::sha256(&input.canonical().map_err(err)?));
    Ok((!s.exhausted).then(||meta_common::digest::sha256(&body)))
}

/// The subset is identified by ordered immutable SDK receipts. Bind its complete
/// roster independently so that a selected object cannot stand for a different
/// snapshot that also contains it.
fn selected_page(request: &LanceInput, original: &mut Observation) -> io::Result<Option<Vec<u8>>> {
    use super::super::compaction::lance::membership;
    let source = &original.head.source;
    let Some(root) = &original.head.ordinary else { return Ok(None) };
    if root.manifest.scope_sha256 != source.exact_storage_scope_sha256
        || root.manifest.provider != ObjectProvider::S3
    {
        return Ok(None);
    }
    original.data.sort_unstable_by(|a,b| a.object_key.cmp(&b.object_key));
    let roster = membership::digest(source, &original.data)?;
    match &request.selection {
        LanceSelection::Originals { .. } => {
            request.originals(&root.manifest, roster, &original.data).map_err(err)
        }
        LanceSelection::Verify { manifest, complete, membership, data } => {
            if object_digest(&root.manifest) != Some(*manifest)
                || original.data.len() as u64 != *complete || roster != *membership
                || !ordered_subset(&original.data, data)
            {
                return Ok(None);
            }
            Ok(Some(meta_common::digest::sha256(&request.canonical().map_err(err)?).to_vec()))
        }
    }
}

fn ordered_subset(data: &[ImmutableObjectRef], selected: &[[u8; 32]]) -> bool {
    if selected.is_empty() != data.is_empty() || selected.len() > data.len() {
        return false;
    }
    let mut files = data.iter();
    selected.iter().all(|digest| files.any(|file| object_digest(file).as_ref() == Some(digest)))
}

fn object_digest(object: &ImmutableObjectRef) -> Option<[u8; 32]> {
    if object.provider != ObjectProvider::S3 || object.scope_sha256 == [0; 32] {
        return None;
    }
    let mut bytes = vec![object.provider as u8];
    bytes.extend(object.scope_sha256);
    for value in [&object.object_key, &object.version_id] {
        bytes.extend(u16::try_from(value.len()).ok()?.to_be_bytes());
        bytes.extend(value.as_bytes());
    }
    bytes.extend(object.size_bytes.to_be_bytes());
    bytes.extend(object.content_sha256);
    Some(meta_common::digest::sha256(&bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_data_is_an_ordered_subset_of_the_original_exact_versions() {
        let data = ["a", "b", "c"].map(|k| ImmutableObjectRef {
            provider: ObjectProvider::S3, scope_sha256: [2; 32],
            object_key: format!("db/table/data/{k}.lance"), version_id: "original".into(),
            size_bytes: 123, content_sha256: [8; 32],
        });
        let first = object_digest(&data[0]).unwrap();
        let last = object_digest(&data[2]).unwrap();
        assert!(ordered_subset(&data, &[first, last]));
        assert!(ordered_subset(&[], &[]));
        assert!(!ordered_subset(&data, &[]));
        assert!(!ordered_subset(&data, &[last, first]));
        assert!(!ordered_subset(&data, &[first, first]));
        let mut replacement = data[0].clone();
        replacement.version_id = "replacement".into();
        assert!(!ordered_subset(&data, &[object_digest(&replacement).unwrap()]));
        replacement = data[0].clone();
        replacement.scope_sha256 = [3; 32];
        assert!(!ordered_subset(&data, &[object_digest(&replacement).unwrap()]));
        replacement.provider = ObjectProvider::Oss;
        assert!(object_digest(&replacement).is_none());
    }
}
