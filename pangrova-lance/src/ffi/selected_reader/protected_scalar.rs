//! Only the Worker-internal field 10 next to the signed field-9 original. No network route,
//! object lookup, Blob range, extent pack, generic credential or current-version fallback.
use super::*;
use crate::table::managed_reference::{validate_extent_snapshot,original_managed_object_for};
use futures::TryStreamExt;
use sha2::{Digest,Sha256};

pub(super) fn selection(task:&LanceCSelectedReadTask,p:&ScanPartitionDetail,provider:Provider)->Result<Selection>{
    let proof=p.protected_lance_scalar_read.as_ref().ok_or("No original Worker-bound physical sources")?;
    let s=p.accepted_snapshot.as_ref().ok_or("No original selected positive snapshot")?;
    let pin=p.protected_lance_sql_pin.as_slice();
    if provider!=Provider::S3 || pin.len()!=125 || &pin[..4]!=b"LPN1" || !matches!(pin[4],1|2)
        || p.ordinary_lance_scalar_read.is_some() || !p.ordinary_lance_scalar_pin.is_empty()
        || p.lance_quality_read.is_some() || !p.lance_quality_pin.is_empty()
        || p.external_lance.is_some() || p.exact_read_receipts.is_some() || proof.generation!=s.table_generation
        || proof.version!=s.version || proof.physical_id!=s.table_id || proof.dataset_uri!=s.dataset_uri
        || !s.dataset_uri.starts_with("s3://") || !s.dataset_uri.ends_with(&format!("/{}.lance",s.table_id))
        || proof.exact_revision_scope_sha256!=s.exact_revision_scope_sha256 || s.exact_revision_scope_sha256.len()!=32
        || p.partition_id>=u64::from(u32::MAX) || p.physical_rows>task.row_bound || p.visible_rows.is_some_and(|v|v>p.physical_rows)
        || s.size_bytes==0 || s.size_bytes>task.metadata_bytes || s.size_bytes>8*1024*1024
        || s.physical_schema_sha256!=p.physical_schema_sha256 || s.manifest_sha256!=p.manifest_sha256
        || u64::from_be_bytes(pin[13..21].try_into().unwrap())!=s.version
        || s.membership_id!=pin[61..93].iter().map(|v|format!("{v:02x}")).collect::<String>() || digest32(p.manifest_sha256.as_ref())?.as_slice()!=&pin[93..125]
        || (pin[4]==2 && s.closure_profile!=2) || (pin[4]==1 && s.closure_profile!=0)
        || [&proof.worker_evidence_sha256,&proof.issued_task_sha256].into_iter().any(|h|h.len()!=32||h.iter().all(|b|*b==0))
        || !(1..=256).contains(&proof.original_data.len()) || !(1..=256).contains(&proof.source_fields.len())
        {return Err("Different admitted protected scalar projection/receipt".into());}
    if pin[4]==2 {validate_extent_snapshot(s)?;}else{exact_managed_root(s)?;}
    let url=url::Url::parse(&s.dataset_uri).map_err(|e|e.to_string())?;
    let (_,root)=object_store::ObjectStoreScheme::parse(&url).map_err(|e|e.to_string())?;
    let manifest=original_managed_object_for(&root,&s.exact_revision_scope_sha256,proof.original_manifest.as_ref().ok_or("Missing original manifest")?,provider)?;
    require_original_manifest(s,proof.original_manifest.as_ref().unwrap(),&manifest)?;
    let mut objects=Vec::new();let mut keys=std::collections::BTreeSet::new();
    for r in &proof.original_data{
        if !r.relative_path.starts_with("data/")||!r.relative_path.ends_with(".lance")||!keys.insert(r.relative_path.as_str()){
            return Err("Protected SQL may use only the original unique Lance DATA files".into());}
        objects.push(original_managed_object_for(&root,&s.exact_revision_scope_sha256,r,provider)?);
    }
    let mut fields=Vec::new();let mut names=std::collections::BTreeSet::new();let mut last=-1;
    for f in &proof.source_fields{
        let id=f.id.ok_or("Missing exact field ID")?;
        if id<=last||f.name.is_empty()||f.name.len()>128||!names.insert(f.name.as_str()){return Err("Ambiguous protected field".into());}
        fields.push((f.name.clone(),id));last=id;
    }
    require_projection(&proof.physical_projection)?;
    let hidden=proof.physical_projection.iter().any(|c|c=="$pangrova$stable_row_id");
    if (pin[4]==1)!=hidden || pin[4]==2 && proof.physical_projection.len()!=1
        || proof.physical_projection.iter().any(|c|c!="$pangrova$stable_row_id" && !names.contains(c.as_str())) {
        return Err("Protected task is not its original scalar or stable-ID projection".into());}
    Ok(Selection{root,membership:ReadMembership::CatalogV1{id:s.membership_id.clone(),schema_sha256:digest32(s.physical_schema_sha256.as_ref())?},
        version:s.version,physical_rows:p.physical_rows,partition_id:p.partition_id,manifest,objects,projection:proof.physical_projection.clone(),
        typed_extent:pin[4]==2,primitive_scalar:false,protected_fields:Some(fields)})
}

pub(super) async fn verify(object:&ExactObject,expected:[u8;32])->Result<()>{
    let mut digest=Sha256::new();
    let mut stream=object.stream_range(0..object.size(),64*1024).await.map_err(|e|e.to_string())?;
    while let Some(bytes)=stream.try_next().await.map_err(|e|e.to_string())? {digest.update(bytes);}
    if <[u8;32]>::from(digest.finalize())!=expected{return Err("Protected elected DATA differs from the original observer digest".into());}
    Ok(())
}
