//! Exact Worker-enriched primitive physical SQL projections. Ordinary and borrowed quality
//! inputs have mutually exclusive local receipts and pin domains; neither network pin grants I/O.
use super::*;
use crate::table::managed_reference::{original_managed_object_for, validate_extent_snapshot};
use crate::canonical::pangrova::protocol::v2::OrdinaryLanceScalarRead;

pub(super) fn selection(task:&LanceCSelectedReadTask,p:&ScanPartitionDetail,provider:Provider)->Result<Selection>{
    let proof=p.ordinary_lance_scalar_read.as_ref().ok_or("Missing authenticated ordinary worker input")?;
    if p.lance_quality_read.is_some() || !p.lance_quality_pin.is_empty()
        || p.protected_lance_scalar_read.is_some() || !p.protected_lance_sql_pin.is_empty() {
        return Err("Mixed ordinary and borrowed quality/protected SQL purpose".into());
    }
    let pin=p.ordinary_lance_scalar_pin.as_slice();
    if pin.len()!=125 || &pin[..4]!=b"LSN1" || pin[4]!=3 {
        return Err("Missing original ordinary SQL pin".into());
    }
    primitive_selection(task,p,provider,proof,pin)
}

pub(super) fn quality_selection(task:&LanceCSelectedReadTask,p:&ScanPartitionDetail,provider:Provider)->Result<Selection>{
    let proof=p.lance_quality_read.as_ref().ok_or("Missing authenticated borrowed quality worker input")?;
    if p.ordinary_lance_scalar_read.is_some() || !p.ordinary_lance_scalar_pin.is_empty()
        || p.protected_lance_scalar_read.is_some() || !p.protected_lance_sql_pin.is_empty() {
        return Err("Mixed borrowed quality and ordinary/protected SQL purpose".into());
    }
    let pin=p.lance_quality_pin.as_slice();
    if pin.len() != 125 || &pin[..4] != b"LQN1" || !matches!(pin[4], 4 | 5) {
        return Err("Missing original borrowed quality SQL pin".into());
    }
    primitive_selection(task,p,provider,proof,pin)
}

// Only the physical projection and exact object reopening are common. The
// two separately validated Worker-local grant purposes cannot be substituted.
fn primitive_selection(task:&LanceCSelectedReadTask,p:&ScanPartitionDetail,provider:Provider,
    proof:&OrdinaryLanceScalarRead,pin:&[u8])->Result<Selection>{
    let s=p.accepted_snapshot.as_ref().ok_or("Missing committed source original")?;
    let blob_quality = pin.starts_with(b"LQN1\x05");
    if provider!=Provider::S3 || u64::from_be_bytes(pin[5..13].try_into().unwrap())==0
        || p.external_lance.is_some() || p.exact_read_receipts.is_some() || proof.generation!=s.table_generation
        || proof.version!=s.version || proof.physical_id!=s.table_id || proof.dataset_uri!=s.dataset_uri
        || !s.dataset_uri.starts_with("s3://") || !s.dataset_uri.ends_with(&format!("/{}.lance",s.table_id))
        || proof.exact_revision_scope_sha256!=s.exact_revision_scope_sha256 || s.exact_revision_scope_sha256.len()!=32
        || p.partition_id>=u64::from(u32::MAX) || p.physical_rows>task.row_bound || p.visible_rows.is_some_and(|v|v>p.physical_rows)
        || s.size_bytes==0 || s.size_bytes>task.metadata_bytes || s.size_bytes>8*1024*1024
        || s.physical_schema_sha256!=p.physical_schema_sha256 || s.manifest_sha256!=p.manifest_sha256
        || u64::from_be_bytes(pin[13..21].try_into().unwrap())!=s.version
        || s.version.checked_add(1)!=Some(u64::from_be_bytes(pin[21..29].try_into().unwrap()))
        || pin[29..61].iter().all(|&x|x==0)
        || s.membership_id!=pin[61..93].iter().map(|v|format!("{v:02x}")).collect::<String>()
        || digest32(p.manifest_sha256.as_ref())?.as_slice()!=&pin[93..125]
        || [&proof.worker_evidence_sha256,&proof.issued_task_sha256].into_iter().any(|h|h.len()!=32||h.iter().all(|b|*b==0))
        || !(1..=256).contains(&proof.original_data.len()) || !proof.source_fields.is_empty()
        {return Err("Different committed primitive SQL source".into());}
    if blob_quality {
        validate_extent_snapshot(s)?;
    } else {
        exact_managed_root(s)?;
    }
    let uri=url::Url::parse(&s.dataset_uri).map_err(|e|e.to_string())?;
    let (_,root)=object_store::ObjectStoreScheme::parse(&uri).map_err(|e|e.to_string())?;
    let manifest_receipt=proof.original_manifest.as_ref().ok_or("Missing original manifest")?;
    let manifest=original_managed_object_for(&root,&s.exact_revision_scope_sha256,manifest_receipt,provider)?;
    require_original_manifest(s,manifest_receipt,&manifest)?;
    let mut objects=Vec::new();let mut keys=std::collections::BTreeSet::new();
    for r in &proof.original_data {
        if !r.relative_path.starts_with("data/") || !r.relative_path.ends_with(".lance") || !keys.insert(r.relative_path.as_str()){
            return Err("Primitive SQL source contains a foreign DATA member".into());
        }
        objects.push(original_managed_object_for(&root,&s.exact_revision_scope_sha256,r,provider)?);
    }
    require_projection(&proof.physical_projection)?;
    if proof.physical_projection.iter().any(|c|c.starts_with('$')){return Err("No hidden stable row/Blob field was granted".into());}
    Ok(Selection{root,membership:ReadMembership::CatalogV1{id:s.membership_id.clone(),schema_sha256:digest32(s.physical_schema_sha256.as_ref())?},
        version:s.version,physical_rows:p.physical_rows,partition_id:p.partition_id,manifest,objects,projection:proof.physical_projection.clone(),
        typed_extent:blob_quality,primitive_scalar:true,protected_fields:None})
}
