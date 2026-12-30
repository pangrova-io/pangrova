//! Canonical partition-read planning on the admitted official Lance 15 read
//! session. The Worker supplies the accepted manifest partition and the final
//! physical projection; this entry resolves the SDK-selected physical objects
//! without issuing any data read or provider receipt.
use std::collections::HashMap;

use object_store::path::Path;
use prost::Message;

use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, exact_object_revision_ref::Provider, BlobFieldReadRequirements, Checksum,
        DatasetPlanPartitionReadRequest as Request, DatasetPlanPartitionReadResult as Planned,
        LancePartitionObjectRequirement,
    },
    table::control_metadata::observe,
    storage::exact_object::ExactObject,
    table::managed_reference::{remaining_commit_time, validate},
    table::snapshot::{ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES},
    read::physical_file::METADATA_BUDGET,
    read::row_lineage::MAX_PARTITION_ROWS,
    storage::execution_context::StorageContext,
};

const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;
const MAX_PROJECTION: usize = 256;
const MAX_COLUMN_BYTES: usize = 8192;
const MAX_BLOB_OBSERVATION_BYTES: u64 = 8 * 1024 * 1024;

fn digest32(checksum: Option<&Checksum>) -> Result<[u8; 32], String> {
    let checksum = checksum.ok_or("Read plan lacks its accepted digest")?;
    if checksum.algorithm != Algorithm::Sha256 as i32 || checksum.digest.len() != 32 {
        return Err("Read plan requires an exact SHA-256 accepted digest".into());
    }
    let mut digest = [0u8; 32];
    digest.copy_from_slice(&checksum.digest);
    Ok(digest)
}

fn require_projection(columns: &[String]) -> Result<(), String> {
    if columns.is_empty() || columns.len() > MAX_PROJECTION {
        return Err("Read plan requires a bounded physical projection".into());
    }
    let mut seen = std::collections::HashSet::with_capacity(columns.len());
    for column in columns {
        if column.is_empty()
            || column.len() > MAX_COLUMN_BYTES
            || !seen.insert(column.as_str())
        {
            return Err("Invalid read plan physical column".into());
        }
    }
    Ok(())
}

fn require_selection(request: &Request) -> Result<(), String> {
    if request.manifest_partition.as_ref().is_some_and(|p|
        !p.protected_lance_sql_pin.is_empty() || p.protected_lance_scalar_read.is_some() || !p.ordinary_lance_scalar_pin.is_empty()
        || p.ordinary_lance_scalar_read.is_some() || !p.lance_quality_pin.is_empty() || p.lance_quality_read.is_some()) {
        return Err("Protected SQL task is not a partition read-planning owner".into());
    }
    match request.blob_field_id {
        Some(id) if id >= 0 && request.physical_projection.is_empty()
            && (1..=MAX_BLOB_OBSERVATION_BYTES).contains(&request.metadata_budget_bytes) => Ok(()),
        Some(_) => Err("Blob planning needs one nonnegative field ID, a bounded budget and no projection".into()),
        None => require_projection(&request.physical_projection),
    }
}

/// Typed scalar projection binds the original accepted extent root. The
/// selected phase proves each DATA carrier with the existing sparse membership
/// proof; neither phase reads the pack or manufactures a flat complete digest.
#[cfg(feature = "official-candidate")]
pub(crate) fn require_extent_partition_receipts(
    accepted:&crate::canonical::pangrova::protocol::v2::AcceptedSourceSnapshotRef,
    receipts:&crate::canonical::pangrova::protocol::v2::LancePartitionReadReceipts,
    provider:Provider, selected:bool,
)->Result<Path,String>{
    use crate::table::managed_reference::{validate_extent_snapshot,blob_extent_scope,ordinary_provider,
        original_managed_object_for,require_original_manifest,lance_object_membership_digest};
    validate_extent_snapshot(accepted)?;
    if ordinary_provider(&accepted.dataset_uri)?!=provider{return Err("Typed extent provider differs".into())}
    let url=url::Url::parse(&accepted.dataset_uri).map_err(|e|e.to_string())?;
    if url.host_str().is_none()||url.port().is_some()||!url.username().is_empty()||url.password().is_some()
        ||url.query().is_some()||url.fragment().is_some()||url.as_str()!=accepted.dataset_uri
        ||accepted.dataset_uri.contains('%')||accepted.dataset_uri.ends_with('/'){
        return Err("Typed extent requires original canonical provider root".into())
    }
    let key=url.path().strip_prefix('/').ok_or("Missing typed extent root key")?;
    let path=Path::parse(key).map_err(|e|e.to_string())?;
    if path.as_ref().is_empty()||path.as_ref()!=key{return Err("Typed extent root key is not canonical".into())}
    let scope=blob_extent_scope(accepted)?;
    let root=receipts.extent_root.as_ref().ok_or("Missing original typed scalar root")?;
    let pack=receipts.extent_pack.as_ref().ok_or("Missing original typed scalar pack receipt")?;
    let manifest=receipts.manifest.as_ref().ok_or("Missing original typed scalar manifest")?;
    let manifest_object=original_managed_object_for(&path,&accepted.exact_revision_scope_sha256,manifest,provider)?;
    require_original_manifest(accepted,manifest,&manifest_object)?;
    let pack_object=original_managed_object_for(&path,&accepted.exact_revision_scope_sha256,pack,provider)?;
    let expected_path=format!("_pangrova/blob-extents/{}/{}.bin",accepted.membership_id,
        crate::write::write_identity::hex_digest(&pack_object.sha256));
    if receipts.closure_profile!=2||receipts.extent_role_sha256.len()!=32
        ||receipts.complete_data_objects!=0||receipts.complete_membership_sha256.is_some()
        ||root.format_version!=1||root.version!=accepted.version||root.source_scope_sha256!=scope
        ||root.publication_intent_sha256.len()!=32
        ||crate::write::write_identity::hex_digest(&root.publication_intent_sha256)!=accepted.membership_id
        ||root.rows==0||root.rows>1u64<<32||root.data_objects==0||root.data_objects>2_097_152||root.data_bytes==0
        ||root.blob_field_id.is_none_or(|id|id<0)||root.row_root_sha256.len()!=32||root.member_root_sha256.len()!=32
        ||root.pack_index_sha256.len()!=32||root.pack_index_bytes==0||root.pack_index_bytes>64*1024
        ||root.pack_bytes<=root.pack_index_bytes||root.pack_bytes>1024*1024
        ||root.pack_sha256!=pack_object.sha256||root.pack_bytes!=pack_object.bytes||pack.relative_path!=expected_path
        ||(!root.parent_pack_sha256.is_empty()&&root.parent_pack_sha256.len()!=32)
    {return Err("Typed scalar receipt differs from its original accepted extent".into())}
    if selected{
        if receipts.objects.len()>256||receipts.member_proofs.len()!=receipts.objects.len()
            ||receipts.physical_projection.is_empty(){return Err("Typed scalar selected roster differs".into())}
        let mut previous="";
        for (receipt,proof) in receipts.objects.iter().zip(&receipts.member_proofs){
            if receipt.relative_path.as_str()<=previous||proof.role!=3||!receipt.relative_path.starts_with("data/"){
                return Err("Typed scalar projection may read only exact ordered DATA carriers".into())
            }
            previous=&receipt.relative_path;
            crate::blob::extent_pack_read::require_member(accepted,root,receipt,proof)?;
        }
        if lance_object_membership_digest(&accepted.dataset_uri,&accepted.exact_revision_scope_sha256,&receipts.objects)?
            !=digest32(receipts.selected_membership_sha256.as_ref())?{
            return Err("Typed selected digest differs from exact carrier roster".into())
        }
    }else if !receipts.objects.is_empty()||!receipts.member_proofs.is_empty()||!receipts.physical_projection.is_empty()
        ||receipts.selected_membership_sha256.is_some(){return Err("Typed planning is manifest-only".into())}
    Ok(path)
}

/// Inspect the actual retained SDK schema, not SQL spelling or caller-supplied
/// type metadata. Blob, nested/vector, extensions and hidden mutation columns
/// remain excluded from this ordinary scalar admission.
#[cfg(feature = "official-candidate")]
pub(crate) fn require_extent_scalar_projection(reader:&crate::table::snapshot::PartitionReader,columns:&[&str])
        ->Result<(),String>{
    let schema=arrow_schema::Schema::try_from(&reader.export_schema().map_err(|e|e.to_string())?)
        .map_err(|e|e.to_string())?;
    require_extent_scalar_schema(&schema,columns)
}

#[cfg(feature = "official-candidate")]
fn require_extent_scalar_schema(schema:&arrow_schema::Schema,columns:&[&str])->Result<(),String>{
    use arrow_schema::DataType;
    for name in columns{
        if name.starts_with('$'){return Err("Typed extent scalar projection has a hidden column".into())}
        let field=schema.field_with_name(name).map_err(|e|e.to_string())?;
        let ty=field.data_type();
        if !(ty.is_primitive()||matches!(ty,DataType::Boolean|DataType::Utf8|DataType::LargeUtf8|
                DataType::Binary|DataType::LargeBinary|DataType::FixedSizeBinary(_)))
            ||field.metadata().contains_key("ARROW:extension:name")||field.metadata().contains_key("pangrova.vector"){
            return Err("Typed extent projection requires an original ordinary scalar field".into())
        }
    }
    Ok(())
}

#[cfg(all(test,feature="official-candidate"))]
#[test]
fn typed_projection_requires_actual_ordinary_arrow_scalar_fields(){
    use arrow_schema::{Schema,Field,DataType};
    use std::{collections::HashMap,sync::Arc};
    let schema=Schema::new(vec![
        Field::new("id",DataType::Int64,false),
        Field::new("name",DataType::Utf8,true),
        Field::new("payload",DataType::Struct(vec![Arc::new(Field::new("data",DataType::Binary,true))].into()),true),
        Field::new("embedding",DataType::FixedSizeList(Arc::new(Field::new("item",DataType::Float32,true)),4),true),
        Field::new("extension",DataType::Binary,true).with_metadata(
            HashMap::from([("ARROW:extension:name".to_owned(),"some.extension".to_owned())])),
        Field::new("$hidden",DataType::Int64,false),
    ]);
    assert!(require_extent_scalar_schema(&schema,&["id","name"]).is_ok());
    for rejected in ["payload","embedding","extension","$hidden","absent"]{
        assert!(require_extent_scalar_schema(&schema,&[rejected]).is_err(),"{rejected}");
    }
}

#[cfg(all(test,feature="official-candidate"))]
#[test]
fn typed_metadata_roster_rejects_legacy_and_foreign_pack_before_open(){
    use crate::canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef,CatalogExecutionBinding,
        LancePartitionReadReceipts,LanceBlobExtentRoot,LanceReadObjectReceipt,ExactObjectRevisionRef};
    let membership="11".repeat(32);
    let manifest_path=format!("_pangrova/prepared/{membership}.manifest");
    let hash=|value:u8|Checksum{algorithm:Algorithm::Sha256 as i32,digest:vec![value;32]};
    for (provider,scheme) in [(Provider::S3,"s3"),(Provider::Oss,"oss")]{
        let accepted=AcceptedSourceSnapshotRef{closure_profile:2,
            catalog:Some(CatalogExecutionBinding{catalog_name:"lake".into(),catalog_incarnation_id:"fixture".into(),
                catalog_revision:1,connector_provider:"lance".into(),configuration_fingerprint:Some(hash(9))}),
            tenant_id:"tenant".into(),table_id:"table".into(),table_generation:1,
            dataset_uri:format!("{scheme}://fixture-bucket/warehouse/table"),version:2,
            membership_id:membership.clone(),manifest_relative_path:manifest_path.clone(),
            manifest_sha256:Some(hash(1)),physical_schema_sha256:Some(hash(2)),size_bytes:1,
            naming_scheme:"V2".into(),accepted_origin_catalog_revision:1,exact_revision_scope_sha256:vec![12;32]};
        let receipt=|relative:String,bytes,digest|LanceReadObjectReceipt{
            revision:Some(ExactObjectRevisionRef{provider:provider as i32,scope_sha256:vec![12;32],
                object_key:format!("warehouse/table/{relative}"),version_id:"immutable-v2".into(),size_bytes:Some(bytes)}),
            relative_path:relative,content_sha256:Some(hash(digest))};
        let pack_path=format!("_pangrova/blob-extents/{membership}/{}.bin","03".repeat(32));
        let root=LanceBlobExtentRoot{format_version:1,
            source_scope_sha256:crate::table::managed_reference::blob_extent_scope(&accepted).unwrap().to_vec(),
            publication_intent_sha256:vec![17;32],version:2,rows:256,data_objects:1,data_bytes:16,
            blob_field_id:Some(0),row_root_sha256:vec![4;32],member_root_sha256:vec![5;32],
            pack_index_sha256:vec![6;32],pack_index_bytes:1,pack_bytes:2,pack_sha256:vec![3;32],
            parent_pack_sha256:vec![]};
        // Synthetic immutable header only; actual SDK manifest/provider data
        // is intentionally not opened by this structural authority test.
        let base=LancePartitionReadReceipts{closure_profile:2,extent_role_sha256:vec![7;32],
            extent_root:Some(root),extent_pack:Some(receipt(pack_path,2,3)),
            manifest:Some(receipt(manifest_path.clone(),1,1)),..Default::default()};
        assert!(require_extent_partition_receipts(&accepted,&base,provider,false).is_ok());
        let mut bad=base.clone();bad.extent_role_sha256.clear();
        assert!(require_extent_partition_receipts(&accepted,&bad,provider,false).is_err());
        let mut bad=base.clone();bad.complete_membership_sha256=Some(hash(8));
        assert!(require_extent_partition_receipts(&accepted,&bad,provider,false).is_err());
        let mut bad=base.clone();bad.extent_pack.as_mut().unwrap().revision.as_mut().unwrap().version_id.clear();
        assert!(require_extent_partition_receipts(&accepted,&bad,provider,false).is_err());
        let mut bad=base.clone();bad.extent_root.as_mut().unwrap().pack_sha256=vec![8;32];
        assert!(require_extent_partition_receipts(&accepted,&bad,provider,false).is_err());
        assert!(require_extent_partition_receipts(&accepted,&base,
            if provider==Provider::S3{Provider::Oss}else{Provider::S3},false).is_err());
    }
}

pub(crate) async fn plan(storage: &StorageContext, bytes: &[u8]) -> Result<Vec<u8>, String> {
    let request = Request::decode(bytes)
        .map_err(|_| "Malformed canonical partition read plan request")?;
    if request.original_oss_blob_owner.is_some() || request.original_oss_selected_owner.is_some() {
        return Err("Original OSS Blob manifest requires its distinct joined owner".into());
    }
    let partition = request
        .manifest_partition
        .as_ref()
        .ok_or("Read plan requires its accepted manifest partition")?;
    let reference = partition
        .accepted_snapshot
        .as_ref()
        .ok_or("Read plan lacks accepted membership")?;
    let catalog = request
        .catalog
        .as_ref()
        .ok_or("Read plan requires its catalog binding")?;
    let security = request
        .security
        .as_ref()
        .ok_or("Read plan requires its security context")?;
    let receipts = partition
        .exact_read_receipts
        .as_ref()
        .ok_or("Read plan requires its original manifest-only selection")?;
    let manifest_receipt = receipts
        .manifest
        .as_ref()
        .ok_or("Read plan lacks its original manifest receipt")?;
    let revision = manifest_receipt
        .revision
        .as_ref()
        .ok_or("Read plan lacks its original manifest revision")?;
    require_selection(&request)?;
    if security.tenant_id.is_empty()
        || security.principal.is_empty()
        || request.metadata_budget_bytes == 0
        || request.metadata_budget_bytes > METADATA_BUDGET
        || !receipts.objects.is_empty()
        || !receipts.physical_projection.is_empty()
        || reference.catalog.as_ref() != Some(catalog)
        || reference.tenant_id != security.tenant_id
    {
        return Err("Read plan requires its exact original manifest-only selection".into());
    }
    let typed=reference.closure_profile==2;
    if typed{
        #[cfg(feature="official-candidate")]
        {
            if request.blob_field_id.is_some()||request.encode_to_vec()!=bytes{
                return Err("Typed extent plan requires its canonical ordinary scalar projection".into())
            }
            require_extent_partition_receipts(reference,receipts,Provider::S3,false)?;
        }
        #[cfg(not(feature="official-candidate"))]
        return Err("Typed extent requires its official candidate runtime".into());
    }else{
        crate::table::managed_reference::require_legacy_receipts(receipts)?;
        validate(reference,&reference.dataset_uri,reference.version)?;
    }
    storage.require_binding(catalog, &security.tenant_id)?;
    storage.require_uri(&reference.dataset_uri, None)?;
    storage.require_source_revision_scope(
        &reference.dataset_uri,
        &reference.exact_revision_scope_sha256,
    )?;
    let manifest_sha256 = digest32(partition.manifest_sha256.as_ref())?;
    let schema_sha256 = digest32(partition.physical_schema_sha256.as_ref())?;
    if manifest_sha256 != digest32(reference.manifest_sha256.as_ref())?
        || schema_sha256 != digest32(reference.physical_schema_sha256.as_ref())?
    {
        return Err("Read plan partition differs from its accepted membership".into());
    }
    if manifest_receipt.relative_path != reference.manifest_relative_path
        || revision.scope_sha256 != reference.exact_revision_scope_sha256
        || revision.size_bytes.is_some_and(|size| size != reference.size_bytes)
        || digest32(manifest_receipt.content_sha256.as_ref())? != manifest_sha256
        || (!reference.exact_revision_scope_sha256.is_empty()
            && (revision.provider != Provider::S3 as i32 || revision.version_id.is_empty()))
    {
        return Err("Read plan manifest receipt differs from its accepted membership".into());
    }
    let remaining = remaining_commit_time(request.deadline_epoch_ms)?;
    if let Some(field_id) = request.blob_field_id {
        // The command owns any entered blocking callback, even when the
        // deadline expires. Do not timeout-drop the joining future.
        #[cfg(feature = "official-candidate")]
        {
            let (root, required, schema) = crate::ffi::blob::manifest_requirements(
                storage, reference, manifest_receipt, partition.partition_id, partition.physical_rows,
                field_id, request.metadata_budget_bytes, request.deadline_epoch_ms,
            ).await?;
            return encode_plan(&request, &root, required, Some(BlobFieldReadRequirements {
                field_id: Some(field_id),
                semantic_schema_v3_sha256: Some(Checksum {
                    algorithm: Algorithm::Sha256 as i32, digest: schema.digest().to_vec(),
                }),
            }));
        }
        #[cfg(not(feature = "official-candidate"))]
        return Err(format!("Blob field {field_id} requires the official Lance15 command cohort"));
    }
    #[cfg(feature="official-candidate")]
    if typed{
        use std::sync::Arc;
        use crate::storage::joined_owner::JoinedReadTask;
        let task=Arc::new(JoinedReadTask::default());
        let result=async{
            let source=crate::blob::retained_source::joined_source(storage,reference,request.deadline_epoch_ms,
                request.metadata_budget_bytes,task.clone())?;
            let mut reader=SnapshotReadSession::open_projection(SnapshotReadInput{
                membership:ReadMembership::CatalogV1{id:reference.membership_id.clone(),schema_sha256},
                version:reference.version,manifest_sha256,manifest:source.open(manifest_receipt).await?,
                dataset_root:source.root.clone(),bases:HashMap::new(),objects:HashMap::new()
            },Some(&task),true,MAX_PARTITION_ROWS,request.metadata_budget_bytes,MAX_DECODED_BYTES,
                partition.partition_id,partition.physical_rows).await.map_err(|e|e.to_string())?;
            let columns=request.physical_projection.iter().map(String::as_str).collect::<Vec<_>>();
            require_extent_scalar_projection(&reader,&columns)?;
            reader.set_projection(&columns).map_err(|e|e.to_string())?;
            let requirements=reader.required_objects().map_err(|e|e.to_string())?;
            encode_plan(&request,&source.root,requirements,None)
        }.await;
        task.close().await.map_err(|e|e.to_string())?;
        remaining_commit_time(request.deadline_epoch_ms)?;
        return result
    }
    tokio::time::timeout(remaining, plan_partition(storage, &request))
        .await
        .map_err(|_| "Partition read planning deadline exceeded".to_owned())?
}

async fn plan_partition(storage: &StorageContext, request: &Request) -> Result<Vec<u8>, String> {
    let partition = request.manifest_partition.as_ref().unwrap();
    let reference = partition.accepted_snapshot.as_ref().unwrap();
    let revision = partition
        .exact_read_receipts
        .as_ref()
        .and_then(|receipts| receipts.manifest.as_ref())
        .and_then(|manifest| manifest.revision.as_ref())
        .unwrap();
    let manifest_sha256 = digest32(partition.manifest_sha256.as_ref())?;
    let schema_sha256 = digest32(partition.physical_schema_sha256.as_ref())?;
    let (store, base) = storage.ordinary_object_store(&reference.dataset_uri).await?;
    let relative = Path::parse(&reference.manifest_relative_path).map_err(|error| error.to_string())?;
    let path = Path::from_iter(base.parts().chain(relative.parts()));
    let version = (!revision.version_id.is_empty()).then_some(revision.version_id.as_str());
    let observed = observe(store.as_ref(), &path, version)
        .await
        .map_err(|error| error.to_string())?;
    if observed.size != reference.size_bytes {
        return Err("Accepted manifest size differs from its original receipt".into());
    }
    let manifest = ExactObject::new(store.clone(), observed, request.metadata_budget_bytes as usize)
        .map_err(|error| error.to_string())?;
    let mut reader = SnapshotReadSession::open_projection(
        SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: reference.membership_id.clone(),
                schema_sha256,
            },
            version: reference.version,
            manifest_sha256,
            manifest,
            dataset_root: base.clone(),
            bases: HashMap::new(),
            objects: HashMap::new(),
        },
        None,
        reference.dataset_uri.starts_with("s3://"),
        MAX_PARTITION_ROWS,
        request.metadata_budget_bytes,
        MAX_DECODED_BYTES,
        partition.partition_id,
        partition.physical_rows,
    )
    .await
    .map_err(|error| error.to_string())?;
    let columns: Vec<&str> = request
        .physical_projection
        .iter()
        .map(String::as_str)
        .collect();
    reader
        .set_projection(&columns)
        .map_err(|error| error.to_string())?;
    let requirements = reader
        .required_objects()
        .map_err(|error| error.to_string())?;
    encode_plan(request, &base, requirements, None)
}

pub(crate) fn encode_plan(
    request: &Request, base: &Path, requirements: Vec<crate::table::snapshot::PartitionObjectRequirement>,
    blob_field: Option<BlobFieldReadRequirements>,
) -> Result<Vec<u8>, String> {
    let reference = request.manifest_partition.as_ref().and_then(|part| part.accepted_snapshot.as_ref())
        .ok_or("Partition plan lacks original accepted membership")?;
    let root = base.as_ref();
    let mut selected: Vec<(String, Option<u64>)> = Vec::with_capacity(requirements.len());
    for requirement in requirements {
        if requirement.base.is_some() {
            return Err("Read plan requires a root-local partition selection".into());
        }
        let relative = requirement
            .path
            .as_ref()
            .strip_prefix(root)
            .and_then(|rest| rest.strip_prefix('/'))
            .filter(|relative| !relative.is_empty())
            .ok_or("Selected object lies outside its accepted dataset root")?;
        if relative == reference.manifest_relative_path {
            return Err("Selected object collides with its accepted manifest".into());
        }
        selected.push((relative.to_owned(), requirement.expected_bytes));
    }
    // The Worker compares these paths in UTF-16 code-unit order and rejects
    // any repeat, so order and verify them with the same comparator.
    selected.sort_by(|left, right| left.0.encode_utf16().cmp(right.0.encode_utf16()));
    if selected.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err("Selected partition objects repeat".into());
    }
    let objects = selected
        .into_iter()
        .map(|(relative_path, expected_size_bytes)| LancePartitionObjectRequirement {
            relative_path,
            expected_size_bytes,
        })
        .collect();
    Ok(Planned {
        manifest_partition: request.manifest_partition.clone(),
        physical_projection: request.physical_projection.clone(),
        objects,
        sdk_joined: true,
        blob_field,
    }
    .encode_to_vec())
}

/// Resolve the SDK-selected physical objects of one accepted manifest partition.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_plan_partition_read(
    storage: *const crate::ffi::storage::LanceCStorage,
    request: *const u8,
    request_len: usize,
    out_result: *mut crate::ffi::storage::LanceCBuffer,
) -> i32 {
    crate::ffi::reader::ffi(-1, || {
        let storage = unsafe { storage.as_ref() }
            .ok_or("Partition read planning requires storage authority")?;
        if request.is_null()
            || request_len == 0
            || request_len > MAX_REQUEST_BYTES
            || out_result.is_null()
        {
            return Err("Partition read planning requires bounded request and output".into());
        }
        let context = storage.context();
        let bytes = unsafe { std::slice::from_raw_parts(request, request_len) };
        let planned = context.runtime().block_on(plan(context, bytes))?;
        unsafe { std::ptr::write(out_result, crate::ffi::storage::into_c_buffer(planned)); }
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::canonical::pangrova::protocol::v2::{
        Checksum, DatasetPlanPartitionReadRequest, DatasetPlanPartitionReadResult,
        LancePartitionObjectRequirement,
    };

    fn sha256(digest: u8) -> Checksum {
        Checksum {
            algorithm: Algorithm::Sha256 as i32,
            digest: vec![digest; 32],
        }
    }

    #[test]
    fn requires_a_bounded_unique_physical_projection() {
        assert!(require_projection(&[]).is_err());
        assert!(require_projection(&["a".to_owned(), "a".to_owned()]).is_err());
        assert!(require_projection(&["a".repeat(MAX_COLUMN_BYTES + 1)]).is_err());
        assert!(require_projection(&vec!["a".to_owned(); MAX_PROJECTION + 1]).is_err());
        assert!(require_projection(&["a".to_owned(), "b".to_owned()]).is_ok());
    }

    #[test]
    fn retained_planning_does_not_reinterpret_local_only_protected_sql_evidence() {
        let mut request = Request{physical_projection:vec!["id".into()], ..Default::default()};
        request.manifest_partition = Some(Default::default());
        assert!(require_selection(&request).is_ok());
        request.manifest_partition.as_mut().unwrap().protected_lance_sql_pin = vec![1;32];
        assert!(require_selection(&request).is_err());
        let partition = request.manifest_partition.as_mut().unwrap();
        partition.protected_lance_sql_pin.clear();
        partition.protected_lance_scalar_read = Some(Default::default());
        assert!(require_selection(&request).is_err());
        let partition = request.manifest_partition.as_mut().unwrap();
        partition.protected_lance_scalar_read = None;
        partition.lance_quality_pin = vec![1;125];
        assert!(require_selection(&request).is_err());
        let partition = request.manifest_partition.as_mut().unwrap();
        partition.lance_quality_pin.clear();
        partition.lance_quality_read = Some(Default::default());
        assert!(require_selection(&request).is_err());
    }

    #[test]
    fn blob_field_zero_is_distinct_from_projection_or_absence() {
        let mut request = Request {
            blob_field_id: Some(0), metadata_budget_bytes: MAX_BLOB_OBSERVATION_BYTES, ..Default::default()
        };
        assert!(require_selection(&request).is_ok());
        request.metadata_budget_bytes += 1;
        assert!(require_selection(&request).is_err());
        request.metadata_budget_bytes = 1;
        request.physical_projection.push("payload".into());
        assert!(require_selection(&request).is_err());
        request.physical_projection.clear();
        request.blob_field_id = Some(-1);
        assert!(require_selection(&request).is_err());
        request.blob_field_id = None;
        assert!(require_selection(&request).is_err());
    }

    #[test]
    fn requires_an_exact_sha256_accepted_digest() {
        assert!(digest32(None).is_err());
        assert!(digest32(Some(&Checksum {
            algorithm: Algorithm::Sha256 as i32,
            digest: vec![0u8; 31],
        }))
        .is_err());
        assert!(digest32(Some(&Checksum {
            algorithm: 0,
            digest: vec![0u8; 32],
        }))
        .is_err());
        assert_eq!(digest32(Some(&sha256(7))).unwrap(), [7u8; 32]);
    }

    #[test]
    fn rejects_a_request_without_its_accepted_manifest_partition() {
        let storage = StorageContext::test_local("/warehouse/table.lance");
        let request = DatasetPlanPartitionReadRequest::default();
        let planned = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(plan(&storage, &request.encode_to_vec()));
        assert!(planned.is_err());
    }

    #[test]
    fn encodes_the_accepted_partition_and_projection_verbatim() {
        let planned = DatasetPlanPartitionReadResult {
            manifest_partition: None,
            physical_projection: vec!["a".to_owned()],
            objects: vec![LancePartitionObjectRequirement {
                relative_path: "data/a.lance".to_owned(),
                expected_size_bytes: Some(17),
            }],
            sdk_joined: true,
            blob_field: None,
        };
        let decoded = DatasetPlanPartitionReadResult::decode(planned.encode_to_vec().as_slice()).unwrap();
        assert!(decoded.sdk_joined);
        assert_eq!(decoded.physical_projection, vec!["a".to_owned()]);
        assert_eq!(decoded.objects.len(), 1);
        assert_eq!(decoded.objects[0].relative_path, "data/a.lance");
        assert_eq!(decoded.objects[0].expected_size_bytes, Some(17));
    }
}
