// SPDX-License-Identifier: Apache-2.0
//! Resolve one original managed Lance declaration under the current INSERT authority.
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::{
    rpc as wire,
    source::{acl::TableIdentity, lance::{Maintenance, Query}},
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};

fn selection_id(request: &wire::ReadLanceDeclarationRequest) -> Result<[u8; 16], Status> {
    if request.table_uuid.is_empty()
        && request.physical_id.is_empty()
        && request.dataset_uri.is_empty()
    {
        return Ok([0; 16]);
    }
    let uuid: [u8; 16] = request
        .table_uuid
        .as_slice()
        .try_into()
        .map_err(|_| invalid("Lance UUID"))?;
    // Only a previously acquired original SQL reader can resolve its own physical root by stable UUID.
    let pinned_root = request.original_blob_reader.as_ref().is_some_and(|r|
        matches!(r.exact, Some(wire::lance_blob_reader_selection::Exact::RetainedRoot(true))))
        && request.physical_id.is_empty() && request.dataset_uri.is_empty();
    if uuid == [0; 16]
        || !pinned_root && [&request.physical_id, &request.dataset_uri]
            .iter()
            .any(|v| v.is_empty() || v.len() > 4096 || v.as_str() == "*")
    {
        return Err(invalid("incomplete Lance identity"));
    }
    Ok(uuid)
}

fn original_members(request: &wire::ReadLanceDeclarationRequest) -> Result<Option<(u64, [u8; 32])>, Status> {
    if request.original_version == 0 && request.original_fingerprint.is_empty() {
        return Ok(None);
    }
    let hash: [u8; 32] = request.original_fingerprint.as_slice().try_into()
        .map_err(|_| invalid("expected an original Lance fingerprint"))?;
    if hash == [0; 32] || request.original_version == 0 || request.original_version > i64::MAX as u64
        || selection_id(request)? == [0; 16]
    {
        return Err(invalid("expected an exact published Lance head"));
    }
    Ok(Some((request.original_version, hash)))
}

fn dataset_blob(request: &wire::LanceDatasetOriginal) -> Result<Option<Box<meta_protocol::source::lance::dataset_blob::Read>>,Status>{
    use meta_protocol::source::lance::{dataset_blob::Read,AppendExact};
    use wire::lance_dataset_blob_read::Exact;
    let Some(r)=request.original_blob_read.as_ref() else{return Ok(None);};
    let h=|b:&[u8]|->Result<[u8;32],Status>{
        let a:[u8;32]=b.try_into().map_err(|_|invalid("invalid Dataset Blob digest"))?;
        if a==[0;32]{return Err(invalid("empty Dataset Blob digest"));}Ok(a)
    };
    if request.include_members || meta_protocol::state::execution_owner_scope(&r.read_lease_id).is_err()
        || r.field_id.is_some_and(|f|f==0 || f>i32::MAX as u32) || r.field_id.is_none() && !matches!(r.exact,Some(Exact::RetainedRoot(true))) || r.field_name.is_empty() || r.field_name.len()>256 || r.field_name=="*"
    {return Err(invalid("invalid typed Dataset Blob reader"));}
    let exact=match &r.exact{
        Some(Exact::RetainedRoot(true))=>None,
        Some(Exact::Ancestor(a)) if a.source_version>0 && a.source_version<request.source_version=>
            Some((a.source_version,AppendExact::Ancestor(h(&a.expected_pack_receipt_sha256)?))),
        Some(Exact::Member(m)) if m.created_version>0 && m.created_version<=request.source_version
            && (m.role==3 && m.relative_path.starts_with("data/") || m.role==4 && m.relative_path.starts_with("_blobs/"))
            && m.relative_path.len()<=1024 && !m.relative_path.split('/').any(|v|v.is_empty()||v=="."||v=="..")
            && m.relative_path.bytes().all(|c|c.is_ascii_alphanumeric()||b"_./-".contains(&c)) && m.sparse_proof.len()<=16*1024=>
                Some((m.created_version,AppendExact::Member{creator:h(&m.created_fingerprint)?,version:m.created_version,
                    path:m.relative_path.clone(),role:m.role as u8,proof:m.sparse_proof.clone()})),
        _=>return Err(invalid("missing exact Dataset Blob selection")),
    };
    Ok(Some(Box::new(Read{lease:r.read_lease_id.clone(),identity:h(&r.read_lease_identity_sha256)?,
        field:r.field_id,name:r.field_name.clone(),preparing_plan:r.preparing_plan,exact})))
}

fn dataset_original(request: &wire::ReadLanceDeclarationRequest)
    -> Result<Option<meta_protocol::source::lance::DatasetOriginal>, Status>
{
    let Some(v) = &request.dataset_original else { return Ok(None); };
    let read = |bytes: &[u8]| -> Result<[u8;32],Status> {
        let v: [u8;32] = bytes.try_into().map_err(|_| invalid("invalid original Lance digest"))?;
        if v == [0;32] { return Err(invalid("missing original Lance digest")); }
        Ok(v)
    };
    // Only the complete admitted ordinary hold can resolve its original physical identity;
    // arbitrary data/Blob reads must still supply all three physical selectors.
    if (selection_id(request)? == [0;16] && (v.include_members || v.original_blob_read.is_some()))
        || request.original_version != 0 || !request.original_fingerprint.is_empty()
        || [&v.dataset_catalog, &v.dataset_schema, &v.dataset_name, &v.owner].iter()
            .any(|n| n.is_empty() || n.len() > 512 || n.as_str() == "*")
        || [v.dataset_version, v.source_version].iter().any(|n| *n == 0 || *n > i64::MAX as u64)
    { return Err(invalid("invalid original Lance Dataset selector")); }
    Ok(Some(meta_protocol::source::lance::DatasetOriginal {
        key: meta_protocol::source::training::Key { tenant: request.tenant.clone(),
            catalog: v.dataset_catalog.clone(), schema: v.dataset_schema.clone(),
            dataset: v.dataset_name.clone(), version: v.dataset_version },
        owner: v.owner.clone(), hold: read(&v.hold_sha256)?, version: v.source_version,
        membership: read(&v.membership_sha256)?, manifest: read(&v.manifest_sha256)?,
        include_members: v.include_members, blob_read:dataset_blob(v)?,
    }))
}

fn original(value: &wire::ReadLanceMaintenanceSourceRequest) -> Result<Maintenance, Status> {
    fn hash(bytes: &[u8]) -> Result<[u8; 32], Status> {
        let value = bytes.try_into().map_err(|_| invalid("maintenance digest"))?;
        if value == [0; 32] {
            return Err(invalid("empty maintenance digest"));
        }
        Ok(value)
    }
    let run = value.run_uuid.as_slice().try_into().map_err(|_| invalid("maintenance UUID"))?;
    if run == [0; 16] || value.table_epoch <= 0 || value.execution_fence <= 0 {
        return Err(invalid("invalid maintenance identity"));
    }
    Ok(Maintenance {
        run,
        epoch: value.table_epoch,
        fence: value.execution_fence,
        catalog: hash(&value.catalog_sha256)?,
        table: hash(&value.table_sha256)?,
        security: hash(&value.security_sha256)?,
    })
}

fn selection(
    request: &wire::ReadLanceDeclarationRequest,
    maintenance: Option<&wire::ReadLanceMaintenanceSourceRequest>,
    schema_only: bool,
) -> Result<(
    meta_protocol::command::MetaScopeRoute,
    meta_protocol::command::InstantValue,
    Query,
), Status> {
    let target = route(required(request.route.clone(), "Lance declaration route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "Lance declaration deadline",
    )?)?;
    if [
        &request.coordinator_id,
        &request.incarnation,
        &request.catalog,
        &request.catalog_incarnation,
        &request.tenant,
        &request.principal,
        &request.schema,
    ]
    .iter()
    .any(|v| v.is_empty() || v.len() > 4096 || v.as_str() == "*")
        || request.table.is_empty() != schema_only || request.table.len() > 512 || request.table == "*"
        || request.catalog_revision == 0
        || request.authorization_revision == 0
        || target.scope_id != meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
    {
        return Err(invalid("invalid Lance selection"));
    }
    let append=if let Some(a)=&request.original_append {
        use meta_protocol::source::lance::{AppendOriginal,AppendExact};
        use wire::lance_blob_append_original::Exact;
        let hash=|v:&[u8]| ->Result<[u8;32],Status>{let b=v.try_into().map_err(|_|invalid("append digest"))?; if b==[0;32]{return Err(invalid("empty append digest"));}Ok(b)};
        if maintenance.is_some() || schema_only || selection_id(request)?==[0;16] || request.dataset_original.is_some() || request.protected_selection.is_some()
            || request.original_version!=0 || !request.original_fingerprint.is_empty() || meta_protocol::state::execution_owner_scope(&a.execution_id).is_err()
            || !(1..=i64::MAX as u64).contains(&a.source_version) {return Err(invalid("append selector needs exact original physical SQL allocation"));}
        let exact=match &a.exact {
            Some(Exact::ExpectedPackReceiptSha256(v))=>AppendExact::Ancestor(hash(v)?),
            Some(Exact::Member(m))=>{
                if !(m.role==3 && m.relative_path.starts_with("data/") || m.role==4 && m.relative_path.starts_with("_blobs/"))
                    || m.created_version!=a.source_version || m.relative_path.len()>1024
                    || m.relative_path.split('/').any(|v|v.is_empty()||v=="."||v=="..")
                    || !m.relative_path.bytes().all(|c|c.is_ascii_alphanumeric()||b"/._-".contains(&c))
                    || !(2..=2+34*256).contains(&m.sparse_proof.len())
                    || m.sparse_proof.len()!=2+34*usize::from(u16::from_be_bytes([m.sparse_proof[0],m.sparse_proof[1]]))
                    {return Err(invalid("invalid append member proof shape"));}
                AppendExact::Member{path:m.relative_path.clone(),role:m.role as u8,version:m.created_version,creator:hash(&m.created_fingerprint)?,proof:m.sparse_proof.clone()}
            }
            _=>return Err(invalid("missing append original")),
        };
        Some(Box::new(AppendOriginal{execution:a.execution_id.clone(),fingerprint:hash(&a.current_write_fingerprint)?,allocation:hash(&a.allocation_sha256)?,
            version:a.source_version,parent:hash(&a.source_fingerprint)?,exact}))
    }else{None};
    let reader=if let Some(a)=&request.original_blob_reader {
        use meta_protocol::source::lance::{reader::Selection,AppendExact};
        use wire::lance_blob_reader_selection::Exact;
        let h=|v:&[u8]|->Result<[u8;32],Status>{let a:[u8;32]=v.try_into().map_err(|_|invalid("invalid reader digest"))?;
            if a==[0;32]{return Err(invalid("empty reader digest"));}Ok(a)};
        let logical=match &a.exact {
            Some(Exact::OriginalSqlFieldName(name)) if !name.is_empty() && name.len()<=256 && !name.contains(char::is_control)
                && name!="*" && selection_id(request)?==[0;16] && a.field_id==0 && a.pin_sha256.is_empty() => Some(name.clone()),
            Some(Exact::OriginalSqlFieldName(_)) => return Err(invalid("invalid original logical Blob field")),
            _=>None,
        };
        if append.is_some() || maintenance.is_some() || schema_only || logical.is_none() && selection_id(request)?==[0;16]
            || request.dataset_original.is_some() || request.protected_selection.is_some() || request.original_version!=0
            || !request.original_fingerprint.is_empty() || !(1..=i64::MAX as u64).contains(&a.retained_version)
            || a.field_id>i32::MAX as u32 || meta_protocol::state::execution_owner_scope(&a.execution_id).is_err(){
            return Err(invalid("invalid exclusive SQL reader selection"));
        }
        let exact=match &a.exact{
            Some(Exact::RetainedRoot(true))|Some(Exact::OriginalSqlFieldName(_))=>None,
            Some(Exact::ReleasedPublicRoot(v)) if v.original_authorization_revision>0 && v.original_authorization_revision<=i64::MAX as u64
                && !request.physical_id.is_empty() && !request.dataset_uri.is_empty() =>None,
            Some(Exact::Ancestor(p)) if p.source_version>0 && p.source_version<a.retained_version=>
                Some((p.source_version,AppendExact::Ancestor(h(&p.expected_pack_receipt_sha256)?))),
            Some(Exact::Member(m)) if m.created_version>0 && m.created_version<=a.retained_version
                && (m.role==3 && m.relative_path.starts_with("data/") || m.role==4 && m.relative_path.starts_with("_blobs/"))
                && m.relative_path.len()<=1024 && !m.relative_path.split('/').any(|v|v.is_empty()||v=="."||v=="..")
                && m.relative_path.bytes().all(|c|c.is_ascii_alphanumeric()||b"_./-".contains(&c)) && m.sparse_proof.len()<=16*1024=>
                    Some((m.created_version,AppendExact::Member{creator:h(&m.created_fingerprint)?,version:m.created_version,
                        path:m.relative_path.clone(),role:m.role as u8,proof:m.sparse_proof.clone()})),
            _=>return Err(invalid("unknown original reader selection")),
        };
        Some(Box::new(Selection{execution:a.execution_id.clone(),acceptance:h(&a.original_acceptance_sha256)?,
            released:match &a.exact { Some(Exact::ReleasedPublicRoot(v))=>Some((v.original_authorization_revision,h(&v.expected_source_fingerprint)?)), _=>None },
            pin:if logical.is_none(){h(&a.pin_sha256)?}else{[0;32]},logical_field:logical,version:a.retained_version,field:a.field_id,exact}))
    }else{None};
    let audit = request.original_blob_version_audit.as_ref().map(|q| {
        let hash: [u8;32] = q.expected_head_fingerprint.as_slice().try_into()
            .map_err(|_| invalid("invalid Lance audit fingerprint"))?;
        if hash == [0;32] || !(1..=64).contains(&q.expected_head_version) || request.original_blob_custody_counts {
            return Err(invalid("invalid exclusive Lance version audit"));
        }
        let release=q.released_input.as_ref().map(|r| {
            if r.parent_version==0 || r.parent_version>=q.expected_head_version
                || meta_protocol::state::execution_owner_scope(&r.original_child_execution).is_err()
                || r.acquisition_acl_revision==0 || r.acquisition_acl_revision>request.authorization_revision {
                return Err(invalid("expected the exact previously authorized input"));
            }
            Ok(meta_protocol::source::lance::ReleasedMediaInput{parent:r.parent_version,execution:r.original_child_execution.clone(),
                acquisition_acl:r.acquisition_acl_revision})
        }).transpose()?;
        Ok(meta_protocol::source::lance::BlobAuditRequest{version:q.expected_head_version,fingerprint:hash,release})
    }).transpose()?;
    if (request.original_blob_custody_counts || audit.is_some()) && (schema_only || maintenance.is_some() || selection_id(request)? == [0;16]
        || reader.is_some() || append.is_some() || request.dataset_original.is_some() || request.protected_selection.is_some()
        || request.original_version!=0 || !request.original_fingerprint.is_empty()) {
        return Err(invalid("custody counts require an exclusive exact physical selection"));
    }
    let scalar=request.ordinary_scalar_selection.as_ref().map(|input| {
        let accepted=input.original_acceptance_sha256.as_slice().try_into().map_err(|_|invalid("Invalid scalar SQL acceptance"))?;
        let owner=meta_protocol::source::lance::scalar_read::Owner{query:input.query_id.clone(),accepted,version:input.source_version,
            partition_closure:input.partition_closure};
        if input.partition_closure && (input.source_version == 0 || input.worker_preplan.is_some()) {
            return Err(invalid("Partition closure requires an explicit version and no Worker preplan"));
        }
        if !owner.valid() || schema_only || maintenance.is_some() || request.protected_selection.is_some() || request.dataset_original.is_some()
            || request.original_blob_reader.is_some() || request.original_append.is_some() || request.original_blob_custody_counts
            || audit.is_some() || request.original_version!=0 || !request.original_fingerprint.is_empty() {
            return Err(invalid("Scalar SQL selection must be one exclusive admitted original")); }
        Ok(owner)
    }).transpose()?;
    let quality=request.quality_selection.as_ref().map(|input|{
        use meta_protocol::source::lance::quality_read;
        if schema_only || maintenance.is_some()
            || request.ordinary_scalar_selection.is_some() || request.protected_selection.is_some()
            || request.dataset_original.is_some() || request.original_blob_reader.is_some()
            || request.original_append.is_some() || request.original_blob_custody_counts || request.original_blob_version_audit.is_some()
            || original_members(request)?.is_some(){return Err(invalid("Quality selection is not exclusive"));}
        if !input.original_preflight.is_empty(){
            if !input.canonical_intent.is_empty() || input.pin_revision!=0 || !input.pin_sha256.is_empty() || input.worker_preplan.is_some(){return Err(invalid("Mixed Lance quality preflight and pin"));}
            let seed=quality_read::Seed::decode(&input.original_preflight).map_err(|_|invalid("Invalid original quality preflight"))?;
            return Ok(quality_read::Selection::Preflight(seed));
        }
        let i=quality_read::Intent::decode(&input.canonical_intent).map_err(|_|invalid("Invalid original quality child"))?;
        let digest=input.pin_sha256.as_slice().try_into().map_err(|_|invalid("Invalid quality digest"))?;
        if digest==[0;32] || input.pin_revision==0 {return Err(invalid("Missing quality pin"));}
        Ok(quality_read::Selection::Pinned{intent:i,revision:input.pin_revision,digest})
    }).transpose()?;
    let official_btree=request.original_oss_btree_ddl.as_deref().map(|raw|{
        use meta_protocol::source::lance::official_btree::logical::Selection;
        let v=Selection::decode(raw).map_err(|_|invalid("Invalid original OSS B-tree selector"))?;
        if schema_only || maintenance.is_some() || v.by_name()!=(selection_id(request)?==[0;16])
            || request.original_append.is_some() || request.dataset_original.is_some() || request.original_blob_reader.is_some()
            || request.protected_selection.is_some() || request.ordinary_scalar_selection.is_some() || request.quality_selection.is_some()
            || request.original_blob_custody_counts || request.original_blob_version_audit.is_some() || original_members(request)?.is_some() {
            return Err(invalid("Original OSS B-tree capture must be exclusive and physically known"));
        }
        Ok(Box::new(v))
    }).transpose()?;
    let query = Query {
        compaction_candidate: request.compaction_candidate == Some(true),
        official_btree,
        scalar,quality,blob_audit:audit, custody_counts:request.original_blob_custody_counts, reader,append,
        original: original_members(request)?,
        dataset: dataset_original(request)?,
        protected: request.protected_selection.as_ref().map(|v| {
            let hash: [u8;32]=v.original_acceptance_sha256.as_slice().try_into().map_err(|_|invalid("invalid protected query acceptance"))?;
            if meta_protocol::state::execution_owner_scope(&v.query_id).is_err() || hash==[0;32]
                || v.source_version>i64::MAX as u64 || schema_only || maintenance.is_some()
                || request.dataset_original.is_some() || request.original_version!=0 || !request.original_fingerprint.is_empty()
            {return Err(invalid("protected SQL requires one exact original selection"));}
            Ok((v.query_id.clone(),hash,v.source_version))
        }).transpose()?,
        maintenance: maintenance.map(original).transpose()?,
        coordinator: request.coordinator_id.clone(),
        incarnation: request.incarnation.clone(),
        principal: request.principal.clone(),
        authorization_revision: request.authorization_revision,
        table: TableIdentity {
            tenant: request.tenant.clone(),
            catalog: request.catalog.clone(),
            schema: request.schema.clone(),
            table: request.table.clone(),
        },
        table_uuid: selection_id(request)?,
        catalog_incarnation: request.catalog_incarnation.clone(),
        catalog_revision: request.catalog_revision,
        physical_id: request.physical_id.clone(),
        dataset_uri: request.dataset_uri.clone(),
    };
    if request.compaction_candidate.is_some() && (schema_only || !query.exact_compaction_candidate()) {
        return Err(invalid("compaction requires one exact registered Lance candidate"));
    }
    if query.maintenance.is_some() && (query.by_name() || query.original.is_some() || query.dataset.is_some()) {
        return Err(invalid("maintenance requires an exact retained Lance identity"));
    }
    Ok((target, absolute, query))
}

pub(super) async fn namespace(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadLanceNamespaceRequest,
) -> Result<Response<wire::ReadLanceNamespaceResponse>, Status> {
    use meta_protocol::source::lance::namespace::{Lookup, Purpose};
    use wire::read_lance_namespace_response::Result as R;
    let original = request.selection.as_ref().ok_or_else(|| invalid("missing Lance namespace"))?;
    let change = match request.purpose {
        1 => Purpose::CreateSchema,
        2 => Purpose::DropSchema,
        3 => Purpose::DropEmptyTable,
        4 => Purpose::CreateTable,
        5 => Purpose::DescribeTable,
        6 => Purpose::DropTable,
        7 => Purpose::RenameTable,
        _ => return Err(invalid("unknown Lance namespace purpose")),
    };
    if original.compaction_candidate.is_some() || original.quality_selection.is_some() || original.ordinary_scalar_selection.is_some() || original.original_blob_reader.is_some() || original.protected_selection.is_some() || original.original_blob_version_audit.is_some() { return Err(invalid("protected SQL is not a namespace authority")); }
    let (target, absolute, selected) = selection(original, None, !matches!(change, Purpose::DropEmptyTable | Purpose::DropTable | Purpose::DescribeTable | Purpose::RenameTable))?;
    if !selected.by_name() { return Err(invalid("expected a Lance name lookup")); }
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service.root.read_lance_namespace(
            target, Lookup { selected, change }, certificate, d, service.clock.clone(),
        ).await?;
        let value = v.value;
        let response = wire::LanceNamespaceObservation {
            original: Some(request),
            generation: value.generation,
            live: value.live,
            description: value.description.map(|d| wire::lance_namespace_observation::Description {
                columns_json: d.columns, columns_sha256: d.digest.to_vec(),
            }),
            table: value.table.map(|t| wire::lance_namespace_observation::Table {
                uuid: t.uuid.to_vec(), version: t.version, declaration_sha256: t.declaration.to_vec(),
                head_sha256: t.head_sha256.map_or_else(Vec::new, |h| h.to_vec()),
            }),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
        };
        v.publication.check(service.clock.as_ref())?;
        Ok::<_, ReadFailure>(R::Observation(response))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadLanceNamespaceResponse { result: Some(result) }))
}

pub(super) async fn accepted(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadLanceBlobAcceptanceRequest,
) -> Result<Response<wire::ReadLanceBlobAcceptanceResponse>, Status> {
    use wire::read_lance_blob_acceptance_request::Original;
    use wire::read_lance_blob_acceptance_response::Result as R;
    use meta_protocol::source::lance::{BlobOriginal, BlobQuery};

    let selected = request.selection.as_ref().ok_or_else(|| invalid("missing Lance selection"))?;
    if selected.compaction_candidate.is_some() || selected.quality_selection.is_some() || selected.ordinary_scalar_selection.is_some() || selected.original_blob_version_audit.is_some() || selected.original_blob_custody_counts || selected.protected_selection.is_some() { return Err(invalid("Not a Blob acceptance authority")); }
    let (target, absolute, query) = selection(selected, None, false)?;
    if query.append.is_some() || !query.by_name() || (request.version == 0) != matches!(request.original, Some(Original::AcceptedCurrent(true))) || request.version > i64::MAX as u64 {
        return Err(invalid("invalid Lance Blob acceptance selection"));
    }
    let original = match request.original.as_ref() {
        Some(Original::AcceptedCurrent(true)) => BlobOriginal::AcceptedCurrent,
        Some(Original::AcceptedVersion(true)) => BlobOriginal::AcceptedVersion,
        Some(Original::ExecutionId(id)) if !id.trim().is_empty() && id.len() <= 256 && id != "*" => {
            BlobOriginal::Execution(id.clone())
        }
        Some(Original::Fingerprint(value)) if value.len() == 32 && value.iter().any(|v| *v != 0) => {
            BlobOriginal::Fingerprint(value.as_slice().try_into().map_err(|_| invalid("Lance fingerprint"))?)
        }
        _ => return Err(invalid("Lance Blob acceptance requires one exact original")),
    };
    let claim = BlobQuery { selection: query, version: request.version, original };
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service.root.read_lance_blob_acceptance(target, claim, certificate, d, service.clock.clone()).await?;
        let value = v.value;
        let retention_origin = value.retention.map(|proof| wire::LanceBlobRetentionOrigin {
            original_live_revision:proof.live_revision,
            accepted_at: Some(wire_time(proof.origin.accepted_at)), accepted_revision: proof.origin.accepted_revision,
            parent_fingerprint: proof.origin.parent_fingerprint.map_or_else(Vec::new, |v| v.to_vec()),
            parent_pack_sha256: proof.parent_pack.map_or_else(Vec::new, |v| v.to_vec()),
            extent_pack: Some(wire::LanceClosedDataFile { object_key: proof.pack.object_key,
                version_id: proof.pack.version_id, size_bytes: proof.pack.size_bytes as u64,
                sha256: proof.pack.content_sha256.to_vec() }),
            pack_index_sha256: proof.index.to_vec(), pack_index_bytes: proof.index_bytes,
        });
        let retention_head = match value.retention_head {
            Some((d, revision, version)) => Some(wire::LanceBlobRetentionHead {
                table_uuid:d.source.table_uuid().map_err(|_| ReadFailure::Unavailable)?.to_vec(),
                physical_id:d.source.table_id, generation:d.source.generation as _, head_revision:revision as _,
                schema_sha256:d.schema_sha256.to_vec(), declaration_sha256:d.declaration_sha256.to_vec(),
                declaration:d.document,version:version as _,
            }),
            None => None,
        };
        let response = wire::LanceBlobAcceptance {
            original_stage_proof:value.original_stage_proof.map(|[s,r,o]|wire::LanceOriginalStageProof{
                stage_request_sha256:s.to_vec(),verified_retirement_sha256:r.to_vec(),candidate_observation_sha256:o.to_vec()}),
            retention_origin, retention_head,
            original: Some(request),
            fingerprint: value.fingerprint.to_vec(),
            execution_id: value.execution_id,
            rows: value.rows,
            blob_field_id: Some(value.blob_field_id),
            dataset_uri: value.dataset_uri,
            storage_scope_sha256: value.storage_scope_sha256.to_vec(),
            manifest_sha256: value.manifest.content_sha256.to_vec(),
            manifest: Some(wire::LanceClosedDataFile {
                object_key: value.manifest.object_key,
                version_id: value.manifest.version_id,
                size_bytes: value.manifest.size_bytes as u64,
                sha256: value.manifest.content_sha256.to_vec(),
            }),
            current_head: value.current_head,
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
        };
        v.publication.check(service.clock.as_ref())?;
        Ok::<_, ReadFailure>(R::Observation(response))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadLanceBlobAcceptanceResponse { result: Some(result) }))
}

fn worker_preplan(request: &wire::ReadLanceDeclarationRequest)
    -> Result<Option<meta_protocol::source::lance::preplan::Worker>, Status> {
    use prost::Message;
    use meta_protocol::worker::{WorkerFence,WorkerIdentity};
    let (version,fence,pin,command,signature,mode)=match (&request.ordinary_scalar_selection,&request.protected_selection,&request.quality_selection){
        (Some(v),None,None)=>{let Some(p)=&v.worker_preplan else{return Ok(None);};
            if v.partition_closure { return Err(invalid("Worker preplan cannot request partition closure")); }
            (v.source_version,&p.selected_worker,&p.original_scalar_pin,&p.unsigned_command_sha256,&p.coordinator_approval,1)}
        (None,Some(v),None)=>{let Some(p)=&v.worker_preplan else{return Ok(None);};
            (v.source_version,&p.selected_worker,&p.original_policy_pin,&p.unsigned_command_sha256,&p.coordinator_approval,0)}
        (None,None,Some(v))=>{let Some(p)=&v.worker_preplan else{return Ok(None);};
            let i=meta_protocol::source::lance::quality_read::Intent::decode(&v.canonical_intent).map_err(|_|invalid("No original quality child"))?;
            (i.version,&p.selected_worker,&p.original_scalar_pin,&p.unsigned_command_sha256,&p.coordinator_approval,2)}
        (None,None,None)=>return Ok(None),_=>return Err(invalid("Mixed private Lance manifest purposes")),
    };
    if version==0 || selection_id(request)?==[0;16] || request.original_blob_reader.is_some()
        || request.original_append.is_some() || request.dataset_original.is_some() || request.original_version!=0
        || !request.original_fingerprint.is_empty() {
        return Err(invalid("Worker preplan requires one positive physical protected SQL source"));
    }
    let fence=fence.as_ref().ok_or_else(||invalid("missing exact Worker fence"))?;
    let id=fence.identity.as_ref().ok_or_else(||invalid("missing exact Worker process"))?;
    let worker=WorkerFence{identity:WorkerIdentity{worker_id:id.worker_id.clone(),admission_domain_id:id.admission_domain_id.clone(),
        incarnation_id:id.incarnation_id.clone()},generation:required(fence.generation,"Worker generation")?,
        token:required(fence.fencing_token,"Worker fence")?};
    let mut base=request.clone();
    match mode{1=>base.ordinary_scalar_selection.as_mut().unwrap().worker_preplan=None,2=>base.quality_selection.as_mut().unwrap().worker_preplan=None,_=>base.protected_selection.as_mut().unwrap().worker_preplan=None}
    let authorized=meta_protocol::source::lance::preplan::Worker{fence:worker,wire_query:base.encode_to_vec(),wire_fence:fence.encode_to_vec(),
        pin:pin.clone(),command:command.as_slice().try_into()
          .map_err(|_|invalid("Missing protected metadata command digest"))?,approval:signature.clone()};
    if !authorized.valid() || authorized.scalar()!=(mode==1){return Err(invalid("Invalid original metadata authorization"));}
    Ok(Some(authorized))
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadLanceDeclarationRequest,
    maintenance: Option<wire::ReadLanceMaintenanceSourceRequest>,
) -> Result<Response<wire::ReadLanceDeclarationResponse>, Status> {
    use wire::read_lance_declaration_response::Result as R;
    let (target, absolute, query) = selection(&request, maintenance.as_ref(), false)?;
    let worker=worker_preplan(&request)?;
    if worker.is_some() && maintenance.is_some(){return Err(invalid("No maintenance authority in protected preplan"));}
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_lance_declaration(target, query, worker, certificate, d, service.clock.clone())
            .await?;
        if request.compaction_candidate == Some(true) {
            let head = v.value.head;
            let root = head.ordinary.ok_or(ReadFailure::Unavailable)?;
            if head.accepted.is_some() || !(1..=256).contains(&v.value.data.len()) {
                return Err(ReadFailure::Unavailable);
            }
            // The plan owner opens the actual inventory only after recording the run and its table epoch.
            let observation = wire::LanceDeclarationObservation {
                compaction_members: Some(v.value.data.len() as u32),
                table_uuid: head.source.table_uuid().map_err(|_| ReadFailure::Unavailable)?.to_vec(),
                physical_id: head.source.table_id,
                dataset_uri: head.source.dataset_uri,
                exact_storage_scope_sha256: head.source.exact_storage_scope_sha256.to_vec(),
                selection: Some(request),
                applied: Some(wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                observation_expires_at: Some(wire_time(v.expires_at)),
                declaration: v.value.declaration.document,
                generation: head.source.generation,
                head_revision: head.head_revision,
                version: head.version,
                row_count: head.rows,
                schema_sha256: head.schema_sha256.to_vec(),
                declaration_sha256: v.value.declaration.declaration_sha256.to_vec(),
                head_payload_sha256: root.payload_sha256.to_vec(),
                ..Default::default()
            };
            v.publication.check(service.clock.as_ref())?;
            return Ok(R::Observation(observation));
        }
        if let Some(wire::lance_blob_reader_selection::Exact::ReleasedPublicRoot(_))=request.original_blob_reader.as_ref().and_then(|r|r.exact.as_ref()) {
            let [acquired_revision,retired_anchor_revision,terminal_timestamp_ms]=v.value.sql_release.ok_or(ReadFailure::Unavailable)?;
            let observation=wire::LanceDeclarationObservation{selection:Some(request),applied:Some(wire_log(v.applied)),
                observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                original_sql_blob_release:Some(wire::lance_blob_version_audit::ReleasedInput{acquired_revision,retired_anchor_revision,terminal_timestamp_ms}),
                ..Default::default()};
            v.publication.check(service.clock.as_ref())?;return Ok(R::Observation(observation));
        }
        if v.value.sql_release.is_some(){return Err(ReadFailure::Unavailable);}
        if let Some(wire::lance_blob_reader_selection::Exact::OriginalSqlFieldName(_)) =
                request.original_blob_reader.as_ref().and_then(|r|r.exact.as_ref()) {
            let root=v.value.head.accepted.as_ref().ok_or(ReadFailure::Unavailable)?;
            if v.value.positive_blob.is_none() || v.value.head.ordinary.is_some() || root.version!=v.value.head.version
                || root.version!=request.original_blob_reader.as_ref().unwrap().retained_version {return Err(ReadFailure::Unavailable);}
            let field=wire::LanceBlobLogicalField{source_table_uuid:v.value.head.source.table_uuid().map_err(|_|ReadFailure::Unavailable)?.to_vec(),
                native_field_id:root.blob_field_id};
            let observed=wire::LanceDeclarationObservation{selection:Some(request),applied:Some(wire_log(v.applied)),
                observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                original_sql_blob_field:Some(field),..Default::default()};
            v.publication.check(service.clock.as_ref())?;return Ok(R::Observation(observed));
        }
        // Logical CREATE sees only its already-existing physical identity and positive version.
        if request.original_oss_btree_ddl.as_ref().is_some_and(|v|v.starts_with(b"LOB0")){
            let h=&v.value.head;let src=&h.source;
            let r=h.ordinary.as_ref().ok_or(ReadFailure::Unavailable)?;
            if h.accepted.is_some() || !v.value.data.is_empty() || h.version==0 || h.version.checked_add(1)!=Some(h.head_revision) {
                return Err(ReadFailure::Unavailable);
            }
            let observed=wire::LanceDeclarationObservation{selection:Some(request),applied:Some(wire_log(v.applied)),
                observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                table_uuid:src.table_uuid().map_err(|_|ReadFailure::Unavailable)?.to_vec(),physical_id:src.table_id.clone(),
                dataset_uri:src.dataset_uri.clone(),exact_storage_scope_sha256:src.exact_storage_scope_sha256.to_vec(),
                generation:src.generation,version:h.version,head_revision:h.head_revision,commit_fingerprint:r.fingerprint.to_vec(),
                ..Default::default()};
            v.publication.check(service.clock.as_ref())?;return Ok(R::Observation(observed));
        }
        if request.original_blob_version_audit.is_some() {
            use prost::Message;
            use sha2::{Digest,Sha256};
            let audit=v.value.blob_audit.ok_or(ReadFailure::Unavailable)?;
            if v.value.custody_counts.is_some() {return Err(ReadFailure::Unavailable);}
            let versions=audit.versions.into_iter().map(|(source_version,row_count,verified_media)|
                wire::lance_blob_version_audit::Version{source_version,row_count,verified_media}).collect();
            let observation=wire::LanceDeclarationObservation{applied:Some(wire_log(v.applied)),
                observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                original_blob_version_audit:Some(wire::LanceBlobVersionAudit{selected_head_version:audit.head,
                    released_input:audit.release.map(|[acquired_revision,retired_anchor_revision,terminal_timestamp_ms]|
                        wire::lance_blob_version_audit::ReleasedInput{acquired_revision,retired_anchor_revision,terminal_timestamp_ms}),
                    retained_media_pins:audit.retained_pins,versions,request_sha256:Sha256::digest(request.encode_to_vec()).to_vec()}),
                ..Default::default()};
            v.publication.check(service.clock.as_ref())?;
            return Ok(R::Observation(observation));
        }
        if v.value.blob_audit.is_some(){return Err(ReadFailure::Unavailable);}
        if request.original_blob_custody_counts {
            let [declared_revision,allocated,accepted]=v.value.custody_counts.ok_or(ReadFailure::Unavailable)?;
            let observation=wire::LanceDeclarationObservation{selection:Some(request),applied:Some(wire_log(v.applied)),
                observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                blob_custody_counts:Some(wire::LanceBlobCustodyCounts{declared_revision,allocated,accepted}),..Default::default()};
            v.publication.check(service.clock.as_ref())?;
            return Ok(R::Observation(observation));
        }
        if v.value.custody_counts.is_some(){return Err(ReadFailure::Unavailable);}
        use meta_protocol::source::lance::scalar_read::Decision;
        use wire::lance_scalar_planning_evidence::Decision as ResultKind;
        if v.value.scalar.is_some()!=request.ordinary_scalar_selection.is_some() {return Err(ReadFailure::Unavailable);}
        let original_quality_pin_sha256=match (v.value.quality,request.quality_selection.as_ref()){
            (Some(d),Some(q)) if d.as_slice()==q.pin_sha256.as_slice() && v.value.data.is_empty() => d.to_vec(),
            (None,Some(q)) if !q.original_preflight.is_empty() && v.value.data.is_empty()=>Vec::new(),
            (None,None)=>Vec::new(),
            _=>return Err(ReadFailure::Unavailable),
        };
        let closure_version = request.ordinary_scalar_selection.as_ref()
            .filter(|selection| selection.partition_closure).map(|selection| selection.source_version);
        if closure_version.is_some() != matches!(&v.value.scalar, Some(Decision::PartitionClosure { .. })) {
            return Err(ReadFailure::Unavailable);
        }
        let ordinary_scalar_plan=match v.value.scalar {
            Some(Decision::PartitionClosure { pin, members, digest }) => {
                let head = &v.value.head;
                if closure_version != Some(head.version) || head.version == 0 || v.value.name_revision.is_some()
                    || !head.source.dataset_uri.starts_with("s3://") || head.ordinary.is_none() || head.accepted.is_some()
                    || pin.len() > 8192 || !pin.starts_with(b"LSP1") || !v.value.data.is_empty()
                    || v.value.protected_policy.is_some() || members > 256 || (members == 0 && head.rows != 0)
                    || digest == [0; 32]
                {
                    return Err(ReadFailure::Unavailable);
                }
                Some(wire::LanceScalarPlanningEvidence {
                    decision: Some(ResultKind::OrdinaryPin(pin)),
                    partition_closure: Some(wire::LanceOrdinaryPartitionClosure {
                        members, membership_sha256: digest.to_vec(),
                    }),
                })
            }
            Some(Decision::Protected(hash))=>{
                if hash==[0;32] || !v.value.data.is_empty() || v.value.protected_policy.is_some() {return Err(ReadFailure::Unavailable);}
                let result=wire::LanceDeclarationObservation{selection:Some(request),applied:Some(wire_log(v.applied)),
                    observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                    ordinary_scalar_plan:Some(wire::LanceScalarPlanningEvidence{partition_closure:None,decision:Some(ResultKind::ProtectedPolicyRequired(hash.to_vec()))}),
                    ..Default::default()};
                v.publication.check(service.clock.as_ref())?;return Ok(R::Observation(result));
            }
            Some(Decision::Ordinary(pin))=>{
                if pin.len()>8192 || !pin.starts_with(b"LSP1") || !v.value.data.is_empty()
                    || v.value.head.ordinary.is_none() || v.value.head.accepted.is_some() || v.value.protected_policy.is_some() {
                    return Err(ReadFailure::Unavailable);}
                Some(wire::LanceScalarPlanningEvidence{partition_closure:None,decision:Some(ResultKind::OrdinaryPin(pin))})
            }
            Some(Decision::Indexed(pin))=>{
                if pin.len()>8192 || !pin.starts_with(b"LBP1") || !(2..=264).contains(&v.value.data.len())
                    || !v.value.head.source.dataset_uri.starts_with("oss://") || v.value.head.rows==0
                    || v.value.head.ordinary.is_none() || v.value.head.accepted.is_some() || v.value.protected_policy.is_some() {
                    return Err(ReadFailure::Unavailable);}
                Some(wire::LanceScalarPlanningEvidence{partition_closure:None,decision:Some(ResultKind::OrdinaryPin(pin))})
            }
            None=>None
        };
        let original_oss_btree_data_sha256=if request.original_oss_btree_ddl.is_some(){
            if v.value.head.accepted.is_some() || v.value.head.ordinary.is_none() || v.value.protected_policy.is_some() {
                return Err(ReadFailure::Unavailable);
            }
            meta_protocol::source::lance::official_btree::input::originals(&v.value.head.source,&v.value.data)
                .ok_or(ReadFailure::Unavailable)?.to_vec()
        }else{Vec::new()};
        let source = v.value.head.source;
        let protected=v.value.protected_policy.is_some();
        let frame=v.value.positive_blob.as_ref().and_then(|b|b.selected_frame.as_deref()).map(|r|wire::OriginalTaskFrameReference{
            provider:r.provider as u32,scope_sha256:r.scope_sha256.to_vec(),object_key:r.object_key.clone(),version_id:r.version_id.clone(),
            size_bytes:r.size_bytes as u64,content_sha256:r.content_sha256.to_vec(),
        });
        let blob_head=if protected {None} else {match (&v.value.head.accepted,v.value.positive_blob) {
            (Some(root),Some(owner)) if root.version==v.value.head.version&&v.value.head.ordinary.is_none()=>{
                let object=|r:&meta_protocol::object::ImmutableObjectRef|wire::LanceClosedDataFile{
                    object_key:r.object_key.clone(),version_id:r.version_id.clone(),size_bytes:r.size_bytes as u64,
                    sha256:r.content_sha256.to_vec(),
                };
                Some(wire::LanceBlobDeclarationHead{execution_id:owner.execution,fingerprint:root.membership_id.to_vec(),
                    manifest:Some(object(&root.manifest)),origin:Some(wire::LanceBlobRetentionOrigin{original_live_revision:None,
                        accepted_at:Some(wire_time(owner.origin.accepted_at)),accepted_revision:owner.origin.accepted_revision,
                        parent_fingerprint:owner.origin.parent_fingerprint.map_or_else(Vec::new,|h|h.to_vec()),
                        parent_pack_sha256:root.parent_pack_sha256.map_or_else(Vec::new,|h|h.to_vec()),
                        extent_pack:Some(object(&root.extent_pack)),pack_index_sha256:root.pack_index_sha256.to_vec(),pack_index_bytes:root.pack_index_bytes,
                    }),extent_root_sha256:root.extent_root_sha256.to_vec(),extent_row_root_sha256:root.extent_row_root_sha256.to_vec(),
                    member_count:root.extent_member_count,data_bytes:root.extent_data_bytes,blob_field_id:Some(root.blob_field_id),
                    semantic_schema_sha256:root.semantic_schema_sha256.to_vec(),native_metadata_sha256:root.native_metadata_sha256.to_vec()})
            }
            (None,None)=>None,
            _=>return Err(ReadFailure::Unavailable),
        }};
        let (manifest, commit_fingerprint, head_payload_sha256) = if protected {
            let m=match (&v.value.head.ordinary,&v.value.head.accepted){(Some(o),None)=>&o.manifest,(None,Some(o))=>&o.manifest,
                _=>return Err(ReadFailure::Unavailable)};
            (Some(wire::LanceClosedDataFile{object_key:m.object_key.clone(),version_id:m.version_id.clone(),size_bytes:m.size_bytes as u64,
                sha256:m.content_sha256.to_vec()}),Vec::new(),Vec::new())
        } else {match v.value.head.ordinary {
            None if blob_head.is_some()=>(None,Vec::new(),Vec::new()),
            None if v.value.head.version == 0 => (
                None,
                vec![],
                v.value.declaration.declaration_sha256.to_vec(),
            ),
            Some(root) if v.value.head.version > 0 => (
                Some(wire::LanceClosedDataFile {
                    object_key: root.manifest.object_key,
                    size_bytes: root.manifest.size_bytes as u64,
                    version_id: root.manifest.version_id,
                    sha256: root.manifest.content_sha256.to_vec(),
                }),
                root.fingerprint.to_vec(),
                root.payload_sha256.to_vec(),
            ),
            _ => return Err(ReadFailure::Unavailable),
        }};
        let name_binding = if let Some(applied_revision) = v.value.name_revision {
            if protected || blob_head.is_some() {return Err(ReadFailure::Unavailable);}
            Some(wire::lance_declaration_observation::NameBinding {
                original_table: source.table.table.clone(),
                current_table: request.table.clone(),
                table_uuid: source.table_uuid().map_err(|_| ReadFailure::Unavailable)?.to_vec(),
                declaration_sha256: v.value.declaration.declaration_sha256.to_vec(),
                applied_revision,
            })
        } else {None};
        let observation = wire::LanceDeclarationObservation {
            name_binding,
            compaction_members: None, original_oss_btree_data_sha256, maintenance,
            data_files: v.value.data.into_iter().map(|file| wire::LanceClosedDataFile {
                object_key: file.object_key,
                version_id: file.version_id,
                size_bytes: file.size_bytes as u64,
                sha256: file.content_sha256.to_vec(),
            }).collect(),
            original_sql_blob_release:None,original_sql_blob_field:None, original_extent_receipt_frame:frame,
            original_blob_version_audit:None, blob_custody_counts:None, ordinary_scalar_plan,original_quality_pin_sha256,protected_policy:v.value.protected_policy,
            blob_head,
            manifest,
            commit_fingerprint,
            head_payload_sha256,
            table_uuid: source
                .table_uuid()
                .map_err(|_| ReadFailure::Unavailable)?
                .to_vec(),
            physical_id: source.table_id,
            dataset_uri: source.dataset_uri,
            exact_storage_scope_sha256: source.exact_storage_scope_sha256.to_vec(),
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            declaration: v.value.declaration.document,
            generation: source.generation,
            head_revision: v.value.head.head_revision,
            version: v.value.head.version,
            row_count: if protected {0} else {v.value.head.rows},
            schema_sha256: v.value.head.schema_sha256.to_vec(),
            declaration_sha256: v.value.declaration.declaration_sha256.to_vec(),
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Observation(observation))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadLanceDeclarationResponse {
        result: Some(result),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admitted_dataset_logical_selector_only_resolves_its_metadata_not_members_or_blob() {
        let mut request = wire::ReadLanceDeclarationRequest {
            dataset_original: Some(wire::LanceDatasetOriginal {
                dataset_catalog: "lake".into(), dataset_schema: "s".into(), dataset_name: "training".into(),
                dataset_version: 2, owner: "held-source".into(), hold_sha256: vec![1;32], source_version: 1,
                membership_sha256: vec![2;32], manifest_sha256: vec![3;32], ..Default::default()
            }), ..Default::default()
        };
        assert!(dataset_original(&request).unwrap().is_some());
        request.dataset_original.as_mut().unwrap().include_members = true;
        assert!(dataset_original(&request).is_err());
        request.table_uuid = vec![9;16];
        request.physical_id = "physical".into();
        request.dataset_uri = "oss://bucket/physical.lance".into();
        assert!(dataset_original(&request).unwrap().is_some());
        request.table_uuid.clear();
        assert!(dataset_original(&request).is_err());
        request.physical_id.clear();
        request.dataset_uri.clear();
        let original = request.dataset_original.as_mut().unwrap();
        original.include_members = false;
        original.original_blob_read = Some(Default::default());
        assert!(dataset_original(&request).is_err());
    }

    #[test]
    fn original_blob_reader_only_resolves_physical_root_of_stable_uuid() {
        use wire::lance_blob_reader_selection::Exact;
        let mut request=wire::ReadLanceDeclarationRequest { table_uuid:vec![4;16], original_blob_reader:Some(
            wire::LanceBlobReaderSelection{exact:Some(Exact::RetainedRoot(true)),..Default::default()}), ..Default::default() };
        assert_eq!(selection_id(&request).unwrap(),[4;16]);
        for other in [Exact::RetainedRoot(false),Exact::Member(Default::default()), Exact::Ancestor(Default::default())] {
            request.original_blob_reader.as_mut().unwrap().exact=Some(other);
            assert!(selection_id(&request).is_err());
        }
        request.original_blob_reader.as_mut().unwrap().exact=Some(Exact::RetainedRoot(true));
        request.physical_id="foreign".into();
        assert!(selection_id(&request).is_err());
    }

    #[test]
    fn candidate_requires_physical_identity_and_cannot_request_retained_members() {
        use meta_protocol::command::{InstantValue, MetaScopeRoute};
        use meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE;
        let request = wire::ReadLanceDeclarationRequest {
            route: Some(crate::codec::wire_route(MetaScopeRoute {
                cluster_incarnation: b"cluster".to_vec(),
                group_id: b"root".to_vec(),
                scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                owner_epoch: 2,
                directory_revision: 3,
                authority_epoch: 4,
            })),
            absolute_deadline: Some(wire_time(InstantValue { epoch_second: 20, nano: 0 })),
            coordinator_id: "coordinator".into(),
            incarnation: "leader".into(),
            tenant: "tenant".into(),
            principal: "user".into(),
            catalog: "lake".into(),
            catalog_incarnation: "original".into(),
            catalog_revision: 1,
            authorization_revision: 2,
            schema: "s".into(),
            table: "t".into(),
            table_uuid: vec![7; 16],
            physical_id: "physical".into(),
            dataset_uri: "s3://bucket/dataset.lance".into(),
            compaction_candidate: Some(true),
            ..Default::default()
        };
        assert!(selection(&request, None, false).unwrap().2.exact_compaction_candidate());
        let mut by_name = request.clone();
        by_name.table_uuid.clear();
        by_name.physical_id.clear();
        by_name.dataset_uri.clear();
        assert!(selection(&by_name, None, false).is_err());
        let mut mixed = request.clone();
        mixed.original_version = 2;
        mixed.original_fingerprint = vec![3; 32];
        assert!(selection(&mixed, None, false).is_err());
        let mut ambiguous = request;
        ambiguous.compaction_candidate = Some(false);
        assert!(selection(&ambiguous, None, false).is_err());
    }

    #[test]
    fn lance_declaration_allows_name_or_complete_identity_only() {
        for fields in 0..8 {
            let request = wire::ReadLanceDeclarationRequest {
                table_uuid: if fields & 1 != 0 {
                    vec![7; 16]
                } else {
                    Vec::new()
                },
                physical_id: if fields & 2 != 0 {
                    "physical".into()
                } else {
                    String::new()
                },
                dataset_uri: if fields & 4 != 0 {
                    "s3://bucket/dataset".into()
                } else {
                    String::new()
                },
                ..Default::default()
            };
            match fields {
                0 => assert_eq!(selection_id(&request).unwrap(), [0; 16]),
                7 => {
                    assert_eq!(selection_id(&request).unwrap(), [7; 16]);
                    for uuid in [vec![0; 16], vec![1; 15], vec![1; 17]] {
                        let mut invalid = request.clone();
                        invalid.table_uuid = uuid;
                        assert!(selection_id(&invalid).is_err());
                    }
                }
                _ => assert!(selection_id(&request).is_err()),
            }
        }
    }

    #[test]
    fn exact_members_require_a_complete_physical_selector_and_publication() {
        for mask in 0..32 {
            let request = wire::ReadLanceDeclarationRequest {
                original_version: if mask & 1 != 0 { 1 } else { 0 },
                original_fingerprint: if mask & 2 != 0 { vec![3; 32] } else { Vec::new() },
                table_uuid: if mask & 4 != 0 { vec![7; 16] } else { Vec::new() },
                physical_id: if mask & 8 != 0 { "original".into() } else { String::new() },
                dataset_uri: if mask & 16 != 0 { "oss://bucket/original.lance".into() } else { String::new() },
                ..Default::default()
            };
            if mask & 3 == 0 {
                assert_eq!(original_members(&request).unwrap(), None);
            } else if mask == 31 {
                assert_eq!(original_members(&request).unwrap(), Some((1, [3; 32])));
            } else {
                assert!(original_members(&request).is_err());
            }
        }
    }
}
