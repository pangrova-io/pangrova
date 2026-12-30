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
    if uuid == [0; 16]
        || [&request.physical_id, &request.dataset_uri]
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
    let query = Query {
        original: original_members(request)?,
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
    if query.maintenance.is_some() && (query.by_name() || query.original.is_some()) {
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
        3 => Purpose::DropTable,
        4 => Purpose::CreateTable,
        _ => return Err(invalid("unknown Lance namespace purpose")),
    };
    let (target, absolute, selected) = selection(original, None, change != Purpose::DropTable)?;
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
            table: value.table.map(|t| wire::lance_namespace_observation::Table {
                uuid: t.uuid.to_vec(), version: t.version, declaration_sha256: t.declaration.to_vec(),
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
    let (target, absolute, query) = selection(selected, None, false)?;
    if !query.by_name() || request.version == 0 || request.version > i64::MAX as u64 {
        return Err(invalid("invalid Lance Blob acceptance selection"));
    }
    let original = match request.original.as_ref() {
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
            accepted_at: Some(wire_time(proof.origin.accepted_at)), accepted_revision: proof.origin.accepted_revision,
            parent_fingerprint: proof.origin.parent_fingerprint.map_or_else(Vec::new, |v| v.to_vec()),
            parent_pack_sha256: proof.parent_pack.map_or_else(Vec::new, |v| v.to_vec()),
            extent_pack: Some(wire::LanceClosedDataFile { object_key: proof.pack.object_key,
                version_id: proof.pack.version_id, size_bytes: proof.pack.size_bytes as u64,
                sha256: proof.pack.content_sha256.to_vec() }),
            pack_index_sha256: proof.index.to_vec(), pack_index_bytes: proof.index_bytes,
        });
        let response = wire::LanceBlobAcceptance {
            retention_origin,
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

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadLanceDeclarationRequest,
    maintenance: Option<wire::ReadLanceMaintenanceSourceRequest>,
) -> Result<Response<wire::ReadLanceDeclarationResponse>, Status> {
    use wire::read_lance_declaration_response::Result as R;
    let (target, absolute, query) = selection(&request, maintenance.as_ref(), false)?;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_lance_declaration(target, query, certificate, d, service.clock.clone())
            .await?;
        let source = v.value.head.source;
        let (manifest, commit_fingerprint, head_payload_sha256) = match v.value.head.ordinary {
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
        };
        let observation = wire::LanceDeclarationObservation {
            maintenance,
            data_files: v.value.data.into_iter().map(|file| wire::LanceClosedDataFile {
                object_key: file.object_key,
                version_id: file.version_id,
                size_bytes: file.size_bytes as u64,
                sha256: file.content_sha256.to_vec(),
            }).collect(),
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
            row_count: v.value.head.rows,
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
