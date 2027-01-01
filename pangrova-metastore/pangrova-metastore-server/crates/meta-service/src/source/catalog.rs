//! Catalog config transfer and managed Iceberg observations.
use super::codec::{decode, failure};
use super::transport::MAX_MANAGED_ICEBERG_RESPONSE_BYTES;
use super::SourceAuthorityService;
use crate::codec::{invalid, required, route, time, wire_route, wire_time};
use meta_protocol::rpc as wire;
use meta_raft::replica::ReadDeadline;
use meta_raft::replica::ReadFailure;
use tonic::{Response, Status};

pub(super) async fn read_config_transfer(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadCatalogConfigTransferRequest,
) -> Result<Response<wire::ReadCatalogConfigTransferResponse>, Status> {
    use meta_protocol::{
        source::catalog::CatalogConfigReadPurpose as P, source::input::FrameTransferPhase as F,
    };
    use wire::read_catalog_config_transfer_response::Result as R;

    let w = request;
    let absolute = time(required(
        w.status_deadline,
        "independent catalog transfer status deadline",
    )?)?;
    let purpose = match w.purpose {
        1 => P::LiveOriginalDdl,
        2 => P::OriginalStartedCustody,
        _ => return Err(invalid("explicit original transfer read purpose")),
    };
    let purpose_wire = w.purpose;
    let original = decode(required(
        w.original,
        "exact original catalog Reserve or Start",
    )?)?;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_catalog_config_transfer(original, purpose, certificate, d, service.clock.clone())
            .await?;
        let transfer = v.value;
        let start = match &transfer.phase {
            F::Reserved => None,
            F::Started { start_sha256 }
            | F::Acknowledged { start_sha256, .. }
            | F::Verified { start_sha256, .. } => Some(start_sha256.to_vec()),
        };
        let verified = if matches!(&transfer.phase, F::Verified { .. }) {
            Some(
                transfer
                    .descriptor()
                    .and_then(|d| d.commitment())
                    .map_err(|_| ReadFailure::Unavailable)?
                    .to_vec(),
            )
        } else {
            None
        };
        Ok(R::Observation(wire::CatalogConfigTransferObservation {
            route: Some(wire_route(v.route)),
            applied: Some(crate::codec::wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            cell_revision: Some(v.revision),
            purpose: purpose_wire,
            phase: Some(transfer.phase.number().into()),
            transfer_sha256: transfer
                .commitment()
                .map_err(|_| ReadFailure::Unavailable)?
                .to_vec(),
            canonical_immutable_target: transfer
                .canonical_target_bytes()
                .map_err(|_| ReadFailure::Unavailable)?,
            original_start_sha256: start,
            canonical_acknowledged_ref: transfer
                .canonical_acknowledged_ref_bytes()
                .map_err(|_| ReadFailure::Unavailable)?,
            verified_descriptor_sha256: verified,
            provider_policy_sha256: transfer.provider_policy_sha256.to_vec(),
            provider_acceptance_sha256: transfer.provider_acceptance_sha256.to_vec(),
            original_start_certificate_sha256: transfer
                .start_actor
                .as_ref()
                .map(|a| a.certificate_sha256.to_vec()),
            original_start_enrollment_revision: transfer
                .start_actor
                .as_ref()
                .map(|a| a.enrollment_revision),
        }))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadCatalogConfigTransferResponse {
        result: Some(result),
    }))
}

pub(super) async fn read_managed_iceberg(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadManagedIcebergCatalogRequest,
) -> Result<Response<wire::ReadManagedIcebergCatalogResponse>, Status> {
    use meta_protocol::managed::iceberg::{
        ManagedIcebergCatalogQuery as Q, PaimonSchemaPurpose as Purpose,
    };
    use wire::read_managed_iceberg_catalog_request::Query;
    use wire::read_managed_iceberg_catalog_response::Result as R;

    let w = request;
    let absolute = time(required(
        w.absolute_deadline,
        "exact managed Iceberg read deadline",
    )?)?;
    let target = route(required(w.route, "exact source route")?)?;
    let identifier = meta_protocol::managed::iceberg::MAX_IDENTIFIER_BYTES;
    if w.tenant.is_empty()
        || w.tenant.len() > identifier
        || w.tenant.contains('\0')
        || w.principal.is_empty()
        || w.principal.len() > identifier
        || w.principal.contains('\0')
        || w.catalog.is_empty()
        || w.catalog.len() > identifier
        || w.catalog.contains('\0')
    {
        return Err(invalid(
            "exact managed Iceberg catalog tenant/principal identity",
        ));
    }
    let namespace = |name: String| {
        if name.is_empty() || name.len() > identifier || name.contains('\0') {
            return Err(invalid("managed Iceberg namespace identity"));
        }
        Ok(name)
    };
    let revision = |value: Option<u64>| {
        value
            .filter(|v| *v > 0 && *v <= i64::MAX as u64)
            .ok_or_else(|| invalid("managed Iceberg authorization revision"))
    };
    let query = match required(w.query, "exact managed Iceberg read query")? {
        Query::RetainedIcebergOriginal(i) => {
            let exact=meta_protocol::managed::iceberg::RetainedOriginalQuery{
                namespace:i.namespace,table:i.table,table_uuid:i.table_uuid.try_into().map_err(|_|invalid("retained Iceberg UUID"))?,
                catalog_incarnation:i.catalog_incarnation,catalog_revision:i.catalog_revision,head_revision:i.expected_head_revision,
                snapshot:i.expected_snapshot,authorization_revision:i.authorization_revision,
            };
            exact.validate().map_err(|_|invalid("exact retained Iceberg source, head, snapshot and authorization"))?;
            Q::RetainedOriginal(exact)
        }
        Query::OrdinaryIcebergAppend(raw) => {
            let page=meta_protocol::managed::iceberg::OrdinaryAppendPage::decode(&raw).map_err(|_|invalid("ordinary Iceberg append cursor"))?;
            let scope=&page.owner.write.scope;
            if scope.target.tenant!=w.tenant||scope.principal!=w.principal||scope.target.catalog!=w.catalog
                ||page.owner.write.owner.coordinator_certificate_sha256!=certificate {
                return Err(invalid("ordinary Iceberg append identity"));
            }
            let name=scope.target.catalog.clone();let inc=scope.target.catalog_incarnation.clone();let rev=scope.catalog_revision;
            let response=async{
                let deadline=ReadDeadline::for_request(service.clock.as_ref(),absolute)?;
                let v=service.root.read_ordinary_iceberg_append(target,page,certificate,deadline,service.clock.clone()).await?;
                let response=wire::ReadManagedIcebergCatalogResponse{result:Some(R::Observation(wire::ManagedIcebergCatalogObservation{
                    route:Some(wire_route(v.route)),applied:Some(crate::codec::wire_log(v.applied)),
                    observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                    catalog:name,catalog_incarnation:inc,catalog_revision:rev,present:true,ordinary_iceberg_append:Some(v.value.exact),
                    ..Default::default()
                }))};
                if prost::Message::encoded_len(&response)>MAX_MANAGED_ICEBERG_RESPONSE_BYTES{return Err(ReadFailure::Unavailable)}
                v.publication.check(service.clock.as_ref())?;Ok(response)
            }.await.unwrap_or_else(|e|wire::ReadManagedIcebergCatalogResponse{result:Some(R::Unavailable(failure(e)))});
            return Ok(Response::new(response));
        }
        Query::OrdinaryIcebergPreparation(raw) => {
            let page=meta_protocol::managed::iceberg::OrdinaryAppendPreparation::decode(&raw).map_err(|_|invalid("ordinary Iceberg preparation"))?;
            let scope=&page.owner.write.scope;
            if scope.target.tenant!=w.tenant||scope.principal!=w.principal||scope.target.catalog!=w.catalog
                ||page.owner.write.owner.coordinator_certificate_sha256!=certificate {
                return Err(invalid("ordinary Iceberg append identity"));
            }
            let name=scope.target.catalog.clone();let inc=scope.target.catalog_incarnation.clone();let rev=scope.catalog_revision;
            let response=async{
                let deadline=ReadDeadline::for_request(service.clock.as_ref(),absolute)?;
                let v=service.root.read_ordinary_iceberg_preparation(target,page,certificate,deadline,service.clock.clone()).await?;
                let response=wire::ReadManagedIcebergCatalogResponse{result:Some(R::Observation(wire::ManagedIcebergCatalogObservation{
                    route:Some(wire_route(v.route)),applied:Some(crate::codec::wire_log(v.applied)),
                    observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                    catalog:name,catalog_incarnation:inc,catalog_revision:rev,present:true,ordinary_iceberg_preparation:Some(v.value.exact),
                    ..Default::default()
                }))};
                if prost::Message::encoded_len(&response)>MAX_MANAGED_ICEBERG_RESPONSE_BYTES{return Err(ReadFailure::Unavailable)}
                v.publication.check(service.clock.as_ref())?;Ok(response)
            }.await.unwrap_or_else(|e|wire::ReadManagedIcebergCatalogResponse{result:Some(R::Unavailable(failure(e)))});
            return Ok(Response::new(response));
        }

        Query::OrdinaryNativeOriginal(raw) => {
            let page=meta_protocol::managed::format::OrdinaryNativeQuery::decode(&raw).map_err(|_|invalid("ordinary native original"))?;
            let scope=&page.owner.write.scope;
            if scope.target.tenant!=w.tenant||scope.principal!=w.principal||scope.target.catalog!=w.catalog
                ||page.owner.write.owner.coordinator_certificate_sha256!=certificate {
                return Err(invalid("ordinary Iceberg append identity"));
            }
            let name=scope.target.catalog.clone();let inc=scope.target.catalog_incarnation.clone();let rev=scope.catalog_revision;
            let response=async{
                let deadline=ReadDeadline::for_request(service.clock.as_ref(),absolute)?;
                let v=service.root.read_ordinary_native_original(target,page,certificate,deadline,service.clock.clone()).await?;
                let response=wire::ReadManagedIcebergCatalogResponse{result:Some(R::Observation(wire::ManagedIcebergCatalogObservation{
                    route:Some(wire_route(v.route)),applied:Some(crate::codec::wire_log(v.applied)),
                    observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                    catalog:name,catalog_incarnation:inc,catalog_revision:rev,present:true,ordinary_native_original:Some(v.value.exact),
                    ..Default::default()
                }))};
                if prost::Message::encoded_len(&response)>MAX_MANAGED_ICEBERG_RESPONSE_BYTES{return Err(ReadFailure::Unavailable)}
                v.publication.check(service.clock.as_ref())?;Ok(response)
            }.await.unwrap_or_else(|e|wire::ReadManagedIcebergCatalogResponse{result:Some(R::Unavailable(failure(e)))});
            return Ok(Response::new(response));
        }

        Query::ManagedNativeSlot(raw) => {
            let page=meta_protocol::managed::format::ManagedNativeSlotQuery::decode(&raw).map_err(|_|invalid("native slot owner"))?;
            let write=&page.write;let id=&write.identity;
            if id.table.tenant!=w.tenant || write.principal!=w.principal || id.table.catalog!=w.catalog{
                return Err(invalid("managed native slot source differs"));
            }
            let name=id.table.catalog.clone();let inc=id.deployment_incarnation.clone();let rev=id.deployment_revision;
            let response=async{
                let deadline=ReadDeadline::for_request(service.clock.as_ref(),absolute)?;
                let v=service.root.read_managed_native_slot(target,page,certificate,deadline,service.clock.clone()).await?;
                let response=wire::ReadManagedIcebergCatalogResponse{result:Some(R::Observation(wire::ManagedIcebergCatalogObservation{
                    route:Some(wire_route(v.route)),applied:Some(crate::codec::wire_log(v.applied)),
                    observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                    catalog:name,catalog_incarnation:inc,catalog_revision:rev,present:true,managed_native_slot:Some(v.value.exact),
                    ..Default::default()
                }))};
                if prost::Message::encoded_len(&response)>MAX_MANAGED_ICEBERG_RESPONSE_BYTES{return Err(ReadFailure::Unavailable)}
                v.publication.check(service.clock.as_ref())?;Ok(response)
            }.await.unwrap_or_else(|e|wire::ReadManagedIcebergCatalogResponse{result:Some(R::Unavailable(failure(e)))});
            return Ok(Response::new(response));
        }
        Query::MaterializationNativeOriginal(raw)=>{
            use meta_protocol::managed::format::{PrivateNativePreparedQuery,PrivateNativeQuery};
            enum Request{Original(PrivateNativeQuery),Prepared(PrivateNativePreparedQuery)}
            let selected=match raw.first(){
                Some(1)=>Request::Original(PrivateNativeQuery::decode(&raw).map_err(|_|invalid("private native REDO"))?),
                Some(2)=>Request::Prepared(PrivateNativePreparedQuery::decode(&raw).map_err(|_|invalid("private native preparation"))?),
                _=>return Err(invalid("private materialization native selector")),
            };
            let owner=match &selected{Request::Original(q)=>&q.owner,Request::Prepared(q)=>&q.original.owner};
            if owner.coordinator_certificate_sha256!=certificate{return Err(invalid("private materialization native owner"))}
            let name=w.catalog.clone();
            let response=async{
                let deadline=ReadDeadline::for_request(service.clock.as_ref(),absolute)?;
                let v=match selected{
                    Request::Original(q)=>service.root.read_private_native_original(target,q,w.tenant,w.principal,w.catalog,certificate,deadline,service.clock.clone()).await?,
                    Request::Prepared(q)=>service.root.read_private_native_prepared(target,q,w.tenant,w.principal,w.catalog,certificate,deadline,service.clock.clone()).await?,
                };
                let response=wire::ReadManagedIcebergCatalogResponse{result:Some(R::Observation(wire::ManagedIcebergCatalogObservation{
                    route:Some(wire_route(v.route)),applied:Some(crate::codec::wire_log(v.applied)),
                    observed_at:Some(wire_time(v.observed)),observation_expires_at:Some(wire_time(v.expires_at)),
                    catalog:name,catalog_incarnation:v.value.catalog_incarnation,catalog_revision:v.value.catalog_revision,
                    present:true,materialization_native_original:Some(v.value.exact),..Default::default()
                }))};
                if prost::Message::encoded_len(&response)>MAX_MANAGED_ICEBERG_RESPONSE_BYTES{return Err(ReadFailure::Unavailable)}
                v.publication.check(service.clock.as_ref())?;Ok(response)
            }.await.unwrap_or_else(|e|wire::ReadManagedIcebergCatalogResponse{result:Some(R::Unavailable(failure(e)))});
            return Ok(Response::new(response));
        }
        Query::ListNamespaces(_) => Q::ListNamespaces,
        Query::VisibleNamespaces(v) => Q::VisibleNamespaces {
            authorization_revision: revision(v.authorization_revision)?,
        },
        Query::VisibleTables(v) => Q::VisibleTables {
            namespace: namespace(v.namespace)?,
            authorization_revision: revision(v.authorization_revision)?,
        },
        Query::Namespace(v) => Q::Namespace {
            namespace: namespace(v.namespace)?,
        },
        Query::ListTables(v) => Q::ListTables {
            namespace: namespace(v.namespace)?,
        },
        Query::TableById(v) => {
            let table_uuid: [u8; 16] = v
                .table_uuid
                .as_slice()
                .try_into()
                .map_err(|_| invalid("managed Iceberg table UUID"))?;
            if table_uuid == [0; 16] {
                return Err(invalid("managed Iceberg table UUID"));
            }
            Q::TableById { table_uuid }
        }
        Query::PaimonDrop(v) => Q::PaimonDrop {
            include_published: v.include_published,
            rename_table: v.rename_table,
            namespace: namespace(v.namespace)?,
            table: namespace(v.table)?,
            authorization_revision: revision(Some(v.authorization_revision))?,
        },
        Query::PaimonSchema(v) if v.quality_reader.is_some() => {
            if v.query_reader.is_some() || !v.private_dataset_owner.is_empty()
                || !v.private_issuer_query_id.is_empty() || !v.private_dataset_create_query_id.is_empty() {
                return Err(invalid("ambiguous Paimon quality owner"));
            }
            let raw = v.quality_reader.ok_or_else(|| invalid("missing original Paimon quality reader"))?;
            if !v.for_read || v.for_append || v.for_alter || v.retained_snapshot != 0
                || raw.pin_revision == 0 || raw.pin_revision > i64::MAX as u64 {
                return Err(invalid("ambiguous Paimon quality observation"));
            }
            let request = meta_protocol::source::paimon::quality_reader::Intent::decode(&raw.canonical_intent)
                .map_err(|_| invalid("invalid Paimon original quality child"))?;
            let original = &request.original;
            let pin: [u8;32] = raw.pin_sha256.try_into().map_err(|_| invalid("invalid quality pin digest"))?;
            if pin == [0;32] || original.table.schema != namespace(v.namespace)?
                || original.table.table != namespace(v.table)? { return Err(invalid("wrong Paimon original quality table")); }
            let purpose = if let Some(p) = v.publication {
                if p.table_uuid.as_slice() != original.uuid || p.authorization_revision != original.authorization_revision {
                    return Err(invalid("wrong Paimon quality continuation"));
                }
                Purpose::Publication { retained: Some(original.snapshot), ordinal: p.ordinal, table_uuid: original.uuid,
                    authorization_revision: p.authorization_revision, reference: p.published_reference.try_into()
                        .map_err(|_| invalid("Paimon quality published reference"))? }
            } else { Purpose::Dataset(original.snapshot) };
            Q::PaimonQualityReader { request: Box::new(request), revision: raw.pin_revision, pin, purpose }
        }
        Query::PaimonSchema(v) if v.query_reader.is_some() => {
            if !v.private_dataset_owner.is_empty() || !v.private_issuer_query_id.is_empty() { return Err(invalid("ambiguous Paimon owner")); }
            let raw = v.query_reader.ok_or_else(|| invalid("missing Paimon foreground reader"))?;
            if !v.for_read || v.for_append || v.for_alter || v.retained_snapshot != 0
                || raw.pin_revision == 0 || raw.pin_revision > i64::MAX as u64 {
                return Err(invalid("ambiguous Paimon foreground observation"));
            }
            let request = meta_protocol::source::paimon::reader::ReaderIntent::decode(&raw.canonical_intent)
                .map_err(|_| invalid("invalid Paimon original query"))?;
            let pin: [u8;32] = raw.pin_sha256.try_into().map_err(|_| invalid("invalid Paimon pin digest"))?;
            if pin == [0;32] || request.table.schema != namespace(v.namespace)?
                || request.table.table != namespace(v.table)? { return Err(invalid("wrong Paimon original table")); }
            let purpose = if let Some(p) = v.publication {
                if p.table_uuid.as_slice() != request.uuid || p.authorization_revision != request.authorization_revision {
                    return Err(invalid("wrong Paimon original continuation"));
                }
                Purpose::Publication { retained: Some(request.snapshot), ordinal: p.ordinal, table_uuid: request.uuid,
                    authorization_revision: p.authorization_revision, reference: p.published_reference.try_into()
                        .map_err(|_| invalid("Paimon published reference"))? }
            } else { Purpose::Dataset(request.snapshot) };
            Q::PaimonReader { request: Box::new(request), revision: raw.pin_revision, pin, purpose }
        }
        Query::PaimonSchema(v) => {
            let (namespace, table) = (namespace(v.namespace)?, namespace(v.table)?);
            let purpose = if let Some(page) = v.publication {
                if v.for_alter || v.for_append || v.for_read != (v.retained_snapshot != 0)
                    || v.retained_snapshot > i64::MAX as u64 || page.authorization_revision == 0 {
                    return Err(invalid("ambiguous Paimon publication request"));
                }
                Purpose::Publication {
                    retained: v.for_read.then_some(v.retained_snapshot),
                    ordinal: page.ordinal,
                    table_uuid: page
                        .table_uuid
                        .try_into()
                        .map_err(|_| invalid("Paimon table UUID"))?,
                    authorization_revision: page.authorization_revision,
                    reference: page
                        .published_reference
                        .try_into()
                        .map_err(|_| invalid("Paimon reference UUID"))?,
                }
            } else if v.retained_snapshot != 0 {
                if !v.for_read || v.for_alter || v.for_append || v.retained_snapshot > i64::MAX as u64 {
                    return Err(invalid("ambiguous retained Paimon observation"));
                }
                Purpose::Dataset(v.retained_snapshot)
            } else {
                match (v.for_alter, v.for_append, v.for_read) {
                    (false, false, false) => Purpose::Describe,
                    (true, false, false) => Purpose::Alter,
                    (false, true, false) => Purpose::Append,
                    (false, false, true) => Purpose::Read,
                    _ => return Err(invalid("ambiguous Paimon schema purpose")),
                }
            };
            if !v.private_dataset_create_query_id.is_empty() {
                let Purpose::Dataset(snapshot) = purpose else {return Err(invalid("private Dataset CREATE requires original metadata"))};
                if snapshot != 1 || v.private_dataset_create_query_id.len()!=36 || !v.private_issuer_query_id.is_empty()
                    || !meta_protocol::source::acl::PrivatePaimonDatasetGrant::canonical_owner(&v.private_dataset_owner) {
                    return Err(invalid("invalid private Dataset CREATE metadata cut"));
                }
                Q::PaimonPrivateDatasetCreate {namespace, table, snapshot, owner:v.private_dataset_owner, query_id:v.private_dataset_create_query_id}
            } else if !v.private_issuer_query_id.is_empty() {
                if !v.private_dataset_owner.is_empty() || v.private_issuer_query_id.len() != 36
                    || !matches!(purpose,Purpose::Append | Purpose::Publication { retained: None, .. }) { return Err(invalid("invalid private Paimon issuer")); }
                Q::PaimonPrivateWriter { namespace, table, query_id: v.private_issuer_query_id, purpose }
            } else if v.private_dataset_owner.is_empty() {
                Q::PaimonSchema { namespace, table, purpose }
            } else {
                if v.private_dataset_owner.len() > 128 || !matches!(purpose,
                    Purpose::Dataset(_) | Purpose::Publication { retained: Some(_), .. }) {
                    return Err(invalid("invalid private Paimon Dataset selection"));
                }
                Q::PaimonPrivateDataset { namespace, table, purpose, owner: v.private_dataset_owner }
            }
        }
        Query::Table(v) => {
            if v.namespace.is_empty()
                || v.namespace.len() > identifier
                || v.namespace.contains('\0')
                || v.table.is_empty()
                || v.table.len() > identifier
                || v.table.contains('\0')
            {
                return Err(invalid("managed Iceberg table identity"));
            }
            Q::Table {
                namespace: v.namespace,
                table: v.table,
            }
        }
    };
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let drop_projection = matches!(&query, Q::PaimonDrop { .. });
        let v = service
            .root
            .read_managed_iceberg_catalog(
                target,
                w.tenant,
                w.principal,
                w.catalog,
                query,
                certificate,
                d,
                service.clock.clone(),
            )
            .await?;
        let value = &v.value;
        let ddl_digest = if drop_projection {
            value.paimon_schema.as_ref().map(|schema| schema.ddl_digest())
                .transpose().map_err(|_| ReadFailure::Unavailable)?
        } else { None };
        let namespaces = value
            .namespaces
            .iter()
            .map(|n| wire::ManagedIcebergNamespaceObservation {
                namespace: n.namespace.clone(),
                properties: n
                    .properties
                    .iter()
                    .map(|(key, value)| wire::ManagedIcebergProperty {
                        key: key.clone(),
                        value: value.clone(),
                    })
                    .collect(),
                revision: n.revision,
            })
            .collect();
        let tables = value
            .tables
            .iter()
            .map(|t| wire::ManagedIcebergTableObservation {
                namespace: t.namespace.clone(),
                table: t.table.clone(),
                table_uuid: t.table_uuid.to_vec(),
                location: t.location.clone(),
                metadata_location: t.metadata_location.clone(),
                previous_metadata_location: t.previous_metadata_location.clone(),
                format_version: u32::from(t.format_version),
                head_revision: t.head_revision,
            })
            .collect();
        let (visible_namespaces, visible_tables) = match &value.visible_names {
            Some(projection) => match &projection.namespace {
                Some(namespace) => (
                    None,
                    Some(wire::ManagedIcebergTableNames {
                        authorization_revision: Some(projection.authorization_revision),
                        namespace: namespace.clone(),
                        names: projection.names.clone(),
                    }),
                ),
                None => (
                    Some(wire::ManagedIcebergNamespaceNames {
                        authorization_revision: Some(projection.authorization_revision),
                        names: projection.names.clone(),
                    }),
                    None,
                ),
            },
            None => (None, None),
        };
        let response = wire::ReadManagedIcebergCatalogResponse {
            result: Some(R::Observation(wire::ManagedIcebergCatalogObservation {
                route: Some(wire_route(v.route)),
                applied: Some(crate::codec::wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                observation_expires_at: Some(wire_time(v.expires_at)),
                ordinary_iceberg_append: None,
                ordinary_iceberg_preparation: None,
                ordinary_native_original: None,
                materialization_native_original:None,managed_native_slot:None,
                retained_iceberg_original: value.retained_original.as_deref().map(retained_original_wire).transpose()?,
                catalog: value.catalog.clone(),
                catalog_incarnation: value.catalog_incarnation.clone(),
                catalog_revision: value.catalog_revision,
                present: value.present,
                visible_namespaces,
                visible_tables,
                paimon_drop: value.paimon_schema.as_ref().zip(ddl_digest).map(|(schema, digest)| {
                    let d = &schema.declaration;
                    wire::ManagedPaimonDropObservation {
                        published: schema.drop_head.as_ref().map(|head| wire::ManagedPaimonDropHead {
                            applied_revision: head.applied,
                            snapshot_id: head.snapshot,
                            published_reference: head.reference.0.to_vec(),
                            publication_sha256: head.digest.to_vec(),
                        }),
                        namespace: schema.current_name.schema.clone(),
                        table: schema.current_name.table.clone(),
                        table_uuid: d.uuid.to_vec(),
                        declaration_sha256: digest.to_vec(),
                        schema_revision: schema.schema_revision,
                        authorization_revision: schema.authorization_revision,
                    }
                }),
                paimon_schema: value.paimon_schema.as_ref().filter(|_| !drop_projection).map(|schema| {
                    let d = &schema.declaration;
                    wire::ManagedPaimonSchemaObservation {
                        raw_read: schema.raw_read,
                        read_policy: schema.read_policy.as_ref().map(|p| wire::ManagedPaimonReadPolicy {
                            row_filter: p.row_filter.clone(),
                            columns: p.columns.iter().map(|c| wire::ManagedPaimonReadColumn {
                                field_id: c.field_id,
                                name: c.name.clone(),
                                readable: c.readable,
                                mask: c.mask.clone(),
                            }).collect(),
                        }),
                        namespace: schema.current_name.schema.clone(),
                        table: schema.current_name.table.clone(),
                        table_uuid: d.uuid.to_vec(),
                        root: d.root.clone(),
                        storage_namespace_sha256: d.storage_namespace_sha256.to_vec(),
                        native_namespace: d.native_namespace.clone(),
                        schema_id: schema.schema_id,
                        fingerprint: schema.fingerprint.to_vec(),
                        schema_sha256: schema.schema_sha256.to_vec(),
                        schema_json: schema.schema_json.clone(),
                        declaration_sha256: schema.declaration_sha256.to_vec(),
                        authorization_revision: schema.authorization_revision,
                        reference_revision: schema.reference_revision.0.to_vec(),
                        schema_revision: schema.schema_revision,
                        publication: schema
                            .publication
                            .as_ref()
                            .map(|p| wire::ManagedPaimonPage {
                                published_reference: p.reference.0.to_vec(),
                                parent_reference: p.parent.0.to_vec(),
                                snapshot_id: p.snapshot,
                                compact:p.compact,
                                applied_revision: p.applied,
                                commit_fingerprint: p.fingerprint.to_vec(),
                                request_sha256: p.request_sha256.to_vec(),
                                membership_sha256: p.membership.to_vec(),
                                request_size: p.request_size,
                                member_count: p.member_count,
                                ordinal: p.ordinal,
                                request_chunk: p.chunk.clone(),
                                immutable_members: p.members.clone(),
                            }),
                    }
                }),
                namespaces,
                tables,
            })),
        };
        if prost::Message::encoded_len(&response) > MAX_MANAGED_ICEBERG_RESPONSE_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        v.publication.check(service.clock.as_ref())?;
        Ok::<_, ReadFailure>(response)
    }
    .await
    .unwrap_or_else(|e| wire::ReadManagedIcebergCatalogResponse {
        result: Some(R::Unavailable(failure(e))),
    });
    Ok(Response::new(result))
}

fn retained_original_wire(o:&meta_protocol::managed::iceberg::RetainedOriginal)->Result<wire::ManagedIcebergRetainedOriginal,ReadFailure>{
    o.validate().map_err(|_|ReadFailure::Unavailable)?;
    let (q,t)=(&o.query,&o.table);
    Ok(wire::ManagedIcebergRetainedOriginal{
        selection:Some(wire::ManagedIcebergRetainedOriginalQuery{namespace:q.namespace.clone(),table:q.table.clone(),
            table_uuid:q.table_uuid.to_vec(),catalog_incarnation:q.catalog_incarnation.clone(),catalog_revision:q.catalog_revision,
            expected_head_revision:q.head_revision,expected_snapshot:q.snapshot,authorization_revision:q.authorization_revision}),
        retained:Some(wire::ManagedIcebergTableObservation{namespace:t.namespace.clone(),table:t.table.clone(),table_uuid:t.table_uuid.to_vec(),
            location:t.location.clone(),metadata_location:t.metadata_location.clone(),previous_metadata_location:t.previous_metadata_location.clone(),
            format_version:t.format_version.into(),head_revision:t.head_revision}),
        canonical_metadata_ref:o.metadata_wire().map_err(|_|ReadFailure::Unavailable)?,
        membership_sha256:o.native.as_ref().map(|n|n.membership.to_vec()),source_policy_sha256:o.policy.to_vec(),stable_table_sha256:o.native.as_ref().map(|n|n.stable.to_vec()),
        accepted_fingerprint:o.native.as_ref().map(|n|n.fingerprint.to_vec()),sequence:o.native.as_ref().map_or(0,|n|n.sequence),
        native_membership_evidence:o.native.as_ref().map(|n|n.evidence.clone()),
    })
}
