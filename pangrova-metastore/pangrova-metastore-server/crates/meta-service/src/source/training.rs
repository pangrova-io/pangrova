// SPDX-License-Identifier: Apache-2.0
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::{rpc as wire, source::training::Key};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use sha2::{Digest, Sha256};
use tonic::{Response, Status};

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadTrainingDatasetRequest,
) -> Result<Response<wire::ReadTrainingDatasetResponse>, Status> {
    use wire::read_training_dataset_response::Result as R;
    let target = route(required(request.route.clone(), "dataset route")?)?;
    let absolute = time(required(request.absolute_deadline, "dataset deadline")?)?;
    let key = Key {
        tenant: request.tenant.clone(),
        catalog: request.catalog.clone(),
        schema: request.schema.clone(),
        dataset: request.dataset.clone(),
        version: request.version,
    };
    use meta_protocol::source::training::Selection;
    use wire::read_training_dataset_request::Selector;
    let empty = key.version == 0
        && key.catalog.is_empty()
        && key.schema.is_empty()
        && key.dataset.is_empty();
    if let Some(Selector::OriginalAncestor(scope)) = request.selector.as_ref() {
        let d = required(scope.original_target.clone(),"original target dataset")?;
        let hash = |v:&[u8]| -> Result<[u8;32],Status> {
            v.try_into().map_err(|_| invalid("invalid original Dataset ancestor digest"))
        };
        let selected=meta_protocol::source::training::ordinary::Ancestor{
            target:Key{tenant:d.tenant,catalog:d.catalog,schema:d.schema,dataset:d.name,version:d.version},
            ancestor:key, execution:scope.execution_id.clone(), lease:hash(&scope.original_lease_sha256)?,
            target_manifest:hash(&scope.original_target_manifest_sha256)?, manifest:hash(&scope.ancestor_manifest_sha256)?,
            hold:hash(&scope.ancestor_source_hold_sha256)?,
        };
        selected.validate().map_err(|_|invalid("invalid original Dataset ancestor"))?;
        let result=async {
            let deadline=ReadDeadline::for_request(service.clock.as_ref(),absolute)?;
            let v=service.root.read_original_dataset_ancestor(target,selected,certificate,deadline,service.clock.clone()).await?;
            let (revision,expiry)=v.value.ok_or(ReadFailure::Unavailable)?;
            let valid_through=v.expires_at.min(expiry);
            if valid_through<=v.observed {return Err(ReadFailure::Unavailable)}
            v.publication.check(service.clock.as_ref())?;
            Ok(R::OriginalAncestor(wire::DatasetAncestorQualification{selection:Some(request),
                applied:Some(wire_log(v.applied)),observed_at:Some(wire_time(v.observed)),
                valid_through:Some(wire_time(valid_through)),authorization_revision:revision,exact_qualified:true}))
        }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));
        return Ok(Response::new(wire::ReadTrainingDatasetResponse{result:Some(result)}))
    }
    let key = match request.selector.as_ref() {
        None => Selection::Exact(key),
        Some(Selector::PhysicalSnapshot(true)) => Selection::PhysicalSnapshot(key),
        Some(Selector::NextRow(true)) => Selection::Next(if empty && key.tenant.is_empty() {
            None
        } else {
            Some(key)
        }),
        Some(Selector::ReadId(id)) if empty && key.tenant.is_empty() => Selection::Read(id.clone()),
        Some(Selector::PaimonOwner(id)) if empty && key.tenant.is_empty() => Selection::PaimonOwner(id.clone()),
        Some(Selector::ExportJob(job)) if empty => Selection::Job(key.tenant, job.clone()),
        _ => return Err(invalid("invalid Training Dataset selector")),
    };
    key.validate()
        .map_err(|_| invalid("invalid Training Dataset key"))?;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_training_dataset(target, key, certificate, d, service.clock.clone())
            .await?;
        let (
            revision,
            canonical_row,
            row_sha256,
            read_authorized,
            execution_retired,
            authorization_revision,
            lineage_available,
            physical_read_authorized,
            cancelled_receipt_count,failed_receipt_count,published_export_drained,
        ) = match v.value {
            Some(observed) => {
                let data = observed.row.canonical().map_err(|_| ReadFailure::Unavailable)?;
                let digest = Sha256::digest(&data).to_vec();
                (
                    observed.revision,
                    data,
                    digest,
                    observed.read_authorized,
                    observed.execution_retired,
                    observed.authorization_revision,
                    observed.lineage_available,
                    observed.physical_read_authorized,
                    observed.cancelled_receipt_count,observed.failed_receipt_count,observed.published_export_drained,
                )
            }
            None => (0, Vec::new(), Vec::new(), false, false, 0, false, false, None, None, false),
        };
        let observation = wire::TrainingDatasetObservation {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            revision,
            canonical_row,
            row_sha256,
            read_authorized,
            execution_retired,
            authorization_revision,
            lineage_available,
            physical_read_authorized,
            cancelled_receipt_count,failed_receipt_count,published_export_drained,
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Observation(observation))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadTrainingDatasetResponse {
        result: Some(result),
    }))
}
