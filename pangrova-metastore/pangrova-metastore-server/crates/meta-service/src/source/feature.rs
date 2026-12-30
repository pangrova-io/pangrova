// SPDX-License-Identifier: Apache-2.0
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::{rpc as wire, source::feature::Key};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use sha2::{Digest, Sha256};
use tonic::{Response, Status};

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadFeatureCatalogRequest,
) -> Result<Response<wire::ReadFeatureCatalogResponse>, Status> {
    use wire::read_feature_catalog_response::Result as R;
    let target = route(required(request.route.clone(), "name route")?)?;
    let absolute = time(required(request.absolute_deadline, "name deadline")?)?;
    let key = Key {
        tenant: request.tenant.clone(),
        catalog: request.catalog.clone(),
        schema: request.schema.clone(),
        name: request.name.clone(),
        version: request.version,
        export: request.export_generation.clone(),
    };
    key.key(1)
        .map_err(|_| invalid("invalid Feature Catalog key"))?;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_feature_catalog(target, key, certificate, d, service.clock.clone())
            .await?;
        let (revision, canonical_row, row_sha256) = match v.value {
            Some((revision, row)) => {
                let data = row.canonical().map_err(|_| ReadFailure::Unavailable)?;
                let digest = Sha256::digest(&data).to_vec();
                (revision, data, digest)
            }
            None => (0, Vec::new(), Vec::new()),
        };
        let observation = wire::FeatureCatalogObservation {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            revision,
            canonical_row,
            row_sha256,
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Observation(observation))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadFeatureCatalogResponse {
        result: Some(result),
    }))
}
