// SPDX-License-Identifier: Apache-2.0
//! Bounded maintenance discovery and exact original-work reconciliation.
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::{
    rpc as wire,
    source::{
        generated::{Publication, Query, Selection},
        input::FrameTransferPhase,
    },
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};

fn publication(row: &Publication) -> wire::GeneratedPublication {
    let target = &row.manifest.target;
    let (start, version) = match &row.phase {
        FrameTransferPhase::Reserved => (None, None),
        FrameTransferPhase::Started { start_sha256 } => (Some(start_sha256.to_vec()), None),
        FrameTransferPhase::Acknowledged {
            start_sha256,
            revision,
        }
        | FrameTransferPhase::Verified {
            start_sha256,
            revision,
        } => (
            Some(start_sha256.to_vec()),
            Some(revision.version_id.clone()),
        ),
    };
    wire::GeneratedPublication {
        phase: if row.published.is_some() {
            5
        } else {
            u32::from(row.phase.number())
        },
        revision: row.latest().index,
        build_sha256: row.manifest.build.to_vec(),
        provider: target.provider as u32,
        scope_sha256: target.scope_sha256.to_vec(),
        object_key: target.object_key.clone(),
        size_bytes: target.size_bytes,
        content_sha256: target.content_sha256.to_vec(),
        start_sha256: start,
        version,
    }
}

fn work(selected: Selection) -> wire::GeneratedWorkEntry {
    wire::GeneratedWorkEntry {
        query: selected.work.owner.execution_id,
        principal: selected.principal,
        catalog: selected.catalog,
        catalog_incarnation: selected.incarnation,
        catalog_revision: selected.catalog_revision,
        schema: selected.namespace,
        table: selected.table,
        table_uuid: selected.work.table_uuid.to_vec(),
        head_revision: selected.work.head_revision,
        proposal_sha256: selected.work.proposal_sha256.to_vec(),
        fingerprint: selected.fingerprint.to_vec(),
        declaration_sha256: selected.declaration.to_vec(),
        metadata_sha256: selected.metadata.to_vec(),
        snapshot_id: selected.snapshot_id,
        publication: selected.slot.as_deref().map(publication),
    }
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadGeneratedWorkRequest,
) -> Result<Response<wire::ReadGeneratedWorkResponse>, Status> {
    use wire::read_generated_work_response::Result as R;
    let target = route(required(request.route.clone(), "generated work route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "generated work deadline",
    )?)?;
    let holder = crate::registry::fence(required(request.holder.clone(), "maintenance process")?)?;
    let term = required(request.epoch, "maintenance term")?;
    let scope = super::generated_cursors::Scope(certificate, target.clone(), holder.clone(), term);
    let prior = request
        .active_tenants
        .as_ref()
        .and_then(|v| v.after.clone());
    let tenant_point = if let Some(t) = &prior {
        if t.len() != 32 {
            return Err(invalid("invalid generated tenant continuation"));
        }
        match service.generated_cursors.resolve(t, &scope) {
            Ok(v) => Some(v),
            Err(e) => {
                return Ok(Response::new(wire::ReadGeneratedWorkResponse {
                    result: Some(R::Unavailable(failure(e))),
                }))
            }
        }
    } else {
        None
    };
    let query = Query {
        holder,
        term,
        tenants: request.active_tenants.as_ref().map(|_| {
            meta_protocol::source::generated::TenantScan {
                after: tenant_point,
            }
        }),
        tenant: request.tenant.clone(),
        query: request.query.clone(),
        after: request
            .after
            .as_deref()
            .map(|cursor| {
                cursor
                    .try_into()
                    .map_err(|_| invalid("generated work cursor"))
            })
            .transpose()?,
    };
    if query.validate().is_err()
        || target.scope_id != meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
    {
        return Err(invalid("invalid generated work selection"));
    }
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_generated_work(target, query, certificate, d, service.clock.clone())
            .await?;
        v.publication.check(service.clock.as_ref())?;
        let next_tenants = v
            .value
            .next_tenants
            .map(|point| {
                service
                    .generated_cursors
                    .save(scope, v.value.revision, point, prior.as_deref())
            })
            .transpose()?;
        let page = wire::GeneratedWorkPage {
            active_tenants: v.value.tenants,
            next_tenants,
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            authorization_revision: v.value.revision,
            entries: v.value.rows.into_iter().map(work).collect(),
            next: v.value.next.map(|id| id.to_vec()),
        };
        v.publication.check(service.clock.as_ref())?;
        Ok::<_, ReadFailure>(R::Page(page))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadGeneratedWorkResponse {
        result: Some(result),
    }))
}
