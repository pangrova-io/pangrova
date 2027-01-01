// SPDX-License-Identifier: Apache-2.0
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::rpc as wire;
use meta_protocol::source::security_audit::AuditQuery;
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadSecurityAuditRequest,
) -> Result<Response<wire::ReadSecurityAuditResponse>, Status> {
    use wire::read_security_audit_response::Result as R;
    let target = route(required(request.route.clone(), "security audit route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "security audit deadline",
    )?)?;
    let query = AuditQuery {
        principal: request.principal.clone(),
        event_type: request.event_type.clone(),
        from: request.from.map(time).transpose()?,
        through: request.through.map(time).transpose()?,
        limit: request.limit as usize,
        at_revision: request.at_revision,
        after: request.after.clone(),
    };
    if !query.valid() {
        return Err(invalid("invalid security audit criteria"));
    }
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_security_audit(target, query, certificate, d, service.clock.clone())
            .await?;
        let mut events = Vec::new();
        for (revision, event) in v.value.events {
            let digest = event.digest().map_err(|_| ReadFailure::Unavailable)?;
            events.push(wire::SecurityAuditRecord {
                event_id: event.header.id,
                at: Some(wire_time(event.header.at)),
                event_type: event.header.event_type,
                principal: event.header.principal,
                frozen_body: event.body,
                event_sha256: digest.to_vec(),
                revision,
            });
        }
        let page = wire::SecurityAuditPage {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            at_revision: v.value.at_revision,
            events,
            next: v.value.next,
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Page(page))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadSecurityAuditResponse {
        result: Some(result),
    }))
}
