//! Authenticated preview, observation and admission of coverage extensions.
use super::*;
use crate::backup::codec::coverage::{coverage_reconcile, coverage_start, wire_coverage_admission};
use meta_raft::node::CoverageExtensionAuthorityClaim;
impl BackupAuthorityService {
    pub(super) async fn observe_coverage_extension(
        &self,
        request: Request<wire::MetaCoverageExtensionAuthorityRequest>,
    ) -> Result<Response<wire::MetaCoverageExtensionAuthorityObservation>, Status> {
        use wire::{
            meta_coverage_extension_authority_observation::Selected,
            meta_coverage_extension_authority_request::Purpose,
        };
        let provider = certificate(&request)?;
        let raw = request.into_inner();
        let caller = hash(raw.original_peer_certificate_sha256.clone())?;
        let claim = match required(raw.purpose.clone(), "exact coverage extension purpose")? {
            Purpose::PreviewStarted(s) => {
                CoverageExtensionAuthorityClaim::Preview(coverage_start(Some(s))?)
            }
            Purpose::ReconcileAdmitted(r) => {
                CoverageExtensionAuthorityClaim::Reconcile(coverage_reconcile(r)?)
            }
        };
        let (deadline, clock) = self.operation(claim.absolute_deadline())?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("root provider admission bound"))?;
        let is_preview = matches!(&claim, CoverageExtensionAuthorityClaim::Preview(_));
        let (obs, publication) = self
            .root
            .read_coverage_extension_authority(claim, provider, caller, deadline, clock.clone())
            .await
            .map_err(status)?;
        let p = obs.provider;
        let selected = match (is_preview, obs.preview_claim_id) {
            (true, Some(claim_id)) => Selected::PreviewStarted(wire::MetaBackupProviderPreview {
                claim_id: claim_id.to_vec(),
                provider_certificate_sha256: p.certificate_sha256.to_vec(),
                provider_enrollment_revision: Some(p.enrollment_revision),
                provider_enrollment_sha256: p.enrollment_sha256.to_vec(),
                permanent_process_sha256: p.process_sha256.to_vec(),
            }),
            (false, None) => {
                Selected::CurrentReadOnlyObserver(wire::MetaCoverageExtensionObserver {
                    certificate_sha256: p.certificate_sha256.to_vec(),
                    enrollment_revision: Some(p.enrollment_revision),
                    enrollment_sha256: p.enrollment_sha256.to_vec(),
                    permanent_process_sha256: p.process_sha256.to_vec(),
                })
            }
            _ => return Err(status(ReadFailure::Unavailable)),
        };
        let response = wire::MetaCoverageExtensionAuthorityObservation {
            request: Some(raw),
            observed_applied: Some(wire_log(obs.applied)),
            expires_at: Some(wire_time(obs.expires_at)),
            selected: Some(selected),
            provider_logical_id: obs.provider_logical_id,
            provider_process_incarnation: obs.provider_process_incarnation,
        };
        publication.check(clock.as_ref()).map_err(status)?;
        Ok(Response::new(response))
    }
    pub(super) async fn admit_current_coverage_extension(
        &self,
        request: Request<wire::MetaCoverageExtensionAdmitRequest>,
    ) -> Result<Response<wire::MetaCoverageExtensionAdmitResponse>, Status> {
        let provider = certificate(&request)?;
        let raw = request.into_inner();
        let caller = hash(raw.original_peer_certificate_sha256)?;
        let original = raw.original_start.clone();
        let claim = coverage_start(raw.original_start)?;
        let claim_id = hash(raw.claim_id)?;
        let revision = required(
            raw.provider_enrollment_revision,
            "current provider enrollment revision",
        )?;
        let (deadline, clock) = self.operation(claim.absolute_deadline)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("root provider admission bound"))?;
        let admitted = self
            .root
            .admit_coverage_extension(
                claim,
                provider,
                caller,
                claim_id,
                revision,
                deadline,
                clock.clone(),
            )
            .await
            .map_err(status)?;
        let response = wire::MetaCoverageExtensionAdmitResponse {
            original_start: original,
            admission: Some(wire_coverage_admission(admitted.admission)),
            admitted_progress_sha256: admitted.admitted_progress.to_vec(),
            expires_at: Some(wire_time(admitted.expires_at)),
            provider_logical_id: admitted.provider_logical_id,
            provider_process_incarnation: admitted.provider_process_incarnation,
        };
        check_admitted(admitted.publication, clock.as_ref())?;
        Ok(Response::new(response))
    }
}
