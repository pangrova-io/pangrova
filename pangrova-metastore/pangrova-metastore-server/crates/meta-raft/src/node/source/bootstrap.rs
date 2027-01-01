use crate::node::RunningGroup;
use crate::replica::source::bootstrap::CatalogConfigQualificationOriginal;
use crate::replica::{
    read::deadline::ReadDeadline,
    source::{authority::SourceCaller, bootstrap},
    ReadFailure, TrustedReadClock,
};
use meta_protocol::{
    command::{MetaScopeRoute, TypedCommand, TypedResponse},
    receipt::archive::retention::ArchiveAdmissionEvidence,
    root::actor::RootActorRejection,
    source::bootstrap::command::{SourceBootstrapCommand, SourceBootstrapIntent},
    source::publication::{SourceIntent, SourceIntentPreimage},
};
use std::sync::Arc;
impl RunningGroup {
    async fn cold_source_qualification(
        &self,
        original: &CatalogConfigQualificationOriginal,
        resolve: bool,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
        expected_actor: &meta_protocol::receipt::admission::ReceiptAdmissionActorCut,
        expected_activation: u64,
    ) -> Result<
        (
            ReadDeadline,
            Arc<dyn TrustedReadClock>,
            Option<ArchiveAdmissionEvidence>,
        ),
        ReadFailure,
    > {
        let preimage = SourceIntentPreimage {
            scope_id: original.route.scope_id.clone(),
            operation_id: original.operation_id.clone(),
            absolute_deadline: original.absolute_deadline,
            intent: SourceIntent::QualifyCatalogConfig(original.qualification.clone()),
        };
        if preimage
            .digest()
            .map_err(|_| ReadFailure::PermissionDenied)?
            != original.intent_sha256
        {
            return Err(ReadFailure::PermissionDenied);
        }
        self.cold_source_evidence(
            original.route.clone(),
            certificate,
            meta_protocol::receipt::admission::ReceiptAdmissionIntent::SourceAuthority {
                preimage: Box::new(preimage),
                resolve,
            },
            deadline,
            clock,
            expected_actor,
            expected_activation,
        )
        .await
    }
    /// A preflight rejection has no committed revision. Keep it separate from
    /// both a completed command response and a failure to read the selected view.
    pub async fn mutate_source_bootstrap(
        &self,
        root_route: MetaScopeRoute,
        intent: SourceBootstrapIntent,
        archive_evidence: Option<
            meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence,
        >,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Result<TypedResponse, RootActorRejection>, ReadFailure> {
        let (mut deadline, mut clock) = (deadline, clock);
        let (activation, observed, proof) = match bootstrap::prepare(
            &self.raft,
            root_route.clone(),
            intent.clone(),
            archive_evidence,
            SourceCaller::initial(certificate),
            deadline,
            clock.clone(),
        )
        .await?
        {
            bootstrap::SourceBootstrapPrepared::Known(r) => {
                return Ok(Ok(TypedResponse::SourceAuthority(r)))
            }
            bootstrap::SourceBootstrapPrepared::Rejected(reason) => return Ok(Err(reason)),
            bootstrap::SourceBootstrapPrepared::New {
                activation,
                observed,
                proof,
            } => (activation, observed, proof),
            bootstrap::SourceBootstrapPrepared::Cold {
                intent: cold,
                actor,
                activation_version,
            } => {
                let target_route = cold.target_route.clone();
                let (bounded, accumulated, evidence) = self
                    .cold_source_bootstrap(
                        target_route,
                        cold,
                        false,
                        certificate,
                        deadline,
                        clock,
                        &actor,
                        activation_version,
                    )
                    .await?;
                deadline = bounded;
                clock = accumulated;
                match bootstrap::prepare(
                    &self.raft,
                    root_route.clone(),
                    intent.clone(),
                    evidence,
                    SourceCaller::resume(certificate, actor, activation_version),
                    deadline,
                    clock.clone(),
                )
                .await?
                {
                    bootstrap::SourceBootstrapPrepared::Known(r) => {
                        return Ok(Ok(TypedResponse::SourceAuthority(r)))
                    }
                    bootstrap::SourceBootstrapPrepared::Rejected(reason) => return Ok(Err(reason)),
                    bootstrap::SourceBootstrapPrepared::New {
                        activation,
                        observed,
                        proof,
                    } => (activation, observed, proof),
                    bootstrap::SourceBootstrapPrepared::Cold { .. } => {
                        return Err(ReadFailure::Unavailable)
                    }
                }
            }
        };
        let command =
            SourceBootstrapCommand::from_intent(&intent, root_route, observed, activation, proof)
                .map_err(|_| ReadFailure::PermissionDenied)?;
        self.submit_root_control_command(TypedCommand::SourceBootstrap(command), deadline, clock)
            .await
            .map(Ok)
    }
    pub async fn resolve_source_bootstrap(
        &self,
        root_route: MetaScopeRoute,
        intent: SourceBootstrapIntent,
        archive_evidence: Option<
            meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence,
        >,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<bootstrap::SourceBootstrapStatus, ReadFailure> {
        match bootstrap::resolve(
            &self.raft,
            root_route.clone(),
            intent.clone(),
            archive_evidence,
            SourceCaller::initial(certificate),
            deadline,
            clock.clone(),
        )
        .await?
        {
            bootstrap::SourceBootstrapResolved::Status(status) => Ok(status),
            bootstrap::SourceBootstrapResolved::Cold {
                intent: cold,
                actor,
                activation_version,
            } => {
                let target_route = cold.target_route.clone();
                let (bounded, accumulated, evidence) = match self
                    .cold_source_bootstrap(
                        target_route,
                        cold,
                        true,
                        certificate,
                        deadline,
                        clock,
                        &actor,
                        activation_version,
                    )
                    .await
                {
                    Ok(v) => v,
                    Err(ReadFailure::Unavailable | ReadFailure::NoQuorum) => {
                        return Ok(bootstrap::SourceBootstrapStatus::Unavailable)
                    }
                    Err(e) => return Err(e),
                };
                match bootstrap::resolve(
                    &self.raft,
                    root_route,
                    intent,
                    evidence,
                    SourceCaller::resume(certificate, actor, activation_version),
                    bounded,
                    accumulated,
                )
                .await?
                {
                    bootstrap::SourceBootstrapResolved::Status(status) => Ok(status),
                    bootstrap::SourceBootstrapResolved::Cold { .. } => {
                        Ok(bootstrap::SourceBootstrapStatus::Unavailable)
                    }
                }
            }
        }
    }
    pub async fn install_catalog_config_qualification(
        &self,
        root_route: MetaScopeRoute,
        original: CatalogConfigQualificationOriginal,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<TypedResponse, ReadFailure> {
        let (mut deadline, mut clock) = (deadline, clock);
        let mut original = original;
        let prepared = match bootstrap::prepare_qualification(
            &self.raft,
            root_route.clone(),
            original.clone(),
            SourceCaller::initial(certificate),
            deadline,
            clock.clone(),
        )
        .await?
        {
            bootstrap::CatalogConfigPrepared::Cold {
                original: cold,
                actor,
                activation_version,
            } => {
                let (bounded, accumulated, evidence) = self
                    .cold_source_qualification(
                        &cold,
                        false,
                        certificate,
                        deadline,
                        clock,
                        &actor,
                        activation_version,
                    )
                    .await?;
                deadline = bounded;
                clock = accumulated;
                original = cold;
                original.archive_evidence = evidence;
                bootstrap::prepare_qualification(
                    &self.raft,
                    root_route,
                    original,
                    SourceCaller::resume(certificate, actor, activation_version),
                    deadline,
                    clock.clone(),
                )
                .await?
            }
            other => other,
        };
        match prepared {
            bootstrap::CatalogConfigPrepared::Known(r) => Ok(TypedResponse::SourceAuthority(r)),
            bootstrap::CatalogConfigPrepared::New(c) => {
                self.submit_root_control_command(TypedCommand::SourceAuthority(c), deadline, clock)
                    .await
            }
            bootstrap::CatalogConfigPrepared::Cold { .. } => Err(ReadFailure::Unavailable),
        }
    }
    pub async fn resolve_catalog_config_qualification(
        &self,
        root_route: MetaScopeRoute,
        original: CatalogConfigQualificationOriginal,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<bootstrap::SourceBootstrapStatus, ReadFailure> {
        match bootstrap::resolve_qualification(
            &self.raft,
            root_route.clone(),
            original.clone(),
            SourceCaller::initial(certificate),
            deadline,
            clock.clone(),
        )
        .await?
        {
            bootstrap::CatalogConfigResolved::Status(status) => Ok(status),
            bootstrap::CatalogConfigResolved::Cold {
                original: cold,
                actor,
                activation_version,
            } => {
                let (bounded, accumulated, evidence) = match self
                    .cold_source_qualification(
                        &cold,
                        true,
                        certificate,
                        deadline,
                        clock,
                        &actor,
                        activation_version,
                    )
                    .await
                {
                    Ok(v) => v,
                    Err(ReadFailure::Unavailable | ReadFailure::NoQuorum) => {
                        return Ok(bootstrap::SourceBootstrapStatus::Unavailable)
                    }
                    Err(e) => return Err(e),
                };
                let mut original = cold;
                original.archive_evidence = evidence;
                match bootstrap::resolve_qualification(
                    &self.raft,
                    root_route,
                    original,
                    SourceCaller::resume(certificate, actor, activation_version),
                    bounded,
                    accumulated,
                )
                .await?
                {
                    bootstrap::CatalogConfigResolved::Status(status) => Ok(status),
                    bootstrap::CatalogConfigResolved::Cold { .. } => {
                        Ok(bootstrap::SourceBootstrapStatus::Unavailable)
                    }
                }
            }
        }
    }
}
