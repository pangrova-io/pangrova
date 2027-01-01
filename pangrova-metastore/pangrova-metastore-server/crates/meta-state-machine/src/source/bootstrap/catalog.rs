//! Validate and stage the original signed catalog configuration during provisioning.
use super::{err, read_only_primary, selected_policy};
use meta_protocol::{
    root::scope::ScopeRecoveryPending, source::policy::SourceScopePolicy, storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;

/// Root pending command31/inner2. Caller owns same selected current mTLS
/// RootActorEnrollment/process and shared original operation gate; append
/// this exact plan to that sole batch, never invoke outside Provisioning.
pub(super) struct CatalogConfigQualificationAdmission {
    selected: Vec<(Family, Vec<u8>, Option<Vec<u8>>)>,
    new: Option<(Vec<u8>, Vec<u8>)>,
    pub acceptance_sha256: [u8; 32],
}
impl CatalogConfigQualificationAdmission {
    pub fn is_new(&self) -> bool {
        self.new.is_some()
    }
    pub fn append_to(self, batch: &mut AtomicBatch) -> io::Result<()> {
        for (family, key, raw) in self.selected {
            batch.compare(family, &key, raw.as_deref()).map_err(err)?;
        }
        if let Some((key, raw)) = self.new {
            batch.put(Family::State, &key, &raw).map_err(err)?;
        }
        Ok(())
    }
}
pub(super) fn prepare_qualification(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    applied: PersistedLogId,
    policy: &SourceScopePolicy,
    pending: &ScopeRecoveryPending,
    command: &meta_protocol::source::publication::SourceAuthorityCommand,
    administrator: &meta_protocol::root::directory::RootActorEnrollment,
    administrator_revision: u64,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<CatalogConfigQualificationAdmission> {
    use meta_protocol::{
        root::directory::{RootActorRole, ROOT_DIRECTORY_SCOPE},
        source::publication::SourceIntent,
        source::qualification::{
            catalog_config_qualification_key, InstallCatalogConfigQualification,
        },
    };
    let SourceIntent::QualifyCatalogConfig(intent) = &command.intent else {
        return Err(err("not catalog config qualification"));
    };
    command.validate().map_err(err)?;
    if generation == 0
        || !previous.at_or_before(applied)
        || previous.index >= applied.index
        || command.route != pending.route
        || !administrator.active
        || administrator.role != RootActorRole::Administrator
        || administrator.cluster_incarnation != pending.route.cluster_incarnation
        || !administrator
            .allowed_scopes
            .contains(&ROOT_DIRECTORY_SCOPE.to_vec())
        || administrator.certificate_sha256 != intent.administrator_certificate_sha256
        || administrator_revision != intent.administrator_enrollment_revision
        || administrator_revision > previous.index
    {
        return Err(err(
            "catalog config qualifier administrator/pending mismatch",
        ));
    }
    let acceptance = intent.verify(policy, provider).map_err(err)?;
    let (policy_key, policy_raw, _) = selected_policy(view, generation, previous, policy)?;
    let key = catalog_config_qualification_key(generation).map_err(err)?;
    let raw = read_only_primary(view, &key)?;
    let new = if let Some(raw) = &raw {
        let (rev, current) = InstallCatalogConfigQualification::decode(raw).map_err(err)?;
        if rev > previous.index || current != *intent {
            return Err(err(
                "different catalog config qualification already selected",
            ));
        }
        None
    } else {
        Some((key.clone(), intent.encode(applied.index).map_err(err)?))
    };
    let selected = vec![
        (Family::State, policy_key.clone(), Some(policy_raw)),
        (Family::Auxiliary, policy_key, None),
        (Family::State, key.clone(), raw),
        (Family::Auxiliary, key, None),
    ];
    Ok(CatalogConfigQualificationAdmission {
        selected,
        new,
        acceptance_sha256: acceptance,
    })
}
