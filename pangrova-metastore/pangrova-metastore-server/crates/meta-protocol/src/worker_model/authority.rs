//! Current root enrollment and permanent process proof checked by Apply.
use super::identity::WorkerIdentity;
use super::require_worker_registry_scope;
use crate::codec::{CodecError, Cursor};
use crate::command_model::MetaScopeRoute;
use meta_common::digest::sha256;
use serde::{Deserialize, Serialize};

/// Server-accepted current root credential proof. This is not supplied by
/// the Registry RPC caller and is deliberately outside the stable intent
/// digest. The sole Apply path reopens the actual durable root records.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerAdmissionAuthority {
    pub certificate_sha256: [u8; 32],
    pub enrollment_revision: u64,
    pub enrollment_sha256: [u8; 32],
    pub root_authority_epoch: u64,
    pub registry_authority_epoch: u64,
    pub permanent_process_sha256: [u8; 32],
}
impl WorkerAdmissionAuthority {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.certificate_sha256 == [0; 32]
            || self.enrollment_sha256 == [0; 32]
            || self.permanent_process_sha256 == [0; 32]
            || self.enrollment_revision == 0
            || self.root_authority_epoch == 0
            || self.registry_authority_epoch == 0
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    /// Exact current role and original permanent process, not a certificate
    /// claim from the command caller. Input records derive from one selected view.
    pub fn matches_current(
        &self,
        identity: &WorkerIdentity,
        root: &MetaScopeRoute,
        registry: &MetaScopeRoute,
        enrollment_revision: u64,
        actor: &crate::root_directory_model::RootActorEnrollment,
        process_revision: u64,
        process: &crate::root_directory_model::RootActorProcess,
    ) -> Result<bool, CodecError> {
        use crate::root_directory_model::{RootActorProcess, RootActorRole, ROOT_DIRECTORY_SCOPE};
        self.validate()?;
        identity.validate()?;
        root.validate()?;
        registry.validate()?;
        require_worker_registry_scope(&registry.scope_id)?;
        let actor_hash: [u8; 32] = sha256(&actor.encode(enrollment_revision)?);
        let process_hash: [u8; 32] = sha256(&process.encode(process_revision)?);
        Ok(root.scope_id == ROOT_DIRECTORY_SCOPE
            && root.cluster_incarnation == registry.cluster_incarnation
            && root.group_id == registry.group_id
            && self.root_authority_epoch == root.authority_epoch
            && self.registry_authority_epoch == registry.authority_epoch
            && self.enrollment_revision == enrollment_revision
            && self.enrollment_sha256 == actor_hash
            && self.permanent_process_sha256 == process_hash
            && actor.active
            && actor.role == RootActorRole::Worker
            && actor.certificate_sha256 == self.certificate_sha256
            && actor.cluster_incarnation == root.cluster_incarnation
            && actor.root_authority_epoch == root.authority_epoch
            && actor.registry_authority_epoch == registry.authority_epoch
            && actor.logical_id == identity.worker_id
            && actor.worker_admission_domain_id.as_deref()
                == Some(identity.admission_domain_id.as_str())
            && actor.process_incarnation == identity.incarnation_id
            && actor
                .allowed_scopes
                .binary_search(&registry.scope_id)
                .is_ok()
            && *process == RootActorProcess::for_actor(actor)?)
    }
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        out.extend(self.certificate_sha256);
        out.extend(self.enrollment_revision.to_be_bytes());
        out.extend(self.enrollment_sha256);
        out.extend(self.root_authority_epoch.to_be_bytes());
        out.extend(self.registry_authority_epoch.to_be_bytes());
        out.extend(self.permanent_process_sha256);
        Ok(())
    }
    pub(super) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            certificate_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            enrollment_revision: c.u64()?,
            enrollment_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            root_authority_epoch: c.u64()?,
            registry_authority_epoch: c.u64()?,
            permanent_process_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        v.validate()?;
        Ok(v)
    }
}
