//! Accepted actual source actor. This physical credential proof is outside
//! the stable original domain intent digest, but every Apply and receipt
//! replay checks its same selected root enrollment/process and current
//! root/registry/source routing before effects or disclosure.
use crate::{
    command::MetaScopeRoute,
    root::directory::{
        RootActorEnrollment, RootActorProcess, RootActorRole, ROOT_DIRECTORY_SCOPE,
        SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    storage::{CodecError, Cursor, PersistedLogId},
};
pub use meta_common::digest::Sha256Digest as Hash;
use sha2::{Digest, Sha256};
fn bad() -> CodecError {
    CodecError::Inconsistent
}
fn hash(c: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    c.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
pub fn registry_scope(role: &RootActorRole) -> Result<&'static [u8], CodecError> {
    match role {
        RootActorRole::Administrator => Ok(ROOT_DIRECTORY_SCOPE),
        RootActorRole::Coordinator => Ok(crate::coordinator::COORDINATOR_REGISTRY_SCOPE),
        RootActorRole::Worker => Ok(crate::worker::WORKER_REGISTRY_SCOPE),
        RootActorRole::AuthenticationIssuer
        | RootActorRole::CatalogConfigProvider
        | RootActorRole::QualityResultProvider
        | RootActorRole::SemanticDefinitionProvider => Ok(SECURITY_SOURCE_PUBLICATION_SCOPE),
        RootActorRole::QueryJournalProvider | RootActorRole::TaskWindow => {
            Ok(crate::root::directory::EXECUTION_OWNER_SCOPE)
        }
        _ => Err(bad()),
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceTransportActor {
    pub certificate_sha256: Hash,
    pub enrollment_revision: u64,
    pub enrollment_sha256: Hash,
    pub permanent_process_sha256: Hash,
    pub root_route: MetaScopeRoute,
    pub registry_route: MetaScopeRoute,
}
impl SourceTransportActor {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.root_route.validate()?;
        self.registry_route.validate()?;
        if self.enrollment_revision == 0
            || [
                self.certificate_sha256,
                self.enrollment_sha256,
                self.permanent_process_sha256,
            ]
            .contains(&[0; 32])
            || self.root_route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.root_route.cluster_incarnation != self.registry_route.cluster_incarnation
            || self.root_route.group_id != self.registry_route.group_id
        {
            return Err(bad());
        }
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        p.extend(self.enrollment_sha256);
        p.extend(self.permanent_process_sha256);
        self.root_route.append(p)?;
        self.registry_route.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            certificate_sha256: hash(r)?,
            enrollment_revision: r.u64()?,
            enrollment_sha256: hash(r)?,
            permanent_process_sha256: hash(r)?,
            root_route: MetaScopeRoute::read(r)?,
            registry_route: MetaScopeRoute::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_selected(
        &self,
        role: &RootActorRole,
        root: &MetaScopeRoute,
        registry: &MetaScopeRoute,
        target: &MetaScopeRoute,
        actor_raw: &[u8],
        process_raw: &[u8],
        prior: PersistedLogId,
    ) -> Result<RootActorEnrollment, CodecError> {
        self.append(&mut Vec::new())?;
        target.validate()?;
        if &self.root_route != root
            || &self.registry_route != registry
            || registry.scope_id != registry_scope(role)?
            || !match role {
                RootActorRole::Coordinator | RootActorRole::Administrator => {
                    target.scope_id == SECURITY_SOURCE_PUBLICATION_SCOPE
                        || target.scope_id == crate::root::directory::EXECUTION_OWNER_SCOPE
                }
                RootActorRole::QueryJournalProvider | RootActorRole::TaskWindow => {
                    target.scope_id == crate::root::directory::EXECUTION_OWNER_SCOPE
                }
                _ => target.scope_id == SECURITY_SOURCE_PUBLICATION_SCOPE,
            }
            || target.cluster_incarnation != root.cluster_incarnation
            || target.group_id != root.group_id
        {
            return Err(bad());
        }
        let (revision, actor) = RootActorEnrollment::decode(actor_raw)?;
        let (process_revision, process) = RootActorProcess::decode(process_raw)?;
        if revision != self.enrollment_revision
            || revision > prior.index
            || process_revision != revision
            || actor.certificate_sha256 != self.certificate_sha256
            || !actor.active
            || &actor.role != role
            || actor.cluster_incarnation != root.cluster_incarnation
            || actor.root_authority_epoch != root.authority_epoch
            || actor.registry_authority_epoch != registry.authority_epoch
            || RootActorProcess::for_actor(&actor)? != process
            || self.enrollment_sha256 != <[u8; 32]>::from(Sha256::digest(actor_raw))
            || self.permanent_process_sha256 != <[u8; 32]>::from(Sha256::digest(process_raw))
        {
            return Err(bad());
        }
        let allowed = match role {
            RootActorRole::Coordinator => {
                actor.permits_coordinator_read(root, registry, target, self.certificate_sha256)
            }
            RootActorRole::Administrator => actor
                .allowed_scopes
                .binary_search(&ROOT_DIRECTORY_SCOPE.to_vec())
                .is_ok(),
            RootActorRole::Worker => {
                actor.allowed_scopes.as_slice() == [crate::worker::WORKER_REGISTRY_SCOPE.to_vec()]
            }
            RootActorRole::AuthenticationIssuer
            | RootActorRole::CatalogConfigProvider
            | RootActorRole::QualityResultProvider
            | RootActorRole::SemanticDefinitionProvider => {
                actor.allowed_scopes.as_slice() == [SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()]
            }
            RootActorRole::QueryJournalProvider | RootActorRole::TaskWindow => {
                actor.allowed_scopes.as_slice()
                    == [crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec()]
            }
            _ => false,
        };
        if !allowed {
            return Err(bad());
        }
        Ok(actor)
    }
    pub fn from_selected(
        role: &RootActorRole,
        root: MetaScopeRoute,
        registry: MetaScopeRoute,
        target: &MetaScopeRoute,
        certificate_sha256: Hash,
        actor_raw: &[u8],
        process_raw: &[u8],
        prior: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let (enrollment_revision, _) = RootActorEnrollment::decode(actor_raw)?;
        let v = Self {
            certificate_sha256,
            enrollment_revision,
            enrollment_sha256: Sha256::digest(actor_raw).into(),
            permanent_process_sha256: Sha256::digest(process_raw).into(),
            root_route: root,
            registry_route: registry,
        };
        v.require_selected(
            role,
            &v.root_route,
            &v.registry_route,
            target,
            actor_raw,
            process_raw,
            prior,
        )?;
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn route(scope: &[u8], epoch: u64) -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"initial".to_vec(),
            scope_id: scope.to_vec(),
            owner_epoch: 1,
            directory_revision: 4,
            authority_epoch: epoch,
        }
    }
    #[test]
    fn exact_current_source_role_certificate_process_route_and_epoch() {
        let root = route(ROOT_DIRECTORY_SCOPE, 3);
        let source = route(SECURITY_SOURCE_PUBLICATION_SCOPE, 5);
        let actor = RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: root.cluster_incarnation.clone(),
            certificate_sha256: [1; 32],
            role: RootActorRole::AuthenticationIssuer,
            logical_id: "issuer".into(),
            process_incarnation: "original-process".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 3,
            registry_authority_epoch: 5,
            active: true,
            allowed_scopes: vec![SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()],
        };
        let raw = actor.encode(8).unwrap();
        let process = RootActorProcess::for_actor(&actor)
            .unwrap()
            .encode(8)
            .unwrap();
        let prior = PersistedLogId {
            term: 2,
            node_id: 1,
            index: 10,
        };
        let proof = SourceTransportActor::from_selected(
            &actor.role,
            root.clone(),
            source.clone(),
            &source,
            actor.certificate_sha256,
            &raw,
            &process,
            prior,
        )
        .unwrap();
        let mut body = Vec::new();
        proof.append(&mut body).unwrap();
        let mut c = Cursor::new(&body);
        assert_eq!(SourceTransportActor::read(&mut c).unwrap(), proof);
        c.finish().unwrap();
        assert_eq!(
            proof
                .require_selected(&actor.role, &root, &source, &source, &raw, &process, prior)
                .unwrap(),
            actor
        );
        assert!(proof
            .require_selected(
                &RootActorRole::CatalogConfigProvider,
                &root,
                &source,
                &source,
                &raw,
                &process,
                prior
            )
            .is_err());
        let mut wrong = proof.clone();
        wrong.certificate_sha256[0] ^= 1;
        assert!(wrong
            .require_selected(&actor.role, &root, &source, &source, &raw, &process, prior)
            .is_err());
        let mut wrong = proof.clone();
        wrong.permanent_process_sha256[0] ^= 1;
        assert!(wrong
            .require_selected(&actor.role, &root, &source, &source, &raw, &process, prior)
            .is_err());
        let mut wrong = source.clone();
        wrong.authority_epoch += 1;
        assert!(proof
            .require_selected(&actor.role, &root, &wrong, &source, &raw, &process, prior)
            .is_err());
        let mut wrong = actor.clone();
        wrong.active = false;
        assert!(proof
            .require_selected(
                &actor.role,
                &root,
                &source,
                &source,
                &wrong.encode(9).unwrap(),
                &process,
                prior
            )
            .is_err());
        let mut wrong = source.clone();
        wrong.group_id = b"foreign".to_vec();
        assert!(proof
            .require_selected(&actor.role, &root, &source, &wrong, &raw, &process, prior)
            .is_err());
        assert!(proof
            .require_selected(
                &actor.role,
                &root,
                &source,
                &source,
                &raw,
                &process,
                PersistedLogId { index: 7, ..prior }
            )
            .is_err());
    }
}
