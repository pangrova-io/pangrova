//! Bounded reads at one pinned generation. All consumed preimages enter the same batch.
use super::*;

mod materialization;
mod policy;
mod profiles;
mod spaces;
pub(super) use spaces::GrantBindings;
mod quality;
mod semantic;

pub(super) fn checked_acl(raw: &[u8], id: AclIdentity, previous: u64) -> io::Result<AclCell> {
    checked_acl_record(raw, id, previous).map(|(_, cell)| cell)
}

fn checked_acl_record(raw: &[u8], id: AclIdentity, previous: u64) -> io::Result<(u64, AclCell)> {
    let (revision, cell) = AclCell::decode(raw).map_err(err)?;
    prior(revision, previous)?;
    if cell.identity() != id {
        return Err(err("selected ACL key/body mismatch"));
    }
    Ok((revision, cell))
}

mod lance_genesis;
mod retained_media;

impl<'a, 'b> Selected<'a, 'b> {
    pub(super) fn at_prior(
        view: &'a ReadView<'b>,
        generation: u64,
        prior: meta_protocol::storage::PersistedLogId,
        membership: meta_protocol::storage::PersistedStoredMembership,
        limits: crate::ApplyLimits,
    ) -> Self {
        Self {
            view,
            generation,
            previous: prior.index,
            raw: BTreeMap::new(),
            bytes: 0,
            max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
            max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
            exhausted: false,
            membership,
            applied: prior,
        }
    }

    pub(super) fn at_prior_committed(
        view: &'a ReadView<'b>,
        generation: u64,
        prior: meta_protocol::storage::PersistedLogId,
        membership: meta_protocol::storage::PersistedStoredMembership,
        capacity: crate::CommittedCapacity,
    ) -> Self {
        Self {
            view,
            generation,
            previous: prior.index,
            raw: BTreeMap::new(),
            bytes: 0,
            max_records: capacity.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
            max_bytes: capacity.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
            exhausted: false,
            membership,
            applied: prior,
        }
    }

    pub(super) fn get(&mut self, key: Vec<u8>) -> io::Result<Option<Vec<u8>>> {
        self.get_family(Family::State, key)
    }
    pub(super) fn get_family(
        &mut self,
        family: Family,
        key: Vec<u8>,
    ) -> io::Result<Option<Vec<u8>>> {
        let index = (family, key);
        if let Some(raw) = self.raw.get(&index) {
            return Ok(raw.clone());
        }
        if !self.has_record_capacity() {
            return Ok(None);
        }
        let raw = self.view.read(family, &index.1).map_err(err)?;
        Ok(self.cache_preimage(index, raw)?.cloned())
    }
    pub(super) fn has_record_capacity(&mut self) -> bool {
        self.exhausted |= self.raw.len() >= self.max_records;
        !self.exhausted
    }
    /// Point reads and bounded selections share one accounting unit. Only
    /// admitted preimages may be reused or compared in a subsequent batch.
    pub(super) fn cache_preimage(
        &mut self,
        index: (Family, Vec<u8>),
        raw: Option<Vec<u8>>,
    ) -> io::Result<Option<&Vec<u8>>> {
        use std::collections::btree_map::Entry;
        let row = match self.raw.entry(index) {
            Entry::Occupied(row) => {
                if row.get() != &raw {
                    return Err(err("source preimage changed inside pinned view"));
                }
                return Ok(row.into_mut().as_ref());
            }
            Entry::Vacant(row) => row,
        };
        self.bytes = self
            .bytes
            .checked_add(row.key().1.len())
            .and_then(|n| n.checked_add(raw.as_ref().map_or(0, Vec::len)))
            .ok_or_else(|| err("source authority read budget overflow"))?;
        if self.bytes > self.max_bytes {
            self.exhausted = true;
            return Ok(None);
        }
        Ok(row.insert(raw).as_ref())
    }
    /// A missing base roster is not proof of an empty role. A separate
    /// tenant row can only modify that authenticated role within this tenant.
    pub(super) fn effective_role(
        &mut self,
        tenant: &str,
        role: &str,
    ) -> io::Result<Option<RoleGrants>> {
        let Some(AclCell::RoleGrants(base)) = self.acl(AclIdentity::RoleGrants(role.into()))?
        else {
            return Ok(None);
        };
        let local = self.acl(AclIdentity::Delegations(tenant.into(), role.into()))?;
        if self.exhausted {
            return Ok(None);
        }
        let local = match local {
            Some(AclCell::Delegations(row)) => Some(row),
            None => None,
            _ => return Err(err("mismatched role delegation")),
        };
        let mut effective = match &local {
            Some(row) => row.effective(base).map_err(err)?,
            None => base,
        };
        self.grant_bindings(&effective, local.as_ref())?.apply(&mut effective);
        Ok((!self.exhausted).then_some(effective))
    }
    pub(super) fn acl(&mut self, id: AclIdentity) -> io::Result<Option<AclCell>> {
        Ok(self.acl_record(id)?.map(|(_, cell)| cell))
    }

    pub(super) fn acl_record(&mut self, id: AclIdentity) -> io::Result<Option<(u64, AclCell)>> {
        let Some(raw) = self.get(id.key(self.generation).map_err(err)?)? else {
            return Ok(None);
        };
        checked_acl_record(&raw, id, self.previous).map(Some)
    }
    /// Bounded enumeration of unclaimed restricted Paimon read cells for one
    /// exact table and incarnation so CREATE or RENAME can bind the first
    /// occupant without changing every principal's signed obligation.
    pub(super) fn claimable_paimon_restricted_reads(
        &mut self,
        table: &meta_protocol::source::acl::TableIdentity,
        incarnation: &str,
    ) -> io::Result<Option<Vec<(
        meta_protocol::source::acl::AclIdentity,
        meta_protocol::source::acl::PaimonRestrictedReadPolicy,
    )>>> {
        use meta_protocol::source::acl::{AclCell, AclIdentity};
        use meta_storage::{ScanStart, StateFamily};
        let prefix = meta_protocol::source::acl::acl_cell_prefix(self.generation).map_err(err)?;
        let end = meta_protocol::state::prefix_upper_bound(&prefix).map_err(err)?;
        let mut cursor = self
            .view
            .state_cursor(StateFamily::State, ScanStart::Inclusive(&prefix), Some(&end))
            .map_err(err)?;
        let mut result = Vec::new();
        let mut scanned = 0usize;
        loop {
            let page = cursor
                .next_page(super::SOURCE_PAGE_RECORDS, super::SOURCE_PAGE_BYTES)
                .map_err(err)?;
            if page.has_more && page.records.is_empty() {
                return Err(err("ACL scan made no progress"));
            }
            for record in page.records {
                if !record.key.starts_with(&prefix) {
                    return Err(err("ACL scan escaped its prefix"));
                }
                scanned = scanned.saturating_add(1);
                if scanned > 16384 {
                    return Ok(None);
                }
                if record.key.len() < prefix.len() + 3 || record.key[prefix.len() + 2] != 17 {
                    continue;
                }
                let (revision, cell) = AclCell::decode(&record.value).map_err(err)?;
                prior(revision, self.previous)?;
                let AclCell::PaimonRestrictedRead(policy) = &cell else {
                    return Err(err("restricted Paimon ACL key/body mismatch"));
                };
                if policy.table != *table || policy.catalog_incarnation != incarnation {
                    continue;
                }
                let id = AclIdentity::PaimonRestrictedRead(
                    policy.table.clone(),
                    policy.catalog_incarnation.clone(),
                    policy.principal.clone(),
                );
                if id.key(self.generation).map_err(err)? != record.key
                    || self.get(record.key)?.is_none()
                {
                    return Err(err("restricted Paimon ACL key/body mismatch"));
                }
                result.push((id, (**policy).clone()));
                if self.exhausted {
                    return Ok(None);
                }
            }
            if !page.has_more {
                break;
            }
        }
        Ok(Some(result))
    }

    pub(super) fn source(&mut self, key: Vec<u8>) -> io::Result<Option<SourceCell>> {
        Ok(self.table_cell(key)?.map(|(_, cell)| cell))
    }
    pub(super) fn catalog(&mut self, key: Vec<u8>) -> io::Result<Option<CatalogCell>> {
        Ok(self.catalog_record(key)?.map(|(_, cell)| cell))
    }
    pub(super) fn catalog_record(
        &mut self,
        key: Vec<u8>,
    ) -> io::Result<Option<(u64, CatalogCell)>> {
        let Some(raw) = self.get(key.clone())? else {
            return Ok(None);
        };
        let (rev, v) = CatalogCell::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        if let CatalogCell::ConfigTransfer(t) = &v {
            t.require_at(self.applied).map_err(err)?;
        }
        if v.key(self.generation).map_err(err)? != key {
            return Err(err("selected catalog key/body mismatch"));
        }
        Ok(Some((rev, v)))
    }
    pub(super) fn session(&mut self, key: Vec<u8>) -> io::Result<Option<SqlSessionCell>> {
        Ok(self.session_record(key)?.map(|(_, cell)| cell))
    }
    pub(super) fn session_record(
        &mut self,
        key: Vec<u8>,
    ) -> io::Result<Option<(u64, SqlSessionCell)>> {
        let Some(raw) = self.get(key.clone())? else {
            return Ok(None);
        };
        let (rev, v) = SqlSessionCell::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        if v.key(self.generation).map_err(err)? != key {
            return Err(err("selected original SQL session key/body mismatch"));
        }
        Ok(Some((rev, v)))
    }
    pub(super) fn active_route(
        &mut self,
        scope: &[u8],
    ) -> io::Result<Option<(MetaScopeRoute, u64)>> {
        let Some(raw) = self.get(state::route_key(self.generation, scope).map_err(err)?)? else {
            return Ok(None);
        };
        let (rev, route, activation) = state::decode_route(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        let Some(raw) = self.get(directory::scope_key(self.generation, scope).map_err(err)?)?
        else {
            return Ok(None);
        };
        let selected = ScopeRoute::decode(&raw).map_err(err)?;
        prior(selected.directory_revision, self.previous)?;
        if selected.binding().map_err(err)? != route
            || route.scope_id != scope
            || selected.state != RouteState::Active
            || selected.transfer_id.is_some()
            || !selected.permits_ordinary(&route).map_err(err)?
        {
            return Ok(None);
        }
        if scope != ROOT_DIRECTORY_SCOPE {
            let key = meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
                self.generation,
                scope,
            )
            .map_err(err)?;
            let Some(raw) = self.get(key)? else {
                return Ok(None);
            };
            let q = meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&raw)
                .map_err(err)?;
            prior(q.activated.index, self.previous)?;
            if q.require_route(&selected, self.applied).is_err() {
                return Ok(None);
            }
        }
        let Some(raw) =
            self.get(directory::group_key(self.generation, &route.group_id).map_err(err)?)?
        else {
            return Ok(None);
        };
        let (rev, group) = GroupDescriptor::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        let nodes: Vec<_> = group
            .replica_nodes
            .iter()
            .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
            .collect();
        if group.cluster_incarnation != route.cluster_incarnation
            || group.group_id != route.group_id
            || self.membership.log_id != Some(group.membership_log_id)
            || !group.membership_log_id.at_or_before(self.applied)
            || self.membership.membership.configs != group.voter_configs
            || self.membership.membership.nodes != nodes
        {
            return Ok(None);
        }
        Ok(Some((route, activation)))
    }
    pub(super) fn actor_process(
        &mut self,
        actor: &RootActorEnrollment,
        enrollment_revision: u64,
    ) -> io::Result<bool> {
        let expected = RootActorProcess::for_actor(actor).map_err(err)?;
        let Some(raw) = self.get(expected.key(self.generation).map_err(err)?)? else {
            return Ok(false);
        };
        let (rev, current) = RootActorProcess::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        Ok(current == expected
            && if actor.active {
                rev == enrollment_revision
            } else {
                rev < enrollment_revision
            })
    }
    pub(super) fn issuer(
        &mut self,
        cert: [u8; 32],
    ) -> io::Result<Option<(RootActorEnrollment, u64, MetaScopeRoute)>> {
        let Some((root, _)) = self.active_route(ROOT_DIRECTORY_SCOPE)? else {
            return Ok(None);
        };
        let Some(raw) =
            self.get(directory::actor_enrollment_key(self.generation, cert).map_err(err)?)?
        else {
            return Ok(None);
        };
        let (rev, issuer) = RootActorEnrollment::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        if issuer.certificate_sha256 != cert {
            return Err(err("actual authentication issuer credential key mismatch"));
        }
        if !issuer.active
            || issuer.role != RootActorRole::AuthenticationIssuer
            || !self.actor_process(&issuer, rev)?
        {
            return Ok(None);
        }
        Ok(Some((issuer, rev, root)))
    }
    pub(super) fn require_transport(
        &mut self,
        intent: &SourceIntent,
        proof: &meta_protocol::source::transport::SourceTransportActor,
        target: &MetaScopeRoute,
        prior_id: meta_protocol::storage::PersistedLogId,
    ) -> io::Result<bool> {
        let (role, cert, expected_rev) = intent.transport_subject();
        self.require_transport_subject(&role, cert, expected_rev, proof, target, prior_id)
    }
    pub(super) fn require_transport_subject(
        &mut self,
        role: &RootActorRole,
        cert: [u8; 32],
        expected_rev: Option<u64>,
        proof: &meta_protocol::source::transport::SourceTransportActor,
        target: &MetaScopeRoute,
        prior_id: meta_protocol::storage::PersistedLogId,
    ) -> io::Result<bool> {
        if proof.certificate_sha256 != cert
            || expected_rev.is_some_and(|r| r != proof.enrollment_revision)
        {
            return Ok(false);
        }
        let Some((root, _)) = self.active_route(ROOT_DIRECTORY_SCOPE)? else {
            return Ok(false);
        };
        let scope = meta_protocol::source::transport::registry_scope(role).map_err(err)?;
        let Some((registry, _)) = self.active_route(scope)? else {
            return Ok(false);
        };
        let Some(raw) =
            self.get(directory::actor_enrollment_key(self.generation, cert).map_err(err)?)?
        else {
            return Ok(false);
        };
        let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        let expected = RootActorProcess::for_actor(&actor).map_err(err)?;
        let Some(process) = self.get(expected.key(self.generation).map_err(err)?)? else {
            return Ok(false);
        };
        Ok(proof
            .require_selected(role, &root, &registry, target, &raw, &process, prior_id)
            .is_ok())
    }
    pub(super) fn ddl_owner(
        &mut self,
        expected: &published::DdlExecutionOwner,
        target: &MetaScopeRoute,
        clock: meta_protocol::command::InstantValue,
    ) -> io::Result<Option<OwnedDdl>> {
        self.ddl_owner_purpose(
            expected,
            target,
            clock,
            CoordinatorPurpose::ExistingExecutionRead,
        )
    }
    pub(super) fn ddl_authorization(
        &mut self,
        expected: &published::DdlExecutionOwner,
        target: &MetaScopeRoute,
        clock: meta_protocol::command::InstantValue,
    ) -> io::Result<Option<SourceAuthorization>> {
        Ok(self
            .ddl_owner(expected, target, clock)?
            .map(|owner| SourceAuthorization {
                expires_at: Some(owner.member_expires_at.min(owner.anchor.anchor.expires_at)),
            }))
    }
    pub(super) fn ddl_owner_purpose(
        &mut self,
        expected: &published::DdlExecutionOwner,
        target: &MetaScopeRoute,
        clock: meta_protocol::command::InstantValue,
        purpose: CoordinatorPurpose,
    ) -> io::Result<Option<OwnedDdl>> {
        let Some(member_expires_at) = self.coordinator_owner_purpose(
            expected.coordinator_certificate_sha256,
            expected.coordinator_enrollment_revision,
            &expected.owner_id,
            &expected.owner_incarnation,
            target,
            clock,
            purpose,
        )?
        else {
            return Ok(None);
        };
        let Some((execution_route, _)) =
            self.active_route(meta_protocol::root::directory::EXECUTION_OWNER_SCOPE)?
        else {
            return Ok(None);
        };
        let Some(anchor) = self.original_execution_anchor(
            &expected.execution_id,
            &expected.owner_id,
            &expected.owner_incarnation,
            expected.fence,
        )?
        else {
            return Ok(None);
        };
        let owned = OwnedDdl {
            owner: expected.clone(),
            anchor,
            execution_route,
            member_expires_at,
        };
        if owned.current().require(expected, target, clock).is_err() {
            return Ok(None);
        }
        Ok(Some(owned))
    }
    pub(super) fn catalog_config_actor(
        &mut self,
        expected: &catalog::CatalogConfigActor,
        target: &MetaScopeRoute,
    ) -> io::Result<bool> {
        self.source_provider_actor(
            RootActorRole::CatalogConfigProvider,
            expected.certificate_sha256,
            expected.enrollment_revision,
            target,
        )
    }
    pub(super) fn source_provider_actor(
        &mut self,
        role: RootActorRole,
        certificate: [u8; 32],
        enrollment_revision: u64,
        target: &MetaScopeRoute,
    ) -> io::Result<bool> {
        let Some((root, _)) = self.active_route(ROOT_DIRECTORY_SCOPE)? else {
            return Ok(false);
        };
        if root.group_id != target.group_id {
            return Ok(false);
        }
        let Some(raw) =
            self.get(directory::actor_enrollment_key(self.generation, certificate).map_err(err)?)?
        else {
            return Ok(false);
        };
        let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        Ok(actor.active
            && actor.role == role
            && actor.certificate_sha256 == certificate
            && rev == enrollment_revision
            && actor.cluster_incarnation == target.cluster_incarnation
            && actor.root_authority_epoch == root.authority_epoch
            && actor.registry_authority_epoch == target.authority_epoch
            && actor.allowed_scopes == vec![SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()]
            && self.actor_process(&actor, rev)?)
    }
    pub(super) fn coordinator_owner(
        &mut self,
        cert: [u8; 32],
        expected_revision: u64,
        owner: &str,
        incarnation: &str,
        target: &MetaScopeRoute,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<bool> {
        Ok(self
            .coordinator_owner_purpose(
                cert,
                expected_revision,
                owner,
                incarnation,
                target,
                now,
                CoordinatorPurpose::ExistingExecutionRead,
            )?
            .is_some())
    }
    pub(super) fn coordinator_owner_purpose(
        &mut self,
        cert: [u8; 32],
        expected_revision: u64,
        owner: &str,
        incarnation: &str,
        target: &MetaScopeRoute,
        now: meta_protocol::command::InstantValue,
        purpose: CoordinatorPurpose,
    ) -> io::Result<Option<meta_protocol::command::InstantValue>> {
        self.coordinator_lease(
            cert,
            Some((expected_revision, owner, incarnation)),
            target,
            now,
            purpose,
        )
    }

    // Some metadata intents identify the caller only by its transport
    // certificate. Derive its process from the selected enrollment. Where
    // the intent also names an owner, all three fields must match.
    pub(super) fn coordinator_lease(
        &mut self,
        cert: [u8; 32],
        expected: Option<(u64, &str, &str)>,
        target: &MetaScopeRoute,
        now: meta_protocol::command::InstantValue,
        purpose: CoordinatorPurpose,
    ) -> io::Result<Option<meta_protocol::command::InstantValue>> {
        let Some((root, _)) = self.active_route(ROOT_DIRECTORY_SCOPE)? else {
            return Ok(None);
        };
        let Some((registry, _)) = self.active_route(COORDINATOR_REGISTRY_SCOPE)? else {
            return Ok(None);
        };
        if root.group_id != target.group_id || registry.group_id != target.group_id {
            return Ok(None);
        }
        let Some(raw) =
            self.get(directory::actor_enrollment_key(self.generation, cert).map_err(err)?)?
        else {
            return Ok(None);
        };
        let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        let owner = actor.logical_id.as_str();
        let incarnation = actor.process_incarnation.as_str();
        let enrollment_revision = rev;
        if expected.is_some_and(|identity| identity != (rev, owner, incarnation))
            || !self.actor_process(&actor, rev)?
            || !actor.permits_coordinator_read(&root, &registry, target, cert)
        {
            return Ok(None);
        }
        let Some(raw) = self.get(coordinator::member_key(self.generation, owner).map_err(err)?)?
        else {
            return Ok(None);
        };
        let (rev, member) = CoordinatorMembershipCell::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        let Some(raw) = self.get_family(
            Family::Auxiliary,
            coordinator::credential_key(self.generation, cert).map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let (rev, index) = CoordinatorCredentialIndex::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        let Some(raw) =
            self.get(state::clock_key(self.generation, COORDINATOR_REGISTRY_SCOPE).map_err(err)?)?
        else {
            return Ok(None);
        };
        let (clock_rev, floor) = state::decode_clock(&raw).map_err(err)?;
        prior(clock_rev, self.previous)?;
        if now < floor || member.require_clock_floor(floor).is_err() {
            return Ok(None);
        }
        let registration = crate::coordinator::CoordinatorLeaseEvidence {
            enrollment: &actor,
            enrollment_revision,
            registry: &registry,
            member: &member,
            credential: &index,
        };
        Ok(registration.authorized_until(target, now, purpose))
    }

    pub(super) fn original_execution_anchor(
        &mut self,
        execution: &str,
        owner: &str,
        incarnation: &str,
        fence: i64,
    ) -> io::Result<Option<AnchorState>> {
        Ok(self
            .execution_anchor(execution, |selected| {
                selected.owner_id == owner
                    && selected.owner_incarnation == incarnation
                    && selected.fencing_token == fence
            })?
            // A borrowed slot and a recovery fence cannot authorize a new
            // journal, statement, write preparation or worker dispatch.
            .filter(|(_, a)| {
                a.quality_parent.is_none() && a.recovery_drain_state == 0 && !a.retired
            })
            .map(|(_, anchor)| anchor))
    }

    /// Only the original query acquisition selected this revision. Renewal
    /// cannot import a later directory cut or synthesize an old missing one.
    pub(super) fn original_publication_revision(
        &mut self,
        expected: &published::DdlExecutionOwner,
    ) -> io::Result<Option<u64>> {
        let Some((_, state)) = self.execution_anchor(&expected.execution_id, |anchor| {
            anchor.owner_id == expected.owner_id && anchor.owner_incarnation == expected.owner_incarnation
                && anchor.fencing_token == expected.fence
        })? else {
            return Ok(None);
        };
        if state.retired || state.recovery_drain_state != 0 || state.query_tenant.is_none()
            || state.quality_parent.is_some() || self.exhausted {
            return Ok(None);
        }
        Ok(state.publication_revision)
    }

    /// The authoritative execution and its reverse row share one revision.
    /// A caller requiring an exact original owner can reject a successor before reading its index.
    pub(super) fn execution_anchor(
        &mut self,
        execution: &str,
        accepts: impl FnOnce(&meta_protocol::command::AnchorReceipt) -> bool,
    ) -> io::Result<Option<(u64, AnchorState)>> {
        if state::execution_owner_scope(execution).map_err(err)?
            != meta_protocol::root::directory::EXECUTION_OWNER_SCOPE
        {
            return Ok(None);
        }
        let Some(raw) =
            self.get(state::authoritative_anchor_key(self.generation, execution).map_err(err)?)?
        else {
            return Ok(None);
        };
        let (revision, anchor) = AnchorState::decode(&raw).map_err(err)?;
        prior(revision, self.previous)?;
        if anchor.anchor.execution_id != execution || !accepts(&anchor.anchor) {
            return Ok(None);
        }
        let Some(raw) = self.get_family(
            Family::Auxiliary,
            state::authoritative_owner_index_key(
                self.generation,
                &anchor.anchor.owner_id,
                &anchor.anchor.owner_incarnation,
                execution,
            )
            .map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let (index_rev, index) = state::OwnerIndex::decode(&raw).map_err(err)?;
        prior(index_rev, self.previous)?;
        if index_rev != revision
            || index.token != anchor.anchor.fencing_token
            || index.version != anchor.version
        {
            return Err(err("global execution anchor/owner index mismatch"));
        }
        Ok(Some((revision, anchor)))
    }
    pub(super) fn source_policy(&mut self) -> io::Result<Option<SourceScopePolicy>> {
        let Some(raw) = self.get(source_scope_policy_key(self.generation).map_err(err)?)? else {
            return Ok(None);
        };
        let (rev, policy) = SourceScopePolicy::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        Ok(Some(policy))
    }
    pub(super) fn qualification(
        &mut self,
        stable: [u8; 32],
        provider: &rustls::crypto::CryptoProvider,
    ) -> io::Result<Option<SignedSourceQualification>> {
        let Some(SourceCell::SourceQualification(evidence)) = self.source(
            published::original_source_qualification_key(self.generation, &stable).map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let Some(policy) = self.source_policy()? else {
            return Ok(None);
        };
        let Ok(q) = evidence.verify(&policy, provider) else {
            return Ok(None);
        };
        if q.stable_scope_sha256 != stable {
            return Ok(None);
        }
        Ok(Some(q))
    }
    /// Select the exact joined registration and lease under this registry clock.
    pub(super) fn registered_worker(
        &mut self,
        identity: &registry::WorkerIdentity,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<Option<WorkerMember>> {
        Ok(self
            .registered_worker_by_id(&identity.worker_id, now)?
            .filter(|member| member.fence.identity == *identity))
    }

    pub(super) fn registered_worker_by_id(
        &mut self,
        worker_id: &str,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<Option<WorkerMember>> {
        let Some(raw) = self.get(
            registry::registration_key_by_id(self.generation, WORKER_REGISTRY_SCOPE, worker_id)
                .map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let registration = WorkerRegistrationRecord::decode(&raw).map_err(err)?;
        prior(registration.revision, self.previous)?;
        let Some(raw) = self.get(
            registry::lease_key_by_id(self.generation, WORKER_REGISTRY_SCOPE, worker_id)
                .map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let lease = WorkerLeaseRecord::decode(&raw).map_err(err)?;
        prior(lease.revision, self.previous)?;
        let member = WorkerMember::join_records(registration, lease).map_err(err)?;
        if member.fence.identity.worker_id != worker_id {
            return Err(err("worker registration key/body mismatch"));
        }
        let Some(raw) =
            self.get(state::clock_key(self.generation, WORKER_REGISTRY_SCOPE).map_err(err)?)?
        else {
            return Ok(None);
        };
        let (cr, floor) = state::decode_clock(&raw).map_err(err)?;
        prior(cr, self.previous)?;
        if floor > now || member.registered_at > floor {
            return Ok(None);
        }
        Ok(Some(member))
    }

    pub(super) fn stage_worker(
        &mut self,
        expected: &StageWorker,
        stable_scope: [u8; 32],
        target: &MetaScopeRoute,
        now: meta_protocol::command::InstantValue,
        provider: &rustls::crypto::CryptoProvider,
    ) -> io::Result<Option<OwnedStageWorker>> {
        let Some((root, _)) = self.active_route(ROOT_DIRECTORY_SCOPE)? else {
            return Ok(None);
        };
        let Some((registry, _)) = self.active_route(WORKER_REGISTRY_SCOPE)? else {
            return Ok(None);
        };
        if root.group_id != target.group_id
            || registry.group_id != target.group_id
            || root.cluster_incarnation != target.cluster_incarnation
            || registry.cluster_incarnation != target.cluster_incarnation
        {
            return Ok(None);
        }
        let Some(raw) = self.get(
            directory::actor_enrollment_key(self.generation, expected.certificate_sha256)
                .map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let (enrollment_revision, enrollment) = RootActorEnrollment::decode(&raw).map_err(err)?;
        prior(enrollment_revision, self.previous)?;
        if !self.actor_process(&enrollment, enrollment_revision)? {
            return Ok(None);
        }
        let Some(member) = self.registered_worker(&expected.fence.identity, now)? else {
            return Ok(None);
        };
        // This must be a real current typed source release installed by the
        // dedicated original signer. Absence is never inferred from telemetry,
        // root worker certificate, or the incoming request.
        let Some(qualification) = self.qualification(stable_scope, provider)? else {
            return Ok(None);
        };
        Ok(Some(OwnedStageWorker {
            root,
            registry,
            enrollment_revision,
            enrollment,
            member,
            qualification,
        }))
    }
    pub(super) fn subject(&mut self, query: &[u8]) -> io::Result<Option<SourceSubjectAttestation>> {
        let Some(raw) =
            self.get(subject::source_subject_key(self.generation, query).map_err(err)?)?
        else {
            return Ok(None);
        };
        let (rev, v) = SourceSubjectAttestation::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        if v.query_operation_id != query {
            return Err(err("selected original subject key/body mismatch"));
        }
        Ok(Some(v))
    }
    pub(super) fn admission(&mut self, query: &[u8]) -> io::Result<Option<OriginalQueryAdmission>> {
        Ok(self.admission_record(query)?.map(|(_, v)| v))
    }
    pub(super) fn admission_record(
        &mut self,
        query: &[u8],
    ) -> io::Result<Option<(u64, OriginalQueryAdmission)>> {
        let Some(raw) = self.get(
            meta_protocol::source::query::admission_key(self.generation, query).map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let (rev, v) = OriginalQueryAdmission::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        if v.query_operation_id != query {
            return Err(err("selected original SQL admission key/body mismatch"));
        }
        Ok(Some((rev, v)))
    }
    pub(super) fn compare(&self, batch: &mut AtomicBatch) -> io::Result<()> {
        for ((family, key), raw) in &self.raw {
            batch.compare(*family, key, raw.as_deref()).map_err(err)?;
        }
        Ok(())
    }
}
