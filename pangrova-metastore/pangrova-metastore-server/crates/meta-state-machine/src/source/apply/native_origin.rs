// SPDX-License-Identifier: Apache-2.0
//! Only a current, signed independent observer can obtain this admin-frozen,
//! finite origin inventory. Neither stage issues an external write or installs authority.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::origin::{
        observation::{NativeOriginInspection, ObservationQuery, OriginalObservation},
        InstallNativeProofPolicy, NativeProofPolicyInstallAction as Action,
    },
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    source::transport::SourceTransportActor,
};

fn raw_actor(
    selected: &mut Selected<'_, '_>,
    cert: [u8; 32],
) -> io::Result<Option<(Vec<u8>, Vec<u8>)>> {
    let g = selected.generation;
    let Some(raw) = selected.get(directory::actor_enrollment_key(g, cert).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    if !actor.active || actor.certificate_sha256 != cert {
        return Ok(None);
    }
    let process = RootActorProcess::for_actor(&actor).map_err(err)?;
    let Some(other) = selected.get(process.key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let (pr, p) = RootActorProcess::decode(&other).map_err(err)?;
    prior(pr, selected.previous)?;
    if pr != revision || p != process {
        return Ok(None);
    }
    Ok(Some((raw, other)))
}

fn verify_reserved(
    selected: &mut Selected<'_, '_>,
    original: &InstallNativeProofPolicy,
    target: &MetaScopeRoute,
    now: InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    let origin = match &original.action {
        Action::Refresh { .. } => None,
        _ => match original.read_original_plan() {
            Some(origin) => Some(origin),
            None => return Ok(false),
        },
    };
    let policy = &original.qualification;
    let Some((root, _)) = selected.active_route(ROOT_DIRECTORY_SCOPE)? else {
        return Ok(false);
    };
    let Some((registry, _)) = selected.active_route(coordinator::COORDINATOR_REGISTRY_SCOPE)?
    else {
        return Ok(false);
    };
    let Some((source, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(false);
    };
    if source != *target || root != policy.body.root_route || source != policy.body.source_route {
        return Ok(false);
    }
    let Some((scope, _)) = crate::source::selected_source_policy(selected, target, now, crypto)?
    else {
        return Ok(false);
    };
    let Some(marker) = selected.get_family(Family::HardState, ROOT_GENESIS_KEY.to_vec())? else {
        return Ok(false);
    };
    let marker = RootGenesisCommitment::decode(&marker).map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(selected.applied))
    {
        return Ok(false);
    }
    let Some((admin, ap)) = raw_actor(selected, original.administrator_certificate_sha256)? else {
        return Ok(false);
    };
    let Some((w, wp)) = raw_actor(selected, policy.body.writer.certificate_sha256)? else {
        return Ok(false);
    };
    let Some((o, op)) = raw_actor(selected, policy.body.observer.certificate_sha256)? else {
        return Ok(false);
    };
    if original.administrator_certificate_sha256 == policy.body.observer.certificate_sha256
        || original.administrator_certificate_sha256 == policy.body.writer.certificate_sha256
    {
        return Ok(false);
    }
    let (ar, admin_row) = RootActorEnrollment::decode(&admin).map_err(err)?;
    let (_, writer) = RootActorEnrollment::decode(&w).map_err(err)?;
    let (_, observer) = RootActorEnrollment::decode(&o).map_err(err)?;
    if ar != original.administrator_enrollment_revision
        || admin_row.process_incarnation == observer.process_incarnation
        || admin_row.process_incarnation == writer.process_incarnation
        || admin_row.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
        || SourceTransportActor::from_selected(
            &RootActorRole::Administrator,
            root.clone(),
            root.clone(),
            target,
            original.administrator_certificate_sha256,
            &admin,
            &ap,
            selected.applied,
        )
        .is_err()
        || policy
            .verify(crypto, marker.operator_signer_sha256, &scope, &root, target)
            .is_err()
        || origin.is_some_and(|origin| origin.verify_signatures(
                policy,
                scope.maximum_records,
                crypto,
                marker.operator_signer_sha256,
                scope.native_release_signer_sha256,
            ).is_err())
        || policy
            .body
            .require_actors(&root, &registry, target, (&w, &wp), (&o, &op))
            .is_err()
    {
        return Ok(false);
    }
    Ok(!selected.exhausted)
}

pub(super) fn stored(s: &mut Selected<'_, '_>) -> io::Result<Option<NativeOriginInspection>> {
    let key = published::native_origin_inspection_key(s.generation).map_err(err)?;
    match s.table_cell::<SourceCell>(key)? {
        Some((revision, SourceCell::NativeOriginInspection(v)))
            if revision == v.current_revision() =>
        {
            Ok(Some(*v))
        }
        Some(_) => Err(err("invalid native origin inspection record")),
        None => Ok(None),
    }
}

pub(in crate::source) fn authorize(
    s: &mut Selected<'_, '_>,
    i: &InstallNativeProofPolicy,
    target: &MetaScopeRoute,
    now: InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let grant = match &i.action {
        Action::ReserveOriginalObservation { .. } => {
            if verify_reserved(s, i, target, now, crypto)? {
                Some(SourceAuthorization { expires_at: None })
            } else {
                None
            }
        }
        Action::WitnessOriginalBytes { .. } => {
            let Some(row) = stored(s)? else {
                return Ok(None);
            };
            // A previously witnessed, identical operation may resolve its original receipt while live.
            let mut pending = row.clone();
            pending.witnessed_at = None;
            if now >= row.valid_through
                || pending.require_witness(i).is_err()
                || !verify_reserved(s, &row.original, target, now, crypto)?
            {
                return Ok(None);
            }
            Some(SourceAuthorization {
                expires_at: Some(row.valid_through),
            })
        }
        Action::WitnessFreshAllocation(w) => {
            let Some(row) = stored(s)? else {return Ok(None);};
            if now >= row.valid_through || i.administrator_certificate_sha256 != row.original.administrator_certificate_sha256
                || i.administrator_enrollment_revision != row.original.administrator_enrollment_revision
                || i.qualification != row.original.qualification || w.require_observation(&row).is_err()
                || !verify_reserved(s,&row.original,target,now,crypto)? || !fresh::current_owners(s,&w.sources)? {
                return Ok(None);
            }
            Some(SourceAuthorization{expires_at:Some(row.valid_through)})
        }
        Action::Initial{..} => fresh::authorize_install(s,i,target,now,crypto)?,
        Action::Refresh { .. } => rotation::authorize(s, i, target, now, crypto)?,
    };
    Ok(grant)
}

impl Transition<'_> {
    pub(super) fn inspect_native_origin(
        &mut self,
        s: &mut Selected<'_, '_>,
        i: &InstallNativeProofPolicy,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(s, i, &cmd.route, cmd.observed_at, self.provider)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        if let Action::WitnessFreshAllocation(w) = &i.action {
            return self.witness_fresh_native(s,i,w);
        }
        let fresh_key=published::native_fresh_origin_key(s.generation).map_err(err)?;
        let mut changes=Vec::new();
        if matches!(i.action,Action::ReserveOriginalObservation{..}){
            // An installed origin remains available for recovery. Only an expired,
            // uninstalled reservation may be superseded, deleting its witness atomically.
            if s.get(meta_protocol::managed::policy::native_proof_policy_key(s.generation).map_err(err)?)?.is_some(){return Err(conflict());}
            if s.get(fresh_key.clone())?.is_some(){changes.push(Change::Delete(fresh_key));}
        }
        let value = match &i.action {
            Action::ReserveOriginalObservation { .. } => {
                let now = cmd.observed_at;
                if cmd.absolute_deadline <= now
                    || cmd
                        .absolute_deadline
                        .epoch_second
                        .saturating_sub(now.epoch_second)
                        > 600
                    || stored(s)?.is_some_and(|old| old.valid_through > now)
                {
                    return Err(conflict());
                }
                NativeOriginInspection {
                    original: i.clone(),
                    reserved_at: self.applied,
                    valid_through: cmd.absolute_deadline,
                    witnessed_at: None,
                }
            }
            Action::WitnessOriginalBytes { .. } => {
                let mut row = stored(s)?.ok_or_else(conflict)?;
                row.require_witness(i).map_err(|_| conflict())?;
                row.witnessed_at = Some(self.applied);
                row
            }
            _ => return Err(PlanError::Denied),
        };
        if s.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let cell = SourceCell::NativeOriginInspection(Box::new(value));
        changes.push(Change::Put(cell.key(s.generation).map_err(err)?,cell.encode(self.applied.index).map_err(err)?));
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: self.applied.index,
                outcome: SourceOutcome::NativeOriginInspection(
                    i.inspection_operation()
                        .map_err(err)?
                        .ok_or(PlanError::Denied)?,
                ),
            },
        })
    }
}

pub fn read_native_origin_observation(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &ObservationQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<OriginalObservation>> {
    let mut s = Selected::at_prior(view, g, applied, membership, limits);
    let Some(lease) =
        crate::source::read::selected_reader_deadline(&mut s, target, transport, now)?
    else {
        return Ok(None);
    };
    let Some(row) = stored(&mut s)? else {
        return Ok(None);
    };
    let actor = &row.original.qualification.body.observer;
    if transport.certificate_sha256 != actor.certificate_sha256
        || transport.enrollment_revision != actor.enrollment_revision
        || transport.permanent_process_sha256 != actor.permanent_process_sha256
        || now >= row.valid_through
        || row.witnessed_at.map(|c|c.index)!=query.physical_witness_revision
        || query.physical_witness_revision.is_some() && (s.get(meta_protocol::managed::policy::native_proof_policy_key(g).map_err(err)?)?.is_some()
            || s.get(published::native_global_name_custody_key(g).map_err(err)?)?.is_some())
        || row.reserved_at.index != query.revision
        || row.original.inspection_operation().map_err(err)? != Some(query.reservation)
        || !verify_reserved(&mut s, &row.original, target, now, crypto)?
        || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some(OriginalObservation {
        exact: row.original.inspection_wire().map_err(err)?,
        valid_through: lease.min(row.valid_through),
    }))
}

/// A read-only inspection is never a substitute for this installed policy.
/// Re-resolve both permanent coordinator processes, both pinned signers and
/// the exact selected routes before using a previously prepared SDK journal.
fn active_policy(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    now: InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(u64,meta_protocol::managed::policy::SignedNativeProofPolicy)>> {
    use meta_protocol::managed::policy::{native_proof_policy_key, SignedNativeProofPolicy};
    let Some(bytes) = selected.get(native_proof_policy_key(selected.generation).map_err(err)?)?
    else {
        return Ok(None);
    };
    let (rev, policy) = SignedNativeProofPolicy::decode(&bytes).map_err(err)?;
    prior(rev, selected.previous)?;
    let Some((root, _)) = selected.active_route(ROOT_DIRECTORY_SCOPE)? else {
        return Ok(None);
    };
    let Some((registry, _)) = selected.active_route(coordinator::COORDINATOR_REGISTRY_SCOPE)?
    else {
        return Ok(None);
    };
    let Some((source, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(None);
    };
    if source != *target {
        return Ok(None);
    }
    let Some((scope, _)) = crate::source::selected_source_policy(selected, target, now, crypto)?
    else {
        return Ok(None);
    };
    let Some(marker) = selected.get_family(Family::HardState, ROOT_GENESIS_KEY.to_vec())? else {
        return Ok(None);
    };
    let root_marker = RootGenesisCommitment::decode(&marker).map_err(err)?;
    if root_marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(selected.applied))
    {
        return Ok(None);
    }
    let Some((writer, wp)) = raw_actor(selected, policy.body.writer.certificate_sha256)? else {
        return Ok(None);
    };
    let Some((observer, op)) = raw_actor(selected, policy.body.observer.certificate_sha256)? else {
        return Ok(None);
    };
    if policy
        .verify(
            crypto,
            root_marker.operator_signer_sha256,
            &scope,
            &root,
            target,
        )
        .is_err()
        || policy
            .body
            .require_actors(&root, &registry, target, (&writer, &wp), (&observer, &op))
            .is_err()
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some((rev,policy)))
}

mod fresh;
mod rotation;
pub(in crate::source) mod historical;

type NativePolicy=meta_protocol::managed::policy::SignedNativeProofPolicy;
use meta_protocol::managed::{format::ManagedFormatIdentity,iceberg::ManagedIcebergTable};
/// Resolve the actual Meta-issued index base and its original positive storage scope;
/// a naked target or table UUID is not an enclave grant.
#[allow(clippy::too_many_arguments)]
pub(in crate::source) fn current_for_reference(s:&mut Selected<'_,'_>,route:&MetaScopeRoute,now:InstantValue,p:&rustls::crypto::CryptoProvider,
    target:&meta_protocol::managed::iceberg::ManagedTableTarget,principal:&str,acl:u64,revision:u64)->io::Result<Option<NativePolicy>>{
    let Some((t,grant))=crate::source::iceberg::index_reference::physical_base(s,target,principal,acl,revision)? else{return Ok(None);};
    scoped(s,route,now,p,&t.tenant,&t.catalog,&t.catalog_incarnation,t.catalog_revision,&t.location,grant.metadata.scope_sha256,None)
}

#[allow(clippy::too_many_arguments)]
fn scoped(s:&mut Selected<'_,'_>,route:&MetaScopeRoute,now:InstantValue,p:&rustls::crypto::CryptoProvider,
    tenant:&str,catalog:&str,incarnation:&str,revision:u64,root:&str,scope:[u8;32],native_namespace:Option<&[u8]>)->io::Result<Option<NativePolicy>>{
    use meta_protocol::source::catalog as cat;
    let Some((installed_rev,policy))=active_policy(s,route,now,p)? else{return Ok(None);};
    let g=s.generation;
    let Some((_,SourceCell::NativeFreshOrigin(f)))=s.table_cell::<SourceCell>(published::native_fresh_origin_key(g).map_err(err)?)? else{return Ok(None);};
    let Some((_,SourceCell::NativeNameCustody(c)))=s.table_cell::<SourceCell>(published::native_global_name_custody_key(g).map_err(err)?)? else{return Ok(None);};
    if !rotation::current(s, &policy, installed_rev, &c, p)? {return Ok(None);}
    let Some(owner)=f.witness.sources.owners.iter().find(|o|o.tenant==tenant && o.catalog==catalog && o.incarnation==incarnation
        && o.revision==revision && native_namespace.is_none_or(|n|n==o.namespace)
        && o.permits_location(root,scope)) else{return Ok(None);};
    let Some(cat::CatalogCell::Current(current))=s.catalog(cat::catalog_current_key(g,catalog).map_err(err)?)? else{return Ok(None);};
    if !owner.matches_catalog(&current) || s.catalog(cat::catalog_revision_key(g,catalog,incarnation,revision).map_err(err)?)?!=Some(cat::CatalogCell::Revision(current)) || s.exhausted {return Ok(None);}
    Ok(Some(policy))
}
pub(in crate::source) fn current_for_identity(s:&mut Selected<'_,'_>,route:&MetaScopeRoute,now:InstantValue,p:&rustls::crypto::CryptoProvider,
    t:&ManagedFormatIdentity)->io::Result<Option<NativePolicy>>{
    scoped(s,route,now,p,&t.table.tenant,&t.table.catalog,&t.deployment_incarnation,t.deployment_revision,
        &t.table_root,t.storage_namespace_sha256,Some(&t.native_catalog_namespace_id))
}
pub(in crate::source) fn current_for_table(s:&mut Selected<'_,'_>,route:&MetaScopeRoute,now:InstantValue,p:&rustls::crypto::CryptoProvider,
    t:&ManagedIcebergTable)->io::Result<Option<NativePolicy>>{
    if let Some(i)=&t.ordinary {
        return scoped(s,route,now,p,&t.tenant,&t.catalog,&t.catalog_incarnation,t.catalog_revision,&t.location,i.metadata.scope_sha256,None);
    }
    let Some(head) = selected_head(s, t)? else { return Ok(None) };
    // Historical readers independently verify the requested snapshot and hold.
    current_for_identity(s, route, now, p, &head.identity)
}

fn selected_head(
    s: &mut Selected<'_, '_>, table: &ManagedIcebergTable,
) -> io::Result<Option<Box<meta_protocol::managed::format::IcebergHead>>> {
    let key = published::source_head_identity_key(
        s.generation, &table.table_identity(), &table.catalog_incarnation,
    ).map_err(err)?;
    let Some(SourceCell::IcebergHead(head)) = s.source(key)? else { return Ok(None) };
    if head.identity.table != table.table_identity() || head.identity.table_uuid != table.table_uuid
        || head.identity.deployment_incarnation != table.catalog_incarnation
        || head.identity.deployment_revision != table.catalog_revision
        || head.identity.table_root != table.location
    {
        return Ok(None);
    }
    Ok(Some(head))
}

/// A positive INSERT consumes a prior accepted head but produces a new
/// admission. The predecessor proves only its exact immutable membership.
/// The sole returned writer authority is still the current signed policy.
pub(in crate::source) fn current_for_append(
    s: &mut Selected<'_, '_>, route: &MetaScopeRoute, now: InstantValue,
    crypto: &rustls::crypto::CryptoProvider, table: &ManagedIcebergTable,
) -> io::Result<Option<NativePolicy>> {
    if table.ordinary.is_some() {
        return current_for_table(s, route, now, crypto, table);
    }
    let Some(head) = selected_head(s, table)? else { return Ok(None) };
    let Some(accepted) = &head.accepted else { return Ok(None) };
    if table.head_revision < 2 || head.head_revision != table.head_revision {
        return Ok(None);
    }
    let Some(current) = current_for_identity(s, route, now, crypto, &head.identity)? else {
        return Ok(None);
    };
    if !historical::matches(s, &current, &accepted.membership.proof_namespace)? || s.exhausted {
        return Ok(None);
    }
    Ok(Some(current))
}

pub(in crate::source) fn current_for_retained(s:&mut Selected<'_,'_>,route:&MetaScopeRoute,now:InstantValue,p:&rustls::crypto::CryptoProvider,
    t:&meta_protocol::source::materialization::RetainedSourceUse)->io::Result<Option<NativePolicy>>{
    // No lookup of today's head: previous snapshots remain authorized only by the caller's
    // exact original retained source + reverse hold + current read rights.
    scoped(s,route,now,p,&t.source.tenant,&t.source.catalog,&t.source.catalog_incarnation,t.catalog_revision,&t.root,t.metadata.scope_sha256,None)
}

/// Only disclose a current commitment, never the frozen inspection plan or a
/// capability to use it. A dead or disconnected writer is not proof of retirement.
pub fn read_native_renewal(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    expected_policy: [u8; 32],
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<([u8; 32], InstantValue)>> {
    use meta_protocol::managed::policy::{native_proof_policy_key, SignedNativeProofPolicy};
    let mut s = Selected::at_prior(view, g, applied, membership, limits);
    let Some((root, _)) = s.active_route(ROOT_DIRECTORY_SCOPE)? else {
        return Ok(None);
    };
    let Some(origin) = stored(&mut s)? else {
        return Ok(None);
    };
    let admin = origin.original.administrator_certificate_sha256;
    if expected_policy == [0; 32]
        || transport.certificate_sha256 != admin
        || transport.enrollment_revision != origin.original.administrator_enrollment_revision
    {
        return Ok(None);
    }
    let Some((enrollment, process)) = raw_actor(&mut s, admin)? else {
        return Ok(None);
    };
    let Ok(selected) = SourceTransportActor::from_selected(
        &RootActorRole::Administrator, root.clone(), root.clone(), target, admin,
        &enrollment, &process, applied,
    ) else {
        return Ok(None);
    };
    if &selected != transport {
        return Ok(None);
    }
    let Some(until) = crate::source::read::selected_floor_deadline(&mut s, target, now, applied)? else {
        return Ok(None);
    };
    let Some((scope, _)) = crate::source::selected_source_policy(&mut s, target, now, crypto)? else {
        return Ok(None);
    };
    let Some(marker) = s.get_family(Family::HardState, ROOT_GENESIS_KEY.to_vec())? else {
        return Ok(None);
    };
    let marker = RootGenesisCommitment::decode(&marker).map_err(err)?;
    let Some(raw) = s.get(native_proof_policy_key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, policy) = SignedNativeProofPolicy::decode(&raw).map_err(err)?;
    prior(revision, s.previous)?;
    if marker.retention_released.as_ref().is_none_or(|r| !r.released_at.at_or_before(applied))
        || policy.body.commitment().map_err(err)? != expected_policy
        || policy.verify(crypto, marker.operator_signer_sha256, &scope, &root, target).is_err()
    {
        return Ok(None);
    }
    let Some((at, SourceCell::NativeNameCustody(custody))) =
        s.table_cell::<SourceCell>(published::native_global_name_custody_key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    if at != custody.changed_at.index || !custody.changed_at.at_or_before(applied)
        || !rotation::drained(&mut s, &custody)?
        || !rotation::retired(&mut s, &policy)?
        || !rotation::current(&mut s, &policy, revision, &custody, crypto)?
        || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some((custody.commitment().map_err(err)?, until)))
}
