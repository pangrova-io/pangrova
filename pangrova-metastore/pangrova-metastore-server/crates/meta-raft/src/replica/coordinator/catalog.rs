//! Actual original Coordinator fixed catalog roster and contiguous watch
//! qualification. One selected root/registry/catalog group and exact enrolled
//! mTLS process; Registered may only read this bounded cache baseline.
use crate::replica::{
    apply::{Inner, Selected},
    authority::selection::decode_scope,
    coordinator::membership::selected_coordinator,
    read::deadline::{DeadlineFailure, ReadDeadline},
    read::{deadline_check, exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
};
use crate::replica::{read::PinnedResult, ReadPublication};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::cache::{CoordinatorCacheBaseline, CoordinatorInvalidationProgress},
    coordinator::{
        CoordinatorCredentialIndex, CoordinatorFence, CoordinatorLifecycle,
        CoordinatorMembershipCell, COORDINATOR_REGISTRY_SCOPE,
    },
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::budget::{self, SourceDomainBudget},
    state,
    storage::PersistedLogId,
    watch::{self, WatchEvent, WatchWatermark},
};
use meta_storage::{Family, ReadView};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogCacheActor {
    certificate: [u8; 32],
    enrollment_revision: u64,
    registry: MetaScopeRoute,
    fence: CoordinatorFence,
    static_revision: u64,
    static_sha256: [u8; 32],
    config_policy_sha256: [u8; 32],
    config_qualification_sha256: [u8; 32],
}
impl CatalogCacheActor {
    pub fn seal_identity(&self) -> io::Result<Vec<u8>> {
        let mut p = b"PANGROVA-META-CATALOG-CACHE-ACTOR-V1\0".to_vec();
        p.extend(self.certificate);
        p.extend(self.enrollment_revision.to_be_bytes());
        p.extend(self.registry.canonical_bytes().map_err(err)?);
        for s in [
            &self.fence.identity.coordinator_id,
            &self.fence.identity.incarnation,
        ] {
            p.extend(u16::try_from(s.len()).map_err(err)?.to_be_bytes());
            p.extend(s.as_bytes())
        }
        p.extend(self.fence.generation.to_be_bytes());
        p.extend(self.fence.token.to_be_bytes());
        p.extend(self.static_revision.to_be_bytes());
        p.extend(self.static_sha256);
        p.extend(self.config_policy_sha256);
        p.extend(self.config_qualification_sha256);
        Ok(p)
    }
}
#[derive(Clone, Debug)]
pub struct CatalogConfigPolicyObservation {
    pub policy: meta_protocol::source::policy::CatalogConfigProviderPolicy,
    pub provider_policy_sha256: [u8; 32],
    pub source_scope_policy_sha256: [u8; 32],
    pub qualification_sha256: [u8; 32],
    pub acceptance_sha256: [u8; 32],
    pub route: MetaScopeRoute,
    pub generation: u64,
    pub activation: u64,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub expires: InstantValue,
}
struct CatalogSelected {
    actor: CatalogCacheActor,
    catalog_route: MetaScopeRoute,
    activation: u64,
    watermark: WatchWatermark,
    cell: CoordinatorMembershipCell,
    config: CatalogConfigPolicyObservation,
}

fn select(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    registry: &MetaScopeRoute,
    certificate: [u8; 32],
    expected: &CoordinatorFence,
) -> io::Result<Result<CatalogSelected, ReadFailure>> {
    let enrollment = match selected_coordinator(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        observed,
        registry,
        certificate,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    if enrollment.enrollment.identity != expected.identity
        || enrollment
            .allowed_scopes
            .binary_search(&SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec())
            .is_err()
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let g = selected.generation;
    let Some(cred) = view
        .read(
            Family::Auxiliary,
            &meta_protocol::coordinator::credential_key(g, certificate).map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let (cr, credential) = CoordinatorCredentialIndex::decode(&cred).map_err(err)?;
    if cr > applied.index || credential.certificate_sha256 != certificate {
        return inner.corrupt("catalog baseline current credential mismatch");
    }
    if credential.retired || credential.fence != *expected {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let Some(raw) = view
        .read(
            Family::State,
            &meta_protocol::coordinator::member_key(g, &expected.identity.coordinator_id)
                .map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("catalog baseline current member absent");
    };
    let (mr, cell) = CoordinatorMembershipCell::decode(&raw).map_err(err)?;
    if mr > applied.index || cell.member.fence != credential.fence {
        return inner.corrupt("catalog baseline current member/fence mismatch");
    }
    if cell.enrollment.enrollment_revision != enrollment.enrollment.enrollment_revision
        || credential
            .require_current(&cell, registry, certificate)
            .is_err()
        || !matches!(
            cell.member.lifecycle,
            CoordinatorLifecycle::Registered | CoordinatorLifecycle::Ready
        )
        || cell.member.expires_at <= observed
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let Some(raw) = view
        .read(
            Family::State,
            &state::clock_key(g, COORDINATOR_REGISTRY_SCOPE).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("catalog baseline registry clock absent");
    };
    let (rr, clock) = state::decode_clock(&raw).map_err(err)?;
    if rr > applied.index || cell.require_clock_floor(clock).is_err() {
        return inner.corrupt("catalog baseline registry clock/member mismatch");
    }
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let Some(directory) = decode_scope(inner, view, selected, scope, cluster, applied)? else {
        return Ok(Err(ReadFailure::Unavailable));
    };
    let catalog_route = directory.binding().map_err(err)?;
    if !directory.permits_ordinary(&catalog_route).map_err(err)? || catalog_route.group_id != group
    {
        return Ok(Err(ReadFailure::Unavailable));
    }
    if let Err(e) = exact_scope(
        inner,
        view,
        selected,
        cluster,
        group,
        applied,
        observed,
        &catalog_route,
    )? {
        return Ok(Err(e));
    }
    if let Err(e) = crate::replica::authority::selection::require_qualified_scope(
        inner, view, selected, &directory, applied,
    )? {
        return Ok(Err(e));
    }
    let Some(raw) = view
        .read(Family::State, &state::route_key(g, scope).map_err(err)?)
        .map_err(err)?
    else {
        return inner.corrupt("catalog physical route absent");
    };
    let (rr, physical, activation) = state::decode_route(&raw).map_err(err)?;
    if rr > applied.index || physical != catalog_route {
        return inner.corrupt("catalog baseline physical route mismatch");
    }
    let Some(raw) = view
        .read(Family::State, &watch::watermark_key(g, scope).map_err(err)?)
        .map_err(err)?
    else {
        return inner.corrupt("catalog baseline current watermark absent");
    };
    let watermark = WatchWatermark::decode(&raw).map_err(err)?;
    watermark.require_applied(applied).map_err(err)?;
    use meta_protocol::{
        source::policy::{source_scope_policy_key, SourceScopePolicy},
        source::qualification::{
            catalog_config_qualification_key, InstallCatalogConfigQualification,
        },
    };
    use sha2::{Digest, Sha256};
    let Some(policy_raw) = view
        .read(Family::State, &source_scope_policy_key(g).map_err(err)?)
        .map_err(err)?
    else {
        return inner.corrupt("active source missing exact catalog config policy");
    };
    let Some(qualification_raw) = view
        .read(
            Family::State,
            &catalog_config_qualification_key(g).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("active source missing actual signed catalog config qualification");
    };
    let (pr, policy) = SourceScopePolicy::decode(&policy_raw).map_err(err)?;
    let (qr, qualification) =
        InstallCatalogConfigQualification::decode(&qualification_raw).map_err(err)?;
    if pr > applied.index
        || qr > applied.index
        || qr < pr
        || qualification.require_policy(&policy).is_err()
    {
        return inner.corrupt("catalog config selected policy/qualification mismatch");
    }
    let config = CatalogConfigPolicyObservation {
        provider_policy_sha256: policy.catalog_config_provider.commitment().map_err(err)?,
        source_scope_policy_sha256: policy.commitment().map_err(err)?,
        qualification_sha256: Sha256::digest(&qualification_raw).into(),
        acceptance_sha256: qualification.acceptance_sha256(&policy).map_err(err)?,
        policy: policy.catalog_config_provider,
        route: catalog_route.clone(),
        generation: g,
        activation,
        applied,
        observed,
        expires: cell.member.expires_at,
    };
    let actor = CatalogCacheActor {
        certificate,
        enrollment_revision: cell.enrollment.enrollment_revision,
        registry: registry.clone(),
        fence: expected.clone(),
        static_revision: cell.member.registration_revision,
        static_sha256: cell.member.registration.digest().map_err(err)?,
        config_policy_sha256: config.source_scope_policy_sha256,
        config_qualification_sha256: config.qualification_sha256,
    };
    Ok(Ok(CatalogSelected {
        actor,
        catalog_route,
        activation,
        watermark,
        cell,
        config,
    }))
}
fn short(
    deadline: ReadDeadline,
    observed: InstantValue,
    expires: InstantValue,
) -> Result<ReadDeadline, ReadFailure> {
    deadline
        .shorten_recovery_to(observed, expires)
        .map_err(|e| match e {
            DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
            DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
        })
}
fn read_slice(
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
) -> Result<ReadDeadline, ReadFailure> {
    let now = clock.now().map_err(|_| ReadFailure::Unavailable)?;
    deadline.catalog_read_slice(now).map_err(|e| match e {
        DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
        DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
    })
}
#[derive(Clone, Debug)]
pub struct CatalogBaselineRecord {
    pub name: String,
    pub incarnation: String,
    pub descriptor_revision: u64,
    pub descriptor_sha256: [u8; 32],
    pub canonical_cell: Vec<u8>,
}
#[derive(Debug)]
pub struct CatalogBaselineCapture {
    pub actor: CatalogCacheActor,
    pub baseline: CoordinatorCacheBaseline,
    pub observed: InstantValue,
    pub deadline: ReadDeadline,
    pub records: Vec<CatalogBaselineRecord>,
}
pub(crate) async fn capture_baseline(
    root: &ActualRaft,
    registry: MetaScopeRoute,
    expected: CoordinatorFence,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    max_records: u64,
    max_bytes: u64,
    memory: Arc<tokio::sync::OwnedSemaphorePermit>,
) -> Result<CatalogBaselineCapture, ReadFailure> {
    let trusted = clock.clone();
    let slice = read_slice(deadline, clock.as_ref())?;
    let cut = with_verified_view(
        root,
        slice,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let _physical_capture_memory = memory;
            let current = match select(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &registry,
                certificate,
                &expected,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let deadline = match short(deadline, observed, current.cell.member.expires_at) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let Some(raw) = view
                .read(
                    Family::State,
                    &budget::source_domain_budget_key(selected.generation).map_err(err)?,
                )
                .map_err(err)?
            else {
                return inner.corrupt("catalog baseline committed capacity absent");
            };
            let (br, budget) = SourceDomainBudget::decode(&raw).map_err(err)?;
            if br > applied.index {
                return inner.corrupt("catalog baseline committed capacity future");
            }
            if budget.max_catalog_records > max_records || budget.max_catalog_bytes > max_bytes {
                return Ok(Err(ReadFailure::Unavailable));
            }
            let mut records = Vec::new();
            let mut stopped = false;
            let result = meta_state_machine::catalog::baseline::scan_current_catalogs(
                view,
                selected.generation,
                applied,
                inner.apply_limits.scan_bytes,
                |descriptor, canonical_cell| {
                    if trusted
                        .now()
                        .map_err(err)
                        .and_then(|t| {
                            deadline
                                .check(t, Some(observed))
                                .map_err(|_| io::Error::other("catalog capture deadline"))
                        })
                        .is_err()
                    {
                        stopped = true;
                        return Err(err("catalog baseline deadline"));
                    }
                    let descriptor_sha256 = descriptor.commitment().map_err(err)?;
                    records.push(CatalogBaselineRecord {
                        name: descriptor.name,
                        incarnation: descriptor.incarnation,
                        descriptor_revision: descriptor.revision,
                        descriptor_sha256,
                        canonical_cell,
                    });
                    Ok(())
                },
            );
            let roster = match result {
                Ok(v) => v,
                Err(_) if stopped => return Ok(Err(ReadFailure::DeadlineExceeded)),
                Err(e) => {
                    inner.db.quarantine();
                    return Err(e);
                }
            };
            let baseline = CoordinatorCacheBaseline {
                catalog_route: current.catalog_route,
                applied,
                generation: selected.generation,
                activation_version: current.activation,
                newest: current.watermark.newest,
                registration_revision: current.actor.static_revision,
                registration_sha256: current.actor.static_sha256,
                catalog_count: roster.count,
                catalog_roster_sha256: roster.digest,
            };
            baseline.canonical_bytes().map_err(err)?;
            Ok(Ok(CatalogBaselineCapture {
                actor: current.actor,
                baseline,
                observed,
                deadline,
                records,
            }))
        },
    )
    .await?;
    deadline_check(cut.value.deadline, clock.as_ref(), Some(cut.value.observed))?;
    Ok(cut.value)
}
/// Keep the same Coordinator lease and the latest authorization sample while
/// the service encodes this page. The capture's own deadline can be earlier.
fn checked_actor(
    cut: PinnedResult<Option<(CatalogCacheActor, InstantValue)>>,
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
) -> Result<Option<(CatalogCacheActor, ReadPublication)>, ReadFailure> {
    let Some((actor, expiry)) = cut.value else {
        return Ok(None);
    };
    let publication = ReadPublication::new(deadline, cut.observed, expiry);
    publication.check(clock)?;
    Ok(Some((actor, publication)))
}
pub(crate) async fn recheck_baseline(
    root: &ActualRaft,
    registry: MetaScopeRoute,
    expected: CoordinatorFence,
    certificate: [u8; 32],
    baseline: CoordinatorCacheBaseline,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<Option<(CatalogCacheActor, ReadPublication)>, ReadFailure> {
    let slice = read_slice(deadline, clock.as_ref())?;
    let cut = with_verified_view(
        root,
        slice,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let current = match select(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &registry,
                certificate,
                &expected,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            if applied.term != baseline.applied.term
                || applied.node_id != baseline.applied.node_id
                || baseline
                    .require_current(
                        &current.cell.member,
                        &expected,
                        &registry,
                        &current.catalog_route,
                        selected.generation,
                        current.activation,
                        applied,
                        &current.watermark,
                    )
                    .is_err()
            {
                return Ok(Ok(None));
            }
            Ok(Ok(Some((current.actor, current.cell.member.expires_at))))
        },
    )
    .await?;
    checked_actor(cut, deadline, clock.as_ref())
}
#[derive(Debug)]
pub struct CatalogInvalidationCapture {
    pub actor: CatalogCacheActor,
    pub progress: CoordinatorInvalidationProgress,
    pub observed: InstantValue,
    pub deadline: ReadDeadline,
    pub events: Vec<(WatchEvent, Vec<u8>)>,
    pub affected_catalogs: Vec<CatalogBaselineRecord>,
}
pub(crate) async fn capture_invalidation(
    root: &ActualRaft,
    registry: MetaScopeRoute,
    expected: CoordinatorFence,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    max_response_bytes: usize,
    memory: Arc<tokio::sync::OwnedSemaphorePermit>,
) -> Result<CatalogInvalidationCapture, ReadFailure> {
    if !(16384..=8 * 1024 * 1024).contains(&max_response_bytes) {
        return Err(ReadFailure::Unavailable);
    }
    let slice = read_slice(deadline, clock.as_ref())?;
    let cut = with_verified_view(
        root,
        slice,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let _physical_capture_memory = memory;
            let mut charged = 8192usize;
            let current = match select(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &registry,
                certificate,
                &expected,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            if !current.cell.member.invalidation_qualified
                || current.cell.member.invalidation_mark.is_none()
                || current.cell.member.lifecycle != CoordinatorLifecycle::Ready
            {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let deadline = match short(deadline, observed, current.cell.member.expires_at) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let from = current.cell.member.watch_position();
            let to = current.watermark.newest;
            let n = from.map_or(0, |v| v.sequence);
            let end = to.map_or(0, |v| v.sequence);
            if end.checked_sub(n).is_none_or(|v| v > 128)
                || current
                    .watermark
                    .compacted
                    .is_some_and(|c| n < c.sequence || n == c.sequence && from != Some(c))
            {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let mut events = Vec::new();
            let mut over = false;
            let scan = meta_state_machine::catalog::invalidation::scan_catalog_events(
                view,
                selected.generation,
                &current.watermark,
                from,
                to,
                |event, raw| {
                    let WatchEvent {
                        change:
                            watch::WatchChange::Catalog {
                                catalog_name,
                                incarnation,
                                ..
                            },
                        ..
                    } = &event
                    else {
                        return Err(err("noncatalog event in catalog interval"));
                    };
                    let next = charged
                        .checked_add(raw.len())
                        .and_then(|n| n.checked_add(catalog_name.len()))
                        .and_then(|n| n.checked_add(incarnation.len()))
                        .and_then(|n| n.checked_add(128))
                        .ok_or_else(|| err("catalog event response bound overflow"))?;
                    if next > max_response_bytes {
                        over = true;
                        return Err(err("catalog event response bound exceeded"));
                    }
                    charged = next;
                    events.push((event, raw));
                    Ok(())
                },
            );
            let scan = match scan {
                Ok(v) => v,
                Err(_) if over => return Ok(Err(ReadFailure::StaleRoute)),
                Err(e) => {
                    inner.db.quarantine();
                    return Err(e);
                }
            };
            let mut final_names = std::collections::BTreeMap::new();
            for (event, _) in &events {
                let meta_protocol::watch::WatchChange::Catalog {
                    catalog_name,
                    incarnation,
                    descriptor_revision,
                    descriptor_sha256,
                } = &event.change
                else {
                    return inner.corrupt("noncatalog event in catalog interval");
                };
                final_names.insert(
                    catalog_name.clone(),
                    (
                        incarnation.clone(),
                        *descriptor_revision,
                        *descriptor_sha256,
                    ),
                );
            }
            let mut affected_catalogs = Vec::with_capacity(final_names.len());
            for (name, (incarnation, revision, commitment)) in final_names {
                let key =
                    meta_protocol::source::catalog::catalog_current_key(selected.generation, &name)
                        .map_err(err)?;
                let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
                    return Ok(Err(ReadFailure::StaleRoute));
                };
                let (record_revision, cell) =
                    meta_protocol::source::catalog::CatalogCell::decode(&raw).map_err(err)?;
                let meta_protocol::source::catalog::CatalogCell::Current(descriptor) = &cell else {
                    return inner.corrupt("catalog changed current cell kind");
                };
                if record_revision > applied.index
                    || cell.key(selected.generation).map_err(err)? != key
                    || descriptor.name != name
                    || descriptor.incarnation != incarnation
                    || descriptor.revision != revision
                    || descriptor.commitment().map_err(err)? != commitment
                {
                    return inner
                        .corrupt("catalog current cell differs from final committed event");
                }
                let next = charged
                    .checked_add(raw.len())
                    .and_then(|n| n.checked_add(name.len()))
                    .and_then(|n| n.checked_add(incarnation.len()))
                    .and_then(|n| n.checked_add(128))
                    .ok_or_else(|| err("catalog affected cell response bound overflow"))?;
                if next > max_response_bytes {
                    return Ok(Err(ReadFailure::StaleRoute));
                }
                charged = next;
                affected_catalogs.push(CatalogBaselineRecord {
                    name,
                    incarnation,
                    descriptor_revision: revision,
                    descriptor_sha256: commitment,
                    canonical_cell: raw,
                });
            }
            let progress = CoordinatorInvalidationProgress {
                catalog_route: current.catalog_route,
                applied,
                generation: selected.generation,
                activation_version: current.activation,
                from,
                to,
                events_sha256: scan.digest,
                event_count: scan.count,
                registration_revision: current.actor.static_revision,
                registration_sha256: current.actor.static_sha256,
            };
            progress.canonical_bytes().map_err(err)?;
            Ok(Ok(CatalogInvalidationCapture {
                actor: current.actor,
                progress,
                observed,
                deadline,
                events,
                affected_catalogs,
            }))
        },
    )
    .await?;
    deadline_check(cut.value.deadline, clock.as_ref(), Some(cut.value.observed))?;
    Ok(cut.value)
}
pub(crate) async fn recheck_invalidation(
    root: &ActualRaft,
    registry: MetaScopeRoute,
    expected: CoordinatorFence,
    certificate: [u8; 32],
    progress: CoordinatorInvalidationProgress,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<Option<(CatalogCacheActor, ReadPublication)>, ReadFailure> {
    let slice = read_slice(deadline, clock.as_ref())?;
    let cut = with_verified_view(
        root,
        slice,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let current = match select(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &registry,
                certificate,
                &expected,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            if applied.term != progress.applied.term
                || applied.node_id != progress.applied.node_id
                || progress
                    .require_current(
                        &current.cell.member,
                        &expected,
                        &registry,
                        &current.catalog_route,
                        selected.generation,
                        current.activation,
                        applied,
                        &current.watermark,
                    )
                    .is_err()
            {
                return Ok(Ok(None));
            }
            Ok(Ok(Some((current.actor, current.cell.member.expires_at))))
        },
    )
    .await?;
    checked_actor(cut, deadline, clock.as_ref())
}

pub(crate) async fn read_config_policy(
    root: &ActualRaft,
    registry: MetaScopeRoute,
    expected: CoordinatorFence,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<(CatalogConfigPolicyObservation, ReadPublication), ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            let current = match select(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &registry,
                certificate,
                &expected,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok(current.config))
        },
    )
    .await?;
    let publication = ReadPublication::new(deadline, cut.observed, cut.value.expires);
    publication.check(clock.as_ref())?;
    // The caller may already be bound by an earlier baseline cut. A policy
    // read must never extend that workflow, even after a Coordinator renewal.
    let mut config = cut.value;
    config.expires = config.expires.min(deadline.absolute_deadline());
    Ok((config, publication))
}
