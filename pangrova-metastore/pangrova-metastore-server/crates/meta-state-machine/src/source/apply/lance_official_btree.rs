// SPDX-License-Identifier: Apache-2.0
//! Original SQL + both named independent release roles + exact preexisting native DATA.
//! Recheck the same SQL, both worker leases and the prior immutable head on every transition.
use super::*;
use meta_capability::original_v2::pangrova::protocol::v2::WorkerExecutionIdentity;
use meta_protocol::{
    command::InstantValue,
    root::directory::{RootActorProcess, EXECUTION_OWNER_SCOPE},
    source::{
        lance::{
            self,
            official_btree::{
                claim::{Command, Ledger, Named, Original, SourceCut},
                input::originals,
                logical::Selection,
            },
        },
        qualification::scalar_btree::{self, Qualified, Role},
        stage::StageWorker,
        task::frames::worker_execution_sha256,
        transport::SourceTransportActor,
    },
    worker::WorkerEndpoint,
};
fn process(
    selected: &mut Selected<'_, '_>,
    named: &Named,
    role: Role,
    manifest: [u8; 32],
    route: &MetaScopeRoute,
    now: InstantValue,
    policy: &SourceScopePolicy,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(Qualified, StageWorker, InstantValue)>> {
    let Some(m) = selected.registered_worker_by_id(&named.worker, now)? else {
        return Ok(None);
    };
    let id = &m.fence.identity;
    let Some(q) =
        scalar_btree::verify(role, &named.report, &m, now, manifest, policy, provider).ok()
    else {
        return Ok(None);
    };
    let endpoint = WorkerEndpoint::from(&m.registration);
    let execution = worker_execution_sha256(&WorkerExecutionIdentity {
        admission_domain_id: id.admission_domain_id.clone(),
        incarnation_id: id.incarnation_id.clone(),
    });
    // Shared admission checks live registry, scope clock, TLS process reverse, enrollment and pool.
    if !selected.ready_target(route, now, &endpoint, execution)? {
        return Ok(None);
    }
    let Some(raw) = selected
        .get(RootActorProcess::worker_identity_key(selected.generation, id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let (rev, process) = RootActorProcess::decode(&raw).map_err(err)?;
    if rev == 0 || rev > m.registration_revision || selected.exhausted {
        return Ok(None);
    }
    Ok(Some((
        q,
        StageWorker {
            fence: m.fence,
            certificate_sha256: process.certificate_sha256,
            enrollment_revision: rev,
            registration_revision: m.registration_revision,
        },
        m.expires_at,
    )))
}
fn millis(t: InstantValue) -> Option<u64> {
    u64::try_from(t.epoch_second)
        .ok()?
        .checked_mul(1000)?
        .checked_add(u64::from(t.nano / 1_000_000))
}
struct Current {
    ledger: Ledger,
    exists: bool,
    epoch: u64,
    horizon: InstantValue,
    observation: lance::Observation,
    catalog_fingerprint: [u8; 32],
}
impl Current {
    fn valid(&self) -> bool {
        let Some(parent) = self.observation.head.ordinary.as_deref() else {
            return false;
        };
        self.ledger
            .validate(SourceCut {
                parent,
                data: &self.observation.data,
                rows: self.observation.head.rows,
                catalog_fingerprint: self.catalog_fingerprint,
            })
            .is_some()
    }
}
fn select(
    s: &mut Selected<'_, '_>,
    command: &Command,
    at: PersistedLogId,
    route: &MetaScopeRoute,
    transport: &SourceTransportActor,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Current>> {
    use meta_protocol::source::catalog::{self, CatalogCell};
    let prior = match s.table_cell::<SourceCell>(command.key(s.generation).map_err(err)?)? {
        Some((revision, SourceCell::LanceOfficialBtree(ledger)))
            if revision == ledger.latest().index =>
        {
            Some(*ledger)
        }
        None => None,
        _ => return Ok(None),
    };
    let i = match (command, &prior) {
        (Command::Qualify(i), _) => i,
        (_, Some(v))
            if command.source() == &v.original.intent.source
                && (v.next(command) || v.contains(command)) =>
        {
            &v.original.intent
        }
        _ => return Ok(None),
    };
    let c = &i.source;
    let t = &c.source;
    let Some((execution, _)) = s.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    let Some(CatalogCell::Current(catalog)) =
        s.catalog(catalog::catalog_current_key(s.generation, &t.table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if execution.group_id != route.group_id
        || catalog.name != t.table.catalog
        || catalog.incarnation != t.deployment_incarnation
        || catalog.revision != t.deployment_revision
        || catalog.provider != "lance"
    {
        return Ok(None);
    }
    let q = lance::Query {
        compaction_candidate: false,
        official_btree: Some(Box::new(Selection::Pinned(c.clone()))),
        blob_audit: None,
        custody_counts: false,
        append: None,
        reader: None,
        original: None,
        dataset: None,
        protected: None,
        scalar: None,
        quality: None,
        maintenance: None,
        coordinator: c.owner.owner_id.clone(),
        incarnation: c.owner.owner_incarnation.clone(),
        table: t.table.clone(),
        table_uuid: t.table_uuid().map_err(err)?,
        catalog_incarnation: t.deployment_incarnation.clone(),
        catalog_revision: t.deployment_revision,
        physical_id: t.table_id.clone(),
        dataset_uri: t.dataset_uri.clone(),
        principal: c.actor.principal.clone(),
        authorization_revision: c.authorization_revision,
    };
    let Some(obs) =
        super::lance_declaration::read_selected(s, route, &q, provider, transport, now)?
    else {
        return Ok(None);
    };
    let Some(root) = obs.head.ordinary.as_ref() else {
        return Ok(None);
    };
    let Some(membership) = originals(t, &obs.data) else {
        return Ok(None);
    };
    let Some((policy, _)) = crate::source::selected_source_policy(s, route, now, provider)? else {
        return Ok(None);
    };
    let manifest = root.manifest.content_sha256;
    let Some((a, builder, ba)) = process(
        s,
        &i.builder,
        Role::Build,
        manifest,
        route,
        now,
        &policy,
        provider,
    )?
    else {
        return Ok(None);
    };
    let Some((b, observer, ob)) = process(
        s,
        &i.observer,
        Role::IndependentObserve,
        manifest,
        route,
        now,
        &policy,
        provider,
    )?
    else {
        return Ok(None);
    };
    if !scalar_btree::original_pair(&a, &b)
        || builder.certificate_sha256 == observer.certificate_sha256
        || s.exhausted
    {
        return Ok(None);
    }
    let original = Original {
        intent: i.clone(),
        at: prior.as_ref().map_or(at, |v| v.original.at),
        builder,
        observer,
        manifest,
        membership,
        count: u32::try_from(obs.data.len()).map_err(err)?,
        schema: obs.head.schema_sha256,
    };
    let exists = prior.is_some();
    let ledger = match prior {
        Some(row) if row.original == original => row,
        Some(_) => return Ok(None),
        None => Ledger::new(original),
    };
    let mut horizon = obs.valid_through.min(ba).min(ob);
    if let Some(deadline) = ledger.deadline_ms() {
        if ledger.epoch() != Some(execution.authority_epoch)
            || millis(now).is_none_or(|v| v >= deadline)
        {
            return Ok(None);
        }
        horizon = horizon.min(InstantValue {
            epoch_second: (deadline / 1000) as i64,
            nano: (deadline % 1000) as u32 * 1_000_000,
        });
    }
    Ok(Some(Current {
        ledger,
        exists,
        epoch: execution.authority_epoch,
        horizon,
        observation: obs,
        catalog_fingerprint: catalog.configuration_fingerprint_sha256,
    }))
}
pub(in crate::source) fn authorize(
    s: &mut Selected<'_, '_>,
    command: &Command,
    r: &MetaScopeRoute,
    t: &SourceTransportActor,
    now: InstantValue,
    p: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    Ok(
        select(s, command, s.applied, r, t, now, p)?.map(|cut| SourceAuthorization {
            expires_at: Some(cut.horizon),
        }),
    )
}
impl Transition<'_> {
    pub(super) fn lance_official_btree(
        &mut self,
        s: &mut Selected<'_, '_>,
        command: &Command,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let mut cut = select(
            s,
            command,
            self.applied,
            &cmd.route,
            &cmd.transport_actor,
            cmd.observed_at,
            self.provider,
        )?
        .ok_or(PlanError::Denied)?;
        if cut.horizon < cmd.absolute_deadline {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(s)? {
            if !cut.exists || !cut.ledger.contains(command) || s.exhausted {
                return Err(PlanError::Denied);
            }
            return Ok(replay);
        }
        let digest = match command {
            Command::Qualify(_) if !cut.exists => cut.ledger.original.digest().map_err(err)?,
            _ if cut.exists && cut.ledger.next(command) => {
                let deadline = millis(cmd.absolute_deadline).ok_or(PlanError::Denied)?;
                if millis(cmd.observed_at).is_none_or(|n| n >= deadline) {
                    return Err(PlanError::Denied);
                }
                let digest = cut
                    .ledger
                    .issue(command, self.applied, cut.epoch, deadline)
                    .map_err(|_| PlanError::Denied)?;
                if !cut.valid() {
                    return Err(PlanError::Denied);
                }
                digest
            }
            _ => return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict)),
        };
        let mut cells = Vec::new();
        if cut.ledger.published_at() == Some(self.applied) {
            let version = cut.ledger.version().ok_or(PlanError::Denied)?;
            let head = cut.ledger.published_head().ok_or(PlanError::Denied)?;
            let current = &cut.observation.head;
            if current.source != head.source
                || current.rows != head.rows
                || current.schema_sha256 != head.schema_sha256
                || current.version.checked_add(1) != Some(head.version)
                || current.head_revision.checked_add(1) != Some(head.head_revision)
                || s.source(version.key(s.generation).map_err(err)?)?.is_some()
                || s.source(
                    meta_protocol::source::ordinary::publication_key(
                        s.generation,
                        &version.execution,
                    )
                    .map_err(err)?,
                )?
                .is_some()
            {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
            }
            cells.push(SourceCell::LanceVersion(version));
            cells.push(SourceCell::Head(head));
        }
        if s.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let revision = self.applied.index;
        cells.push(SourceCell::LanceOfficialBtree(Box::new(cut.ledger)));
        Ok(Mutation {
            changes: source_rows(s.generation, revision, cells)?,
            entered_now: command.dispatches(),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::LanceOfficialBtree((
                    command.digest().map_err(err)?,
                    digest,
                )),
            },
        })
    }
}
