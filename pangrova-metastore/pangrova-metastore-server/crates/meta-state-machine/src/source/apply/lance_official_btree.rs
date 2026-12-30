// SPDX-License-Identifier: Apache-2.0
//! Original SQL + both named independent release roles + exact preexisting native DATA.
//! Committing this one receipt neither dispatches external work nor advances a table.
use super::*;
use meta_capability::original_v2::pangrova::protocol::v2::WorkerExecutionIdentity;
use meta_protocol::{
    command::InstantValue,
    root::directory::RootActorProcess,
    source::{
        lance::{
            self,
            official_btree::{
                claim::{Intent, Named, Original},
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
fn select(
    s: &mut Selected<'_, '_>,
    i: &Intent,
    at: PersistedLogId,
    route: &MetaScopeRoute,
    transport: &SourceTransportActor,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(Original, InstantValue)>> {
    let c = &i.source;
    let t = &c.source;
    let q = lance::Query {
        official_btree: Some(Box::new(Selection::Pinned(c.clone()))),
        blob_audit: None,
        custody_counts: false,
        append: None,
        reader: None,
        original: None,
        dataset: None,
        protected: None,
        scalar: None,quality:None,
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
        at,
        builder,
        observer,
        manifest,
        membership,
        count: u32::try_from(obs.data.len()).map_err(err)?,
        schema: obs.head.schema_sha256,
    };
    Ok(Some((original, obs.valid_through.min(ba).min(ob))))
}
pub(in crate::source) fn authorize(
    s: &mut Selected<'_, '_>,
    i: &Intent,
    r: &MetaScopeRoute,
    t: &SourceTransportActor,
    now: InstantValue,
    p: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    Ok(
        select(s, i, s.applied, r, t, now, p)?.map(|(_, h)| SourceAuthorization {
            expires_at: Some(h),
        }),
    )
}
impl Transition<'_> {
    pub(super) fn lance_official_btree(
        &mut self,
        s: &mut Selected<'_, '_>,
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let (mut original, h) = select(
            s,
            i,
            self.applied,
            &cmd.route,
            &cmd.transport_actor,
            cmd.observed_at,
            self.provider,
        )?
        .ok_or(PlanError::Denied)?;
        if h < cmd.absolute_deadline {
            return Err(PlanError::Denied);
        }
        let key = i.key(s.generation).map_err(err)?;
        if let Some(replay) = self.admit_ddl(s)? {
            let Some((rev, SourceCell::LanceOfficialBtree(row))) =
                s.table_cell::<SourceCell>(key)?
            else {
                return Err(PlanError::Denied);
            };
            original.at = row.at;
            if rev != row.at.index || original != *row || s.exhausted {
                return Err(PlanError::Denied);
            }
            return Ok(replay);
        }
        if s.source(key.clone())?.is_some() {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
        }
        if s.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let digest = original.digest().map_err(err)?;
        let revision = self.applied.index;
        let row = SourceCell::LanceOfficialBtree(Box::new(original));
        Ok(Mutation {
            changes: vec![Change::Put(key, row.encode(revision).map_err(err)?)],
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::LanceOfficialBtree((i.digest().map_err(err)?, digest)),
            },
        })
    }
}
