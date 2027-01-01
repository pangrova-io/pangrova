// SPDX-License-Identifier: Apache-2.0
//! A private pair of CREATE_ONLY receipts is not a table head. The v2 head is
//! published only after independent observation, under the original CREATE DDL.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{
        event::publication::{objects::{Pair,Genesis}, Action, Command, Intent, Row},
        lance::{self, namespace::Name, retention::Coverage, Slot},
        session::SqlOwner,
    },
    worker::WorkerLifecycle,
};

impl table::LogicalRow for Intent {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        let source = &self.original.source;
        vec![
            SourceCell::EventPublication(Row::Creation(Box::new(self.clone()))),
            SourceCell::EventPublication(Row::Root(Box::new(source.clone()))),
            SourceCell::EventPublication(Row::Table(Box::new(source.clone()))),
        ]
    }
}

impl table::LogicalRow for Genesis {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        vec![SourceCell::EventPublication(Row::Genesis(Box::new(self.clone())))]
    }
}
impl table::LogicalRow for Pair {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        vec![SourceCell::EventPublication(Row::Objects(Box::new(self.clone())))]
    }
}

/// Reuse the signed CREATE subject. Worker-derived object versions are not a
/// second DDL. A namespace created in the same apply originally had generation 0.
pub(super) fn creator(
    selected: &mut Selected<'_, '_>,
    command: &Command,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    if let Command::Merge(m)=command {
        return training::retained_event(selected,m.selection(),route,now,provider,true)
    }
    let scope = command.authority();
    let source = scope.source;
    let g = selected.generation;
    let id = source.table_uuid().map_err(err)?;
    let Some((created, SourceCell::LanceDeclaration(d))) =
        selected.table_cell::<SourceCell>(lance::declaration_key(g,id).map_err(err)?)?
    else {return Ok(None)};
    let Slot::Document(declaration) = *d else {return Ok(None)};
    let name = Name::for_source(source);
    let Some(SourceCell::LanceNamespace(ns)) = selected.source(name.key(g).map_err(err)?)?
    else {return Ok(None)};
    let physical = Slot::Physical(source.clone());
    let Some((revision, SourceCell::LanceDeclaration(root))) =
        selected.table_cell::<SourceCell>(physical.key(g).map_err(err)?)?
    else {return Ok(None)};
    let Some(SourceCell::BlobRetentionCoverage(coverage)) =
        selected.source(Coverage::key_for(g,id).map_err(err)?)?
    else {return Ok(None)};
    if declaration.source != *source || declaration.schema_sha256 != scope.schema
        || !declaration.event_table() || ns.name != name || !ns.live
        || ns.generation == 0 || ns.generation > created || revision != created || *root != physical
        || coverage != Coverage::at_creation(&declaration,created).map_err(err)? || selected.exhausted
    {
        return Ok(None);
    }
    let namespace_generation=if ns.generation == created {0} else {ns.generation};
    if let Command::Genesis(genesis)=command {
        let Ok(original)=genesis.declaration(&declaration,namespace_generation,1)
        else {return Ok(None)};
        return lance_declaration::authorize(selected,&original,route,now,provider)
    }
    if let Command::Objects(pair)=command {
        let Ok(original)=pair.input.issuance().declaration(&declaration,namespace_generation,pair.input.version)
        else {return Ok(None)};
        return lance_declaration::authorize(selected, &original, route, now, provider)
    }
    let original = lance::Command {
        owner: scope.owner.clone(),
        acceptance_sha256: scope.acceptance,
        actor: SqlOwner {tenant:source.table.tenant.clone(),principal:scope.principal.to_owned()},
        authorization_revision: scope.revision,
        namespace_generation,
        declaration,
    };
    lance_declaration::authorize(selected, &original, route, now, provider)
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    command: &Command,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some(mut auth) = creator(selected,command,route,now,provider)? else {return Ok(None)};
    if let Command::Merge(m)=command {
        use meta_protocol::root::directory::EXECUTION_OWNER_SCOPE;
        let Some((execution,_))=selected.active_route(EXECUTION_OWNER_SCOPE)? else {return Ok(None)};
        if m.deadline()<=now || execution.group_id!=route.group_id || execution.authority_epoch!=m.epoch() {
            return Ok(None)
        }
        auth.expires_at=Some(auth.expires_at.map_or(m.deadline(),|end| end.min(m.deadline())));
    }
    let Some((workers, _)) = selected.active_route(WORKER_REGISTRY_SCOPE)? else {
        return Ok(None);
    };
    if workers.group_id != route.group_id {
        return Ok(None);
    }
    let worker = &command.authority().issuer.worker;
    let Some(member) = selected.registered_worker_by_id(&worker.worker_id, now)? else {
        return Ok(None);
    };
    if member.lifecycle != WorkerLifecycle::Ready
        || member.fence.identity != *worker
        || member.registration.identity != *worker
        || member.expires_at <= now
        || selected.exhausted
    {
        return Ok(None);
    }
    auth.expires_at = Some(
        auth.expires_at
            .map_or(member.expires_at, |prior| prior.min(member.expires_at)),
    );
    Ok(Some(auth))
}

/// A Worker callback proves the current issuance, never just an earlier creator.
/// An already consumed request cannot regain authority from its private row.
pub(super) fn proof(
    selected:&mut Selected<'_, '_>,
    command:&Command,
    route:&MetaScopeRoute,
    now:InstantValue,
    provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<SourceAuthorization>>{
    let version=match command {
        Command::Genesis(_)=>Some(1),
        Command::Initialize(step) if matches!(step.action,Action::Prepare)=>Some(2),
        Command::Initialize(step) if matches!(step.action,Action::Observe(_))=>None,
        Command::Objects(pair) if pair.entered()=>None,
        Command::Merge(m) if m.entered()=>None,
        _=>return creator(selected,command,route,now,provider),
    };
    let Some(auth)=authorize(selected,command,route,now,provider)? else {return Ok(None)};
    if let Some(version)=version {
        let key=Pair::key_for(selected.generation,command.authority().source,version).map_err(err)?;
        if selected.source(key)?.is_some() {return Ok(None)}
    }
    if let Command::Merge(m)=command {
        let Some(current)=event_merge::retained(selected,m.selection(),true)? else {return Ok(None)};
        if current.stage!=m.stage(){return Ok(None)}
    }
    Ok((!selected.exhausted).then_some(auth))
}

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

fn objects(
    selected: &mut Selected<'_, '_>,
    source:&published::SourceIdentity,
    version:u8,
) -> Result<Option<Box<Pair>>,PlanError> {
    let key=Pair::key_for(selected.generation,source,version).map_err(err)?;
    match selected.source(key)? {
        Some(SourceCell::EventPublication(Row::Objects(p)))=>Ok(Some(p)),
        None=>Ok(None),
        _=>Err(err("invalid event object receipt").into()),
    }
}

impl Transition<'_> {
    pub(super) fn event_publication(
        &mut self,
        selected: &mut Selected<'_, '_>,
        command: &Command,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        authorize(selected, command, &cmd.route, cmd.observed_at, self.provider)?
            .ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let applied_revision = self.applied.index;
        let (changes,entered_now)=match command {
            Command::Merge(m)=>event_merge::plan(selected,m,applied_revision)?,
            _=>initialize(selected,command,applied_revision)?,
        };
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::EventPublication(
                    command.operation_id().map_err(err)?.as_slice().try_into()
                        .map_err(|_| err("invalid event operation"))?,
                ),
            },
        })
    }
}

fn initialize(selected:&mut Selected<'_, '_>,command:&Command,applied_revision:u64)->Result<(Vec<Change>,bool),PlanError>{
        let source = command.authority().source;
        let g = selected.generation;
        let key = meta_protocol::source::event::publication::creation_key(g,source).map_err(err)?;
        let prior = match selected.source(key)? {
            Some(SourceCell::EventPublication(Row::Creation(v))) => Some(v),
            None => None,
            _ => return Err(err("invalid event initialization record").into()),
        };
        let head_key=published::source_head_key(g, source).map_err(err)?;
        let Some(SourceCell::Head(head)) = selected.source(head_key.clone())? else {return Err(conflict())};
        if head.source != *source || head.schema_sha256 != command.authority().schema
            || head.head_revision != 1 || head.version != 0 || head.rows != 0
            || head.ordinary.is_some() || head.accepted.is_some() {
            return Err(conflict());
        }
        let (changes,entered_now) = match command {
            Command::Merge(_)=>return Err(conflict()),
            Command::Genesis(step)=>{
                if prior.is_some(){return Err(conflict())}
                let changes=selected.plan_row(None,Some(step.as_ref()),applied_revision)?.ok_or_else(conflict)?;
                (changes,true)
            }
            Command::Objects(pair) => {
                let input=&pair.input;
                match (input.version,prior.as_deref()) {
                    (1,None)=>{
                        let reserved=input.issuance();
                        if !matches!(selected.source(reserved.key(g).map_err(err)?)?,
                            Some(SourceCell::EventPublication(Row::Genesis(original))) if *original==reserved){
                            return Err(conflict())
                        }
                    },
                    (2,Some(i)) if matches!(i.action,Action::Prepare)
                        && pair.matches_creation(i) && input.producer == i.original.preparer
                        && input.membership != i.original.membership => {},
                    _=>return Err(conflict()),
                }
                let before=objects(selected,source,input.version)?;
                if !pair.advances(before.as_deref()) { return Err(conflict()); }
                let changes=selected.plan_row(before.as_deref(),Some(pair.as_ref()),applied_revision)?
                    .ok_or_else(conflict)?;
                (changes,pair.entered())
            }
            Command::Initialize(intent) => {
                if !intent.advances(prior.as_deref()) {return Err(conflict());}
                let first=objects(selected,source,1)?.ok_or_else(conflict)?;
                let prepare=&intent.original.preparer.worker;
                let producer=&first.input.producer.worker;
                if !first.verified(intent).map_err(err)?
                    || producer.worker_id == prepare.worker_id || producer.incarnation_id == prepare.incarnation_id
                    || !matches!(intent.action,Action::Prepare)
                        && !objects(selected,source,2)?.ok_or_else(conflict)?.verified(intent).map_err(err)? {
                    return Err(conflict());
                }
                let mut changes = selected.plan_row(prior.as_deref(), Some(intent.as_ref()), applied_revision)?
                    .ok_or_else(conflict)?;
                if let Some(head) = intent.head().map_err(err)? {
                    changes.push(Change::Put(head_key,
                        SourceCell::EventHead(Box::new(head)).encode(applied_revision).map_err(err)?));
                }
                (changes,matches!(intent.action,Action::Prepare | Action::Observe(_)))
            }
        };
        Ok((changes,entered_now))
}
