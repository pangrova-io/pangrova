// SPDX-License-Identifier: Apache-2.0
//! Original SDK output custody and the first visible Paimon main reference.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::{
        format::{ManagedFormat, ManagedFormatIdentity, NativeMembershipDigest},
        iceberg::ManagedPaimonSchemaRead,
    },
    object::transfer::OriginalAction,
    source::{
        paimon::publication::{self as model, Action, Cell, Intent},
        publication::hex,
    },
};
use sha2::{Digest, Sha256};

// The declaration authenticates SHA256(namespace-id text). Object ACKs and
// the SDK membership digest carry the namespace-id itself, a canonical hex hash.
pub(in crate::source) fn physical(
    identity: &ManagedFormatIdentity,
    scope: [u8; 32],
) -> Option<ManagedFormatIdentity> {
    if <[u8; 32]>::from(Sha256::digest(hex(&scope).as_bytes())) != identity.storage_namespace_sha256
    {
        return None;
    }
    Some(ManagedFormatIdentity {
        storage_namespace_sha256: scope,
        ..identity.clone()
    })
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, Option<ManagedPaimonSchemaRead>)>> {
    let q = &intent.query;
    let scope = &q.scope;
    let t = &scope.target;
    if intent.commit().is_some() {
        let key = intent.key(selected.generation).map_err(err)?;
        if let Some(SourceCell::PaimonPublication(stored)) = selected.source(key)? {
            // An already visible head cannot pass first-append admission again.
            // Its exact original can still resolve the lost commit reply while
            // the signed writer, active statement and ACL revision remain live.
            if stored.original != *intent {
                return Ok(None);
            }
            let Some(subject) = selected.subject(q.owner.execution_id.as_bytes())? else {
                return Ok(None);
            };
            if subject.statement_sha256 != q.statement_sha256().map_err(err)?
                || subject.tenant != t.tenant
                || subject.principal != scope.principal
            {
                return Ok(None);
            }
            return Ok(statement::authorize(
                selected,
                &q.owner,
                q.acceptance_sha256,
                subject,
                scope.authorization_revision,
                route,
                now,
                provider,
            )?
            .map(|auth| (auth, None)));
        }
    } else if !journal::write::has_redo(selected, q)? {
        return Ok(None);
    }
    let Some((parent,fragment)) = super::paimon_mutation::writer(selected,q,route,now)?
    else {
        return Ok(None);
    };
    let Some(roster) = selected.write_quality_rules(route, q, now, provider)? else {
        return Ok(None);
    };
    if fragment!=intent.mutation_fragment || parent.head_revision() != q.expected_head_revision
        || parent.parent_snapshot() != intent.parent_snapshot
        || parent.authorization_revision != scope.authorization_revision
        || parent.declaration.uuid != t.table_uuid
        || roster.rule_revision != intent.rule_revision
        || !selected.permits_quality_commit(route,q,intent.rule_revision,intent.quality.as_ref(),now,provider)?
        || selected.exhausted
    {
        return Ok(None);
    }
    let d = &parent.declaration;
    let valid = match &intent.action {
        Action::Transfer(target, _) => {
            let prefix = d
                .root
                .split_once("://")
                .and_then(|(_, s)| s.split_once('/'))
                .map(|(_, v)| v);
            physical(&d.identity(), target.scope_sha256).is_some()
                && prefix.is_some_and(|root| {
                    target
                        .object_key
                        .strip_prefix(root)
                        .is_some_and(|s| s.starts_with('/') && s.len() > 1)
                })
                && match target.provider {
                    meta_protocol::object::ObjectProvider::S3 => d.root.starts_with("s3://"),
                    meta_protocol::object::ObjectProvider::Oss => d.root.starts_with("oss://"),
                }
        }
        Action::Adopt(object) => {
            physical(&d.identity(), object.scope_sha256).is_some_and(|scope| {
                scope
                    .require_original_object(object, i64::MAX as u64)
                    .is_ok()
            })
        }
        Action::Commit(commit) => commit.parent == parent.current_reference(),
        Action::Chunk(..) => true,
    };
    Ok(valid.then_some((
        SourceAuthorization {
            expires_at: Some(roster.valid_through),
        },
        Some(parent),
    )))
}

/// Final publication and snapshot validation both resolve the original request
/// in ordinal order and the complete immutable membership in UTF-8 URI order.
pub(in crate::source) fn closure(
    g: u64,
    identity: &ManagedFormatIdentity,
    intent: &Intent,
    mut load: impl FnMut(Vec<u8>) -> io::Result<Option<SourceCell>>,
) -> io::Result<bool> {
    let Some(commit) = intent.commit() else {
        return Ok(false);
    };
    let same = |v: &Cell| {
        v.original.query == intent.query && v.original.rule_revision == intent.rule_revision && v.original.quality == intent.quality
            && v.original.mutation_fragment==intent.mutation_fragment
    };
    let mut digest = Sha256::new();
    if commit.membership.is_none() {
        digest.update(b"PANGROVA-META-PAIMON-EMPTY-V17\0");
    } else {
        let domain = b"paimon-2.1.1-catalog-request-v1";
        digest.update((domain.len() as u32).to_be_bytes());
        digest.update(domain);
    }
    let mut empty = Vec::new();
    let mut remaining = commit.request_size as usize;
    for n in 0..remaining.div_ceil(model::CHUNK) {
        let key = model::chunk_key(g, &intent.query.commit_fingerprint, n as u32).map_err(err)?;
        let Some(SourceCell::PaimonPublication(cell)) = load(key)? else {
            return Ok(false);
        };
        let Action::Chunk(slot, bytes) = &cell.original.action else {
            return Ok(false);
        };
        if !same(&cell) || *slot as usize != n || bytes.len() != remaining.min(model::CHUNK) {
            return Ok(false);
        }
        if commit.membership.is_none() {
            empty.extend_from_slice(bytes);
        }
        digest.update(bytes);
        remaining -= bytes.len();
    }
    if <[u8; 32]>::from(digest.finalize()) != commit.request_sha256 {
        return Ok(false);
    }
    let Some(expected) = commit.membership else {
        // The SDK validated the elected seal and allocation before dispatch.
        // Recheck the stored envelope framing and exact parent in the authority.
        return Ok(if let Some(fragment)=intent.mutation_fragment {
            if commit.parent_snapshot==0{return Ok(false);}
            meta_protocol::source::paimon::mutation::empty(&empty,commit.parent.0,fragment)
        } else if empty.starts_with(b"PPC2") {
            model::empty::cohort(&empty, &commit.parent.0, &intent.query.owner)
        } else {
            empty_receipt(&empty, &commit.parent.0)
        });
    };
    let inherited = if commit.parent_snapshot > 0 {
        let key =
            model::version_key(g, &identity.table_uuid, commit.parent_snapshot).map_err(err)?;
        let Some(previous) = load(key)? else {
            return Ok(false);
        };
        let version = model::version(&previous).map_err(err)?;
        if version.pointer.reference != commit.parent
            || version.pointer.uuid != identity.table_uuid
            || version.pointer.snapshot != commit.parent_snapshot
        {
            return Ok(false);
        }
        version
            .commit
            .slots
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
    } else {
        std::collections::BTreeSet::new()
    };
    let mut membership = None;
    let mut elected = false;
    for slot in &commit.slots {
        let Some(cell) = load(model::slot_key(g, slot).map_err(err)?)? else {
            return Ok(false);
        };
        let Some(object) = model::object(&cell, &identity.table_uuid) else {
            return Ok(false);
        };
        let own = matches!(&cell,SourceCell::PaimonPublication(v) if same(v));
        if !own && !inherited.contains(slot)
            || model::slot_id(object.scope_sha256, &object.object_key) != *slot
        {
            return Ok(false);
        }
        let Some(scope) = physical(identity, object.scope_sha256) else {
            return Ok(false);
        };
        let uri = scope.object_uri(object, i64::MAX as u64).map_err(err)?;
        if membership.is_none() {
            membership =
                Some(NativeMembershipDigest::new(&scope, ManagedFormat::Paimon).map_err(err)?);
        }
        let Some(membership) = membership.as_mut() else {
            return Ok(false);
        };
        if membership
            .observe(
                &uri,
                None,
                &hex(&object.scope_sha256),
                &uri,
                &object.version_id,
                object.size_bytes as u64,
                object.content_sha256,
            )
            .is_err()
        {
            return Ok(false);
        }
        elected |= own
            && matches!(&cell, SourceCell::PaimonPublication(v) if matches!(v.original.action,Action::Adopt(_)));
    }
    let Some(membership) = membership else {
        return Ok(false);
    };
    let (actual, _, _) = membership.finish(commit.slots.len() as u64).map_err(err)?;
    Ok(elected && actual == expected)
}

fn empty_receipt(bytes: &[u8], parent: &[u8; 16]) -> bool {
    fn length(bytes: &[u8]) -> Option<usize> {
        Some(u32::from_be_bytes(bytes.get(..4)?.try_into().ok()?) as usize)
    }
    let Some(after) = bytes.strip_prefix(b"PPE1") else {
        return false;
    };
    let Some(seal) = length(after).filter(|n| (1..=65536).contains(n)) else {
        return false;
    };
    let Some(fixed) = after
        .get(4 + seal + 32..)
        .and_then(|v| v.strip_prefix(parent))
    else {
        return false;
    };
    let Some(n) = length(fixed).filter(|n| (1..=128).contains(n)) else {
        return false;
    };
    let Some(mode) = fixed.get(4 + n..) else {
        return false;
    };
    matches!(mode, [0]) || (mode.len() == 41 && matches!(mode.first(), Some(1 | 2)))
}

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

impl Transition<'_> {
    pub(super) fn paimon_publication(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, parent)) =
            authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?
        else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let Some(parent) = parent else {
            return Err(PlanError::Denied);
        };
        let g = selected.generation;
        let key = intent.key(g).map_err(err)?;
        let mut cell = match selected.source(key)? {
            None => Box::new(Cell::create(intent, self.applied).map_err(|_| conflict())?),
            Some(SourceCell::PaimonPublication(mut cell)) => {
                cell.advance(intent, cmd.intent_sha256, self.applied)
                    .map_err(|_| conflict())?;
                cell
            }
            Some(_) => return Err(conflict()),
        };
        let receipt = SourceAuthorityReceipt {
            operation_id: cmd.operation_id.clone(),
            intent_sha256: cmd.intent_sha256,
            applied_revision: self.applied.index,
            absolute_deadline: cmd.absolute_deadline,
            outcome: SourceOutcome::PaimonPublication(intent.digest().map_err(err)?),
        };
        if intent.commit().is_some() {
            let complete = closure(g, &parent.declaration.identity(), intent, |k| {
                selected.source(k)
            })?;
            if !complete {
                return Err(conflict());
            }
            let Some(plan) = journal::write::plan_commit(
                selected,
                &intent.query.owner.execution_id,
                cmd,
                &receipt,
                self.applied,
            )?
            else {
                return Err(PlanError::Denied);
            };
            if !intent.empty() {
                let (domain, reference) = self
                    .format_domain
                    .issue_paimon_reference()
                    .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Capacity))?;
                self.format_domain = domain;
                cell.published = Some(reference);
            }
            self.write_commit = Some(plan);
        }
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let mut cells = Vec::new();
        if cell.published.is_some() {
            cells.push(SourceCell::PaimonPointer(
                model::Pointer::for_publication(&cell).map_err(err)?,
            ));
        }
        cells.push(SourceCell::PaimonPublication(cell));
        Ok(Mutation {
            changes: source_rows(g, self.applied.index, cells)?,

            receipt,
            entered_now: matches!(intent.action, Action::Transfer(_, OriginalAction::Start)),
        })
    }
}
