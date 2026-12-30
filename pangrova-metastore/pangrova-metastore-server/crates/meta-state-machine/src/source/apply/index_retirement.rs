// SPDX-License-Identifier: Apache-2.0
//! Only the independently qualified exact-version retirement actor, while holding the real table
//! term and current original privileges, can advance this finite physical reclamation ledger.
use super::*;
use crate::source::maintenance::native_retirement::{candidate, Candidate};
use meta_protocol::{
    command::InstantValue,
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    source::indexing::{
        build::{Intent, Outcome},
        retire::{
            command::{Action, Command, Durable, Execution},
            Cell, Position, Progress, Recorded, Reservation,
        },
    },
};
pub(in crate::source) fn authorize(
    s: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    i: &Intent,
    v: &Command,
    now: InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, Candidate, [u8; 32])>> {
    let q = &v.select;
    if q.id != i.id || q.owner != i.owner || !v.actor.matches(route, &q.owner, &q.tenant, now) {
        return Ok(None);
    }
    let Some((policy, _)) = crate::source::selected_source_policy(s, route, now, crypto)? else {
        return Ok(None);
    };
    let Some(raw) = s.get_family(Family::HardState, ROOT_GENESIS_KEY.to_vec())? else {
        return Ok(None);
    };
    let marker = RootGenesisCommitment::decode(&raw).map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|x| !x.released_at.at_or_before(s.applied))
    {
        return Ok(None);
    }
    let Ok(proof) = v.actor.verify(
        route,
        &q.owner,
        now,
        &q.tenant,
        &policy,
        marker.operator_signer_sha256,
        crypto,
    ) else {
        return Ok(None);
    };
    let Some(c) = candidate(s, route, i.owner.certificate, q, now)? else {
        return Ok(None);
    };
    if !v.actor.contains(&c.original) {
        return Ok(None);
    }
    match v.action {
        Action::Start { ordinal, object }
        | Action::Witness {
            ordinal, object, ..
        } => {
            if c.objects.get(ordinal as usize) != Some(&(ordinal.into(), object)) {
                return Ok(None);
            }
        }
        Action::Seal if c.rank + 1 != c.total => return Ok(None),
        _ => {}
    }
    let until = c.until.min(v.actor.end);
    Ok((!s.exhausted && now < until).then_some((
        SourceAuthorization {
            expires_at: Some(until),
        },
        c,
        proof,
    )))
}
fn put(g: u64, revision: u64, d: Durable) -> Result<Change, PlanError> {
    let key = d.key(g).map_err(err)?;
    let raw = SourceCell::IndexNativeRetirement(Box::new(d))
        .encode(revision)
        .map_err(err)?;
    Ok(Change::Put(key, raw))
}
fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}
impl Transition<'_> {
    pub(super) fn retire_native_index(
        &mut self,
        s: &mut Selected<'_, '_>,
        i: &Intent,
        v: &Command,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let now = cmd.observed_at;
        let g = s.generation;
        let rev = self.applied.index;
        let Some((_, c, authority)) = authorize(s, &cmd.route, i, v, now, self.provider)? else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        let start = Progress::initial(c.coords.clone(), c.total).map_err(err)?;
        let key = Cell::Progress(start.clone()).key(g).map_err(err)?;
        let progress = match s.source(key)? {
            Some(SourceCell::IndexNativeRetirement(b)) => {
                let Cell::Progress(p) = b.row else {
                    return Err(PlanError::Denied);
                };
                if p.coordinates != c.coords || p.total != c.total {
                    return Err(PlanError::Denied);
                }
                p
            }
            None => start,
            _ => return Err(PlanError::Denied),
        };
        let executed = Execution {
            action: v.clone(),
            at: now,
        };
        let mut changes = Vec::new();
        match v.action {
            Action::Seal => {
                let p = progress.seal(rev).map_err(|_| conflict())?;
                changes.push(put(
                    g,
                    rev,
                    Durable {
                        row: Cell::Progress(p),
                        executed,
                        started: None,
                    },
                )?);
            }
            Action::Start { ordinal, object }
            | Action::Witness {
                ordinal, object, ..
            } => {
                let reserve = Reservation {
                    coordinates: c.coords,
                    at: Position {
                        rank: c.rank,
                        object: ordinal,
                    },
                    total: c.total,
                    width: u8::try_from(c.objects.len()).map_err(err)?,
                    object_sha256: object,
                    authority,
                    started: rev,
                };
                let k = Cell::Reserved(reserve.clone()).key(g).map_err(err)?;
                let old = s.source(k)?;
                if let Action::Witness {
                    started,
                    grade,
                    reason,
                    ..
                } = v.action
                {
                    let Some(SourceCell::IndexNativeRetirement(old)) = old else {
                        return Err(conflict());
                    };
                    let Cell::Reserved(original) = old.row else {
                        return Err(conflict());
                    };
                    if original.started != started
                        || original.coordinates != reserve.coordinates
                        || original.at != reserve.at
                        || original.total != reserve.total
                        || original.width != reserve.width
                        || original.object_sha256 != object
                    {
                        return Err(conflict());
                    }
                    let record = Recorded {
                        reservation: original,
                        grade,
                        reason,
                        witnessed: rev,
                        at: now,
                    };
                    let p = progress.record(&record).map_err(|_| conflict())?;
                    changes.push(put(
                        g,
                        rev,
                        Durable {
                            row: Cell::Recorded(record),
                            executed: executed.clone(),
                            started: Some(Box::new(old.executed)),
                        },
                    )?);
                    changes.push(put(
                        g,
                        rev,
                        Durable {
                            row: Cell::Progress(p),
                            executed,
                            started: None,
                        },
                    )?);
                } else {
                    if let Some(old) = old {
                        // A retry after a lost reply must never allocate or replace the original START.
                        // A freshly authorized actor under the live term may only recheck that same slot.
                        let SourceCell::IndexNativeRetirement(d) = old else {
                            return Err(conflict());
                        };
                        let Cell::Reserved(existing) = d.row else {
                            return Err(conflict());
                        };
                        if existing.coordinates != reserve.coordinates
                            || existing.at != reserve.at
                            || existing.total != reserve.total
                            || existing.width != reserve.width
                            || existing.object_sha256 != object
                            || !progress.allows(&existing).map_err(err)?
                        {
                            return Err(conflict());
                        }
                    } else {
                        if !progress.allows(&reserve).map_err(err)? {
                            return Err(conflict());
                        }
                        changes.push(put(
                            g,
                            rev,
                            Durable {
                                row: Cell::Reserved(reserve),
                                executed,
                                started: None,
                            },
                        )?);
                    }
                }
            }
        }
        if s.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: rev,
                outcome: SourceOutcome::IndexBuild(Outcome {
                    operation: i.digest().map_err(err)?,
                    accepted: true,
                    heartbeat: None,
                }),
            },
        })
    }
}
