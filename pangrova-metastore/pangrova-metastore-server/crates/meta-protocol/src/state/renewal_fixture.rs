//! Standalone renewal model for state tests. It checks roster consistency,
//! deterministic lease updates, receipt encoding and replay against a fixed clock.

use super::{
    append_anchor, plus_millis, read_anchor, receipt_key, AnchorState, OwnerIndex, ReceiptBudget,
};
use crate::command::{
    framed, opaque, read_frame, InstantValue, MetaScopeRoute, RenewOwnedCommand, RenewalRejection,
    TypedResponse, FEATURE_RENEW_OWNED,
};
use crate::storage::{decode, encode, CodecError, Cursor, Kind};

/// A replay must preserve the original deadline alongside the immutable result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PersistedRenewalReceipt {
    pub response: TypedResponse,
    pub absolute_deadline: InstantValue,
}
impl PersistedRenewalReceipt {
    pub fn operation_id(&self) -> Result<&[u8], CodecError> {
        match &self.response {
            TypedResponse::RenewOwned { operation_id, .. }
            | TypedResponse::Rejected { operation_id, .. } => Ok(operation_id),
            _ => Err(CodecError::Kind),
        }
    }
}
pub fn encode_receipt(v: &PersistedRenewalReceipt, max: usize) -> Result<Vec<u8>, CodecError> {
    let mut p = Vec::new();
    v.absolute_deadline.validate()?;
    v.absolute_deadline.append(&mut p);
    let (op, digest, rev) = match &v.response {
        TypedResponse::RenewOwned {
            operation_id,
            intent_sha256,
            applied_revision,
            anchors,
        } => {
            p.push(1);
            let mut last: Option<&str> = None;
            p.extend(
                u32::try_from(anchors.len())
                    .map_err(|_| CodecError::Bounds)?
                    .to_be_bytes(),
            );
            for a in anchors {
                if last.is_some_and(|l| l >= a.execution_id.as_str()) {
                    return Err(CodecError::NonCanonical);
                }
                append_anchor(a, &mut p)?;
                if p.len() > max {
                    return Err(CodecError::Bounds);
                }
                last = Some(&a.execution_id);
            }
            (operation_id, intent_sha256, *applied_revision)
        }
        TypedResponse::Rejected {
            operation_id,
            intent_sha256,
            applied_revision,
            reason,
        } => {
            if *reason != RenewalRejection::Capacity {
                return Err(CodecError::Kind);
            }
            p.push(2);
            p.push(1);
            (operation_id, intent_sha256, *applied_revision)
        }
        _ => return Err(CodecError::Kind),
    };
    opaque(op)?;
    framed(&mut p, op)?;
    p.extend(digest);
    encode(Kind::RenewalReceipt, rev, FEATURE_RENEW_OWNED, &p, max)
}
pub fn decode_receipt(
    b: &[u8],
    max: usize,
    max_anchors: usize,
) -> Result<PersistedRenewalReceipt, CodecError> {
    let (rev, f, p) = decode(Kind::RenewalReceipt, b, FEATURE_RENEW_OWNED, max)?;
    if f != FEATURE_RENEW_OWNED {
        return Err(CodecError::Feature);
    }
    let mut c = Cursor::new(p);
    let absolute_deadline = InstantValue::read(&mut c)?;
    let kind = c.u8()?;
    let mut anchors = Vec::new();
    let mut reason = None;
    match kind {
        1 => {
            let n = c.u32()? as usize;
            if n > max_anchors || n > c.rest.len() / 40 {
                return Err(CodecError::Bounds);
            }
            for _ in 0..n {
                anchors.push(read_anchor(&mut c)?);
            }
        }
        2 => {
            if c.u8()? != 1 {
                return Err(CodecError::Kind);
            }
            reason = Some(RenewalRejection::Capacity);
        }
        _ => return Err(CodecError::Kind),
    }
    let op = read_frame(&mut c, 128)?;
    let digest = c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
    c.finish()?;
    let response = if let Some(reason) = reason {
        TypedResponse::Rejected {
            operation_id: op,
            intent_sha256: digest,
            applied_revision: rev,
            reason,
        }
    } else {
        TypedResponse::RenewOwned {
            operation_id: op,
            intent_sha256: digest,
            applied_revision: rev,
            anchors,
        }
    };
    let v = PersistedRenewalReceipt {
        response,
        absolute_deadline,
    };
    if encode_receipt(&v, max)? != b {
        return Err(CodecError::NonCanonical);
    }
    Ok(v)
}

impl ReceiptBudget {
    pub fn admit(
        self,
        scope: &[u8],
        receipt: &PersistedRenewalReceipt,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        let bytes = receipt_storage_bytes(scope, receipt, self.max_receipt_payload as usize)?;
        self.admit_encoded_bytes(bytes)
    }
}

/// Exact portable occupancy includes full key, including fixed generation
/// prefix bytes, and full checksum envelope, independent of generation value.
pub fn receipt_storage_bytes(
    scope: &[u8],
    receipt: &PersistedRenewalReceipt,
    max: usize,
) -> Result<u64, CodecError> {
    let key = receipt_key(1, scope, receipt.operation_id()?)?;
    let value = encode_receipt(receipt, max)?;
    u64::try_from(
        key.len()
            .checked_add(value.len())
            .ok_or(CodecError::Bounds)?,
    )
    .map_err(|_| CodecError::Bounds)
}
#[derive(Debug)]
pub struct RenewalInput<'a> {
    pub route: &'a MetaScopeRoute,
    pub activation_version: u64,
    pub clock_floor: InstantValue,
    pub roster: &'a [(AnchorState, OwnerIndex)],
    pub existing_receipt: Option<&'a PersistedRenewalReceipt>,
    pub receipt_budget: &'a ReceiptBudget,
}
#[derive(Debug)]
pub struct RenewalPlan {
    pub response: TypedResponse,
    pub changes: Vec<AnchorState>,
    pub receipt_to_write: Option<PersistedRenewalReceipt>,
    pub new_receipt_budget: Option<ReceiptBudget>,
    pub new_clock_floor: Option<InstantValue>,
}
fn terminal(response: TypedResponse) -> RenewalPlan {
    RenewalPlan {
        response,
        changes: vec![],
        receipt_to_write: None,
        new_receipt_budget: None,
        new_clock_floor: None,
    }
}
/// Caller MUST obtain complete owner index range and all primary values from
/// one pinned selected generation. Effective bounds come from durable policy.
pub fn plan_renew_owned(
    input: RenewalInput<'_>,
    cmd: &RenewOwnedCommand,
    revision: u64,
) -> Result<RenewalPlan, CodecError> {
    cmd.validate()?;
    cmd.observed_at.validate_micros()?;
    input.clock_floor.validate_micros()?;
    input.route.validate()?;
    input.receipt_budget.validate()?;
    let max_anchors = input.receipt_budget.max_roster_anchors as usize;
    let max_receipt = input.receipt_budget.max_receipt_payload as usize;
    let reject = |reason| TypedResponse::Rejected {
        operation_id: cmd.intent.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision: revision,
        reason,
    };
    let admit =
        |response: TypedResponse, changes: Vec<AnchorState>| -> Result<RenewalPlan, CodecError> {
            let receipt = PersistedRenewalReceipt {
                response: response.clone(),
                absolute_deadline: cmd.intent.absolute_deadline,
            };
            match input.receipt_budget.admit(&cmd.intent.scope_id, &receipt)? {
                Some(next) => Ok(RenewalPlan {
                    response,
                    changes,
                    receipt_to_write: Some(receipt),
                    new_receipt_budget: Some(next),
                    new_clock_floor: Some(cmd.observed_at),
                }),
                None => Ok(RenewalPlan {
                    response: TypedResponse::NotAdmitted {
                        operation_id: cmd.intent.operation_id.clone(),
                        intent_sha256: cmd.intent_sha256,
                        applied_revision: revision,
                    },
                    changes: vec![],
                    receipt_to_write: None,
                    new_receipt_budget: None,
                    new_clock_floor: Some(cmd.observed_at),
                }),
            }
        };
    // Do not persist rejection or advance time into stale/foreign scope.
    if &cmd.route != input.route || cmd.activation_version != input.activation_version {
        return Ok(terminal(reject(RenewalRejection::StaleRoute)));
    }
    if let Some(r) = input.existing_receipt {
        let (op, digest, old_rev) = match &r.response {
            TypedResponse::RenewOwned {
                operation_id,
                intent_sha256,
                applied_revision,
                ..
            }
            | TypedResponse::Rejected {
                operation_id,
                intent_sha256,
                applied_revision,
                ..
            } => (operation_id, intent_sha256, *applied_revision),
            _ => return Err(CodecError::Inconsistent),
        };
        if op != &cmd.intent.operation_id || old_rev >= revision {
            return Err(CodecError::Inconsistent);
        }
        encode_receipt(r, max_receipt)?;
        if digest != &cmd.intent_sha256 {
            return Ok(terminal(reject(RenewalRejection::Conflict)));
        }
        if r.absolute_deadline != cmd.intent.absolute_deadline {
            return Err(CodecError::Inconsistent);
        }
        return Ok(terminal(r.response.clone()));
    }
    if cmd.observed_at < input.clock_floor {
        return Err(CodecError::Inconsistent);
    }
    if input.roster.len() > max_anchors {
        return admit(reject(RenewalRejection::Capacity), vec![]);
    }
    let expiry = plus_millis(cmd.observed_at, cmd.intent.lease_millis)?;
    let mut changes = Vec::new();
    let mut last: Option<&str> = None;
    for (a, index) in input.roster {
        a.payload()?;
        let v = &a.anchor;
        if v.owner_id != cmd.intent.owner_id
            || v.owner_incarnation != cmd.intent.owner_incarnation
            || index.token != v.fencing_token
            || index.version != a.version
            || last.is_some_and(|l| l >= v.execution_id.as_str())
        {
            return Err(CodecError::Inconsistent);
        }
        last = Some(&v.execution_id);
        if v.expires_at > cmd.observed_at {
            let mut updated = a.clone();
            updated.anchor.expires_at = expiry;
            updated.version = updated.version.checked_add(1).ok_or(CodecError::Bounds)?;
            updated.payload()?;
            changes.push(updated);
        }
    }
    let response = TypedResponse::RenewOwned {
        operation_id: cmd.intent.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision: revision,
        anchors: changes.iter().map(|a| a.anchor.clone()).collect(),
    };
    let candidate = PersistedRenewalReceipt {
        response: response.clone(),
        absolute_deadline: cmd.intent.absolute_deadline,
    };
    if let Err(CodecError::Bounds) = encode_receipt(&candidate, max_receipt) {
        return admit(reject(RenewalRejection::Capacity), vec![]);
    }
    encode_receipt(&candidate, max_receipt)?;
    admit(response, changes)
}

pub fn stale_route_response(
    cmd: &RenewOwnedCommand,
    revision: u64,
) -> Result<TypedResponse, CodecError> {
    cmd.validate()?;
    Ok(TypedResponse::Rejected {
        operation_id: cmd.intent.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision: revision,
        reason: RenewalRejection::StaleRoute,
    })
}
