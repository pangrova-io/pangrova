//! One process-local execution reservation. The same value is persisted in
//! the anchor and its original receipt, including across a later handoff.
use super::owner::{ExecutionOwnerOutcome, ExecutionOwnerReceipt};
use crate::{
    command::{canonical_uuid, framed, read_text, text, AnchorReceipt, InstantValue, MAX_ID_BYTES},
    coordinator::{CoordinatorFence, CoordinatorIdentity},
    root::directory::EXECUTION_OWNER_SCOPE,
    state::{AnchorState, OperationReceipt, ReceiptBudget},
    storage::{CodecError, Cursor},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoordinatorWork {
    pub token: i64,
    pub domain_id: String,
    pub incarnation_id: String,
    pub exited: bool,
}

impl CoordinatorWork {
    // The operation id occurs in the key and the value. The committed owner
    // identity, execution id and marker supply every other variable-length
    // field. Fences, timestamps, hashes and versions have fixed widths.
    fn maximum_receipt(
        anchor: &AnchorReceipt,
        anchor_version: i64,
        retired: bool,
        coordinator_work: Option<Self>,
        tenant: &str,
    ) -> OperationReceipt {
        OperationReceipt::ExecutionOwner(ExecutionOwnerReceipt {
            operation_id: vec![1; MAX_ID_BYTES],
            intent_sha256: [1; 32],
            absolute_deadline: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            applied_revision: 1,
            owner: CoordinatorFence {
                identity: CoordinatorIdentity {
                    coordinator_id: anchor.owner_id.clone(),
                    incarnation: anchor.owner_incarnation.clone(),
                },
                generation: 1,
                token: 1,
            },
            outcome: ExecutionOwnerOutcome::Anchor {
                anchor: anchor.clone(),
                anchor_version,
                recovery_drain_state: 0,
                retired,
                coordinator_work,
                quality_parent: None,
                query_tenant: Some(tenant.into()),
                publication_revision: (anchor_version == 1).then_some(0),
            },
        })
    }

    /// Provision enough retained receipt bytes for the longest legitimate
    /// acquire, reserve, exit, retire sequence without an archive round trip.
    pub(crate) fn lifecycle_receipt_bytes(max_payload: usize) -> Result<u64, CodecError> {
        let anchor = AnchorReceipt {
            execution_id: "𐀀".repeat(128),
            owner_id: "𐀀".repeat(128),
            owner_incarnation: "𐀀".repeat(64),
            fencing_token: 1,
            acquired_at: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            expires_at: InstantValue {
                epoch_second: 2,
                nano: 0,
            },
        };
        let active = Self {
            token: anchor.fencing_token,
            domain_id: "12345678-1234-4234-9234-123456789abc".into(),
            incarnation_id: anchor.owner_incarnation.clone(),
            exited: false,
        };
        let exited = Self {
            exited: true,
            ..active.clone()
        };
        let tenant = "t".repeat(128);
        [
            Self::maximum_receipt(&anchor, 1, false, None, &tenant),
            Self::maximum_receipt(&anchor, 2, false, Some(active), &tenant),
            Self::maximum_receipt(&anchor, 3, false, Some(exited.clone()), &tenant),
            Self::maximum_receipt(&anchor, 4, true, Some(exited), &tenant),
        ]
        .into_iter()
        .try_fold(0u64, |total, receipt| {
            let amount = crate::state::operation_receipt_storage_bytes(
                EXECUTION_OWNER_SCOPE,
                &receipt,
                max_payload,
            )?;
            total.checked_add(amount).ok_or(CodecError::Bounds)
        })
    }

    /// The one mandatory Exit slot remains derivable after a renewal, yield
    /// or archival of the original Reserve receipt. No operation id is reused.
    pub fn exit_receipt_bytes(
        anchor: &AnchorState,
        budget: ReceiptBudget,
    ) -> Result<Option<u64>, CodecError> {
        let mut work = anchor
            .coordinator_work
            .as_ref()
            .filter(|work| !work.exited)
            .ok_or(CodecError::Inconsistent)?
            .clone();
        let Some(version) = anchor.version.checked_add(1) else {
            return Ok(None);
        };
        work.exited = true;
        let receipt = Self::maximum_receipt(
            &anchor.anchor,
            version,
            false,
            Some(work),
            anchor
                .query_tenant
                .as_deref()
                .ok_or(CodecError::Inconsistent)?,
        );
        Ok(budget
            .prepare_receipt(EXECUTION_OWNER_SCOPE, &receipt)?
            .map(|(bytes, _)| bytes))
    }

    pub(super) fn require_domain(domain: &str) -> Result<(), CodecError> {
        if !canonical_uuid(domain) || domain == "00000000-0000-0000-0000-000000000000" {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }

    pub(crate) fn append(
        selected: Option<&Self>,
        anchor: &AnchorReceipt,
        version: i64,
        recovery_drain_state: u8,
        retired: bool,
        p: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        let Some(work) = selected else {
            p.push(0);
            return Ok(());
        };
        Self::require_domain(&work.domain_id)?;
        text(&work.incarnation_id)?;
        if version <= 1
            || work.incarnation_id.contains('\0')
            || work.incarnation_id.chars().count() > 64
            || work.token <= 0
            || work.token > anchor.fencing_token
            || work.token == anchor.fencing_token && work.incarnation_id != anchor.owner_incarnation
            || !work.exited
                && (retired || recovery_drain_state != 0 || work.token != anchor.fencing_token)
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(1);
        p.extend(work.token.to_be_bytes());
        framed(p, work.domain_id.as_bytes())?;
        framed(p, work.incarnation_id.as_bytes())?;
        p.push(u8::from(work.exited));
        Ok(())
    }

    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Option<Self>, CodecError> {
        match c.u8()? {
            0 => Ok(None),
            1 => Ok(Some(Self {
                token: c.u64()? as i64,
                domain_id: read_text(c)?,
                incarnation_id: read_text(c)?,
                exited: match c.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(CodecError::NonCanonical),
                },
            })),
            _ => Err(CodecError::NonCanonical),
        }
    }
}
