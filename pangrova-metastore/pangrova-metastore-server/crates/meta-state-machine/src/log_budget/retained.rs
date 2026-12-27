//! Resolve pinned log reservations in one pass. Repair slots cover the
//! whole retained import. Other conflicts concern only the unapplied suffix.
use super::{
    LogReservation, ReservationCut, SourceImportReserve, SourceRepairKind, SourceReservation,
};
use crate::preimage::{err, need, prior};
use meta_protocol::{
    command::TypedCommand,
    root::{
        anchor::RootRecoveryAnchorAction,
        directory::{ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE},
        genesis::RootGenesisCommitment,
    },
    source::publication::SourceIntent,
    state::{self, OperationReceipt, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use rustls::crypto::CryptoProvider;
use std::io;

/// A single sequential read of the actual retained log, including non-command
/// entries. The physical reader is responsible for key continuity and time.
pub type RetainedVisitor<'a> =
    dyn FnMut(PersistedLogId, Option<&TypedCommand>) -> io::Result<()> + 'a;

pub(super) struct RetainedLog<'a, 'db> {
    pub view: &'a ReadView<'db>,
    pub cut: &'a ReservationCut,
    pub marker: Option<&'a RootGenesisCommitment>,
    pub crypto: Option<&'a CryptoProvider>,
    pub max_command_bytes: usize,
}

struct Suffix {
    source: bool,
    coverage: bool,
    receipt: bool,
}

impl Suffix {
    fn check(&self, command: &TypedCommand, max_command_bytes: usize) -> io::Result<()> {
        if self.source
            && (matches!(
                command,
                TypedCommand::RootScope(_) | TypedCommand::SourceBootstrap(_)
            ) || matches!(command, TypedCommand::SourceAuthority(c) if matches!(&c.intent, SourceIntent::QualifyCatalogConfig(_))))
        {
            return Err(err(
                "original source bootstrap proposal remains unresolved in actual retained log",
            ));
        }
        if let TypedCommand::ArchiveControl(c) = command {
            if self.coverage && c.is_coverage_control(max_command_bytes).map_err(err)? {
                return Err(err(
                    "original coverage proposal retained with unresolved outcome",
                ));
            }
            if self.receipt {
                return Err(err(
                    "original archive proposal retained with unresolved outcome",
                ));
            }
        }
        Ok(())
    }
}

impl RetainedLog<'_, '_> {
    pub(super) fn verify(
        &self,
        plan: &mut LogReservation,
        scan: impl FnOnce(u64, &mut RetainedVisitor<'_>) -> io::Result<()>,
    ) -> io::Result<()> {
        let suffix = Suffix {
            source: match &plan.source {
                SourceReservation::Provision { .. } => true,
                SourceReservation::SourceImport(import) => {
                    import.consumes_next || import.special.is_some()
                }
                SourceReservation::Pending { consumes_next, .. } => *consumes_next,
                _ => false,
            },
            coverage: plan.coverage.as_ref().is_some_and(|r| r.consumes),
            receipt: plan.receipt.as_ref().is_some_and(|r| r.consumes),
        };
        let SourceReservation::SourceImport(reserve) = &mut plan.source else {
            if !suffix.source && !suffix.coverage && !suffix.receipt {
                return Ok(());
            }
            let start = self
                .cut
                .applied()?
                .index
                .checked_add(1)
                .ok_or_else(|| err("reservation applied boundary exhausted"))?;
            return scan(start, &mut |_, command| {
                if let Some(command) = command {
                    suffix.check(command, self.max_command_bytes)?;
                }
                Ok(())
            });
        };
        let generation = self.cut.state.generation;
        let applied = self.cut.applied()?;
        if !reserve.created.at_or_before(applied) {
            return Err(err("source import origin beyond applied"));
        }
        let key = state::receipt_budget_key(generation, ROOT_DIRECTORY_SCOPE).map_err(err)?;
        let (revision, budget) =
            ReceiptBudget::decode(&need(self.view, Family::State, &key)?).map_err(err)?;
        prior(revision, applied.index)?;
        let marker = self
            .marker
            .ok_or_else(|| err("source repair original signer marker absent"))?;
        let crypto = self
            .crypto
            .ok_or_else(|| err("source repair exact current signature provider absent"))?;
        let mut seen_origin = false;
        let mut renew = false;
        let mut emergency = false;
        scan(reserve.created.index, &mut |id, command| {
            if !seen_origin {
                if id != reserve.created
                    || !matches!(command, Some(TypedCommand::RootScope(c))
                    if c.route == reserve.route && c.intent().is_ok_and(|i|
                        i.spec.policy.scope_id() == SECURITY_SOURCE_PUBLICATION_SCOPE))
                {
                    return Err(err(
                        "source special reservation original creation log differs",
                    ));
                }
                seen_origin = true;
                return Ok(());
            }
            let Some(command) = command else {
                return Ok(());
            };
            if id.index > applied.index {
                suffix.check(command, self.max_command_bytes)?;
            }
            let Some((kind, op, digest)) = repair_identity(command, reserve, marker, crypto)?
            else {
                return Ok(());
            };
            if id.index > applied.index {
                return Err(err(
                    "original source repair control has unresolved retained outcome",
                ));
            }
            let key = state::receipt_key(generation, ROOT_DIRECTORY_SCOPE, &op).map_err(err)?;
            if let Some(raw) = self.view.read(Family::Auxiliary, &key).map_err(err)? {
                let receipt = state::decode_operation_receipt(
                    &raw,
                    budget.max_receipt_payload as usize,
                    budget.max_roster_anchors as usize,
                )
                .map_err(err)?;
                let known = match (&receipt, kind) {
                    (OperationReceipt::RootRecoveryAnchor(r), SourceRepairKind::Renew) => {
                        r.intent_sha256 == digest && r.operation_id == op
                    }
                    (OperationReceipt::RootEmergency(r), SourceRepairKind::Emergency) => {
                        r.intent_sha256 == digest && r.operation_id == op
                    }
                    _ => false,
                };
                let receipt_index = receipt.applied_revision().map_err(err)?;
                if receipt_index > applied.index {
                    return Err(err("source repair receipt beyond actual applied"));
                }
                if known && receipt_index <= reserve.created.index {
                    return Ok(());
                }
            }
            match kind {
                SourceRepairKind::Renew => renew = true,
                SourceRepairKind::Emergency => emergency = true,
            }
            Ok(())
        })?;
        if !seen_origin {
            return Err(err("source import origin absent from retained log"));
        }
        let remaining = u64::from(!renew) + u64::from(!emergency);
        reserve.remaining = reserve
            .remaining
            .checked_add(remaining)
            .ok_or_else(|| err("source repair reserved control count overflow"))?;
        if let Some(kind) = reserve.special {
            if match kind {
                SourceRepairKind::Renew => renew,
                SourceRepairKind::Emergency => emergency,
            } {
                return Err(err("original bounded source repair slot already consumed"));
            }
            reserve.consumes_next = true;
        }
        Ok(())
    }
}

type RepairIdentity = (SourceRepairKind, Vec<u8>, [u8; 32]);

fn repair_identity(
    command: &TypedCommand,
    reserve: &SourceImportReserve,
    marker: &RootGenesisCommitment,
    crypto: &CryptoProvider,
) -> io::Result<Option<RepairIdentity>> {
    match command {
        TypedCommand::RootRecoveryAnchor(c) if c.route == reserve.route => {
            let intent = c.intent().map_err(err)?;
            if !matches!(intent.action, RootRecoveryAnchorAction::Renew { .. }) {
                return Ok(None);
            }
            let digest = intent.digest().map_err(err)?;
            Ok(Some((SourceRepairKind::Renew, intent.operation_id, digest)))
        }
        TypedCommand::RootEmergency(c) => {
            let intent = c.intent().map_err(err)?;
            if intent.route != reserve.route || c.verify(marker, crypto).is_err() {
                return Ok(None);
            }
            let digest = intent.digest().map_err(err)?;
            Ok(Some((
                SourceRepairKind::Emergency,
                intent.operation_id,
                digest,
            )))
        }
        _ => Ok(None),
    }
}
