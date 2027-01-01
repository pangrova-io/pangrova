//! Sealed original typed request for cold receipt admission. This is the
//! same original domain intent codec, not a permission or new receipt.
use crate::{
    command::{framed, read_frame, InstantValue},
    execution::owner::ExecutionOwnerIntent,
    journal::command::{QueryJournalCommand, QueryJournalIntent, MAX_JOURNAL_COMMAND_BYTES},
    receipt::archive::ReceiptKind,
    source::bootstrap::command::{SourceBootstrapIntent, MAX_SOURCE_BOOTSTRAP_INTENT_BYTES},
    source::publication::{SourceIntentPreimage, MAX_SOURCE_INTENT_PREIMAGE_BYTES},
    source::session::{SqlSessionReceiptRead, MAX_SQL_SESSION_RECEIPT_READ_BYTES},
    storage::{CodecError, Cursor},
    task::window::TaskWindowIntent,
    worker::{WorkerIntent, MAX_WORKER_INTENT_BYTES},
};
pub const MAX_COLD_RECEIPT_INTENT_BYTES: usize = MAX_WORKER_INTENT_BYTES;
const WORKER_RESOLVE_DOMAIN: &[u8] = b"PANGROVA-META-WORKER-RESOLVE-V1\0";
pub const MAX_WORKER_RESOLVE_INTENT_BYTES: usize = WORKER_RESOLVE_DOMAIN.len() + 2 + 128 + 32;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReceiptAdmissionPurpose {
    WorkerMutation,
    WorkerResolve,
    ExecutionMutation,
    ExecutionResolve,
    QueryJournalMutation,
    QueryJournalResolve,
    TaskWindowMutation,
    TaskWindowResolve,
    SourceAuthorityMutation,
    SourceAuthorityResolve,
    SourceBootstrapMutation,
    SourceBootstrapResolve,
    SourceAuthorityHistoryRead,
    SourceCdcStatus,
}
impl ReceiptAdmissionPurpose {
    pub fn kind(self) -> ReceiptKind {
        match self {
            Self::WorkerMutation | Self::WorkerResolve => ReceiptKind::Worker,
            Self::ExecutionMutation | Self::ExecutionResolve => ReceiptKind::ExecutionOwner,
            Self::QueryJournalMutation | Self::QueryJournalResolve => ReceiptKind::QueryJournal,
            Self::TaskWindowMutation | Self::TaskWindowResolve => ReceiptKind::TaskWindow,
            Self::SourceAuthorityMutation
            | Self::SourceAuthorityResolve
            | Self::SourceAuthorityHistoryRead
            | Self::SourceCdcStatus
            | Self::SourceBootstrapMutation
            | Self::SourceBootstrapResolve => ReceiptKind::SourceAuthority,
        }
    }
    pub fn require_scope(self, scope: &[u8]) -> Result<(), CodecError> {
        self.kind().require_scope(scope)
    }
    pub fn is_mutation(self) -> bool {
        matches!(
            self,
            Self::WorkerMutation
                | Self::ExecutionMutation
                | Self::QueryJournalMutation
                | Self::TaskWindowMutation
                | Self::SourceAuthorityMutation
                | Self::SourceBootstrapMutation
        )
    }
    pub fn is_source_authority(self) -> bool {
        matches!(
            self,
            Self::SourceAuthorityMutation
                | Self::SourceAuthorityResolve
                | Self::SourceBootstrapMutation
                | Self::SourceBootstrapResolve
                | Self::SourceAuthorityHistoryRead
                | Self::SourceCdcStatus
        )
    }
    pub fn is_history_read(self) -> bool {
        matches!(self, Self::SourceAuthorityHistoryRead | Self::SourceCdcStatus)
    }
    pub fn requires_original_deadline(self) -> bool {
        self != Self::WorkerResolve && !self.is_history_read()
    }
    pub fn maximum_body_bytes(self) -> usize {
        match self {
            Self::WorkerMutation => MAX_WORKER_INTENT_BYTES,
            Self::WorkerResolve => MAX_WORKER_RESOLVE_INTENT_BYTES,
            Self::ExecutionMutation | Self::ExecutionResolve => {
                ExecutionOwnerIntent::MAX_CANONICAL_BODY_BYTES
            }
            Self::QueryJournalMutation | Self::QueryJournalResolve => MAX_JOURNAL_COMMAND_BYTES,
            Self::TaskWindowMutation | Self::TaskWindowResolve => {
                TaskWindowIntent::MAX_CANONICAL_BODY_BYTES
            }
            Self::SourceAuthorityMutation | Self::SourceAuthorityResolve => {
                MAX_SOURCE_INTENT_PREIMAGE_BYTES
            }
            Self::SourceBootstrapMutation | Self::SourceBootstrapResolve => {
                MAX_SOURCE_BOOTSTRAP_INTENT_BYTES
            }
            Self::SourceAuthorityHistoryRead => MAX_SQL_SESSION_RECEIPT_READ_BYTES,
            // Five bounded UTF-8 fields, the CDC envelope and the request UUID.
            Self::SourceCdcStatus => 8 * 1024,
        }
    }
    fn tag(self) -> u8 {
        match self {
            Self::WorkerMutation => 1,
            Self::WorkerResolve => 2,
            Self::ExecutionMutation => 3,
            Self::ExecutionResolve => 4,
            Self::QueryJournalMutation => 5,
            Self::QueryJournalResolve => 6,
            Self::TaskWindowMutation => 7,
            Self::TaskWindowResolve => 8,
            Self::SourceAuthorityMutation => 9,
            Self::SourceAuthorityResolve => 10,
            Self::SourceBootstrapMutation => 11,
            Self::SourceBootstrapResolve => 12,
            Self::SourceAuthorityHistoryRead => 13,
            Self::SourceCdcStatus => 14,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReceiptAdmissionIntent {
    WorkerMutation(WorkerIntent),
    WorkerResolve {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
    },
    Execution {
        intent: ExecutionOwnerIntent,
        resolve: bool,
    },
    QueryJournal {
        intent: QueryJournalIntent,
        absolute_deadline: InstantValue,
        resolve: bool,
    },
    TaskWindow {
        intent: TaskWindowIntent,
        resolve: bool,
    },
    SourceAuthority {
        preimage: Box<SourceIntentPreimage>,
        resolve: bool,
    },
    SourceBootstrap {
        intent: Box<SourceBootstrapIntent>,
        resolve: bool,
    },
    SourceAuthorityHistory {
        read: SqlSessionReceiptRead,
    },
    /// The current Coordinator supplies a typed read selector, not the old writer's deadline.
    SourceCdcStatus {
        request_id: [u8; 16],
        preimage: Box<SourceIntentPreimage>,
    },
}
impl ReceiptAdmissionIntent {
    pub fn purpose(&self) -> ReceiptAdmissionPurpose {
        match self {
            Self::WorkerMutation(_) => ReceiptAdmissionPurpose::WorkerMutation,
            Self::WorkerResolve { .. } => ReceiptAdmissionPurpose::WorkerResolve,
            Self::Execution { resolve: false, .. } => ReceiptAdmissionPurpose::ExecutionMutation,
            Self::Execution { resolve: true, .. } => ReceiptAdmissionPurpose::ExecutionResolve,
            Self::QueryJournal { resolve: false, .. } => {
                ReceiptAdmissionPurpose::QueryJournalMutation
            }
            Self::QueryJournal { resolve: true, .. } => {
                ReceiptAdmissionPurpose::QueryJournalResolve
            }
            Self::TaskWindow { resolve: false, .. } => ReceiptAdmissionPurpose::TaskWindowMutation,
            Self::TaskWindow { resolve: true, .. } => ReceiptAdmissionPurpose::TaskWindowResolve,
            Self::SourceAuthority { resolve: false, .. } => {
                ReceiptAdmissionPurpose::SourceAuthorityMutation
            }
            Self::SourceAuthority { resolve: true, .. } => {
                ReceiptAdmissionPurpose::SourceAuthorityResolve
            }
            Self::SourceBootstrap { resolve: false, .. } => {
                ReceiptAdmissionPurpose::SourceBootstrapMutation
            }
            Self::SourceBootstrap { resolve: true, .. } => {
                ReceiptAdmissionPurpose::SourceBootstrapResolve
            }
            Self::SourceAuthorityHistory { .. } => {
                ReceiptAdmissionPurpose::SourceAuthorityHistoryRead
            }
            Self::SourceCdcStatus { .. } => ReceiptAdmissionPurpose::SourceCdcStatus,
        }
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        Ok(match self {
            Self::WorkerMutation(v) => v.operation_id.clone(),
            Self::WorkerResolve { operation_id, .. } => operation_id.clone(),
            Self::Execution { intent, .. } => intent.operation_id.clone(),
            Self::QueryJournal { intent, .. } => intent.operation_id()?,
            Self::TaskWindow { intent, .. } => intent.operation_id.clone(),
            Self::SourceAuthority { preimage, .. } => preimage.operation_id.clone(),
            Self::SourceBootstrap { intent, .. } => intent.operation_id()?,
            Self::SourceAuthorityHistory { read } => read.operation_id()?,
            Self::SourceCdcStatus { request_id, preimage } => {
                use sha2::{Digest, Sha256};
                let crate::source::publication::SourceIntent::Cdc(cdc) = &preimage.intent else {
                    return Err(CodecError::Kind);
                };
                if *request_id == [0; 16]
                    || preimage.scope_id != crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
                {
                    return Err(CodecError::Inconsistent);
                }
                let mut key = b"PANGROVA-CDC-LEASE-V1\0".to_vec();
                framed(&mut key, cdc.owner.tenant.as_bytes())?;
                framed(&mut key, cdc.owner.principal.as_bytes())?;
                key.extend_from_slice(request_id);
                let operation = Sha256::digest(key).to_vec();
                if operation != preimage.operation_id {
                    return Err(CodecError::Inconsistent);
                }
                operation
            }
        })
    }
    pub fn intent_sha256(&self) -> Result<[u8; 32], CodecError> {
        match self {
            Self::WorkerMutation(v) => v.digest(),
            Self::WorkerResolve { intent_sha256, .. } => {
                if *intent_sha256 == [0; 32] {
                    Err(CodecError::Inconsistent)
                } else {
                    Ok(*intent_sha256)
                }
            }
            Self::Execution { intent, .. } => intent.digest(),
            Self::QueryJournal {
                intent,
                absolute_deadline,
                ..
            } => QueryJournalCommand::intent_digest(intent, *absolute_deadline),
            Self::TaskWindow { intent, .. } => intent.digest(),
            Self::SourceAuthority { preimage, .. } => preimage.digest(),
            Self::SourceBootstrap { intent, .. } => intent.digest(),
            Self::SourceAuthorityHistory { read } => read.digest(),
            Self::SourceCdcStatus { preimage, .. } => {
                self.operation_id()?;
                preimage.digest()
            }
        }
    }
    pub fn absolute_deadline(&self) -> Option<InstantValue> {
        match self {
            Self::WorkerMutation(v) => Some(v.absolute_deadline),
            Self::WorkerResolve { .. } => None,
            Self::Execution { intent, .. } => Some(intent.absolute_deadline),
            Self::QueryJournal {
                absolute_deadline, ..
            } => Some(*absolute_deadline),
            Self::TaskWindow { intent, .. } => Some(intent.absolute_deadline),
            Self::SourceAuthority { preimage, .. } => Some(preimage.absolute_deadline),
            Self::SourceBootstrap { intent, .. } => Some(intent.absolute_deadline),
            Self::SourceAuthorityHistory { .. } | Self::SourceCdcStatus { .. } => None,
        }
    }
    pub fn encode_body(&self) -> Result<Vec<u8>, CodecError> {
        let body = match self {
            Self::WorkerMutation(v) => v.canonical_bytes()?,
            Self::WorkerResolve {
                operation_id,
                intent_sha256,
            } => {
                crate::command::opaque(operation_id)?;
                if *intent_sha256 == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                let mut p = WORKER_RESOLVE_DOMAIN.to_vec();
                framed(&mut p, operation_id)?;
                p.extend(intent_sha256);
                p
            }
            Self::Execution { intent, .. } => intent.encode_body()?,
            Self::QueryJournal { intent, .. } => intent.encode_body()?,
            Self::TaskWindow { intent, .. } => intent.encode_body()?,
            Self::SourceAuthority { preimage, .. } => preimage.encode()?,
            Self::SourceBootstrap { intent, .. } => intent.canonical_bytes()?,
            Self::SourceAuthorityHistory { read } => read.encode()?,
            Self::SourceCdcStatus { request_id, preimage } => {
                self.operation_id()?;
                let mut raw = request_id.to_vec();
                raw.extend(preimage.encode()?);
                raw
            }
        };
        if body.is_empty() || body.len() > self.purpose().maximum_body_bytes() {
            return Err(CodecError::Bounds);
        }
        self.intent_sha256()?;
        if let Some(t) = self.absolute_deadline() {
            t.validate()?;
            if t.nano % 1000 != 0 {
                return Err(CodecError::Bounds);
            }
        }
        Ok(body)
    }
    pub fn decode_body(
        purpose: ReceiptAdmissionPurpose,
        raw: &[u8],
        absolute_deadline: Option<InstantValue>,
    ) -> Result<Self, CodecError> {
        if raw.is_empty() || raw.len() > purpose.maximum_body_bytes() {
            return Err(CodecError::Bounds);
        }
        let v = match purpose {
            ReceiptAdmissionPurpose::WorkerMutation => {
                Self::WorkerMutation(WorkerIntent::decode_canonical(raw)?)
            }
            ReceiptAdmissionPurpose::WorkerResolve => {
                let raw = raw
                    .strip_prefix(WORKER_RESOLVE_DOMAIN)
                    .ok_or(CodecError::Kind)?;
                let mut r = Cursor::new(raw);
                let operation_id = read_frame(&mut r, 128)?;
                let intent_sha256 = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
                r.finish()?;
                Self::WorkerResolve {
                    operation_id,
                    intent_sha256,
                }
            }
            ReceiptAdmissionPurpose::ExecutionMutation
            | ReceiptAdmissionPurpose::ExecutionResolve => Self::Execution {
                intent: ExecutionOwnerIntent::decode_body(raw)?,
                resolve: purpose == ReceiptAdmissionPurpose::ExecutionResolve,
            },
            ReceiptAdmissionPurpose::QueryJournalMutation
            | ReceiptAdmissionPurpose::QueryJournalResolve => Self::QueryJournal {
                intent: QueryJournalIntent::decode_body(raw)?,
                absolute_deadline: absolute_deadline.ok_or(CodecError::Inconsistent)?,
                resolve: purpose == ReceiptAdmissionPurpose::QueryJournalResolve,
            },
            ReceiptAdmissionPurpose::TaskWindowMutation
            | ReceiptAdmissionPurpose::TaskWindowResolve => Self::TaskWindow {
                intent: TaskWindowIntent::decode_body(raw)?,
                resolve: purpose == ReceiptAdmissionPurpose::TaskWindowResolve,
            },
            ReceiptAdmissionPurpose::SourceAuthorityMutation
            | ReceiptAdmissionPurpose::SourceAuthorityResolve => Self::SourceAuthority {
                preimage: Box::new(SourceIntentPreimage::decode(raw)?),
                resolve: purpose == ReceiptAdmissionPurpose::SourceAuthorityResolve,
            },
            ReceiptAdmissionPurpose::SourceBootstrapMutation
            | ReceiptAdmissionPurpose::SourceBootstrapResolve => {
                let intent = SourceBootstrapIntent::decode(raw)?;
                if intent.canonical_bytes()?.len() > MAX_SOURCE_BOOTSTRAP_INTENT_BYTES {
                    return Err(CodecError::Bounds);
                }
                Self::SourceBootstrap {
                    intent: Box::new(intent),
                    resolve: purpose == ReceiptAdmissionPurpose::SourceBootstrapResolve,
                }
            }
            ReceiptAdmissionPurpose::SourceCdcStatus => {
                let mut r = Cursor::new(raw);
                let request_id = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
                Self::SourceCdcStatus {
                    request_id,
                    preimage: Box::new(SourceIntentPreimage::decode(r.rest)?),
                }
            }
            ReceiptAdmissionPurpose::SourceAuthorityHistoryRead => {
                if absolute_deadline.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                Self::SourceAuthorityHistory {
                    read: SqlSessionReceiptRead::decode(raw)?,
                }
            }
        };
        if v.purpose() != purpose
            || v.absolute_deadline() != absolute_deadline
            || v.encode_body()? != raw
        {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cdc_history_binds_http_request_but_does_not_admit_its_mutation() {
        use crate::source::{cdc, publication::SourceIntent};
        use sha2::{Digest, Sha256};
        let request_id = [5; 16];
        let mut bytes = b"PANGROVA-CDC-LEASE-V1\0\x00\x01t\x00\x01p".to_vec();
        bytes.extend(request_id);
        let operation_id = Sha256::digest(bytes).to_vec();
        let deadline = InstantValue { epoch_second: 100, nano: 1000 };
        let status = ReceiptAdmissionIntent::SourceCdcStatus {
            request_id,
            preimage: Box::new(SourceIntentPreimage {
                scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
                operation_id: operation_id.clone(),
                absolute_deadline: deadline,
                intent: SourceIntent::Cdc(Box::new(cdc::Intent {
                    certificate: [1; 32],
                    enrollment: 2,
                    coordinator: "one".into(),
                    incarnation: "first".into(),
                    owner: cdc::Consumer {
                        tenant: "t".into(),
                        principal: "p".into(),
                        stream_id: [4; 16],
                    },
                    registration: None,
                })),
            }),
        };
        let purpose = status.purpose();
        assert_eq!(purpose.tag(), 14);
        assert!(purpose.is_history_read() && !purpose.is_mutation());
        assert!(!purpose.requires_original_deadline());
        assert_eq!(status.operation_id().unwrap(), operation_id);
        let mut raw = status.encode_body().unwrap();
        assert_eq!(ReceiptAdmissionIntent::decode_body(purpose, &raw, None).unwrap(), status);
        assert!(ReceiptAdmissionIntent::decode_body(purpose, &raw, Some(deadline)).is_err());
        raw[0] ^= 1;
        assert!(ReceiptAdmissionIntent::decode_body(purpose, &raw, None).is_err());
        raw[..16].fill(0);
        assert!(ReceiptAdmissionIntent::decode_body(purpose, &raw, None).is_err());
    }

    #[test]
    fn exact_original_cold_intent_purposes_and_small_worker_resolve() {
        use crate::{
            coordinator::{CoordinatorFence, CoordinatorIdentity},
            execution::owner::ExecutionAction,
            journal::acceptance::JournalProviderActor,
            journal::command::JournalEventSelector,
            worker::{WorkerAction, WorkerFence, WorkerIdentity, WORKER_REGISTRY_SCOPE},
        };
        let deadline = InstantValue {
            epoch_second: 100,
            nano: 1000,
        };
        let worker = WorkerIdentity {
            worker_id: "worker-a".into(),
            admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
            incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
        };
        let intent = WorkerIntent {
            scope_id: WORKER_REGISTRY_SCOPE.to_vec(),
            operation_id: b"worker-op".to_vec(),
            identity: worker.clone(),
            absolute_deadline: deadline,
            action: WorkerAction::Renew {
                expected: WorkerFence {
                    identity: worker,
                    generation: 1,
                    token: 1,
                },
                lease_millis: 1000,
            },
        };
        let canonical = intent.canonical_bytes().unwrap();
        let digest = intent.digest().unwrap();
        let v = ReceiptAdmissionIntent::WorkerMutation(intent);
        assert_eq!(v.encode_body().unwrap(), canonical);
        assert_eq!(v.intent_sha256().unwrap(), digest);
        assert_eq!(
            ReceiptAdmissionIntent::decode_body(v.purpose(), &canonical, Some(deadline)).unwrap(),
            v
        );
        assert!(ReceiptAdmissionIntent::decode_body(
            ReceiptAdmissionPurpose::WorkerResolve,
            &canonical,
            None
        )
        .is_err());
        assert!(ReceiptAdmissionIntent::decode_body(v.purpose(), &canonical, None).is_err());
        let resolve = ReceiptAdmissionIntent::WorkerResolve {
            operation_id: vec![1; 128],
            intent_sha256: digest,
        };
        let raw = resolve.encode_body().unwrap();
        assert_eq!(raw.len(), MAX_WORKER_RESOLVE_INTENT_BYTES);
        assert_eq!(
            ReceiptAdmissionIntent::decode_body(resolve.purpose(), &raw, None).unwrap(),
            resolve
        );
        let mut extra = raw.clone();
        extra.push(0);
        assert!(ReceiptAdmissionIntent::decode_body(resolve.purpose(), &extra, None).is_err());
        assert!(
            ReceiptAdmissionIntent::decode_body(resolve.purpose(), &raw, Some(deadline)).is_err()
        );
        let execution = ExecutionOwnerIntent {
            operation_id: b"exec-op".to_vec(),
            execution_id: String::new(),
            owner: CoordinatorFence {
                identity: CoordinatorIdentity {
                    coordinator_id: "coord".into(),
                    incarnation: "proc".into(),
                },
                generation: 1,
                token: 1,
            },
            absolute_deadline: deadline,
            action: ExecutionAction::RenewOwned { lease_millis: 1000 },
        };
        let digest = execution.digest().unwrap();
        let raw = execution.encode_body().unwrap();
        for resolve in [false, true] {
            let v = ReceiptAdmissionIntent::Execution {
                intent: execution.clone(),
                resolve,
            };
            assert_eq!(v.intent_sha256().unwrap(), digest);
            assert_eq!(
                ReceiptAdmissionIntent::decode_body(v.purpose(), &raw, Some(deadline)).unwrap(),
                v
            )
        }
        let journal = QueryJournalIntent::Start {
            selector: JournalEventSelector {
                query_id: "query-cold".into(),
                event_id: [4; 16],
                draft_sha256: [5; 32],
            },
            actor: JournalProviderActor {
                certificate_sha256: [6; 32],
                enrollment_revision: 7,
            },
            terminal: false,
        };
        let digest = QueryJournalCommand::intent_digest(&journal, deadline).unwrap();
        let raw = journal.encode_body().unwrap();
        for resolve in [false, true] {
            let v = ReceiptAdmissionIntent::QueryJournal {
                intent: journal.clone(),
                absolute_deadline: deadline,
                resolve,
            };
            assert_eq!(v.intent_sha256().unwrap(), digest);
            assert_eq!(
                ReceiptAdmissionIntent::decode_body(v.purpose(), &raw, Some(deadline)).unwrap(),
                v
            );
            assert!(ReceiptAdmissionIntent::decode_body(v.purpose(), &raw, None).is_err())
        }
        let source = crate::source::publication::SourceIntent::SqlSession(
            crate::source::session::SqlSessionIntent {
                actor: crate::source::session::SessionActor {
                    owner: crate::source::session::SqlOwner {
                        tenant: "t".into(),
                        principal: "p".into(),
                    },
                    issuer_certificate_sha256: [7; 32],
                    enrollment_revision: 2,
                },
                mutation: crate::source::session::SqlSessionMutation::Open {
                    session_id: [9; 16],
                    open_key_sha256: [8; 32],
                    properties: crate::source::session::SqlProperties(vec![]),
                    lifetime_ms: 1000,
                },
            },
        );
        let preimage = crate::source::publication::SourceIntentPreimage {
            scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            operation_id: b"source-op".to_vec(),
            absolute_deadline: deadline,
            intent: source,
        };
        for resolve in [false, true] {
            let v = ReceiptAdmissionIntent::SourceAuthority {
                preimage: Box::new(preimage.clone()),
                resolve,
            };
            let raw = v.encode_body().unwrap();
            assert_eq!(
                ReceiptAdmissionIntent::decode_body(v.purpose(), &raw, Some(deadline)).unwrap(),
                v
            );
            assert!(ReceiptAdmissionIntent::decode_body(v.purpose(), &raw, None).is_err());
            assert_eq!(v.intent_sha256().unwrap(), preimage.digest().unwrap())
        }
        assert!(ReceiptAdmissionIntent::SourceCdcStatus {
            request_id: [1; 16],
            preimage: Box::new(preimage),
        }
        .operation_id()
        .is_err());
        let read = crate::source::session::SqlSessionReceiptRead::Open(
            crate::source::session::SqlSessionOpenReadIntent {
                owner: crate::source::session::SqlOwner {
                    tenant: "t".into(),
                    principal: "p".into(),
                },
                key_sha256: [8; 32],
                lifetime_ms: 1000,
                properties: crate::source::session::SqlProperties(vec![]),
            },
        );
        let v = ReceiptAdmissionIntent::SourceAuthorityHistory { read };
        let raw = v.encode_body().unwrap();
        assert_eq!(
            ReceiptAdmissionIntent::decode_body(v.purpose(), &raw, None).unwrap(),
            v
        );
        assert!(ReceiptAdmissionIntent::decode_body(v.purpose(), &raw, Some(deadline)).is_err());
        assert_eq!(MAX_COLD_RECEIPT_INTENT_BYTES, 4_227_072);
    }
}

/// Ephemeral commitment of actual selected original actor facts. This
/// canonical value is recomputed independently at every reverse read;
/// its digest is not a bearer permission and is never a persistent row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptAdmissionActorCut {
    pub certificate_sha256: [u8; 32],
    pub enrollment_revision: u64,
    pub enrollment_sha256: [u8; 32],
    pub permanent_process_sha256: [u8; 32],
    pub root_route: crate::command::MetaScopeRoute,
    pub registry_route: crate::command::MetaScopeRoute,
    pub scope_route: crate::command::MetaScopeRoute,
    pub coordinator: Option<ReceiptCoordinatorCut>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptCoordinatorCut {
    pub fence: crate::coordinator::CoordinatorFence,
    pub member_revision: u64,
    pub credential_revision: u64,
    pub expires_at: InstantValue,
}
impl ReceiptAdmissionActorCut {
    pub fn commitment(&self, purpose: ReceiptAdmissionPurpose) -> Result<[u8; 32], CodecError> {
        use sha2::{Digest, Sha256};
        if self.enrollment_revision == 0
            || [
                self.certificate_sha256,
                self.enrollment_sha256,
                self.permanent_process_sha256,
            ]
            .contains(&[0; 32])
            || self.root_route.scope_id != crate::root::directory::ROOT_DIRECTORY_SCOPE
            || self.root_route.cluster_incarnation != self.scope_route.cluster_incarnation
            || self.root_route.group_id != self.scope_route.group_id
            || self.root_route.cluster_incarnation != self.registry_route.cluster_incarnation
            || self.root_route.group_id != self.registry_route.group_id
        {
            return Err(CodecError::Inconsistent);
        }
        purpose.kind().require_scope(&self.scope_route.scope_id)?;
        let exec = matches!(
            purpose,
            ReceiptAdmissionPurpose::ExecutionMutation
                | ReceiptAdmissionPurpose::ExecutionResolve
                | ReceiptAdmissionPurpose::TaskWindowMutation
                | ReceiptAdmissionPurpose::TaskWindowResolve
        );
        if exec && self.coordinator.is_none()
            || matches!(
                purpose,
                ReceiptAdmissionPurpose::WorkerMutation | ReceiptAdmissionPurpose::WorkerResolve
            ) && self.coordinator.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = b"PANGROVA-META-COLD-RECEIPT-ACTOR-CUT-V1\0".to_vec();
        p.push(purpose.tag());
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        p.extend(self.enrollment_sha256);
        p.extend(self.permanent_process_sha256);
        self.root_route.append(&mut p)?;
        self.registry_route.append(&mut p)?;
        self.scope_route.append(&mut p)?;
        p.push(u8::from(self.coordinator.is_some()));
        if let Some(c) = &self.coordinator {
            if c.member_revision == 0 || c.credential_revision == 0 || c.expires_at.nano % 1000 != 0
            {
                return Err(CodecError::Inconsistent);
            }
            c.expires_at.validate()?;
            crate::coordinator::append_fence(&c.fence, &mut p)?;
            p.extend(c.member_revision.to_be_bytes());
            p.extend(c.credential_revision.to_be_bytes());
            c.expires_at.append(&mut p);
        }
        Ok(Sha256::digest(&p).into())
    }
}
