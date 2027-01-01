// SPDX-License-Identifier: Apache-2.0
//! Closed SDK stage, ordered output starts, exact provider acknowledgements and
//! independent observation. No output is usable as an accepted table by itself.
use super::super::super::{
    canonical, exact, hash as checksum, hex, LanceReadObjectReceipt, Prepare, Prepared,
};
use super::*;
use crate::object::ObjectProvider;
use meta_capability::original_v2::pangrova::protocol::v2::{
    LanceScalarIndexMemberPutRequest as Put, LanceScalarIndexMemberPutResult as PutResult,
    LanceScalarIndexObserveRequest as Observe, LanceScalarIndexObserveResult as Observed,
    LanceScalarIndexRetireRequest as Retire, LanceScalarIndexRetireResult as Retired,
};
use std::collections::{BTreeMap, BTreeSet};
fn optional(p: &mut Vec<u8>, v: &[u8], limit: usize) -> Result<(), CodecError> {
    if v.is_empty() {
        p.extend(0u32.to_be_bytes());
        Ok(())
    } else {
        put(p, v, limit)
    }
}
fn optional_body(c: &mut Cursor<'_>, limit: usize) -> Result<Vec<u8>, CodecError> {
    let len = c.u32()? as usize;
    if len > limit {
        return Err(CodecError::Bounds);
    }
    Ok(c.take(len)?.to_vec())
}
impl Output {
    pub(super) fn tag(&self) -> u8 {
        match self {
            Self::Prepared(_) => 3,
            Self::Start { .. } => 5,
            Self::Ack { .. } => 6,
            Self::Observe(_) => 7,
            Self::Observed(_) => 8,
            Self::Publish => 9,
            Self::Retire { .. } => 10,
        }
    }
    pub(super) fn domain(&self, operation: bool) -> Vec<u8> {
        let stage = match self {
            Self::Prepared(_) => "PREPARED",
            Self::Start { .. } => "SLOT-START",
            Self::Ack { .. } => "SLOT-ACK",
            Self::Observe(_) => "OBSERVE",
            Self::Observed(_) => "OBSERVED",
            Self::Publish => "PUBLISH",
            Self::Retire { .. } => "RETIRE",
        };
        let suffix = if operation { "-ORIGINAL" } else { "" };
        format!("PANGROVA-META-LANCE-OSS-BTREE-{stage}{suffix}-V1\0").into_bytes()
    }
    pub(super) fn ordinal(&self) -> Option<u32> {
        match self {
            Self::Start { ordinal, .. } | Self::Ack { ordinal, .. } => Some(*ordinal),
            _ => None,
        }
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Publish => Ok(()),
            Self::Retire { request, result } => {
                put(p, request, 100 * 1024)?;
                put(p, result, 4096)
            }
            Self::Prepared(raw) => put(p, raw, 384 * 1024),
            Self::Observe(raw) | Self::Observed(raw) => put(p, raw, 48 * 1024),
            Self::Start {
                ordinal,
                slot,
                request,
            } => {
                p.extend(ordinal.to_be_bytes());
                p.extend(slot);
                optional(p, request, 16 * 1024)
            }
            Self::Ack {
                ordinal,
                slot,
                started,
                receipt,
                result,
            } => {
                p.extend(ordinal.to_be_bytes());
                p.extend(slot);
                started.append(p)?;
                put(p, receipt, 4096)?;
                optional(p, result, 4096)
            }
        }
    }
    pub(super) fn read(tag: u8, c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(match tag {
            3 => Self::Prepared(read(c, 384 * 1024)?),
            5 => Self::Start {
                ordinal: c.u32()?,
                slot: c.take(16)?.try_into().map_err(|_| CodecError::Bounds)?,
                request: optional_body(c, 16 * 1024)?,
            },
            6 => Self::Ack {
                ordinal: c.u32()?,
                slot: c.take(16)?.try_into().map_err(|_| CodecError::Bounds)?,
                started: Reference::read(c)?,
                receipt: read(c, 4096)?,
                result: optional_body(c, 4096)?,
            },
            7 => Self::Observe(read(c, 48 * 1024)?),
            8 => Self::Observed(read(c, 48 * 1024)?),
            9 => Self::Publish,
            10 => Self::Retire {
                request: read(c, 100 * 1024)?,
                result: read(c, 4096)?,
            },
            _ => return Err(CodecError::Kind),
        })
    }
}
impl Ledger {
    pub(super) fn output_next(&self, value: &Output) -> bool {
        let Some(last) = self.steps.last() else {
            return false;
        };
        match (&last.command, value) {
            (Command::Issue { .. }, Output::Prepared(_)) => true,
            (
                Command::Output {
                    value: Output::Prepared(_),
                    ..
                },
                Output::Start { ordinal: 0, .. },
            ) => true,
            (
                Command::Output {
                    value:
                        Output::Start {
                            ordinal: a,
                            slot: b,
                            ..
                        },
                    ..
                },
                Output::Ack {
                    ordinal: c,
                    slot: d,
                    ..
                },
            ) => a == c && b == d,
            (
                Command::Output {
                    value: Output::Ack { ordinal, .. },
                    ..
                },
                Output::Start { ordinal: n, .. },
            ) => *n < 10 && ordinal.checked_add(1) == Some(*n),
            (
                Command::Output {
                    value: Output::Ack { .. },
                    ..
                },
                Output::Observe(_),
            ) => true,
            (
                Command::Output {
                    value: Output::Observe(_),
                    ..
                },
                Output::Observed(_),
            ) => true,
            (
                Command::Output {
                    value: Output::Observed(_),
                    ..
                },
                Output::Publish,
            ) => true,
            (
                Command::Output {
                    value: Output::Publish,
                    ..
                },
                Output::Retire { .. },
            ) => true,
            _ => false,
        }
    }
    pub(super) fn outputs(
        &self,
        issue: &Issuance<'_>,
        request: &[u8],
        build: &Prepare,
    ) -> Option<()> {
        let Some(candidate) = self.steps.get(2) else {
            return Some(());
        };
        let Command::Output {
            value: Output::Prepared(raw),
            ..
        } = &candidate.command
        else {
            return None;
        };
        let prepared = issue.prepared(request, build, raw)?;
        let mut verified = BTreeMap::new();
        let mut reservations = BTreeSet::new();
        let mut observation = None;
        let mut joined = None;
        for step in self.steps.iter().skip(3) {
            let Command::Output { value, .. } = &step.command else {
                return None;
            };
            let observer = &self.original.observer.fence.identity;
            let identity = WorkerExecutionIdentity {
                admission_domain_id: observer.admission_domain_id.clone(),
                incarnation_id: observer.incarnation_id.clone(),
            };
            let budget = issue
                .source_bytes
                .checked_add(issue.index_bytes)?
                .checked_add(issue.metadata_bytes)?;
            match value {
                Output::Start {
                    ordinal,
                    slot,
                    request,
                } => {
                    if verified.len() != *ordinal as usize
                        || *slot == [0; 16]
                        || !reservations.insert(slot)
                    {
                        return None;
                    }
                    let item = OutputSlot::select(*ordinal, *slot, &prepared, raw, build)?;
                    item.start(request)?;
                }
                Output::Ack {
                    ordinal,
                    slot,
                    receipt,
                    result,
                    ..
                } => {
                    let item = OutputSlot::select(*ordinal, *slot, &prepared, raw, build)?;
                    let exact = item.ack(issue, receipt, result)?;
                    if verified.insert(item.path, exact).is_some() {
                        return None;
                    }
                }
                Output::Observe(o) => {
                    issue.observation(
                        request,
                        raw,
                        o,
                        &observer.worker_id,
                        &identity,
                        step.epoch,
                        step.deadline_ms,
                        budget,
                        &verified,
                    )?;
                    observation = Some(o);
                }
                Output::Observed(y) => {
                    joined = Some(y.as_slice());
                    issue.joined(
                        request,
                        raw,
                        observation?,
                        y,
                        &observer.worker_id,
                        &identity,
                        step.epoch,
                        step.deadline_ms,
                        budget,
                        &verified,
                    )?;
                }
                Output::Publish => {
                    self.published_head()?;
                }
                Output::Retire { request, result } => {
                    let x: Retire = canonical(request)?;
                    let y: Retired = canonical(result)?;
                    let prior: Observe = canonical(observation?)?;
                    let received: Observed = canonical(joined?)?;
                    if x.observation.as_ref() != Some(&prior)
                        || x.observed.as_ref() != Some(&received)
                        || checksum(&x.observation_response_sha256) != Some(digest(joined?))
                        || x.execution_owner != build.execution_owner
                        || x.control_epoch != step.epoch
                        || x.deadline_epoch_ms != step.deadline_ms
                        || !y.sdk_retired
                        || y.proposal_fingerprint != build.proposal_fingerprint
                        || checksum(&y.prepare_response_sha256) != Some(digest(raw))
                        || y.observation_response_sha256 != x.observation_response_sha256
                    {
                        return None;
                    }
                }
                Output::Prepared(_) => return None,
            }
        }
        Some(())
    }
}
struct OutputSlot<'a> {
    proposal: &'a Prepare,
    result: &'a Prepared,
    response: Hash,
    ordinal: u32,
    slot: String,
    path: String,
    size: u64,
    content: Hash,
}
impl<'a> OutputSlot<'a> {
    fn select(
        ordinal: u32,
        slot: [u8; 16],
        result: &'a Prepared,
        raw: &[u8],
        proposal: &'a Prepare,
    ) -> Option<Self> {
        let pos = ordinal as usize;
        let n = result.index_members.len();
        let (path, size, content) = if let Some(m) = result.index_members.get(pos) {
            (
                m.relative_path.clone(),
                m.size_bytes,
                checksum(&m.content_sha256)?,
            )
        } else if pos == n {
            (
                format!(
                    "_transactions/{}-{}.txn",
                    proposal.accepted_source.as_ref()?.version,
                    proposal.transaction_uuid
                ),
                result.transaction_bytes.len() as u64,
                checksum(&result.transaction_sha256)?,
            )
        } else if pos == n + 1 {
            (
                format!(
                    "_pangrova/prepared/{}.manifest",
                    proposal.proposal_fingerprint
                ),
                result.manifest_bytes.len() as u64,
                checksum(&result.manifest_sha256)?,
            )
        } else {
            return None;
        };
        let h = hex(&slot);
        let slot = format!(
            "{}-{}-{}-{}-{}",
            &h[..8],
            &h[8..12],
            &h[12..16],
            &h[16..20],
            &h[20..]
        );
        Some(Self {
            proposal,
            result,
            response: digest(raw),
            ordinal,
            slot,
            path,
            size,
            content,
        })
    }
    fn start(&self, raw: &[u8]) -> Option<()> {
        let Some(member) = self.result.index_members.get(self.ordinal as usize) else {
            return raw.is_empty().then_some(());
        };
        let x: Put = canonical(raw)?;
        (x.original.as_ref() == Some(self.proposal)
            && checksum(&x.prepare_response_sha256) == Some(self.response)
            && x.reservation_id == self.slot
            && x.ordinal == self.ordinal
            && x.member.as_ref() == Some(member)
            && x.execution_owner == self.proposal.execution_owner
            && x.control_epoch == self.proposal.control_epoch
            && x.deadline_epoch_ms == self.proposal.deadline_epoch_ms
            && x.acknowledged_revision.is_none())
        .then_some(())
    }
    fn ack(&self, issue: &Issuance<'_>, receipt: &[u8], raw: &[u8]) -> Option<ImmutableObjectRef> {
        let v: LanceReadObjectReceipt = canonical(receipt)?;
        let rev = v.revision.as_ref()?;
        let object = ImmutableObjectRef {
            provider: ObjectProvider::Oss,
            scope_sha256: issue.source.exact_storage_scope_sha256,
            object_key: issue.source.source_object_key(&self.path).ok()?,
            version_id: rev.version_id.clone(),
            size_bytes: i64::try_from(self.size).ok()?,
            content_sha256: self.content,
        };
        object
            .validate(issue.index_bytes.max(issue.metadata_bytes))
            .ok()?;
        if v.relative_path != self.path || !exact(issue.source, &v, &object) {
            return None;
        }
        if self.ordinal as usize >= self.result.index_members.len() {
            return raw.is_empty().then_some(object);
        }
        let y: PutResult = canonical(raw)?;
        (y.proposal_fingerprint == self.proposal.proposal_fingerprint
            && checksum(&y.prepare_response_sha256) == Some(self.response)
            && y.reservation_id == self.slot
            && y.ordinal == self.ordinal
            && y.revision == v.revision
            && checksum(&y.content_sha256) == Some(self.content)
            && y.sdk_joined)
            .then_some(object)
    }
}

impl Ledger {
    pub fn published_at(&self) -> Option<PersistedLogId> {
        self.steps.iter().find_map(|step| {
            matches!(
                step.command,
                Command::Output {
                    value: Output::Publish,
                    ..
                }
            )
            .then_some(step.at)
        })
    }
    fn published_observation(&self) -> Option<Observe> {
        self.published_at()?;
        self.steps.iter().find_map(|step| {
            let Command::Output {
                value: Output::Observe(bytes),
                ..
            } = &step.command
            else {
                return None;
            };
            canonical(bytes)
        })
    }
    fn output_object(&self, receipt: &LanceReadObjectReceipt) -> Option<ImmutableObjectRef> {
        let source = &self.original.intent.source.source;
        let r = receipt.revision.as_ref()?;
        let object = ImmutableObjectRef {
            provider: ObjectProvider::Oss,
            scope_sha256: source.exact_storage_scope_sha256,
            object_key: source.source_object_key(&receipt.relative_path).ok()?,
            version_id: r.version_id.clone(),
            size_bytes: i64::try_from(r.size_bytes?).ok()?,
            content_sha256: checksum(&receipt.content_sha256)?,
        };
        object.validate(8 * 1024 * 1024).ok()?;
        exact(source, receipt, &object).then_some(object)
    }
    /// Exact head projection of the joined original. No provider or caller lookup.
    pub fn published_head(&self) -> Option<crate::source::publication::SourceHead> {
        let observe = self.published_observation()?;
        let Command::Issue { target, .. } = &self.steps.get(1)?.command else {
            return None;
        };
        let capture = &self.original.intent.source;
        let proposal = observe.original.as_ref()?;
        if !proposal.proposal_fingerprint.is_ascii() || proposal.proposal_fingerprint.len() != 64 {
            return None;
        }
        let mut fingerprint = [0; 32];
        for (i, out) in fingerprint.iter_mut().enumerate() {
            *out = u8::from_str_radix(&proposal.proposal_fingerprint[2 * i..2 * i + 2], 16).ok()?;
        }
        let version = capture.version.checked_add(1)?;
        Some(crate::source::publication::SourceHead {
            source: capture.source.clone(),
            version,
            head_revision: version.checked_add(1)?,
            rows: proposal.expected_rows,
            schema_sha256: self.original.schema,
            accepted: None,
            ordinary: Some(Box::new(OrdinaryRoot {
                execution: capture.owner.execution_id.clone(),
                fingerprint,
                payload_sha256: *target,
                manifest: self.output_object(observe.manifest.as_ref()?)?,
                transaction: self.output_object(observe.transaction.as_ref()?)?,
            })),
        })
    }
    pub fn index_members(&self) -> Option<Vec<ImmutableObjectRef>> {
        self.published_observation()?
            .index_members
            .iter()
            .map(|r| self.output_object(r))
            .collect()
    }
    /// A field ID is meaningful only on a published observation validated against the
    /// original SDK scan and prepare. Never derive it from an ordinal in the catalog.
    pub fn published_field(&self) -> Option<u32> {
        let original = self.published_observation()?.original?;
        if original.kind != 1 || original.field_name != "id" {
            return None;
        }
        original.stable_field_id.try_into().ok()
    }
    pub fn version(&self) -> Option<crate::source::ordinary::Version> {
        let c = &self.original.intent.source;
        self.published_at()?;
        Some(crate::source::ordinary::Version {
            table: c.source.table_uuid().ok()?,
            version: c.version.checked_add(1)?,
            execution: c.owner.execution_id.clone(),
        })
    }
}
