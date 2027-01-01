//! Canonical bounded snapshot manifest and streaming state/aux record framing.
//! The sole typed state model validates every relative key/value before staging.
//! No storage handle, paths, receiver-supplied generation, or authority here.
pub mod grant;
pub mod role;

use crate::storage::{
    self, CodecError, Cursor, Kind, MembershipLimits, PersistedLogId, PersistedStoredMembership,
    STORAGE_FORMAT,
};
use sha2::{Digest, Sha256};
use std::io::{self, Read, Write};

const RECORD_DOMAIN: &[u8] = b"PANGROVA-META-SNAPSHOT-STATE-V1\0";
const MAX_ID_BYTES: usize = 128;
const RECORD_HEADER: usize = 9;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(u8)]
pub enum SnapshotFamily {
    State = 1,
    Auxiliary = 2,
}
impl TryFrom<u8> for SnapshotFamily {
    type Error = CodecError;
    fn try_from(value: u8) -> Result<Self, CodecError> {
        match value {
            1 => Ok(Self::State),
            2 => Ok(Self::Auxiliary),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Copy)]
pub struct SnapshotLimits {
    pub membership: MembershipLimits,
    pub supported_features: u64,
    pub max_manifest_bytes: usize,
    pub max_records: u64,
    pub max_stream_bytes: u64,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotContent {
    pub records: u64,
    pub bytes: u64,
    pub sha256: [u8; 32],
    pub required_features: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotManifest {
    pub cluster_incarnation: Vec<u8>,
    pub group_id: Vec<u8>,
    pub last_applied: Option<PersistedLogId>,
    pub membership: PersistedStoredMembership,
    pub content: SnapshotContent,
}

fn frame(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), CodecError> {
    out.extend(
        u32::try_from(bytes.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    );
    out.extend(bytes);
    Ok(())
}
fn read_frame<'a>(r: &mut Cursor<'a>, max: usize) -> Result<&'a [u8], CodecError> {
    let len = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
    if len > max {
        return Err(CodecError::Bounds);
    }
    r.take(len)
}
fn valid_id(id: &[u8]) -> Result<(), CodecError> {
    if id.is_empty() || id.len() > MAX_ID_BYTES {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
impl SnapshotManifest {
    /// Maximum canonical manifest payload, derived from exact field framing
    /// and the same membership envelope cap.
    pub fn max_manifest_payload_bytes(membership_payload: usize) -> Result<usize, CodecError> {
        let fixed =
            2usize * (4 + MAX_ID_BYTES) + 4 + STORAGE_FORMAT.len() + 1 + 24 + 4 + 8 + 8 + 32;
        fixed
            .checked_add(storage::max_encoded_envelope_bytes(membership_payload)?)
            .ok_or(CodecError::Bounds)
    }
    pub fn require_scope(&self, cluster: &[u8], group: &[u8]) -> Result<(), CodecError> {
        if self.cluster_incarnation != cluster || self.group_id != group {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn validate(&self, limits: SnapshotLimits) -> Result<(), CodecError> {
        valid_id(&self.cluster_incarnation)?;
        valid_id(&self.group_id)?;
        if self.content.records > limits.max_records
            || self.content.bytes > limits.max_stream_bytes
            || self.content.required_features & !limits.supported_features != 0
            || self
                .content
                .records
                .checked_mul(RECORD_HEADER as u64)
                .is_none_or(|n| n > self.content.bytes)
            || (self.content.records == 0 && self.content.bytes != 0)
        {
            return Err(CodecError::Bounds);
        }
        if let Some(member) = self.membership.log_id {
            if self.last_applied.is_none_or(|id| {
                member.index > id.index || (member.index == id.index && member != id)
            }) {
                return Err(CodecError::Inconsistent);
            }
        }
        if self.last_applied.is_none()
            && (self.content.records != 0
                || !self.membership.membership.configs.is_empty()
                || !self.membership.membership.nodes.is_empty())
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn encode(&self, limits: SnapshotLimits) -> Result<Vec<u8>, CodecError> {
        self.validate(limits)?;
        let mut payload = Vec::new();
        frame(&mut payload, &self.cluster_incarnation)?;
        frame(&mut payload, &self.group_id)?;
        frame(&mut payload, STORAGE_FORMAT)?;
        match self.last_applied {
            None => payload.push(0),
            Some(id) => {
                payload.push(1);
                id.append_payload(&mut payload);
            }
        }
        frame(&mut payload, &self.membership.encode(limits.membership)?)?;
        payload.extend(self.content.records.to_be_bytes());
        payload.extend(self.content.bytes.to_be_bytes());
        payload.extend(self.content.sha256);
        storage::encode(
            Kind::SnapshotManifest,
            self.last_applied.map_or(0, |id| id.index),
            self.content.required_features,
            &payload,
            limits.max_manifest_bytes,
        )
    }
    pub fn decode(bytes: &[u8], limits: SnapshotLimits) -> Result<Self, CodecError> {
        let (revision, features, payload) = storage::decode(
            Kind::SnapshotManifest,
            bytes,
            limits.supported_features,
            limits.max_manifest_bytes,
        )?;
        let mut r = Cursor::new(payload);
        let cluster_incarnation = read_frame(&mut r, MAX_ID_BYTES)?.to_vec();
        let group_id = read_frame(&mut r, MAX_ID_BYTES)?.to_vec();
        if read_frame(&mut r, STORAGE_FORMAT.len())? != STORAGE_FORMAT {
            return Err(CodecError::Kind);
        }
        let last_applied = match r.u8()? {
            0 => None,
            1 => Some(PersistedLogId::read_payload(&mut r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let membership = PersistedStoredMembership::decode(
            read_frame(&mut r, limits.max_manifest_bytes)?,
            limits.membership,
        )?;
        let content = SnapshotContent {
            records: r.u64()?,
            bytes: r.u64()?,
            sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            required_features: features,
        };
        r.finish()?;
        if last_applied.map_or(0, |id| id.index) != revision {
            return Err(CodecError::Inconsistent);
        }
        let value = Self {
            cluster_incarnation,
            group_id,
            last_applied,
            membership,
            content,
        };
        value.validate(limits)?;
        Ok(value)
    }
}

fn codec(e: CodecError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}
fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

struct Accumulator {
    digest: Sha256,
    records: u64,
    bytes: u64,
    features: u64,
    previous: Option<(SnapshotFamily, Vec<u8>)>,
    limits: SnapshotLimits,
}
impl Accumulator {
    fn new(limits: SnapshotLimits) -> Self {
        let mut digest = Sha256::new();
        digest.update(RECORD_DOMAIN);
        Self {
            digest,
            records: 0,
            bytes: 0,
            features: 0,
            previous: None,
            limits,
        }
    }
    fn require_next(&self, key_len: usize, value_len: usize) -> io::Result<usize> {
        if key_len == 0
            || key_len > self.limits.max_key_bytes
            || value_len > self.limits.max_value_bytes
            || self.records >= self.limits.max_records
        {
            return Err(invalid("snapshot record bounds"));
        }
        let size = RECORD_HEADER
            .checked_add(key_len)
            .and_then(|n| n.checked_add(value_len))
            .ok_or_else(|| invalid("snapshot record length overflow"))?;
        let size64 = u64::try_from(size).map_err(|_| invalid("snapshot size overflow"))?;
        if self
            .bytes
            .checked_add(size64)
            .is_none_or(|n| n > self.limits.max_stream_bytes)
        {
            return Err(invalid("snapshot stream byte bound"));
        }
        Ok(size)
    }
    fn accept(
        &mut self,
        family: SnapshotFamily,
        key: &[u8],
        value: &[u8],
        header: &[u8; RECORD_HEADER],
        features: u64,
    ) -> io::Result<()> {
        let size = self.require_next(key.len(), value.len())?;
        if self
            .previous
            .as_ref()
            .is_some_and(|(f, k)| (*f, k.as_slice()) >= (family, key))
        {
            return Err(invalid("snapshot record order or duplicate"));
        }
        if features & !self.limits.supported_features != 0 {
            return Err(invalid("snapshot feature not supported"));
        }
        self.digest.update(header);
        self.digest.update(key);
        self.digest.update(value);
        self.bytes += u64::try_from(size).map_err(|_| invalid("snapshot size overflow"))?;
        self.records += 1;
        self.features |= features;
        self.previous = Some((family, key.to_vec()));
        Ok(())
    }
    fn finish(self) -> SnapshotContent {
        SnapshotContent {
            records: self.records,
            bytes: self.bytes,
            sha256: self.digest.finalize().into(),
            required_features: self.features,
        }
    }
}

fn header(family: SnapshotFamily, key: usize, value: usize) -> io::Result<[u8; RECORD_HEADER]> {
    let mut h = [0; RECORD_HEADER];
    h[0] = family as u8;
    h[1..5].copy_from_slice(
        &u32::try_from(key)
            .map_err(|_| invalid("snapshot key length"))?
            .to_be_bytes(),
    );
    h[5..9].copy_from_slice(
        &u32::try_from(value)
            .map_err(|_| invalid("snapshot value length"))?
            .to_be_bytes(),
    );
    Ok(h)
}

/// Internal canonical writer of one ordered snapshot stream. The only caller
/// is original state owner validating exact canonical typed relative keys and
/// values, stripping only the local active generation prefix. No arbitrary KV
/// protocol. Sink must be a private staging artifact, never a live mutation.
pub struct SnapshotWriter<W> {
    sink: W,
    acc: Accumulator,
    failed: bool,
}
impl<W: Write> SnapshotWriter<W> {
    pub fn new(sink: W, limits: SnapshotLimits) -> Self {
        Self {
            sink,
            acc: Accumulator::new(limits),
            failed: false,
        }
    }
    pub fn push<V>(
        &mut self,
        family: SnapshotFamily,
        key: &[u8],
        value: &[u8],
        validate: &mut V,
    ) -> io::Result<()>
    where
        V: FnMut(SnapshotFamily, &[u8], &[u8]) -> Result<u64, CodecError>,
    {
        if self.failed {
            return Err(invalid("snapshot staging writer already failed"));
        }
        let result = (|| {
            self.acc.require_next(key.len(), value.len())?;
            let h = header(family, key.len(), value.len())?;
            let features = validate(family, key, value).map_err(codec)?;
            self.acc.accept(family, key, value, &h, features)?;
            self.sink.write_all(&h)?;
            self.sink.write_all(key)?;
            self.sink.write_all(value)?;
            Ok(())
        })();
        if result.is_err() {
            self.failed = true
        }
        result
    }

    pub fn finish(mut self) -> io::Result<(W, SnapshotContent)> {
        if self.failed {
            return Err(invalid("cannot finalize failed snapshot staging writer"));
        }
        self.sink.flush()?;
        Ok((self.sink, self.acc.finish()))
    }
}

/// Decode exact records bounded incrementally, invoking the sole typed state
/// validator, then offer each record only to the INACTIVE staging generation.
/// Manifest hash/content mismatch invalidates entire never-selected staging;
/// caller MUST NOT activate based on individual callbacks.
pub fn read_snapshot<R, V, F>(
    mut source: R,
    manifest: &SnapshotManifest,
    expected_cluster: &[u8],
    expected_group: &[u8],
    limits: SnapshotLimits,
    mut validate: V,
    mut stage: F,
) -> io::Result<()>
where
    R: Read,
    V: FnMut(SnapshotFamily, &[u8], &[u8]) -> Result<u64, CodecError>,
    F: FnMut(SnapshotFamily, &[u8], &[u8]) -> io::Result<()>,
{
    manifest.validate(limits).map_err(codec)?;
    manifest
        .require_scope(expected_cluster, expected_group)
        .map_err(codec)?;
    let mut acc = Accumulator::new(limits);
    for _ in 0..manifest.content.records {
        let mut h = [0; RECORD_HEADER];
        source.read_exact(&mut h)?;
        let family = SnapshotFamily::try_from(h[0]).map_err(codec)?;
        let kn = usize::try_from(u32::from_be_bytes(
            h[1..5]
                .try_into()
                .map_err(|_| invalid("snapshot key header"))?,
        ))
        .map_err(|_| invalid("snapshot key size"))?;
        let vn = usize::try_from(u32::from_be_bytes(
            h[5..9]
                .try_into()
                .map_err(|_| invalid("snapshot value header"))?,
        ))
        .map_err(|_| invalid("snapshot value size"))?;
        let size = acc.require_next(kn, vn)?;
        if acc
            .bytes
            .checked_add(u64::try_from(size).map_err(|_| invalid("snapshot byte size"))?)
            .is_none_or(|n| n > manifest.content.bytes)
        {
            return Err(invalid("record exceeds exact declared content bytes"));
        }
        let mut key = vec![0; kn];
        let mut value = vec![0; vn];
        source.read_exact(&mut key)?;
        source.read_exact(&mut value)?;
        let features = validate(family, &key, &value).map_err(codec)?;
        acc.accept(family, &key, &value, &h, features)?;
        stage(family, &key, &value)?;
    }
    let mut trailing = [0; 1];
    if source.read(&mut trailing)? != 0 || acc.finish() != manifest.content {
        return Err(invalid("snapshot stream differs from exact manifest"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::PersistedMembership;
    fn limits() -> SnapshotLimits {
        SnapshotLimits {
            membership: MembershipLimits {
                max_configs: 4,
                max_voters_per_config: 10,
                max_nodes: 20,
                max_endpoint_bytes: 128,
                max_payload_bytes: 4096,
            },
            supported_features: 1,
            max_manifest_bytes: 8192,
            max_records: 8,
            max_stream_bytes: 1024,
            max_key_bytes: 64,
            max_value_bytes: 128,
        }
    }
    fn fixture_validate(_: SnapshotFamily, key: &[u8], value: &[u8]) -> Result<u64, CodecError> {
        // Framing unit fixture only. Actual storage owner must use real typed
        // key/value validators, never this test function.
        if key.starts_with(b"test:") && value.starts_with(b"fixture:") {
            Ok(1)
        } else {
            Err(CodecError::Kind)
        }
    }
    fn fixture() -> (SnapshotManifest, Vec<u8>) {
        let mut w = SnapshotWriter::new(Vec::new(), limits());
        w.push(
            SnapshotFamily::State,
            b"test:a",
            b"fixture:one",
            &mut fixture_validate,
        )
        .unwrap();
        w.push(
            SnapshotFamily::State,
            b"test:b",
            b"fixture:two",
            &mut fixture_validate,
        )
        .unwrap();
        w.push(
            SnapshotFamily::Auxiliary,
            b"test:a",
            b"fixture:receipt",
            &mut fixture_validate,
        )
        .unwrap();
        let (content, metadata) = w.finish().unwrap();
        let id = PersistedLogId {
            term: 2,
            node_id: 4,
            index: 8,
        };
        (
            SnapshotManifest {
                cluster_incarnation: b"cluster".to_vec(),
                group_id: b"group".to_vec(),
                last_applied: Some(id),
                membership: PersistedStoredMembership {
                    log_id: Some(PersistedLogId {
                        term: 2,
                        node_id: 4,
                        index: 5,
                    }),
                    membership: PersistedMembership {
                        configs: vec![vec![4, 5]],
                        nodes: vec![(4, "node4".into()), (5, "node5".into())],
                    },
                },
                content: metadata,
            },
            content,
        )
    }
    #[test]
    fn manifest_exact_scope_full_log_membership_and_stream_round_trip() {
        let (m, bytes) = fixture();
        let known = m.encode(limits()).unwrap();
        let read = SnapshotManifest::decode(&known, limits()).unwrap();
        assert_eq!(m, read);
        assert!(read.require_scope(b"cluster", b"group").is_ok());
        assert!(read.require_scope(b"cluster", b"other").is_err());
        let mut records = Vec::new();
        read_snapshot(
            bytes.as_slice(),
            &read,
            b"cluster",
            b"group",
            limits(),
            fixture_validate,
            |f, k, v| {
                records.push((f, k.to_vec(), v.to_vec()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(
            records[2],
            (
                SnapshotFamily::Auxiliary,
                b"test:a".to_vec(),
                b"fixture:receipt".to_vec()
            )
        );
        let mut changed = m.clone();
        changed.membership.log_id = Some(PersistedLogId {
            term: 2,
            node_id: 5,
            index: 8,
        });
        assert!(changed.encode(limits()).is_err());
        let mut changed = known;
        let n = changed.len();
        changed[n - 1] ^= 1;
        assert!(SnapshotManifest::decode(&changed, limits()).is_err());
    }
    #[test]
    fn bounded_order_duplicate_and_failed_writer_never_finalize() {
        for next in [b"test:a".as_slice(), b"test:0".as_slice()] {
            let mut w = SnapshotWriter::new(Vec::new(), limits());
            w.push(
                SnapshotFamily::State,
                b"test:a",
                b"fixture:one",
                &mut fixture_validate,
            )
            .unwrap();
            assert!(w
                .push(
                    SnapshotFamily::State,
                    next,
                    b"fixture:again",
                    &mut fixture_validate
                )
                .is_err());
            assert!(w.finish().is_err());
        }
        let mut w = SnapshotWriter::new(
            Vec::new(),
            SnapshotLimits {
                max_stream_bytes: 12,
                ..limits()
            },
        );
        assert!(w
            .push(
                SnapshotFamily::State,
                b"test:a",
                b"fixture:one",
                &mut fixture_validate
            )
            .is_err());
        assert!(w.finish().is_err());
        let mut w = SnapshotWriter::new(Vec::new(), limits());
        assert!(w
            .push(
                SnapshotFamily::State,
                b"invalid",
                b"fixture:one",
                &mut fixture_validate
            )
            .is_err());
        assert!(w.finish().is_err());
    }
    #[test]
    fn corrupted_truncated_extra_and_feature_mismatch_never_verify() {
        let (m, bytes) = fixture();
        let mut truncated = bytes.clone();
        truncated.pop();
        let mut extra = bytes.clone();
        extra.push(0);
        let mut changed = bytes.clone();
        let end = changed.len() - 1;
        changed[end] ^= 1;
        for bad in [truncated, extra, changed] {
            assert!(read_snapshot(
                bad.as_slice(),
                &m,
                b"cluster",
                b"group",
                limits(),
                fixture_validate,
                |_, _, _| Ok(())
            )
            .is_err());
        }
        let mut wrong = m.clone();
        wrong.content.required_features = 0;
        assert!(read_snapshot(
            bytes.as_slice(),
            &wrong,
            b"cluster",
            b"group",
            limits(),
            fixture_validate,
            |_, _, _| Ok(())
        )
        .is_err());
        assert!(SnapshotManifest::decode(
            &m.encode(limits()).unwrap(),
            SnapshotLimits {
                supported_features: 0,
                ..limits()
            }
        )
        .is_err());
    }
    #[test]
    fn oversized_record_header_rejected_before_stage() {
        let (m, mut bytes) = fixture();
        bytes[1..5].copy_from_slice(&u32::MAX.to_be_bytes());
        let mut staged = 0;
        assert!(read_snapshot(
            bytes.as_slice(),
            &m,
            b"cluster",
            b"group",
            limits(),
            fixture_validate,
            |_, _, _| {
                staged += 1;
                Ok(())
            }
        )
        .is_err());
        assert_eq!(staged, 0);
        let (m, bytes) = fixture();
        assert!(read_snapshot(
            bytes.as_slice(),
            &m,
            b"other",
            b"group",
            limits(),
            fixture_validate,
            |_, _, _| {
                staged += 1;
                Ok(())
            }
        )
        .is_err());
        assert_eq!(staged, 0);
    }
    #[test]
    fn actual_canonical_typed_state_aux_cells_roundtrip() {
        use crate::command::{self, AnchorReceipt, InstantValue};
        use crate::state::{self, AnchorState, OperationReceipt, OwnerIndex, ReceiptBudget};
        let mut c = command::fixture();
        c.route.scope_id = crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec();
        let generation = 7;
        let scope = &c.route.scope_id;
        let instant = |sec| InstantValue {
            epoch_second: sec,
            nano: 0,
        };
        let anchor = AnchorState {
            shuffle_sealed: false,
            publication_revision: None,
            anchor: AnchorReceipt {
                execution_id: "x".into(),
                owner_id: c.intent.owner_id.clone(),
                owner_incarnation: c.intent.owner_incarnation.clone(),
                fencing_token: 4,
                acquired_at: instant(1),
                expires_at: instant(5),
            },
            version: 2,
            recovery_drain_state: 0,
            retired: false,
            query_tenant: Some("tenant".into()),
            coordinator_work: Some(crate::execution::owner::CoordinatorWork {
                token: 4,
                domain_id: "12345678-1234-4234-9234-123456789abc".into(),
                incarnation_id: c.intent.owner_incarnation.clone(),
                exited: false,
            }),
            quality_parent: None,
        };
        use crate::coordinator::{CoordinatorFence, CoordinatorIdentity};
        use crate::execution::owner::{ExecutionOwnerOutcome, ExecutionOwnerReceipt};
        let response = OperationReceipt::ExecutionOwner(ExecutionOwnerReceipt {
            operation_id: c.intent.operation_id.clone(),
            intent_sha256: c.intent_sha256,
            absolute_deadline: instant(120),
            applied_revision: 8,
            owner: CoordinatorFence {
                identity: CoordinatorIdentity {
                    coordinator_id: c.intent.owner_id.clone(),
                    incarnation: c.intent.owner_incarnation.clone(),
                },
                generation: 1,
                token: 1,
            },
            outcome: ExecutionOwnerOutcome::RenewedOwned {
                anchors: vec![anchor.anchor.clone()],
            },
        });
        let budget = ReceiptBudget {
            max_roster_anchors: 10,
            max_receipt_payload: 32768,
            max_count: 10,
            max_bytes: 65536,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        }
        .admit_encoded_bytes(
            state::operation_receipt_storage_bytes(scope, &response, 32768).unwrap(),
        )
        .unwrap()
        .unwrap();
        let mut records = vec![
            (
                SnapshotFamily::State,
                state::route_key(generation, scope).unwrap(),
                state::encode_route(&c.route, 1, 7).unwrap(),
            ),
            (
                SnapshotFamily::State,
                state::authoritative_anchor_key(generation, "x").unwrap(),
                anchor.encode(8).unwrap(),
            ),
            (
                SnapshotFamily::State,
                state::clock_key(generation, scope).unwrap(),
                state::encode_clock(instant(3), 8).unwrap(),
            ),
            (
                SnapshotFamily::State,
                state::receipt_budget_key(generation, scope).unwrap(),
                budget.encode(8).unwrap(),
            ),
            (
                SnapshotFamily::Auxiliary,
                state::authoritative_owner_index_key(
                    generation,
                    &c.intent.owner_id,
                    &c.intent.owner_incarnation,
                    "x",
                )
                .unwrap(),
                OwnerIndex {
                    token: 4,
                    version: 2,
                }
                .encode(8)
                .unwrap(),
            ),
            (
                SnapshotFamily::Auxiliary,
                state::receipt_key(generation, scope, &c.intent.operation_id).unwrap(),
                response.encode(32768).unwrap(),
            ),
        ];
        records.sort_by(|a, b| (a.0, a.1.as_slice()).cmp(&(b.0, b.1.as_slice())));
        let lim = SnapshotLimits {
            max_key_bytes: 2048,
            max_value_bytes: 65536,
            max_stream_bytes: 65536,
            ..limits()
        };
        let mut validate = |family, key: &[u8], value: &[u8]| {
            state::validate_relative_record(
                family == SnapshotFamily::Auxiliary,
                key,
                value,
                32768,
                10,
            )
            .map(|r| r.required_features)
        };
        let mut w = SnapshotWriter::new(Vec::new(), lim);
        let prefix = state::generation_prefix(generation).unwrap();
        for (family, key, value) in &records {
            w.push(
                *family,
                key.strip_prefix(prefix.as_slice()).unwrap(),
                value,
                &mut validate,
            )
            .unwrap();
        }
        let (bytes, content) = w.finish().unwrap();
        let (mut manifest, _) = fixture();
        manifest.cluster_incarnation = c.route.cluster_incarnation.clone();
        manifest.group_id = c.route.group_id.clone();
        manifest.content = content;
        let exact = manifest.encode(lim).unwrap();
        let manifest = SnapshotManifest::decode(&exact, lim).unwrap();
        let mut restored = Vec::new();
        read_snapshot(
            bytes.as_slice(),
            &manifest,
            &c.route.cluster_incarnation,
            &c.route.group_id,
            lim,
            validate,
            |family, k, v| {
                let mut key = prefix.clone();
                key.extend(k);
                restored.push((family, key, v.to_vec()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(restored, records);
        let mut invalid = SnapshotWriter::new(Vec::new(), lim);
        let (family, key, value) = &records[0];
        assert!(invalid
            .push(
                SnapshotFamily::Auxiliary,
                key.strip_prefix(prefix.as_slice()).unwrap(),
                value,
                &mut validate
            )
            .is_err());
        assert_eq!(*family, SnapshotFamily::State);
    }
}
