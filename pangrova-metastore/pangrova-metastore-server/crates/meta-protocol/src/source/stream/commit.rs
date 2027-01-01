// SPDX-License-Identifier: Apache-2.0
//! Bounded transcript emitted by WriteCommitFingerprint for a physical source.
//! The digest covers both the original write and the exact projected observations.
use super::checkpoint::WatermarkPolicy;
use super::*;
const DOMAIN: &[u8] = b"PANGROVA-CDC-WRITE-V9\0";
const MAX_BYTES: usize = 48 * 1024;
const MAX_RANGES: u32 = 128;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Commit {
    pub stream_epoch: u64,
    pub maintenance_term: i64,
    pub transcript: Vec<u8>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interval {
    pub topic: String,
    pub partition: u32,
    pub start: u64,
    pub end: u64,
    pub decoded: u64,
    pub missing: bool,
    pub times: Option<(InstantValue, InstantValue)>,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Selection {
    pub stream: String,
    pub checkpoint: Id,
    pub provider: String,
    pub incarnation: String,
    pub ranges: Vec<Interval>,
    pub policy: Option<WatermarkPolicy>,
    pub inventory: Vec<(String, u32, u64, u64)>,
}
fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}
fn string(r: &mut Cursor<'_>, max: usize) -> Result<String, CodecError> {
    let n = r.u32()? as usize;
    if n > max {
        return Err(CodecError::Bounds);
    }
    let s = String::from_utf8(r.take(n)?.to_vec()).map_err(|_| CodecError::Utf8)?;
    if s.trim().is_empty() || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    Ok(s)
}
fn uuid(s: &str) -> Result<Id, CodecError> {
    if s.len() != 36
        || s.as_bytes().iter().enumerate().any(|(i, b)| {
            if [8, 13, 18, 23].contains(&i) {
                *b != b'-'
            } else {
                !matches!(b,b'0'..=b'9'|b'a'..=b'f')
            }
        })
    {
        return Err(CodecError::NonCanonical);
    }
    let n = u128::from_str_radix(&s.replace('-', ""), 16).map_err(|_| CodecError::NonCanonical)?;
    if n == 0 {
        return Err(CodecError::Bounds);
    }
    Ok(n.to_be_bytes())
}
fn number(r: &mut Cursor<'_>) -> Result<u64, CodecError> {
    let n = r.u64()?;
    if n > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(n)
}
fn count(r: &mut Cursor<'_>) -> Result<u32, CodecError> {
    let n = r.u32()?;
    if !(1..=MAX_RANGES).contains(&n) {
        return Err(CodecError::Bounds);
    }
    Ok(n)
}
fn extent(r: &mut Cursor<'_>) -> Result<(String, u32, u64, u64), CodecError> {
    let topic = string(r, 255)?;
    let partition = r.u32()?;
    let start = number(r)?;
    let end = number(r)?;
    if partition > i32::MAX as u32 || start > end {
        return Err(CodecError::Bounds);
    }
    Ok((topic, partition, start, end))
}
impl Interval {
    fn observation(&mut self, r: &mut Cursor<'_>) -> Result<(), CodecError> {
        let consumed = number(r)?;
        let controls = number(r)?;
        let decoded = number(r)?;
        let missing = number(r)?;
        if consumed > self.end - self.start
            || controls > consumed
            || decoded < consumed - controls
            || (controls == consumed && decoded != 0)
            || missing > decoded
            || flag(r)? != (decoded > missing)
        {
            return Err(CodecError::Inconsistent);
        }
        self.decoded = decoded;
        self.missing = missing > 0;
        if decoded > missing {
            let lo = InstantValue::read(r)?;
            let hi = InstantValue::read(r)?;
            if lo > hi {
                return Err(CodecError::Inconsistent);
            }
            self.times = Some((lo, hi));
        }
        Ok(())
    }
}
impl Commit {
    pub(crate) fn append(&self, p: &mut Vec<u8>, fingerprint: Hash) -> Result<(), CodecError> {
        self.selection(fingerprint)?;
        p.extend(self.stream_epoch.to_be_bytes());
        p.extend(self.maintenance_term.to_be_bytes());
        framed(p, &self.transcript)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            stream_epoch: number(r)?,
            maintenance_term: number(r)? as i64,
            transcript: read_frame(r, MAX_BYTES)?,
        })
    }
    pub fn selection(&self, fingerprint: Hash) -> Result<Selection, CodecError> {
        if self.stream_epoch > i64::MAX as u64
            || self.maintenance_term <= 0
            || self.transcript.len() > MAX_BYTES
            || !self.transcript.starts_with(DOMAIN)
            || Hash::from(Sha256::digest(&self.transcript)) != fingerprint
        {
            return Err(CodecError::Inconsistent);
        }
        let mut r = Cursor::new(&self.transcript[DOMAIN.len()..]);
        require_hash(&hash(&mut r)?)?;
        if number(&mut r)? != self.stream_epoch || number(&mut r)? as i64 != self.maintenance_term {
            return Err(CodecError::Inconsistent);
        }
        let stream = string(&mut r, 255)?;
        let epoch = string(&mut r, 43)?;
        let checkpoint = uuid(epoch.strip_prefix("stream:").ok_or(CodecError::Kind)?)?;
        let mut ranges: Vec<Interval> = Vec::new();
        for _ in 0..count(&mut r)? {
            let (topic, partition, start, end) = extent(&mut r)?;
            if start == end
                || ranges
                    .last()
                    .is_some_and(|p| (&p.topic, p.partition, p.end) > (&topic, partition, start))
            {
                return Err(CodecError::Inconsistent);
            }
            ranges.push(Interval {
                topic,
                partition,
                start,
                end,
                decoded: 0,
                missing: true,
                times: None,
            });
        }
        let provider = string(&mut r, 255)?;
        let incarnation = string(&mut r, 1024)?;
        if !flag(&mut r)? {
            return Err(CodecError::Inconsistent);
        }
        let _format = string(&mut r, 255)?;
        for range in &mut ranges {
            range.observation(&mut r)?;
        }
        let mut inventory = Vec::new();
        let policy = if flag(&mut r)? {
            let policy_id = uuid(&string(&mut r, 36)?)?;
            let seconds = number(&mut r)?;
            let nanos = r.u32()?;
            if nanos >= 1_000_000_000
                || string(&mut r, 255)? != provider
                || string(&mut r, 1024)? != incarnation
            {
                return Err(CodecError::Inconsistent);
            }
            for _ in 0..count(&mut r)? {
                inventory.push(extent(&mut r)?);
            }
            Some(WatermarkPolicy {
                policy_id,
                seconds,
                nanos,
            })
        } else {
            None
        };
        r.finish()?;
        Ok(Selection {
            stream,
            checkpoint,
            provider,
            incarnation,
            ranges,
            policy,
            inventory,
        })
    }
}

#[cfg(test)]
fn original_commit() -> (Commit, Hash) {
    let encoded = concat!(
"50414e47524f56412d4344432d57524954452d563900f35fa2a0204d94ea9b99d071b3ebfbb71fa2adca1a5f3e567e59",
"6b3e40872c0d00000000000000040000000000000009000000066f72646572730000002b73747265616d3a3031323334",
"3536372d383961622d636465662d303132332d34353637383961626364656600000001000000066f7264657273000000",
"0000000000000000000000000000000005000000056b61666b610000000d636c75737465722f746f7069630100000008",
"646562657a69756d00000000000000030000000000000001000000000000000200000000000000000100000000000000",
"0a00000000000000000000000f0000007b00",
);
    let transcript = (0..encoded.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&encoded[i..i + 2], 16).unwrap())
        .collect::<Vec<_>>();
    let fingerprint: Hash = Sha256::digest(&transcript).into();
    assert_eq!(
        crate::source::publication::hex(&fingerprint),
        "fe6dcfbce02bc8f2366ead89aec245c97913151a3fce2495fdcc81b72b2e4663"
    );
    let original = Commit {
        stream_epoch: 4,
        maintenance_term: 9,
        transcript,
    };
    (original, fingerprint)
}

#[test]
fn cdc_v9_java_redo_requires_original_stream_term_and_physical_ranges() {
    let (mut original, fingerprint) = original_commit();
    let proof = original.selection(fingerprint).unwrap();
    assert_eq!(proof.stream, "orders");
    assert_eq!(
        proof.checkpoint,
        0x0123456789abcdef0123456789abcdefu128.to_be_bytes()
    );
    assert_eq!(proof.incarnation, "cluster/topic");
    assert_eq!(proof.ranges[0].end, 5);
    assert_eq!(
        proof.ranges[0].times.unwrap().1,
        InstantValue {
            epoch_second: 15,
            nano: 123
        }
    );
    original.stream_epoch += 1;
    assert!(original.selection(fingerprint).is_err());
    original.stream_epoch -= 1;
    original.maintenance_term += 1;
    assert!(original.selection(fingerprint).is_err());
    original.maintenance_term -= 1;
    let mut absent = original.clone();
    let marker = absent
        .transcript
        .windows(13)
        .position(|w| w == b"cluster/topic")
        .unwrap()
        + 13;
    absent.transcript.truncate(marker);
    absent.transcript.extend([0, 0]);
    assert!(absent
        .selection(Sha256::digest(&absent.transcript).into())
        .is_err());
    original.transcript.pop();
    assert!(original.selection(fingerprint).is_err());
}

#[test]
fn receipt_position_and_original_must_survive_canonical_recovery() {
    use super::history::{Position, Publication, Receipt};
    let (commit, fingerprint) = original_commit();
    let position = Position {
        checkpoint: commit.selection(fingerprint).unwrap().checkpoint,
        query_id: "query-1".into(),
        ordinal: 1,
    };
    let mut receipt = Receipt {
        position: position.clone(),
        applied: 19,
        table_uuid: [4; 16],
        fingerprint,
        commit,
        previous_event: None,
        publication: Publication::Event {
            source_version: 2,
            committed_rows: 2,
            committed_stages: 1,
            committed_bytes: 52,
            source_digest: [3; 32],
        },
    };
    assert_eq!(receipt.latest_event(), Some(fingerprint));
    let primary = Cell::Receipt(Box::new(receipt.clone()));
    let index = Cell::Position(position);
    assert_ne!(index.key(1).unwrap(), primary.key(1).unwrap());
    for cell in [primary, index] {
        let mut bytes = Vec::new();
        cell.append(&mut bytes).unwrap();
        let recovered = Cell::read(&mut Cursor::new(&bytes)).unwrap();
        assert_eq!(recovered, cell);
        recovered.validate().unwrap();
        assert!(Cell::read(&mut Cursor::new(&bytes[..bytes.len() - 1])).is_err());
    }
    receipt.position.checkpoint[1] ^= 1;
    assert!(receipt.append(&mut Vec::new()).is_err());
    receipt.position.checkpoint[1] ^= 1;
    receipt.previous_event = Some([1; 32]);
    assert!(receipt.append(&mut Vec::new()).is_err());
    receipt.previous_event = None;
    if let Publication::Event { committed_rows, .. } = &mut receipt.publication {
        *committed_rows = 1;
    }
    assert!(receipt.append(&mut Vec::new()).is_err());
    receipt.publication = Publication::Iceberg;
    receipt.append(&mut Vec::new()).unwrap();
    receipt.fingerprint[0] ^= 1;
    assert!(receipt.append(&mut Vec::new()).is_err());
}
