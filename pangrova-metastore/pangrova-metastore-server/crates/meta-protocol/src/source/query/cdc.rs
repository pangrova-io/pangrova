// SPDX-License-Identifier: Apache-2.0
//! A checkpoint and partition have one outstanding operation at an exact next offset.
//! A successor cannot change that operation's upper bound or issue it again.
use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScheduledCdc {
    pub term: i64,
    pub holder_generation: u64,
    pub holder_token: i64,
    pub authorization_revision: u64,
    pub checkpoint: [u8; 16],
    pub stream_epoch: u64,
    pub definition: Hash,
    pub topic: Hash,
    pub partition: u32,
    pub start: u64,
    pub end: u64,
}

impl ScheduledCdc {
    pub(super) fn append(self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.term <= 0
            || self.holder_generation == 0
            || self.holder_generation > i64::MAX as u64
            || self.holder_token <= 0
            || self.authorization_revision == 0
            || self.authorization_revision > i64::MAX as u64
            || self.checkpoint == [0; 16]
            || self.stream_epoch > i64::MAX as u64
            || self.partition > i32::MAX as u32
            || self.start >= self.end
            || self.end > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        require_hash(&self.definition)?;
        require_hash(&self.topic)?;
        out.extend(self.term.to_be_bytes());
        out.extend(self.holder_generation.to_be_bytes());
        out.extend(self.holder_token.to_be_bytes());
        out.extend(self.authorization_revision.to_be_bytes());
        out.extend(self.checkpoint);
        out.extend(self.stream_epoch.to_be_bytes());
        out.extend(self.definition);
        out.extend(self.topic);
        out.extend(self.partition.to_be_bytes());
        out.extend(self.start.to_be_bytes());
        out.extend(self.end.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            term: r.u64()? as i64,
            holder_generation: r.u64()?,
            holder_token: r.u64()? as i64,
            authorization_revision: r.u64()?,
            checkpoint: id(r)?,
            stream_epoch: r.u64()?,
            definition: hash(r)?,
            topic: hash(r)?,
            partition: u32::from_be_bytes(
                r.take(4)?.try_into().map_err(|_| CodecError::Truncated)?,
            ),
            start: r.u64()?,
            end: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }

    pub fn key(self, tenant: &str) -> Hash {
        digest(
            format!(
                "pangrova-cdc-window-v1\0{tenant}\0{}\0{}\0{}\0{}\0{}",
                uuid_text(self.checkpoint),
                self.stream_epoch,
                encode_lower(&self.topic),
                self.partition,
                self.start
            )
            .as_bytes(),
        )
    }

    pub fn query_id(self, tenant: &str) -> String {
        scheduled_query_id(&self.key(tenant))
    }

    pub(super) fn scoped(self, owner: &SqlOwner, request: &str) -> String {
        format!(
            "pangrova-cdc-execution-v1\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}",
            owner.tenant,
            owner.principal,
            encode_lower(&self.key(&owner.tenant)),
            self.term,
            self.holder_generation,
            self.holder_token,
            self.authorization_revision,
            encode_lower(&self.definition),
            self.end,
            request
        )
    }
}

#[test]
fn cdc_window_and_scope_match_the_java_issuer() {
    let run = ScheduledCdc {
        term: 19,
        holder_generation: 5,
        holder_token: 8,
        authorization_revision: 10,
        checkpoint: [1; 16],
        stream_epoch: 1,
        definition: [2; 32],
        topic: [3; 32],
        partition: 2,
        start: 4,
        end: 9,
    };
    let owner = SqlOwner {
        tenant: "tenant".into(),
        principal: "grant-owner".into(),
    };
    let raw = run.key(&owner.tenant);
    assert_eq!(
        encode_lower(&raw),
        "75442e9100b5f12d1bf441036be95e54bcc08a71b7cf410f7d1bb8ebda772d7a"
    );
    assert_eq!(
        run.query_id(&owner.tenant),
        "75442e91-00b5-812d-9bf4-41036be95e54"
    );
    let scope = QueryOrigin::ScheduledCdc(run).scoped_fingerprint(&owner, raw);
    assert_eq!(
        encode_lower(&scope),
        "70d93efd563e1262a551c9bc1e785319436b4f16829973c249d23168aaac8763"
    );
    for other in [
        ScheduledCdc { term: 20, ..run },
        ScheduledCdc { end: 12, ..run },
    ] {
        assert_eq!(run.query_id(&owner.tenant), other.query_id(&owner.tenant));
        assert_ne!(
            scope,
            QueryOrigin::ScheduledCdc(other).scoped_fingerprint(&owner, raw)
        );
    }
    assert!(ScheduledCdc { end: 4, ..run }
        .append(&mut Vec::new())
        .is_err());
}
