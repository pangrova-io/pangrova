// SPDX-License-Identifier: Apache-2.0
//! The occurrence is permanent. Its original holder, rule and authorization
//! revisions are part of the frozen request and can never be replaced by a retry.
use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScheduledRun {
    pub epoch: i64,
    pub holder_generation: u64,
    pub holder_token: i64,
    pub rule_id: u64,
    pub rule_revision: u64,
    pub authorization_revision: u64,
    pub scheduled_epoch_second: i64,
}

impl ScheduledRun {
    pub(super) fn append(self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.epoch <= 0
            || self.holder_generation == 0
            || self.holder_generation > i64::MAX as u64
            || self.holder_token <= 0
            || self.rule_id == 0
            || self.rule_id > self.rule_revision
            || self.rule_revision > i64::MAX as u64
            || self.authorization_revision == 0
            || self.authorization_revision > i64::MAX as u64
            || !(1..=253402300799).contains(&self.scheduled_epoch_second)
        {
            return Err(CodecError::Bounds);
        }
        out.extend(self.epoch.to_be_bytes());
        out.extend(self.holder_generation.to_be_bytes());
        out.extend(self.holder_token.to_be_bytes());
        out.extend(self.rule_id.to_be_bytes());
        out.extend(self.rule_revision.to_be_bytes());
        out.extend(self.authorization_revision.to_be_bytes());
        out.extend(self.scheduled_epoch_second.to_be_bytes());
        Ok(())
    }

    pub(super) fn read(input: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            epoch: input.u64()? as i64,
            holder_generation: input.u64()?,
            holder_token: input.u64()? as i64,
            rule_id: input.u64()?,
            rule_revision: input.u64()?,
            authorization_revision: input.u64()?,
            scheduled_epoch_second: input.u64()? as i64,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }

    pub fn key(self, tenant: &str) -> Hash {
        scheduled_run_key(tenant, self.rule_id, self.scheduled_epoch_second)
    }
    pub fn query_id(self, tenant: &str) -> String {
        scheduled_query_id(&self.key(tenant))
    }
    pub fn occurrence(self) -> InstantValue {
        InstantValue {
            epoch_second: self.scheduled_epoch_second,
            nano: 0,
        }
    }
}
pub fn scheduled_run_key(tenant: &str, rule_id: u64, second: i64) -> Hash {
    digest(format!("pangrova-quality-run-v1\0{tenant}\0{}\0{}", rule_id, second).as_bytes())
}

pub fn scheduled_query_id(key: &Hash) -> String {
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&key[..16]);
    bytes[6] = bytes[6] & 0x0f | 0x80;
    bytes[8] = bytes[8] & 0x3f | 0x80;
    uuid_text(bytes)
}

#[test]
fn quality_run_java_occurrence_survives_term_change_but_not_a_different_scope() {
    let run = ScheduledRun {
        epoch: 13,
        holder_generation: 7,
        holder_token: 9,
        rule_id: 5,
        rule_revision: 6,
        authorization_revision: 8,
        scheduled_epoch_second: 9,
    };
    let next = ScheduledRun { epoch: 14, ..run };
    let tenant = "tenant";
    assert_eq!(
        encode_lower(&run.key(tenant)),
        "14701296999cac1d3257a0e56e36c054782cc8a8d6e65159f57fc24de8ebd6d0"
    );
    assert_eq!(run.query_id(tenant), "14701296-999c-8c1d-b257-a0e56e36c054");
    assert_eq!(run.query_id(tenant), next.query_id(tenant));
    assert_ne!(run.query_id(tenant), run.query_id("other"));
    let owner = SqlOwner {
        tenant: tenant.into(),
        principal: "writer".into(),
    };
    let origin = QueryOrigin::ScheduledRun(run);
    let scoped = origin.scoped_fingerprint(&owner, [2; 32]);
    assert_ne!(
        scoped,
        QueryOrigin::ScheduledRun(next).scoped_fingerprint(&owner, [2; 32])
    );
    assert_eq!(
        encode_lower(&scoped),
        "f8b5e1c79c52f65b69a067c26b05e1dd93eac395042910009c0fac3184a56c23"
    );
    let mut a = OriginalQueryAdmission {
        owner,
        query_operation_id: run.query_id(tenant).into_bytes(),
        origin,
        admitted_at: InstantValue {
            epoch_second: 10,
            nano: 0,
        },
        expires_at: InstantValue {
            epoch_second: 100,
            nano: 0,
        },
        raw_request_fingerprint: [2; 32],
        scoped_request_fingerprint: scoped,
        effective_properties_sha256: SqlProperties(vec![]).commitment().unwrap(),
    };
    assert_eq!(
        encode_lower(&a.commitment().unwrap()),
        "3315f45d8ef6e126795d15e63ea8e3dc4acf421bed4e6785463752926b5a2524"
    );
    assert_eq!(
        OriginalQueryAdmission::decode(&a.encode(100).unwrap())
            .unwrap()
            .1,
        a
    );
    assert!(a.evidence().is_err());
    a.admitted_at.epoch_second = 8;
    assert!(a.commitment().is_err());
    a.admitted_at.epoch_second = 10;
    a.query_operation_id[0] ^= 1;
    assert!(a.commitment().is_err());
}
