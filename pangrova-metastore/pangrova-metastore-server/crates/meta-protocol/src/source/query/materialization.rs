// SPDX-License-Identifier: Apache-2.0
//! Automatic refresh is a distinct, original, term-fenced query occurrence.
//! The query identity survives holder change; its signed authority does not.
use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScheduledMaterialization {
    pub epoch: i64,
    pub holder_generation: u64,
    pub holder_token: i64,
    pub incarnation: [u8; 16],
    pub occurrence: InstantValue,
    pub occurrence_sha256: Hash,
    pub definition_revision: u64,
    pub object_epoch: u64,
    pub generation: [u8; 16],
    pub schedule_version: u64,
    pub authorization_revision: u64,
}

impl ScheduledMaterialization {
    pub(super) fn append(self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.epoch <= 0
            || self.holder_token <= 0
            || self.incarnation == [0; 16]
            || self.generation == [0; 16]
            || !(1..=i64::MAX as u64).contains(&self.holder_generation)
            || !(1..=i64::MAX as u64).contains(&self.definition_revision)
            || !(1..=i64::MAX as u64).contains(&self.object_epoch)
            || !(1..=i64::MAX as u64).contains(&self.schedule_version)
            || !(1..=i64::MAX as u64).contains(&self.authorization_revision)
        {
            return Err(CodecError::Bounds);
        }
        self.occurrence.validate_micros()?;
        require_hash(&self.occurrence_sha256)?;
        p.extend(self.epoch.to_be_bytes());
        p.extend(self.holder_generation.to_be_bytes());
        p.extend(self.holder_token.to_be_bytes());
        p.extend(self.incarnation);
        self.occurrence.append(p);
        p.extend(self.occurrence_sha256);
        p.extend(self.definition_revision.to_be_bytes());
        p.extend(self.object_epoch.to_be_bytes());
        p.extend(self.generation);
        p.extend(self.schedule_version.to_be_bytes());
        p.extend(self.authorization_revision.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let run = Self {
            epoch: r.u64()? as i64,
            holder_generation: r.u64()?,
            holder_token: r.u64()? as i64,
            incarnation: id(r)?,
            occurrence: InstantValue::read(r)?,
            occurrence_sha256: hash(r)?,
            definition_revision: r.u64()?,
            object_epoch: r.u64()?,
            generation: id(r)?,
            schedule_version: r.u64()?,
            authorization_revision: r.u64()?,
        };
        run.append(&mut Vec::new())?;
        Ok(run)
    }

    /// This digest is checked against the complete immutable logical tuple in
    /// the actual tenant schedule row; the signed request alone cannot select it.
    pub fn key(self) -> Hash {
        self.occurrence_sha256
    }
    pub fn query_id(self) -> String {
        scheduled_query_id(&self.key())
    }

    pub(super) fn scoped(self, owner: &SqlOwner, request: &str) -> String {
        format!(
            "pangrova-materialization-scheduled-v1\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}",
            owner.tenant,
            owner.principal,
            self.epoch,
            self.holder_generation,
            self.holder_token,
            uuid_text(self.incarnation),
            self.occurrence.epoch_second,
            self.occurrence.nano,
            encode_lower(&self.occurrence_sha256),
            self.definition_revision,
            self.object_epoch,
            uuid_text(self.generation),
            self.schedule_version,
            self.authorization_revision,
        ) + "\0"
            + request
    }
}

#[test]
fn exact_original_run_term_changes_scope_not_occurrence_id() {
    let run = ScheduledMaterialization {
        epoch: 3,
        holder_generation: 1,
        holder_token: 7,
        incarnation: [1; 16],
        occurrence: InstantValue {
            epoch_second: 18,
            nano: 0,
        },
        occurrence_sha256: [2; 32],
        definition_revision: 10,
        object_epoch: 1,
        generation: [3; 16],
        schedule_version: 1,
        authorization_revision: 15,
    };
    let next = ScheduledMaterialization { epoch: 4, ..run };
    let owner = SqlOwner {
        tenant: "tenant".into(),
        principal: "alice".into(),
    };
    assert_eq!(run.query_id(), next.query_id());
    assert_ne!(run.scoped(&owner, "raw"), next.scoped(&owner, "raw"));
    let mut bytes = Vec::new();
    run.append(&mut bytes).unwrap();
    let mut input = Cursor::new(&bytes);
    assert_eq!(ScheduledMaterialization::read(&mut input).unwrap(), run);
    input.finish().unwrap();
}
