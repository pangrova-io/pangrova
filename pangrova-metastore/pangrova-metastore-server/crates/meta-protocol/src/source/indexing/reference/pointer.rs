// SPDX-License-Identifier: Apache-2.0
//! This locator does not select table metadata. The already-selected live catalog row must independently agree with it.
use super::*;
use crate::managed::iceberg::{IcebergSnapshot, ManagedIcebergTable};
use crate::source::acl::IcebergReadPolicy;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Commit {
    pub id: Id,
    pub owner: Owner,
    pub attach: bool,
    pub table: [u8; 16],
    pub before: u64,
    pub verified: u64,
    pub digest: Hash,
    pub previous_uri: String,
    pub next_uri: String,
}
impl Commit {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.table == [0; 16]
            || self.before == 0
            || self.before >= i64::MAX as u64
            || self.verified == 0
            || self.previous_uri == self.next_uri
        {
            return Err(CodecError::Inconsistent);
        }
        self.id.append(p)?;
        self.owner.append(p)?;
        p.push(u8::from(self.attach));
        p.extend(self.table);
        p.extend(self.before.to_be_bytes());
        p.extend(self.verified.to_be_bytes());
        require_hash(&self.digest)?;
        p.extend(self.digest);
        field(p, &self.previous_uri, 8192)?;
        field(p, &self.next_uri, 8192)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let c = Self {
            id: Id::read(r)?,
            owner: Owner::read(r)?,
            attach: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::Kind),
            },
            table: bytes(r)?,
            before: r.u64()?,
            verified: r.u64()?,
            digest: hash(r)?,
            previous_uri: text(r, 8192)?,
            next_uri: text(r, 8192)?,
        };
        c.append(&mut Vec::new())?;
        Ok(c)
    }
    pub fn matches(&self, row: &Transfer) -> Result<bool> {
        Ok(row.id == self.id
            && row.owner == self.owner
            && row.draft.attach == self.attach
            && row.draft.table_uuid == self.table
            && row.draft.head_revision == self.before
            && row
                .verification
                .as_ref()
                .is_some_and(|(v, w)| *v == self.verified && w.original == self.digest)
            && row.draft.previous_uri == self.previous_uri
            && row.draft.target_uri == self.next_uri
            && row.acknowledged.is_some())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Anchor {
    pub commit: Commit,
    pub committed_at: u64,
    /// Bounded catalog row (no physical manifests or business data) before the first ref-only mutation of this data snapshot.
    pub baseline: Box<ManagedIcebergTable>,
    pub metadata: ImmutableObjectRef,
    pub signed_roster: Hash,
    pub snapshot: u64,
    pub data_head: Hash,
}
impl Anchor {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        key(
            g,
            &self.baseline.tenant,
            &self.commit.table,
            self.commit.before + 1,
        )
    }
    pub fn validate(&self) -> Result<()> {
        self.commit.append(&mut Vec::new())?;
        self.baseline.append(&mut Vec::new())?;
        self.metadata.validate(MAX)?;
        require_hash(&self.signed_roster)?;
        require_hash(&self.data_head)?;
        if self.committed_at <= self.commit.verified
            || self.baseline.table_uuid != self.commit.table
            || self.baseline.head_revision > self.commit.before
            || self.snapshot == 0
            || self.baseline.generated.is_some()
            || self.baseline.ordinary.is_some()
            || self.baseline.format_version != 2
            || self.baseline.column_tags.requires_mask()
        {
            return Err(CodecError::Inconsistent);
        }
        if self.commit.before == self.baseline.head_revision
            && self.baseline.metadata_location != self.commit.previous_uri
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<()> {
        self.validate()?;
        self.commit.append(out)?;
        out.extend(self.committed_at.to_be_bytes());
        self.baseline.append(out)?;
        self.metadata.append(out, MAX)?;
        out.extend(self.signed_roster);
        out.extend(self.snapshot.to_be_bytes());
        out.extend(self.data_head);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let a = Self {
            commit: Commit::read(r)?,
            committed_at: r.u64()?,
            baseline: Box::new(ManagedIcebergTable::read(r)?),
            metadata: ImmutableObjectRef::read(r, MAX)?,
            signed_roster: hash(r)?,
            snapshot: r.u64()?,
            data_head: hash(r)?,
        };
        a.validate()?;
        Ok(a)
    }
    pub fn physical(&self) -> ManagedIcebergTable {
        let mut next = (*self.baseline).clone();
        next.head_revision = self.commit.before + 1;
        next.previous_metadata_location = Some(self.commit.previous_uri.clone());
        next.metadata_location = self.commit.next_uri.clone();
        next
    }
    /// Current privileges, roles, row filters and masking must still come *entirely* from this caller's original ACL.
    /// Prove the unchanged complete data roster on the baseline before changing only the physical metadata reference.
    pub fn project(
        &self,
        table: &ManagedIcebergTable,
        grant: &IcebergReadPolicy,
        transfer: &Transfer,
    ) -> Result<Option<IcebergReadPolicy>> {
        if self.physical() != *table
            || !self.commit.matches(transfer)?
            || transfer.published != Some(table.head_revision)
            || grant.table != table.table_identity()
            || grant.catalog_incarnation != table.catalog_incarnation
            || grant.table_uuid != table.table_uuid
            || grant.head_revision != self.baseline.head_revision
            || grant.metadata != self.metadata
            || grant.metadata_location != self.baseline.metadata_location
            || grant.snapshot_id != self.snapshot
            || grant.members.is_empty()
            || grant.roster_sha256()? != self.signed_roster
            || IcebergSnapshot::signed_metadata(&self.baseline, grant)?.head_sha256
                != self.data_head
        {
            return Ok(None);
        }
        let mut p = grant.clone();
        p.head_revision = table.head_revision;
        p.metadata_location = table.metadata_location.clone();
        p.metadata = transfer
            .acknowledged
            .as_ref()
            .ok_or(CodecError::Inconsistent)?
            .1
            .clone();
        Ok(Some(p))
    }
}
pub fn key(g: u64, tenant: &str, uuid: &[u8; 16], current: u64) -> Result<Vec<u8>> {
    if *uuid == [0; 16] || current < 2 || current > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 9]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    field(&mut p, tenant, 256)?;
    p.extend(uuid);
    p.extend(current.to_be_bytes());
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        managed::slots::NativeSlotActor,
        source::acl::{IcebergReadMember, IcebergReadRole, ReadColumn},
    };
    fn object(key: &str, n: u8) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [2; 32],
            object_key: key.into(),
            version_id: format!("provider-version-{n}"),
            size_bytes: 400,
            content_sha256: [n; 32],
        }
    }
    fn actor(n: u8) -> NativeSlotActor {
        NativeSlotActor {
            certificate_sha256: [n; 32],
            permanent_process_sha256: [n + 1; 32],
            enrollment_revision: n as u64,
        }
    }
    #[test]
    fn ref_only_chronology_preserves_members_acl_and_real_current_pointer() {
        let base = ManagedIcebergTable {
            ordinary: None,
            generated: None,
            tenant: "tenant".into(),
            catalog: "lake".into(),
            catalog_incarnation: "real".into(),
            catalog_revision: 4,
            namespace: "db".into(),
            table: "t".into(),
            table_uuid: [3; 16],
            location: "s3://bucket/db/t".into(),
            metadata_location: "s3://bucket/db/t/metadata/before.json".into(),
            previous_metadata_location: Some("s3://bucket/db/t/metadata/previous.json".into()),
            format_version: 2,
            head_revision: 3,
            column_tags: Default::default(),
        };
        let before = object("db/t/metadata/before.json", 5);
        let op = [4; 16];
        let after = object(
            &format!(
                "db/t/metadata/{}.metadata.json",
                crate::source::compaction::uuid(&op)
            ),
            6,
        );
        let row_policy = IcebergReadPolicy {
            table: base.table_identity(),
            catalog_incarnation: base.catalog_incarnation.clone(),
            table_uuid: base.table_uuid,
            principal: "real-user".into(),
            authorization_revision: 8,
            direct_roles: vec!["analyst".into()],
            head_revision: 3,
            metadata_location: base.metadata_location.clone(),
            snapshot_id: 71,
            metadata: before.clone(),
            members: [
                ("db/t/data/a.parquet", IcebergReadRole::Data),
                ("db/t/metadata/list.avro", IcebergReadRole::ManifestList),
                ("db/t/metadata/m.avro", IcebergReadRole::Manifest),
            ]
            .into_iter()
            .map(|(key, role)| IcebergReadMember {
                role,
                revision: object(key, 25),
            })
            .collect(),
            row_filter: Some("tenant = 7".into()),
            columns: vec![ReadColumn {
                field_id: 1,
                name: "user_id".into(),
                readable: true,
                mask: Some("NULL".into()),
            }],
        };
        let snap = IcebergSnapshot::signed_metadata(&base, &row_policy).unwrap();
        let roster = row_policy.roster_sha256().unwrap();
        let writer = actor(9);
        let observer = actor(17);
        let claim = Owner {
            coordinator: "one".into(),
            incarnation: "b".into(),
            certificate: writer.certificate_sha256,
            enrollment: writer.enrollment_revision,
            attempt: crate::source::compaction::uuid(&[7; 16]),
        };
        let id = Id {
            index: [8; 16],
            generation: 1,
        };
        let next = format!("s3://bucket/{}", after.object_key);
        let d = Draft {
            attach: true,
            operation: op,
            table_uuid: base.table_uuid,
            root: base.location.clone(),
            claim_revision: 13,
            pin_revision: 13,
            authorization_revision: 8,
            catalog_revision: 4,
            head_revision: 3,
            snapshot: 71,
            previous_uri: base.metadata_location.clone(),
            previous: before.clone(),
            target_uri: next.clone(),
            target: ImmutableObjectTarget {
                provider: after.provider,
                scope_sha256: after.scope_sha256,
                object_key: after.object_key.clone(),
                size_bytes: after.size_bytes,
                content_sha256: after.content_sha256,
            },
        };
        let mut transfer = Transfer {
            id: id.clone(),
            owner: claim.clone(),
            draft: d,
            started_at: 15,
            acknowledged: Some((16, after.clone())),
            verification: None,
            published: None,
        };
        let mut witness = observation::Witness {
            attach: true,
            started: 15,
            acknowledged: 16,
            policy: object("proof/registered", 27),
            writer,
            observer,
            original: [1; 32],
        };
        let original = observation::original_with(
            &transfer,
            &witness.policy,
            &witness.writer,
            &witness.observer,
        )
        .unwrap();
        let mut h = Sha256::new();
        h.update(b"PANGROVA-NATIVE-INDEX-REFERENCE-OBSERVATION-V1\0");
        h.update(original);
        witness.original = h.finalize().into();
        let c = Commit {
            id,
            owner: claim,
            attach: true,
            table: base.table_uuid,
            before: 3,
            verified: 17,
            digest: witness.original,
            previous_uri: base.metadata_location.clone(),
            next_uri: next,
        };
        transfer.verification = Some((17, Box::new(witness)));
        transfer.published = Some(4);
        transfer.validate().unwrap();
        let a = Anchor {
            commit: c,
            committed_at: 18,
            baseline: Box::new(base),
            metadata: before,
            signed_roster: roster,
            snapshot: 71,
            data_head: snap.head_sha256,
        };
        a.validate().unwrap();
        let physical = a.physical();
        let projection = a
            .project(&physical, &row_policy, &transfer)
            .unwrap()
            .unwrap();
        assert_eq!(projection.metadata, after);
        assert_eq!(projection.head_revision, 4);
        assert_eq!(projection.members, row_policy.members);
        assert_eq!(projection.columns, row_policy.columns);
        assert_eq!(projection.row_filter, row_policy.row_filter);
        assert_eq!(projection.direct_roles, row_policy.direct_roles);
        assert!(super::super::audit::locator(&a, &transfer, &physical, &after).is_ok());
        let mut later = physical.clone();
        later.head_revision += 1;
        later.metadata_location = "s3://bucket/db/t/metadata/next.metadata.json".into();
        // A real later native metadata version permits an audit; it does not by
        // itself prove the old tag still exists (the SDK must open both versions).
        let next_object = object("db/t/metadata/next.metadata.json", 29);
        assert!(super::super::audit::locator(&a, &transfer, &later, &next_object).is_ok());
        assert!(super::super::audit::locator(&a, &transfer, &later, &after).is_err());
        let mut crossed = next_object.clone();
        crossed.scope_sha256 = [66; 32];
        assert!(super::super::audit::locator(&a, &transfer, &later, &crossed).is_err());
        later.table_uuid = [19; 16];
        assert!(super::super::audit::locator(&a, &transfer, &later, &next_object).is_err());
        let mut other = physical.clone();
        other.table_uuid = [19; 16];
        assert!(a.project(&other, &row_policy, &transfer).unwrap().is_none());
        let mut changed = row_policy.clone();
        changed.members[0].revision = object("db/t/data/replaced.parquet", 25);
        assert!(a.project(&physical, &changed, &transfer).unwrap().is_none());
        let mut forged = transfer.clone();
        forged.acknowledged.as_mut().unwrap().1.version_id = "different-version".into();
        assert!(forged.validate().is_err());
        let mut stale = row_policy.clone();
        stale.snapshot_id += 1;
        assert!(a.project(&physical, &stale, &transfer).unwrap().is_none());
        let mut buf = vec![];
        a.append(&mut buf).unwrap();
        let mut r = Cursor::new(&buf);
        assert_eq!(a, Anchor::read(&mut r).unwrap());
        r.finish().unwrap();
    }
}
