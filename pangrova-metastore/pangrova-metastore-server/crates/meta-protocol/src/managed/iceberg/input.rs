// SPDX-License-Identifier: Apache-2.0
//! Bounded immutable source selection. This observation conveys no Worker grant.
use super::{require_name, revision, uuid_bytes, CodecError};
use crate::{
    command::{opaque, InstantValue},
    managed::format::MAX_NATIVE_METADATA_BYTES,
    source::{acl::IcebergReadPolicy, publication::DdlExecutionOwner},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergInputRequest {
    pub tenant: String,
    pub principal: String,
    pub authorization_revision: u64,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub schema: String,
    pub table: String,
    pub table_uuid: Option<[u8; 16]>,
    pub snapshot: Option<IcebergSnapshot>,
    pub purpose: IcebergReadPurpose,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IcebergReadPurpose {
    Select,
    Write,
    DatasetSnapshot(Box<crate::source::training::ordinary::Read>),
    /// An original foreground materialization may select exact no-snapshot schema.
    /// This does not authorize any positive scan or native membership.
    EmptyDeclaration {
        owner: DdlExecutionOwner,
        acceptance_sha256: [u8;32],
    },
    MaterializationReader {
        intent: Box<crate::source::materialization::ReaderIntent>,
        pin_revision: u64,
        columns: Vec<crate::source::acl::ReadColumn>,
    },
    Quality {
        parent: DdlExecutionOwner,
        acceptance_sha256: [u8; 32],
        child_execution_id: String,
        child_token: i64,
        rule_id: u64,
        rule_revision: u64,
        write_commit_fingerprint: Option<[u8; 32]>,
    },
}

impl IcebergInputRequest {
    pub fn validate(&self) -> Result<(), CodecError> {
        for name in [
            &self.tenant,
            &self.catalog,
            &self.catalog_incarnation,
            &self.schema,
            &self.table,
        ] {
            require_name(name)?;
        }
        // A principal must fit both an ACL key (UTF-8) and a SQL owner (UTF-16).
        super::catalog::printable(&self.principal, 1024)?;
        if self.principal == "*" || self.principal.encode_utf16().count() > 512 {
            return Err(CodecError::Bounds);
        }
        if let IcebergReadPurpose::MaterializationReader { intent, pin_revision, columns } = &self.purpose {
            intent.append(&mut Vec::new())?;
            revision(*pin_revision)?;
            let suffix = self.table.strip_prefix(crate::source::materialization::CANDIDATE_PREFIX)
                .ok_or(CodecError::Inconsistent)?;
            if self.schema != crate::source::materialization::CANDIDATE_SCHEMA
                || suffix.len() != 32 || !suffix.bytes().all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
                || self.tenant != intent.subject.tenant || self.principal != intent.subject.principal
                || self.authorization_revision != intent.authorization_revision
                || self.catalog != intent.logical.catalog
                || *pin_revision <= intent.publication_revision || self.table_uuid.is_none()
                || self.snapshot.is_none() || columns.is_empty() || columns.len() > 1024
            {
                return Err(CodecError::Inconsistent);
            }
            let mut prior = 0;
            let mut names = std::collections::BTreeSet::new();
            for column in columns {
                if column.field_id <= prior || column.field_id > i32::MAX as u32 || !column.readable
                    || column.mask.is_some() || column.name.is_empty() || column.name.len() > 256
                    || column.name.contains('\0') || !names.insert(&column.name)
                {
                    return Err(CodecError::Inconsistent);
                }
                prior = column.field_id;
            }
        } else if self.schema.eq_ignore_ascii_case(super::VisibleNames::RESERVED)
            || super::VisibleNames::reserved_table(&self.table)
        {
            return Err(CodecError::Inconsistent);
        }
        if let IcebergReadPurpose::DatasetSnapshot(r) = &self.purpose {
            r.validate()?;
            if r.dataset.tenant!=self.tenant || self.table_uuid.is_none() || self.snapshot.is_none() {
                return Err(CodecError::Inconsistent);
            }
        }
        revision(self.authorization_revision)?;
        revision(self.catalog_revision)?;
        if let Some(uuid) = self.table_uuid {
            uuid_bytes(uuid)?;
        }
        if let Some(expected) = &self.snapshot {
            revision(expected.head_revision)?;
            if expected.snapshot_id != 0 || !matches!(self.purpose, IcebergReadPurpose::Write
                | IcebergReadPurpose::EmptyDeclaration { .. }) {
                revision(expected.snapshot_id)?;
            }
            if expected.head_sha256 == [0; 32] {
                return Err(CodecError::Inconsistent);
            }
        }
        if let IcebergReadPurpose::EmptyDeclaration { owner, acceptance_sha256 } = &self.purpose {
            owner.require_query(owner.execution_id.as_bytes())?;
            if *acceptance_sha256 == [0;32] || self.snapshot.as_ref().is_some_and(|s|
                s.snapshot_id != 0 || s.head_revision != 1)
                || self.snapshot.is_some() && self.table_uuid.is_none() {
                return Err(CodecError::Inconsistent);
            }
        }
        if let IcebergReadPurpose::Quality {
            parent,
            acceptance_sha256,
            child_execution_id,
            child_token,
            rule_id,
            rule_revision,
            write_commit_fingerprint,
        } = &self.purpose
        {
            revision(*rule_revision)?;
            revision(*rule_id)?;
            parent.require_query(parent.execution_id.as_bytes())?;
            opaque(child_execution_id.as_bytes())?;
            if self.table_uuid.is_none()
                || self.snapshot.is_none()
                || *acceptance_sha256 == [0; 32]
                || rule_id > rule_revision
                || *write_commit_fingerprint == Some([0; 32])
                || *child_token <= parent.fence
                || *child_execution_id == parent.execution_id
                || crate::state::execution_owner_scope(child_execution_id)?
                    != crate::root::directory::EXECUTION_OWNER_SCOPE
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergInput {
    pub table: super::ManagedIcebergTable,
    pub snapshot: IcebergSnapshot,
    pub provenance: IcebergInputProvenance,
    pub policy: IcebergReadPolicy,
    pub valid_through: InstantValue,
}

/// An explicitly signed metadata object conveys no native file membership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IcebergInputProvenance {
    OrdinaryPositiveWrite { policy:[u8;32], membership:[u8;32], fingerprint:[u8;32], sequence:u64, canonical:Vec<u8> },
    SignedMetadata,
    GeneratedWrite([u8; 32]),
    OrdinaryFirstWrite([u8;32]),
    /// Independently selected original empty declaration; zero is absent on the wire.
    EmptyDeclaration([u8;32]),
    NativeMembership([u8; 32]),
    /// The authenticated original root may only be delivered on an exact permitted pin.
    NativeMembershipEvidence { digest:[u8;32], canonical:Vec<u8>, namespace:Box<crate::managed::format::NativeProofNamespace> },

}

impl IcebergInputProvenance {
    pub fn selected_native(head:&crate::managed::format::IcebergHead, private_exact:bool)->Result<Self,CodecError>{
        let a=head.accepted.as_ref().ok_or(CodecError::Inconsistent)?;
        let f=crate::managed::format::ManagedFormat::Iceberg;
        let digest=a.membership.commitment(&head.identity,f,a.fingerprint)?;
        if !private_exact {return Ok(Self::NativeMembership(digest))}
        Ok(Self::NativeMembershipEvidence{digest,namespace:Box::new(a.membership.proof_namespace.clone()),canonical:a.membership.observation(&head.identity,f,a.fingerprint)?})
    }
}
impl IcebergInput {
    pub fn metadata_reference(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = Vec::new();
        self.policy
            .metadata
            .append(&mut bytes, MAX_NATIVE_METADATA_BYTES)?;
        Ok(bytes)
    }
}

/// The commitment pins the table and object version. Its domain separates
/// the signed metadata decision from a verified native membership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergSnapshot {
    pub head_revision: u64,
    pub snapshot_id: u64,
    pub head_sha256: [u8; 32],
}

impl IcebergSnapshot {
    /// A separately signed write-only anchor. There is no native snapshot until the first actual append.
    pub fn ordinary_first_write(table:&super::ManagedIcebergTable,policy:[u8;32])->Result<Self,CodecError>{
        use sha2::{Digest,Sha256};
        if table.ordinary.is_none() || table.generated.is_some() || table.format_version!=2 || table.head_revision!=1
            || table.previous_metadata_location.is_some() || policy==[0;32]{return Err(CodecError::Inconsistent);}
        let mut bytes=b"PANGROVA-ORDINARY-ICEBERG-EMPTY-WRITE-PARENT-V17\0".to_vec();
        table.append(&mut bytes)?;bytes.extend(policy);
        Ok(Self{head_revision:table.head_revision,snapshot_id:0,head_sha256:Sha256::digest(bytes).into()})
    }

    pub fn empty_declaration(table:&super::ManagedIcebergTable,proof:[u8;32])->Result<Self,CodecError> {
        use sha2::{Digest,Sha256};
        if table.ordinary.is_none() || table.generated.is_some() || table.format_version!=2
            || table.head_revision!=1 || table.previous_metadata_location.is_some() || proof==[0;32] {
            return Err(CodecError::Inconsistent);
        }
        let mut bytes=b"PANGROVA-ORDINARY-ICEBERG-EMPTY-DECLARATION-V17\0".to_vec();
        table.append(&mut bytes)?;
        bytes.extend(proof);
        Ok(Self{head_revision:1,snapshot_id:0,head_sha256:Sha256::digest(bytes).into()})
    }

    /// Preserve absence of a native snapshot for generated CREATE. Zero is internal
    /// only, and is omitted on the wire. It never satisfies a read selection.
    pub fn generated_write(
        table: &super::ManagedIcebergTable,
        policy: [u8; 32],
    ) -> Result<Self, CodecError> {
        use sha2::{Digest, Sha256};
        let head = table.generated.as_ref().ok_or(CodecError::Inconsistent)?;
        let mut bytes = b"PANGROVA-GENERATED-WRITE-PARENT-V1\0".to_vec();
        table.append(&mut bytes)?;
        bytes.extend(policy);
        Ok(Self {
            head_revision: table.head_revision,
            snapshot_id: head.snapshot.map_or(0, |(id, _)| id),
            head_sha256: Sha256::digest(bytes).into(),
        })
    }

    pub fn signed_metadata(
        table: &super::ManagedIcebergTable,
        policy: &IcebergReadPolicy,
    ) -> Result<Self, CodecError> {
        use sha2::{Digest, Sha256};
        if table.table_identity() != policy.table
            || table.catalog_incarnation != policy.catalog_incarnation
            || table.table_uuid != policy.table_uuid
            || table.metadata_location != policy.metadata_location
            || table.head_revision != policy.head_revision
        {
            return Err(CodecError::Inconsistent);
        }
        let mut buf = b"PANGROVA-SIGNED-ICEBERG-INPUT-V1\0".to_vec();
        table.append(&mut buf)?;
        buf.extend(revision(policy.snapshot_id)?.to_be_bytes());
        policy
            .metadata
            .append(&mut buf, MAX_NATIVE_METADATA_BYTES)?;
        if !policy.members.is_empty() {
            buf.extend(policy.roster_sha256()?);
        }
        Ok(Self {
            head_revision: table.head_revision,
            snapshot_id: policy.snapshot_id,
            head_sha256: Sha256::digest(buf).into(),
        })
    }

    pub fn require_head(
        &self,
        table: &crate::managed::iceberg::ManagedIcebergTable,
        head: &crate::managed::format::IcebergHead,
    ) -> Result<(), CodecError> {
        revision(self.head_revision)?;
        revision(self.snapshot_id)?;
        let identity = &head.identity;
        let current = identity.object_uri(&head.metadata, MAX_NATIVE_METADATA_BYTES)?;
        let previous = head
            .previous_metadata
            .as_ref()
            .map(|r| identity.object_uri(r, MAX_NATIVE_METADATA_BYTES))
            .transpose()?;
        if identity.table.tenant != table.tenant
            || identity.table.catalog != table.catalog
            || identity.deployment_incarnation != table.catalog_incarnation
            || identity.deployment_revision != table.catalog_revision
            || identity.table.schema != table.namespace
            || identity.table.table != table.table
            || identity.table_uuid != table.table_uuid
            || identity.table_root != table.location
            || table.head_revision != self.head_revision
            || head.head_revision != self.head_revision
            || current != table.metadata_location
            || previous != table.previous_metadata_location
            || head
                .accepted
                .as_ref()
                .is_none_or(|a| a.snapshot_id != self.snapshot_id)
            || head.commitment()? != self.head_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
