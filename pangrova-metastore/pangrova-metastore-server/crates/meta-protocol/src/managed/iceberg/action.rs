//! Typed operations share catalog name and revision checks with stored records.
use super::{
    catalog::{append_name, read_name, revision},
    namespace::{append_properties, append_removals, read_properties, read_removals},
    table::{append_location, checked_format, read_location, require_advance, uuid_bytes},
    IcebergDdlPermit, IcebergWritePermit,
};
use crate::storage::{CodecError, Cursor};

/// Raw user-visible catalog action. The server validates target state and
/// authorization; this value alone is never an authority grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedIcebergCatalogAction {
    IndexReference{namespace:String,table:String,proof:Box<crate::source::indexing::reference::pointer::Commit>},
    CreateNamespace {
        permit: Option<Box<IcebergDdlPermit>>,
        namespace: String,
        properties: Vec<(String, String)>,
    },
    AlterNamespace {
        namespace: String,
        expected_revision: u64,
        updates: Vec<(String, String)>,
        removals: Vec<String>,
    },
    DropNamespace {
        namespace: String,
        expected_revision: u64,
    },
    CreateTable {
        namespace: String,
        table: String,
        table_uuid: [u8; 16],
        location: String,
        metadata_location: String,
        format_version: u8,
        permit: Option<Box<IcebergDdlPermit>>,
    },
    CommitTable {
        namespace: String,
        table: String,
        table_uuid: [u8; 16],
        expected_head_revision: u64,
        expected_metadata_location: String,
        format_version: u8,
        next_metadata_location: String,
        permit: Option<Box<IcebergWritePermit>>,
    },
    RenameTable {
        permit: Option<Box<IcebergDdlPermit>>,
        namespace: String,
        table: String,
        table_uuid: [u8; 16],
        expected_head_revision: u64,
        expected_metadata_location: String,
        new_namespace: String,
        new_table: String,
    },
    ColumnTag {
        namespace: String,
        table: String,
        table_uuid: [u8; 16],
        expected_head_revision: u64,
        expected_metadata_location: String,
        change: super::ColumnTagChange,
    },
    DropTable {
        permit: Option<Box<IcebergDdlPermit>>,
        namespace: String,
        table: String,
        table_uuid: [u8; 16],
        expected_head_revision: u64,
        expected_metadata_location: String,
    },
}

impl ManagedIcebergCatalogAction {
    pub fn tag(&self) -> u8 {
        match self {
            Self::CreateNamespace { .. } => 1,
            Self::AlterNamespace { .. } => 2,
            Self::DropNamespace { .. } => 3,
            Self::CreateTable { .. } => 4,
            Self::CommitTable { .. } | Self::IndexReference{..} => 5,
            Self::RenameTable { .. } => 6,
            Self::DropTable { .. } => 7,
            Self::ColumnTag { .. } => 9,
        }
    }

    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        // Keep the original receipt kind and use a distinct request tag for guarded writes.
        out.push(match self {
            Self::IndexReference{..}=>19,
            Self::CommitTable {
                permit: Some(permit),
                ..
            } if permit.stream.is_some() => 11,
            Self::CommitTable {
                permit: Some(permit),
                ..
            } if permit.generated.is_some() => 13,
            Self::CommitTable {
                permit: Some(permit), ..
            } if permit.native_preparation_sha256.is_some() => 18,
            Self::CommitTable {
                permit: Some(_), ..
            } => 8,
            Self::CreateTable {
                permit: Some(p), ..
            } if p.generated.is_some() => 12,
            Self::CreateTable {
                permit: Some(p), ..
            } if p.ordinary.is_some() => 17,
            Self::CreateTable {
                permit: Some(_), ..
            } => 10,
            Self::RenameTable {
                permit: Some(_), ..
            } => 14,
            Self::DropTable {
                permit: Some(_), ..
            } => 15,
            Self::CreateNamespace {
                permit: Some(_), ..
            } => 16,
            _ => self.tag(),
        });
        match self {
            Self::IndexReference{namespace,table,proof}=>{
                append_name(out,namespace)?;append_name(out,table)?;proof.append(out)?;
            }
            Self::CreateNamespace {
                permit,
                namespace,
                properties: entries,
            } => {
                append_name(out, namespace)?;
                append_properties(out, entries)?;
                if let Some(evidence) = permit {
                    if evidence.generated.is_some() || evidence.ordinary.is_some() {
                        return Err(CodecError::Inconsistent);
                    }
                    evidence.append(out)?;
                }
            }
            Self::AlterNamespace {
                namespace,
                expected_revision,
                updates,
                removals,
            } => {
                append_name(out, namespace)?;
                out.extend(revision(*expected_revision)?.to_be_bytes());
                append_properties(out, updates)?;
                append_removals(out, removals)?;
            }
            Self::DropNamespace {
                namespace,
                expected_revision,
            } => {
                append_name(out, namespace)?;
                out.extend(revision(*expected_revision)?.to_be_bytes());
            }
            Self::CreateTable {
                namespace,
                table,
                table_uuid,
                location: root,
                metadata_location,
                format_version,
                permit,
            } => {
                append_name(out, namespace)?;
                append_name(out, table)?;
                out.extend(uuid_bytes(*table_uuid)?);
                super::identity::root_hash(root)?;
                append_location(out, root)?;
                append_location(out, metadata_location)?;
                if let Some(ordinary) = permit.as_ref().and_then(|p| p.ordinary.as_ref()) {
                    ordinary.require_location(root, metadata_location, *format_version)?;
                }
                if let Some(generated) = permit.as_ref().and_then(|p| p.generated.as_ref()) {
                    generated.require_location(root, metadata_location, *format_version)?;
                    if generated.snapshot.is_some() {
                        return Err(CodecError::Inconsistent);
                    }
                }
                out.push(checked_format(*format_version)?);
                if let Some(evidence) = permit {
                    evidence.append(out)?;
                }
            }
            Self::CommitTable {
                namespace,
                table,
                table_uuid,
                expected_head_revision,
                expected_metadata_location,
                format_version,
                next_metadata_location,
                permit,
            } => {
                append_name(out, namespace)?;
                append_name(out, table)?;
                out.extend(uuid_bytes(*table_uuid)?);
                out.extend(revision(*expected_head_revision)?.to_be_bytes());
                append_location(out, expected_metadata_location)?;
                out.push(checked_format(*format_version)?);
                append_location(out, next_metadata_location)?;
                require_advance(expected_metadata_location, next_metadata_location)?;
                if let Some(evidence) = permit {
                    evidence.append(out)?;
                }
            }
            Self::RenameTable {
                permit,
                namespace,
                table,
                table_uuid,
                expected_head_revision,
                expected_metadata_location,
                new_namespace,
                new_table,
            } => {
                append_name(out, namespace)?;
                append_name(out, table)?;
                out.extend(uuid_bytes(*table_uuid)?);
                out.extend(revision(*expected_head_revision)?.to_be_bytes());
                append_location(out, expected_metadata_location)?;
                append_name(out, new_namespace)?;
                append_name(out, new_table)?;
                if new_namespace == namespace && new_table == table {
                    return Err(CodecError::Inconsistent);
                }
                if let Some(evidence) = permit {
                    if evidence.generated.is_some() || evidence.ordinary.is_some() {
                        return Err(CodecError::Inconsistent);
                    }
                    evidence.append(out)?;
                }
            }
            Self::ColumnTag {
                namespace,
                table,
                table_uuid,
                expected_head_revision,
                expected_metadata_location,
                change,
            } => {
                append_name(out, namespace)?;
                append_name(out, table)?;
                out.extend(uuid_bytes(*table_uuid)?);
                out.extend(revision(*expected_head_revision)?.to_be_bytes());
                append_location(out, expected_metadata_location)?;
                change.append(out)?;
            }
            Self::DropTable {
                permit,
                namespace,
                table,
                table_uuid,
                expected_head_revision,
                expected_metadata_location,
            } => {
                append_name(out, namespace)?;
                append_name(out, table)?;
                out.extend(uuid_bytes(*table_uuid)?);
                out.extend(revision(*expected_head_revision)?.to_be_bytes());
                append_location(out, expected_metadata_location)?;
                if let Some(evidence) = permit {
                    if evidence.generated.is_some() || evidence.ordinary.is_some() {
                        return Err(CodecError::Inconsistent);
                    }
                    evidence.append(out)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = match r.u8()? {
            19=>Self::IndexReference{namespace:read_name(r)?,table:read_name(r)?,
                proof:Box::new(crate::source::indexing::reference::pointer::Commit::read(r)?)},
            tag @ (1 | 16) => Self::CreateNamespace {
                namespace: read_name(r)?,
                properties: read_properties(r)?,
                permit: if tag == 16 {
                    Some(Box::new(IcebergDdlPermit::read(r, false, false)?))
                } else {
                    None
                },
            },
            2 => {
                let namespace = read_name(r)?;
                let expected_revision = r.u64()?;
                let updates = read_properties(r)?;
                let removals = read_removals(r)?;
                Self::AlterNamespace {
                    namespace,
                    expected_revision,
                    updates,
                    removals,
                }
            }
            3 => Self::DropNamespace {
                namespace: read_name(r)?,
                expected_revision: r.u64()?,
            },
            tag @ (4 | 10 | 12 | 17) => {
                let namespace = read_name(r)?;
                let table = read_name(r)?;
                let table_uuid: [u8; 16] =
                    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
                let root = read_location(r)?;
                let metadata_location = read_location(r)?;
                let format_version = r.u8()?;
                Self::CreateTable {
                    namespace,
                    table,
                    table_uuid,
                    location: root,
                    metadata_location,
                    format_version,
                    permit: if tag != 4 {
                        Some(Box::new(IcebergDdlPermit::read(r, tag == 12, tag == 17)?))
                    } else {
                        None
                    },
                }
            }
            tag @ (5 | 8 | 11 | 13 | 18) => {
                let namespace = read_name(r)?;
                let table = read_name(r)?;
                let table_uuid: [u8; 16] =
                    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
                let expected_head_revision = r.u64()?;
                let expected_metadata_location = read_location(r)?;
                let format_version = r.u8()?;
                let next_metadata_location = read_location(r)?;
                Self::CommitTable {
                    namespace,
                    table,
                    table_uuid,
                    expected_head_revision,
                    expected_metadata_location,
                    format_version,
                    next_metadata_location,
                    permit: if tag != 5 {
                        Some(Box::new(IcebergWritePermit::read(r, tag)?))
                    } else {
                        None
                    },
                }
            }
            tag @ (6 | 14) => Self::RenameTable {
                namespace: read_name(r)?,
                table: read_name(r)?,
                table_uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                expected_head_revision: r.u64()?,
                expected_metadata_location: read_location(r)?,
                new_namespace: read_name(r)?,
                new_table: read_name(r)?,
                permit: if tag == 14 {
                    Some(Box::new(IcebergDdlPermit::read(r, false, false)?))
                } else {
                    None
                },
            },
            9 => Self::ColumnTag {
                namespace: read_name(r)?,
                table: read_name(r)?,
                table_uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                expected_head_revision: r.u64()?,
                expected_metadata_location: read_location(r)?,
                change: super::ColumnTagChange::read(r)?,
            },
            tag @ (7 | 15) => Self::DropTable {
                namespace: read_name(r)?,
                table: read_name(r)?,
                table_uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
                expected_head_revision: r.u64()?,
                expected_metadata_location: read_location(r)?,
                permit: if tag == 15 {
                    Some(Box::new(IcebergDdlPermit::read(r, false, false)?))
                } else {
                    None
                },
            },
            _ => return Err(CodecError::Kind),
        };
        // Round-trip canonicalizes sorted property/removal sets and checks bounds.
        action.append(&mut Vec::new())?;
        Ok(action)
    }
}
