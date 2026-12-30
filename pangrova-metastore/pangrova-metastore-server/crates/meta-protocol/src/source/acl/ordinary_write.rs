// SPDX-License-Identifier: Apache-2.0
//! An operator-signed first-append grant, not a row-read grant. A single UUID
//! consumes the name even if its native schema is different. It never signs a
//! positive snapshot, a generated declaration, a filtered row, or an SDK file.
use super::{
    boolean, read_string, read_texts, string,
    table_read::{append_columns, read_columns},
    texts, CodecError, Cursor, ReadColumn, TableIdentity, MAX_ROLE_ROSTER,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryFirstWritePolicy {
    pub table: TableIdentity,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub principal: String,
    pub authorization_revision: u64,
    pub direct_roles: Vec<String>,
    pub columns: Vec<ReadColumn>,
    pub claimed: Option<[u8; 16]>,
}
impl OrdinaryFirstWritePolicy {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.catalog_incarnation == "*"
            || self.principal == "*"
            || !(1..=i64::MAX as u64).contains(&self.catalog_revision)
            || !(1..=i64::MAX as u64).contains(&self.authorization_revision)
            || self.direct_roles.is_empty()
            || self.direct_roles.iter().any(|r| r == "*")
            || self.claimed == Some([0; 16])
            || self.columns.iter().any(|c| !c.readable || c.mask.is_some())
        {
            return Err(CodecError::Inconsistent);
        }
        self.table.append(out)?;
        string(out, &self.catalog_incarnation)?;
        out.extend(self.catalog_revision.to_be_bytes());
        string(out, &self.principal)?;
        out.extend(self.authorization_revision.to_be_bytes());
        texts(out, &self.direct_roles, MAX_ROLE_ROSTER)?;
        append_columns(out, &self.columns)?;
        out.push(u8::from(self.claimed.is_some()));
        if let Some(id) = self.claimed {
            out.extend(id);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            table: TableIdentity::read(r)?,
            catalog_incarnation: read_string(r)?,
            catalog_revision: r.u64()?,
            principal: read_string(r)?,
            authorization_revision: r.u64()?,
            direct_roles: read_texts(r, MAX_ROLE_ROSTER)?,
            columns: read_columns(r)?,
            claimed: if boolean(r)? {
                Some(r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?)
            } else {
                None
            },
        })
    }
    /// Compare the entire native roster, not just the requested INSERT columns.
    pub fn covers(&self, fields: &std::collections::BTreeMap<u32, String>) -> bool {
        self.columns.len() == fields.len()
            && self.columns.iter().zip(fields).all(|(c, (id, name))| {
                c.field_id == *id && c.name == *name && c.readable && c.mask.is_none()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::acl::{AclCell, AclIdentity};
    use sha2::{Digest, Sha256};
    #[test]
    fn ordinary_first_write_operator_record_matches_java_and_binds_all_native_ids() {
        let mut p = OrdinaryFirstWritePolicy {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: "events".into(),
            },
            catalog_incarnation: "d1".into(),
            catalog_revision: 1,
            principal: "reader".into(),
            authorization_revision: 3,
            direct_roles: vec!["auditor".into()],
            columns: vec![ReadColumn {
                field_id: 1,
                name: "id".into(),
                readable: true,
                mask: None,
            }],
            claimed: None,
        };
        let cell = AclCell::OrdinaryFirstWrite(Box::new(p.clone()));
        let raw = cell.encode(1).unwrap();
        assert_eq!(
            meta_common::hex::encode_lower(&Sha256::digest(&raw)),
            "80ec3cc95f11bd0f148ffc9ca26f1da6550c0fd240b9d5081f16efb6bb220966"
        );
        assert_eq!(AclCell::decode(&raw).unwrap(), (1, cell.clone()));
        assert_ne!(
            cell.identity().key(1).unwrap(),
            AclIdentity::GeneratedWrite(p.table.clone(), p.catalog_incarnation.clone())
                .key(1)
                .unwrap()
        );
        assert!(p.covers(&[(1, "id".to_owned())].into()));
        assert!(!p.covers(&[(1, "id".to_owned()), (2, "payload".to_owned())].into()));
        assert!(!p.covers(&[(2, "id".to_owned())].into()));
        p.columns[0].mask = Some("hide(id)".into());
        assert!(AclCell::OrdinaryFirstWrite(Box::new(p)).encode(1).is_err());
    }
}
