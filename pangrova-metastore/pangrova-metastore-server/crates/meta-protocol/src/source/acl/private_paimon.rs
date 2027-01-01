// SPDX-License-Identifier: Apache-2.0
//! Operator-approved V215 enrollment of one private retained-only original SQL table.
//! This policy is not a catalog grant, read grant, or permission to put any provider object.
use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrivatePaimonEnrollment {
    pub table: TableIdentity,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub principal: String,
    pub authorization_revision: u64,
    pub roles: Vec<String>,
    /// The canonical original foreground request, including SQL and its sorted session properties.
    pub raw_request: [u8; 32],
    pub schema_fingerprint: [u8; 32],
    /// Reserved query UUID and exact raw INSERT request. Neither replaces authenticated admission or a receipt.
    pub writer_id: String,
    /// Optional second original: a different raw INSERT/query, always based on the first publication.
    pub successor: Option<(String, [u8; 32])>,
    pub write_request: [u8; 32],
    /// At most two distinct, separately admitted original CREATE TRAINING DATASET holders.
    pub datasets: Vec<PrivatePaimonDatasetGrant>,
    /// Only the apply of the original signed CREATE may spend the slot.
    pub claimed: Option<([u8; 16], [u8; 32], [u8; 32])>,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivatePaimonDatasetGrant {
    pub key: crate::source::training::Key,
    pub owner: String,
    pub query: String,
    pub raw: [u8;32],
    pub snapshot: u64,
}

impl PrivatePaimonDatasetGrant {
    pub fn canonical_owner(value:&str)->bool {
        value.strip_prefix("training-dataset:").and_then(|s|s.strip_suffix(":generation:0:attempt:dataset-v1"))
            .is_some_and(|hash|hash.len()==64 && hash.bytes().all(|b|b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    }
}

impl PrivatePaimonEnrollment {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.incarnation == "*" || self.principal == "*" || self.roles.is_empty() || self.roles.iter().any(|s| s == "*")
            || !(1..=i64::MAX as u64).contains(&self.catalog_revision)
            || !(1..=i64::MAX as u64).contains(&self.authorization_revision)
            || !canonical_writer(&self.writer_id) || self.write_request == [0; 32] || self.write_request == self.raw_request
            || self.raw_request == [0; 32] || self.schema_fingerprint == [0; 32]
            || self.claimed.is_some_and(|(id, schema, accepted)| id == [0; 16] || schema == [0; 32] || accepted == [0; 32])
        { return Err(CodecError::Inconsistent); }
        self.table.append(out)?;
        string(out, &self.incarnation)?;
        out.extend(self.catalog_revision.to_be_bytes());
        string(out, &self.principal)?;
        out.extend(self.authorization_revision.to_be_bytes());
        texts(out, &self.roles, MAX_ROLE_ROSTER)?;
        out.extend(self.raw_request);
        out.extend(self.schema_fingerprint);
        string(out, &self.writer_id)?;
        out.extend(self.write_request);
        if self.datasets.len()>2 {return Err(CodecError::Inconsistent)}
        let successor = self.successor.as_ref();
        out.push(self.datasets.len() as u8 | if successor.is_some() { 0x80 } else { 0 });
        if let Some((query, raw)) = successor {
            if !canonical_writer(query) || query == &self.writer_id || *raw == [0;32]
                || *raw == self.raw_request || *raw == self.write_request {
                return Err(CodecError::Inconsistent);
            }
            string(out, query)?; out.extend(*raw);
        }
        for (i,d) in self.datasets.iter().enumerate() {
            if self.datasets[..i].iter().any(|p|p.key==d.key || p.owner==d.owner || p.query==d.query || p.raw==d.raw)
                {return Err(CodecError::Inconsistent)}
            if d.key.tenant!=self.table.tenant || d.key.catalog=="*" || d.key.schema=="*" || d.key.dataset=="*"
                || !canonical_writer(&d.query) || d.query==self.writer_id || d.raw==[0;32] || d.raw==self.raw_request
                || successor.is_some_and(|(q,raw)| q==&d.query || *raw==d.raw)
                || d.raw==self.write_request || d.snapshot!=1 || !PrivatePaimonDatasetGrant::canonical_owner(&d.owner) {
                return Err(CodecError::Inconsistent);
            }
            d.key.append(out)?; string(out,&d.owner)?; string(out,&d.query)?; out.extend(d.raw); out.extend(d.snapshot.to_be_bytes());
        }
        out.push(u8::from(self.claimed.is_some()));
        if let Some((id, schema, accepted)) = self.claimed { out.extend(id); out.extend(schema); out.extend(accepted); }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let take = |r: &mut Cursor<'_>| -> Result<[u8; 32], CodecError> {
            r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
        };
        let table = TableIdentity::read(r)?;
        let incarnation = read_string(r)?;
        let catalog_revision = r.u64()?;
        let principal = read_string(r)?;
        let authorization_revision = r.u64()?;
        let roles = read_texts(r, MAX_ROLE_ROSTER)?;
        let raw_request = take(r)?; let schema_fingerprint = take(r)?;
        let writer_id = read_string(r)?; let write_request = take(r)?;
        let header = r.u8()?; let n = header & 0x7f;
        if n > 2 { return Err(CodecError::Inconsistent); }
        let successor = if header & 0x80 != 0 { Some((read_string(r)?, take(r)?)) } else { None };
        let mut datasets = Vec::with_capacity(n as usize);
        for _ in 0..n {
            datasets.push(PrivatePaimonDatasetGrant { key: crate::source::training::Key::read(r)?,
                owner:read_string(r)?, query:read_string(r)?, raw:take(r)?, snapshot:r.u64()? });
        }
        Ok(Self { table, incarnation, catalog_revision, principal, authorization_revision, roles, raw_request,
            schema_fingerprint, writer_id, write_request, successor, datasets,
            claimed: if boolean(r)? {
                Some((r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,take(r)?,take(r)?))
            } else { None } })
    }
}

/// One authorized private descriptor birth; its exact draft binds the provider's preflight target,
/// original content digest, native namespace, config and routing, but is not a provider ACK.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrivatePaimonCatalog {
    pub tenant: String,
    pub catalog: String,
    pub incarnation: String,
    pub operator: String,
    pub auth_revision: u64,
    pub roles: Vec<String>,
    pub draft: [u8; 32],
}
impl PrivatePaimonCatalog {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for name in [&self.tenant, &self.catalog, &self.incarnation, &self.operator] {
            object_text(name)?;
            string(p, name)?;
        }
        if self.draft == [0;32] || !(1..=i64::MAX as u64).contains(&self.auth_revision)
            || self.roles.is_empty() || self.roles.iter().any(|v| v == "*") { return Err(CodecError::Inconsistent); }
        p.extend(self.auth_revision.to_be_bytes());
        texts(p, &self.roles, MAX_ROLE_ROSTER)?;
        p.extend(self.draft);
        Ok(())
    }
    pub(super) fn read(r:&mut Cursor<'_>) -> Result<Self,CodecError> {
        Ok(Self{tenant:read_string(r)?,catalog:read_string(r)?,incarnation:read_string(r)?,operator:read_string(r)?,
            auth_revision:r.u64()?, roles:read_texts(r,MAX_ROLE_ROSTER)?,
            draft:r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?})
    }
}

fn canonical_writer(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 36 && bytes[14] == b'4' && matches!(bytes[19], b'8'|b'9'|b'a'|b'b')
        && bytes.iter().enumerate().all(|(i,b)| if matches!(i,8|13|18|23) { *b == b'-' }
            else { b.is_ascii_digit() || (b'a'..=b'f').contains(b) })
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_dataset_originals_are_bounded_distinct_and_round_trip() {
        let dataset=|n:u8|PrivatePaimonDatasetGrant {
            key:crate::source::training::Key { tenant:"tenant".into(),catalog:"lake".into(),schema:"ml".into(),dataset:"docs".into(),version:n.into() },
            owner:format!("training-dataset:{}:generation:0:attempt:dataset-v1",format!("{n:x}").repeat(64)),
            query:format!("a0000000-0000-4000-8000-00000000000{n}"),raw:[n;32],snapshot:1,
        };
        let base=PrivatePaimonEnrollment{table:TableIdentity{tenant:"tenant".into(),catalog:"private".into(),schema:"db".into(),table:"docs".into()},
            incarnation:"inc1".into(),catalog_revision:1,principal:"actor".into(),authorization_revision:4,roles:vec!["writer".into()],
            raw_request:[7;32],schema_fingerprint:[8;32],writer_id:"a0000000-0000-4000-8000-000000000009".into(),write_request:[9;32],
            successor:None,datasets:vec![dataset(1),dataset(2)],claimed:None};
        let mut encoded=Vec::new();
        base.append(&mut encoded).unwrap();
        let mut cursor=Cursor::new(&encoded);
        assert_eq!(PrivatePaimonEnrollment::read(&mut cursor).unwrap(),base);
        cursor.finish().unwrap();
        let mut with_second=base.clone();
        with_second.successor=Some(("a0000000-0000-4000-8000-000000000006".into(),[6;32]));
        let mut two=Vec::new();with_second.append(&mut two).unwrap();
        let mut reader=Cursor::new(&two);assert_eq!(PrivatePaimonEnrollment::read(&mut reader).unwrap(),with_second);reader.finish().unwrap();
        for pair in [(base.writer_id.clone(),[6;32]),(dataset(1).query,[6;32]),
                     ("a0000000-0000-4000-8000-000000000006".into(),base.write_request),
                     ("a0000000-0000-4000-8000-000000000006".into(),dataset(1).raw)] {
            with_second.successor=Some(pair);assert!(with_second.append(&mut Vec::new()).is_err());
        }
        let rejects=|grants:Vec<PrivatePaimonDatasetGrant>|{
            let mut change=base.clone();change.datasets=grants;assert!(change.append(&mut Vec::new()).is_err());
        };
        rejects(vec![dataset(1),dataset(1)]);
        rejects(vec![dataset(1),dataset(2),dataset(3)]);
        let mut wrong=dataset(2);wrong.query=dataset(1).query; rejects(vec![dataset(1),wrong]);
        let mut wrong=dataset(2);wrong.owner=dataset(1).owner; rejects(vec![dataset(1),wrong]);
        let mut wrong=dataset(2);wrong.raw=dataset(1).raw; rejects(vec![dataset(1),wrong]);
        let mut wrong=dataset(2);wrong.snapshot=2;rejects(vec![dataset(1),wrong]);
    }
}
