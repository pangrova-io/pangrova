// SPDX-License-Identifier: Apache-2.0
//! Canonical original current DELETE purpose. A public append, standalone historical reader or
//! generic FINISHED window can never provide a mutation precondition.
use super::*;
use crate::{
    managed::iceberg::ManagedPaimonSchemaRead,
    object::ImmutableObjectRef,
    task::window::{TaskWindowDispatch, TaskWindowRoot},
};

pub const WINDOW: &[u8] = b"paimon-current-mutation/v1/";
pub const MERGE_WINDOW: &[u8] = b"paimon-ordered-merge/v1/";
pub fn valid_merge(mask:u8)->bool {matches!(mask,1|2|3|4|5)}
pub fn required_privileges(mask:Option<u8>)->impl Iterator<Item=&'static str>{
    let actions=mask.unwrap_or(4);
    [("SELECT",true),("ALTER",true),("INSERT",actions&1!=0),("UPDATE",actions&2!=0),("DELETE",actions&4!=0)]
        .into_iter().filter_map(|(name,needed)|needed.then_some(name))
}
pub const MAX_REPORT: usize = 6144;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Binding {
    pub target: Hash,
    pub source: Hash,
    pub seed: Hash,
    pub groups: u8,
    pub merge_actions:Option<u8>,
    pub oss:bool,
}

impl Binding {
    pub fn parse(id: &[u8]) -> Result<Option<Self>, CodecError> {
        let (bytes,merge_actions)=if let Some(b)=id.strip_prefix(WINDOW) {(b,None)}
            else if let Some(b)=id.strip_prefix(MERGE_WINDOW) {
                let mask=*b.get(96).ok_or(CodecError::Bounds)?;
                if !valid_merge(mask){return Err(CodecError::Inconsistent);}
                (b,Some(mask))
            } else {return Ok(None);};
        let encoded=*bytes.last().ok_or(CodecError::Bounds)?;let groups=encoded & 0x7f;
        if bytes.len()!=97+usize::from(merge_actions.is_some()) || !(1..=16).contains(&groups) {
            return Err(CodecError::Bounds);
        }
        let target: Hash = bytes[..32].try_into().map_err(|_| CodecError::Bounds)?;
        let source: Hash = bytes[32..64].try_into().map_err(|_| CodecError::Bounds)?;
        let seed: Hash = bytes[64..96].try_into().map_err(|_| CodecError::Bounds)?;
        require_hash(&seed)?;
        require_hash(&target)?;
        require_hash(&source)?;
        Ok(Some(Self {
            target,
            source,
            seed,
            groups,oss:encoded&0x80!=0,
            merge_actions,
        }))
    }

    pub fn suffix(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(97);
        out.extend(self.target);
        out.extend(self.source);
        out.extend(self.seed);
        if let Some(mask)=self.merge_actions{out.push(mask);}
        out.push(self.groups | if self.oss{0x80}else{0});
        out
    }

    pub fn window(&self)->&'static [u8]{if self.merge_actions.is_some(){MERGE_WINDOW}else{WINDOW}}

    pub fn signed(
        writer: &PaimonAppendTarget,
        reader: &PaimonReadTarget,
        tenant: &str,
        principal: &str,
        acceptance: Hash,
    ) -> Result<Self, CodecError> {
        if writer.merge_actions.is_some_and(|m|!valid_merge(m)){return Err(CodecError::Inconsistent);}
        let groups = reader
            .logical_groups
            .as_ref()
            .ok_or(CodecError::Inconsistent)?
            .len();
        let target = target(
            [
                tenant,
                principal,
                &writer.catalog,
                &writer.incarnation,
                &writer.schema,
                &writer.table,
            ],
            writer.authorization_revision,
            writer.catalog_revision,
            writer.uuid,
            writer.schema_id,
            writer.reference_revision,
            writer.declaration_sha256,
            writer.schema_sha256,
            reader.head_revision,
            reader.snapshot,
            reader.request_sha256,
            acceptance,writer.merge_actions,writer.mutation_oss,
        )?;
        let source = source(
            &format!("{}.{}.{}", writer.catalog, writer.schema, writer.table),
            &reader.snapshot.to_string(),writer.merge_actions.is_some(),writer.mutation_oss,
        )?;
        if !(1..=16).contains(&groups) {
            return Err(CodecError::Bounds);
        }
        Ok(Self {
            target,
            source,
            seed: writer.schema_sha256,
            groups: groups as u8,
            merge_actions:writer.merge_actions,oss:writer.mutation_oss,
        })
    }

    pub fn matches_parent(
        &self,
        row: &ManagedPaimonSchemaRead,
        tenant: &str,
        principal: &str,
        acceptance: Hash,
    ) -> Result<bool, CodecError> {
        let Some(head) = &row.publication else {
            return Ok(false);
        };
        let d = &row.declaration;
        let t = &d.table;
        Ok(self.seed == row.schema_sha256
            && self.target
                == target(
                    [
                        tenant,
                        principal,
                        &t.catalog,
                        &d.incarnation,
                        &t.schema,
                        &t.table,
                    ],
                    row.authorization_revision,
                    d.catalog_revision,
                    d.uuid,
                    row.schema_id,
                    row.current_reference(),
                    row.declaration_sha256,
                    row.schema_sha256,
                    head.applied,
                    head.snapshot,
                    head.request_sha256,
                    acceptance,self.merge_actions,self.oss,
                )?
            && self.source
                == source(
                    &format!("{}.{}.{}", t.catalog, t.schema, t.table),
                    &head.snapshot.to_string(),self.merge_actions.is_some(),self.oss,
                )?)
    }

    pub fn report(&self, raw: &[u8], object: &ImmutableObjectRef) -> Result<Hash, CodecError> {
        Ok(self.proof(raw, object)?.2)
    }

    fn proof<'a>(
        &self,
        raw: &'a [u8],
        object: &ImmutableObjectRef,
    ) -> Result<(&'a [u8], Hash, Hash), CodecError> {
        use prost::Message;
        if raw.len() > MAX_REPORT {
            return Err(CodecError::Bounds);
        }
        let mut input = raw;
        let report = frame16(&mut input)?;
        let receipt = frame16(&mut input)?;
        if !input.is_empty() {
            return Err(CodecError::NonCanonical);
        }
        let (attempt, sha) =
            crate::source::materialization::original_native_report(report, object, 1)?;
        let original =
            meta_capability::original_v2::pangrova::protocol::v2::TaskReport::decode(report)
                .map_err(|_| CodecError::NonCanonical)?;
        let coverage = original.coverage.as_ref().ok_or(CodecError::Inconsistent)?;
        let [s] = coverage.source_snapshots.as_slice() else {
            return Err(CodecError::Inconsistent);
        };
        if attempt.stage_id != 0
            || attempt.partition_id != 0
            || coverage.expected_work_units != u64::from(self.groups)
            || s.expected_work_units != u64::from(self.groups)
            || self.source != source(&s.source_id, &s.snapshot_id,self.merge_actions.is_some(),self.oss)?
            || sha != <Hash>::from(Sha256::digest(receipt))
        {
            return Err(CodecError::Inconsistent);
        }
        let request = receipt::require(receipt, &attempt, self.seed,self.merge_actions.is_some(),self.oss)?;
        Ok((report, request, sha))
    }

    pub fn terminal(
        &self,
        raw: &[u8],
        object: &ImmutableObjectRef,
        root: &TaskWindowRoot,
        task: &str,
        entry: Hash,
        dispatch: &TaskWindowDispatch,
        id: [u8; 16],
    ) -> Result<Hash, CodecError> {
        let (report, request, _) = self.proof(raw, object)?;
        if dispatch.request_checksum != request {
            return Err(CodecError::Inconsistent);
        }
        crate::source::materialization::original_native_dispatch(
            report, object, root, task, entry, dispatch, id, 1,
        )
    }
}

fn source(name: &str, snapshot: &str, merge:bool,oss:bool) -> Result<Hash, CodecError> {
    let mut out = if merge {b"PANGROVA-META-PAIMON-MERGE-COVERAGE-V1\0".to_vec()}else{b"PANGROVA-META-PAIMON-DELETE-COVERAGE-V1\0".to_vec()};
    if oss{out.extend(b"OSS\0");}
    framed(&mut out, name.as_bytes())?;
    framed(&mut out, snapshot.as_bytes())?;
    Ok(Sha256::digest(out).into())
}

#[allow(clippy::too_many_arguments)]
fn target(
    names: [&str; 6],
    acl: u64,
    catalog: u64,
    uuid: [u8; 16],
    schema: u64,
    reference: PaimonReferenceRevision,
    declaration: Hash,
    seed: Hash,
    head: u64,
    snapshot: u64,
    request: Hash,
    acceptance: Hash,merge_actions:Option<u8>,oss:bool,
) -> Result<Hash, CodecError> {
    if acl == 0
        || catalog == 0
        || head == 0
        || snapshot == 0
        || uuid == [0; 16]
        || reference.sequence()?.is_none()
    {
        return Err(CodecError::Inconsistent);
    }
    for hash in [&declaration, &seed, &request, &acceptance] {
        require_hash(hash)?;
    }
    let mut out=if let Some(mask)=merge_actions {
        if !valid_merge(mask){return Err(CodecError::Inconsistent);}
        let mut domain=b"PANGROVA-META-PAIMON-ORDERED-MERGE-WINDOW-V1\0".to_vec();
        if oss{domain.extend(b"OSS\0");}domain.push(mask);domain
    }else{let mut domain=b"PANGROVA-META-PAIMON-CURRENT-DELETE-WINDOW-V1\0".to_vec();if oss{domain.extend(b"OSS\0");}domain};
    for name in names {
        crate::command::text(name)?;
        framed(&mut out, name.as_bytes())?;
    }
    out.extend(acl.to_be_bytes());
    out.extend(catalog.to_be_bytes());
    out.extend(uuid);
    out.extend(schema.to_be_bytes());
    out.extend(reference.0);
    out.extend(declaration);
    out.extend(seed);
    out.extend(head.to_be_bytes());
    out.extend(snapshot.to_be_bytes());
    out.extend(request);
    out.extend(acceptance);
    Ok(Sha256::digest(out).into())
}

mod receipt;
#[cfg(test)]
mod tests;

fn frame16<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], CodecError> {
    let size = u16::from_be_bytes(
        input
            .get(..2)
            .ok_or(CodecError::Truncated)?
            .try_into()
            .map_err(|_| CodecError::Bounds)?,
    ) as usize;
    *input = &input[2..];
    let frame = input.get(..size).ok_or(CodecError::Truncated)?;
    if frame.is_empty() {
        return Err(CodecError::Bounds);
    }
    *input = &input[size..];
    Ok(frame)
}

/// No new native snapshot: the full exact zero-output PPD1 previously elected by the stored
/// original worker must appear unchanged, under its original positive parent.
pub fn empty(bytes: &[u8], parent: [u8; 16], digest: Hash) -> bool {
    let merge=bytes.starts_with(b"PMZ1");
    let Some(raw) = bytes
        .strip_prefix(if merge {b"PMZ1"} else {b"PDZ1"})
        .and_then(|b| b.strip_prefix(parent.as_slice()))
    else {
        return false;
    };
    <Hash>::from(Sha256::digest(raw)) == digest && receipt::empty(raw,merge)
}
