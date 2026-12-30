// SPDX-License-Identifier: Apache-2.0
//! Governed FILE content identity and verified capability, partitioned by
//! immutable manifest ordinal. Only a verified task may acknowledge the copy.
use super::*;
pub const PAGE_WIDTH: usize = 128;
const MAX_PAGES: usize = 4096 / PAGE_WIDTH;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyEvidence {
    pub content: Hash,
    pub capability: Option<Hash>,
}
impl CopyEvidence {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.content)?;
        p.extend(self.content);
        p.push(self.capability.is_some().into());
        if let Some(capability) = self.capability {
            require_hash(&capability)?;
            p.extend(capability);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let content = hash(r)?;
        require_hash(&content)?;
        let capability = if flag(r)? {
            let value = hash(r)?;
            require_hash(&value)?;
            Some(value)
        } else {
            None
        };
        Ok(Self {
            content,
            capability,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyEntry {
    pub ordinal: u16,
    pub evidence: CopyEvidence,
    pub verified_by: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyPage {
    pub import_id: [u8; 16],
    pub index: u8,
    pub entries: Vec<CopyEntry>,
}

impl CopyPage {
    pub fn empty(id: [u8; 16], index: u8) -> Self {
        Self {
            import_id: id,
            index,
            entries: Vec::new(),
        }
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        if self.import_id == [0; 16] || usize::from(self.index) >= MAX_PAGES {
            return Err(CodecError::Bounds);
        }
        let mut p = generation_prefix(g)?;
        p.extend([PREPARATION_TAG, 2]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.extend(self.import_id);
        p.push(self.index);
        Ok(p)
    }
    fn validate(&self) -> Result<(), CodecError> {
        self.key(1)?;
        if self.entries.is_empty()
            || self.entries.len() > PAGE_WIDTH
            || self
                .entries
                .windows(2)
                .any(|v| v[0].ordinal >= v[1].ordinal)
        {
            return Err(CodecError::Inconsistent);
        }
        for entry in &self.entries {
            if usize::from(entry.ordinal) / PAGE_WIDTH != usize::from(self.index)
                || entry.verified_by.is_some() != entry.evidence.capability.is_some()
            {
                return Err(CodecError::Inconsistent);
            }
            if let Some(task) = &entry.verified_by {
                preparation_key(1, &self.import_id, task)?;
            }
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.import_id);
        p.push(self.index);
        p.push(self.entries.len() as u8);
        for entry in &self.entries {
            p.extend(entry.ordinal.to_be_bytes());
            entry.evidence.append(p)?;
            if let Some(task) = &entry.verified_by {
                framed(p, task.as_bytes())?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let mut page = Self::empty(id(r)?, r.u8()?);
        let count = r.u8()?;
        if usize::from(count) > PAGE_WIDTH {
            return Err(CodecError::Bounds);
        }
        for _ in 0..count {
            let ordinal = r.u16()?;
            let evidence = CopyEvidence::read(r)?;
            let verified_by = if evidence.capability.is_some() {
                Some(text(r, 128)?)
            } else {
                None
            };
            page.entries.push(CopyEntry {
                ordinal,
                evidence,
                verified_by,
            });
        }
        page.validate()?;
        Ok(page)
    }
    pub fn require_job(&self, job: &Job) -> Result<(), CodecError> {
        self.validate()?;
        if job.original.exact
            || job.original.import_id != self.import_id
            || job.progress.sealed.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        let start = usize::from(self.index) * PAGE_WIDTH;
        let mut iter = self.entries.iter();
        for index in start..start + PAGE_WIDTH {
            if job.progress.copied(index) {
                let entry = iter.next().ok_or(CodecError::Inconsistent)?;
                let head = job
                    .progress
                    .discovered
                    .get(index)
                    .ok_or(CodecError::Inconsistent)?;
                if usize::from(entry.ordinal) != index
                    || job.progress.joined(index) && entry.verified_by.is_none()
                    || head.size == 0 && entry.evidence.content != Sha256::digest([]).as_slice()
                {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        if iter.next().is_some() {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// The same originally prepared bytes may be rechecked by a later attempt,
    /// but an old attempt's readback cannot satisfy this attempt's join.
    pub fn record(&mut self, task: &Preparation, proof: &CopyEvidence) -> Result<(), CodecError> {
        if task.import_id != self.import_id
            || task.cleanup
            || task.ordinal / PAGE_WIDTH != usize::from(self.index)
        {
            return Err(CodecError::Inconsistent);
        }
        let ordinal = task.ordinal as u16;
        match self.entries.binary_search_by_key(&ordinal, |e| e.ordinal) {
            Ok(index) => {
                let old = &mut self.entries[index];
                if old.evidence.content != proof.content {
                    return Err(CodecError::Inconsistent);
                }
                if let Some(cap) = proof.capability {
                    if old.evidence.capability.is_some_and(|v| v != cap) {
                        return Err(CodecError::Inconsistent);
                    }
                    old.evidence.capability = Some(cap);
                    old.verified_by = Some(task.task.clone());
                }
            }
            Err(index) => {
                if proof.capability.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                self.entries.insert(
                    index,
                    CopyEntry {
                        ordinal,
                        evidence: proof.clone(),
                        verified_by: None,
                    },
                );
            }
        }
        self.validate()
    }
    pub fn require_join(&self, task: &Preparation, done: &Completion) -> Result<(), CodecError> {
        use meta_capability::original_v2::pangrova::protocol::v2::SourcePreparationResult;
        use prost::Message;
        let Some(entry) = self
            .entries
            .iter()
            .find(|e| usize::from(e.ordinal) == task.ordinal)
        else {
            return Err(CodecError::Inconsistent);
        };
        let Completion::Joined(raw) = done else {
            return Err(CodecError::Inconsistent);
        };
        let source = SourcePreparationResult::decode(raw.as_slice())
            .map_err(|_| CodecError::Inconsistent)?
            .source
            .ok_or(CodecError::Inconsistent)?;
        let cap = entry.evidence.capability.ok_or(CodecError::Inconsistent)?;
        if entry.verified_by.as_ref() != Some(&task.task)
            || source.content_sha256 != encode_lower(&entry.evidence.content)
            || source.governed_file_uri
                != format!(
                    "pangrova-blob://v2/{}/{}/{}",
                    source.tenant_scope,
                    encode_lower(&cap),
                    source.content_sha256
                )
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

impl Progress {
    pub fn copied(&self, ordinal: usize) -> bool {
        self.copied
            .get(ordinal / 8)
            .is_some_and(|v| v & (1 << (ordinal % 8)) != 0)
    }
    pub fn pages(&self) -> impl Iterator<Item = u8> + '_ {
        self.copied
            .chunks(PAGE_WIDTH / 8)
            .enumerate()
            .filter_map(|(index, page)| page.iter().any(|v| *v != 0).then_some(index as u8))
    }
}
