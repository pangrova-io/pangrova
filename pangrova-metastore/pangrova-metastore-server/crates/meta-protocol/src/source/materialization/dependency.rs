// SPDX-License-Identifier: Apache-2.0
//! A logical dependency retains its original incarnation, never today's physical generation UUID.
use super::*;
use history::{DependencyHistory, DependencyKind, HistoryFact, HistoryObject};
const DIRECT: u8 = 23;
const REVERSE: u8 = 24;
const TYPED_ROSTER: u16 = 0x8000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogicalDependency {
    pub name: TableIdentity,
    pub catalog_incarnation: String,
    pub incarnation: [u8; 16],
}
impl LogicalDependency {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        head_key(g, &self.catalog_incarnation, &self.name)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.name.append(p)?;
        identifier(&self.catalog_incarnation)?;
        framed(p, self.catalog_incarnation.as_bytes())?;
        if self.incarnation == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.incarnation);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            name: TableIdentity::read(r)?,
            catalog_incarnation: string(r)?,
            incarnation: id(r)?,
        })
    }
    pub fn original(&self) -> HistoryObject {
        HistoryObject {
            name: self.name.clone(),
            catalog_incarnation: self.catalog_incarnation.clone(),
            incarnation: self.incarnation,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MaterializationSource {
    Iceberg(ManagedTableTarget),
    Logical(LogicalDependency),
}
impl MaterializationSource {
    pub fn ordinary(&self) -> Option<&ManagedTableTarget> {
        match self {
            Self::Iceberg(v) => Some(v),
            _ => None,
        }
    }
    pub fn logical(&self) -> Option<&LogicalDependency> {
        match self {
            Self::Logical(v) => Some(v),
            _ => None,
        }
    }
    fn tenant(&self) -> &str {
        match self {
            Self::Iceberg(v) => &v.tenant,
            Self::Logical(v) => &v.name.tenant,
        }
    }
    fn name(&self) -> (&str, &str, &str) {
        match self {
            Self::Iceberg(v) => (&v.catalog, &v.schema, &v.table),
            Self::Logical(v) => (&v.name.catalog, &v.name.schema, &v.name.table),
        }
    }
}
impl From<ManagedTableTarget> for MaterializationSource {
    fn from(source: ManagedTableTarget) -> Self {
        Self::Iceberg(source)
    }
}

pub(super) fn append_sources(
    sources: &[MaterializationSource],
    tenant: &str,
    name: &TableIdentity,
    p: &mut Vec<u8>,
) -> Result<(), CodecError> {
    if sources.is_empty() || sources.len() > MAX_SOURCES {
        return Err(CodecError::Bounds);
    }
    let typed = sources.iter().any(|v| v.logical().is_some());
    p.extend(((sources.len() as u16) | if typed { TYPED_ROSTER } else { 0 }).to_be_bytes());
    let mut prior = None;
    for source in sources {
        let key = source.name();
        if source.tenant() != tenant
            || prior.is_some_and(|v| v >= key)
            || key
                == (
                    name.catalog.as_str(),
                    name.schema.as_str(),
                    name.table.as_str(),
                )
        {
            return Err(CodecError::Inconsistent);
        }
        prior = Some(key);
        match source {
            MaterializationSource::Iceberg(v) => {
                if typed {
                    p.push(1)
                }
                v.append(p)?;
            }
            MaterializationSource::Logical(v) => {
                p.push(2);
                v.append(p)?;
            }
        }
    }
    Ok(())
}
pub(super) fn read_sources(r: &mut Cursor<'_>) -> Result<Vec<MaterializationSource>, CodecError> {
    let raw = r.u16()?;
    let typed = raw & TYPED_ROSTER != 0;
    let n = usize::from(raw & !TYPED_ROSTER);
    if n == 0 || n > MAX_SOURCES {
        return Err(CodecError::Bounds);
    }
    let mut sources = Vec::with_capacity(n);
    for _ in 0..n {
        sources.push(match if typed { r.u8()? } else { 1 } {
            1 => MaterializationSource::Iceberg(ManagedTableTarget::read(r)?),
            2 => MaterializationSource::Logical(LogicalDependency::read(r)?),
            _ => return Err(CodecError::Kind),
        });
    }
    if typed != sources.iter().any(|v| v.logical().is_some()) {
        return Err(CodecError::NonCanonical);
    }
    Ok(sources)
}

/// Two indexes of the same exact original direct edge. Both are written or
/// removed with the downstream declaration, never separately by a service.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DependencyLink {
    pub fact: DependencyHistory,
    pub upstream_definition_revision: u64,
    pub reverse: bool,
}
impl DependencyLink {
    pub fn selected(
        downstream: &Identity,
        downstream_revision: u64,
        upstream: &LogicalDependency,
        upstream_revision: u64,
    ) -> Self {
        Self {
            fact: DependencyHistory {
                downstream: HistoryObject {
                    name: downstream.name.clone(),
                    catalog_incarnation: downstream.catalog_incarnation.clone(),
                    incarnation: downstream.incarnation,
                },
                downstream_definition_revision: downstream_revision,
                upstream: upstream.original(),
                kind: DependencyKind::Direct,
            },
            upstream_definition_revision: upstream_revision,
            reverse: false,
        }
    }
    pub fn counterpart(&self) -> Self {
        let mut other = self.clone();
        other.reverse = !self.reverse;
        other
    }
    pub fn prefix(
        g: u64,
        tenant: &str,
        incarnation: [u8; 16],
        reverse: bool,
    ) -> Result<Vec<u8>, CodecError> {
        if incarnation == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        let mut key = scoped(g, if reverse { REVERSE } else { DIRECT }, tenant)?;
        key.extend(incarnation);
        Ok(key)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let (first, second) = if self.reverse {
            (&self.fact.upstream, &self.fact.downstream)
        } else {
            (&self.fact.downstream, &self.fact.upstream)
        };
        let mut key = Self::prefix(g, &first.name.tenant, first.incarnation, self.reverse)?;
        if second.incarnation == [0; 16]
            || first.name.tenant != second.name.tenant
            || first.incarnation == second.incarnation
        {
            return Err(CodecError::Inconsistent);
        }
        key.extend(second.incarnation);
        Ok(key)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.key(1)?;
        if self.fact.kind != DependencyKind::Direct
            || self.fact.downstream_definition_revision != revision
            || self.upstream_definition_revision == 0
            || self.upstream_definition_revision >= revision
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(if self.reverse { REVERSE } else { DIRECT });
        p.extend(self.upstream_definition_revision.to_be_bytes());
        framed(p, &HistoryFact::Dependency(self.fact.clone()).encode()?)
    }
    pub(super) fn read(tag: u8, r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let upstream_definition_revision = r.u64()?;
        let HistoryFact::Dependency(fact) = HistoryFact::decode(&read_frame(r, 32 * 1024)?)? else {
            return Err(CodecError::Kind);
        };
        Ok(Self {
            fact,
            upstream_definition_revision,
            reverse: tag == REVERSE,
        })
    }
    pub(super) const DIRECT: u8 = DIRECT;
    pub(super) const REVERSE: u8 = REVERSE;
}
