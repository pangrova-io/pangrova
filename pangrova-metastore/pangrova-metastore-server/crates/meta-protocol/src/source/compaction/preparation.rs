// SPDX-License-Identifier: Apache-2.0
//! Original SDK metadata only. There is deliberately no attempt, task or stage envelope in a prepared page.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Prepared {
    pub id: PageId,
    pub plan: Hash,
    pub cursor: Hash,
    pub next: Option<Hash>,
    pub inventories: Vec<Hash>,
    pub original: ImmutableObjectRef,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Prefix {
    pub first: PageId,
    pub plan: Hash,
    pub pages: u64,
    pub last_ordinal: u64,
    pub next_ordinal: u64,
    pub next: Option<Hash>,
    /// The number of originally sealed metadata pages consumed by real issue transactions.
    pub issued: u64,
}
pub fn key(generation: u64, id: &PageId, prefix: bool) -> Result<Vec<u8>, CodecError> {
    let mut data = generation_prefix(generation)?;
    data.extend([TAG, 1]);
    framed(&mut data, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    data.push(if prefix { 10 } else { 11 });
    if prefix { let mut first = id.clone(); first.ordinal = 0; first.append(&mut data)?; }
    else { id.append(&mut data)?; }
    Ok(data)
}
fn next(p: &mut Vec<u8>, next: Option<Hash>) -> Result<(), CodecError> {
    p.push(u8::from(next.is_some()));
    if let Some(h) = next { require_hash(&h)?; p.extend(h); }
    Ok(())
}
impl Prepared {
    pub fn matches(&self, issue: &Page) -> bool {
        self.id == issue.id && self.plan == issue.plan && self.cursor == issue.cursor
            && self.next == issue.next && self.inventories == issue.inventories && self.original == issue.original
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let count = self.inventories.len();
        if count > MAX_GROUPS || self.id.ordinal > i64::MAX as u64 - count as u64
            || count == 0 && (self.id.ordinal != 0 || self.next.is_some()) || self.next == Some(self.cursor)
        { return Err(CodecError::Bounds); }
        self.id.append(p)?; require_hash(&self.plan)?; require_hash(&self.cursor)?;
        p.extend(self.plan); p.extend(self.cursor); next(p, self.next)?;
        p.extend((count as u16).to_be_bytes());
        let mut seen = BTreeSet::new();
        for h in &self.inventories {
            require_hash(h)?;
            if !seen.insert(h) {return Err(CodecError::Inconsistent);}
            p.extend(h);
        }
        require_hash(&self.original.content_sha256)?;
        self.original.append(p, MAX_BYTES)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let id = PageId::read(r)?; let plan = hash(r)?; let cursor = hash(r)?; let next = optional(r)?;
        let count = u16::from_be_bytes(r.take(2)?.try_into().map_err(|_|CodecError::Truncated)?) as usize;
        if count > MAX_GROUPS { return Err(CodecError::Bounds); }
        let inventories=(0..count).map(|_|hash(r)).collect::<Result<Vec<_>,_>>()?;
        let row=Self{id,plan,cursor,next,inventories,original: ImmutableObjectRef::read(r, MAX_BYTES)?};
        row.append(&mut Vec::new())?; Ok(row)
    }
    pub fn advance(&self, previous: Option<&Prefix>) -> Option<Prefix> {
        let mut first = self.id.clone(); first.ordinal=0;
        let pages = match previous {
            None if self.id.ordinal == 0 => 1,
            Some(p) if p.first == first && p.issued == 0 && p.next_ordinal == self.id.ordinal
                    && p.next == Some(self.cursor) && p.plan == self.plan => p.pages.checked_add(1)?,
            _ => return None,
        };
        Some(Prefix {first, plan:self.plan,pages, issued:0, last_ordinal:self.id.ordinal, next:self.next,
            next_ordinal:self.id.ordinal.checked_add(self.inventories.len() as u64)?})
    }
}
impl Prefix {
    pub(super) fn append(&self, p:&mut Vec<u8>) -> Result<(),CodecError> {
        if self.first.ordinal != 0 || self.pages == 0 || self.pages > i64::MAX as u64 || self.issued > self.pages
                || self.last_ordinal > self.next_ordinal || self.next_ordinal-self.last_ordinal > MAX_GROUPS as u64
                || (self.pages == 1) != (self.last_ordinal == 0) || self.pages - 1 > self.last_ordinal || self.next_ordinal > i64::MAX as u64 || self.next.is_some() && (self.issued != 0 || self.next_ordinal == 0)
        { return Err(CodecError::Bounds); }
        self.first.append(p)?;require_hash(&self.plan)?;p.extend(self.plan);p.extend(self.pages.to_be_bytes());
        p.extend(self.last_ordinal.to_be_bytes());p.extend(self.next_ordinal.to_be_bytes());next(p,self.next)?;p.extend(self.issued.to_be_bytes());Ok(())
    }
    pub(super) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let row=Self{first:PageId::read(r)?,plan:hash(r)?,pages:r.u64()?,last_ordinal:r.u64()?,next_ordinal:r.u64()?,
            next:optional(r)?,issued:r.u64()?};
        row.append(&mut Vec::new())?;Ok(row)
    }
}
