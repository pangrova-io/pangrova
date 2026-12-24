//! A canonical bounded immutable profile-2 pack directory. This module provides
//! evidence framing only; the original accepted exact object reader and producer/
//! observer remain responsible for provider authority and observed source facts.
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, ops::Range};
use super::{hierarchical_extent::Extent, member_page::{self, Link, MemberPriorRef, Page}, member_root};

type Hash = [u8; 32];
const MAGIC: &[u8] = b"pangrova.lance.managed-blob.extent-directory.v1\0";
const SLOT: &[u8] = b"pangrova.lance.managed-blob.extent-directory.local-row.v1\0";
const PRIOR: &[u8] = b"pangrova.lance.managed-blob.extent-directory.prior-row.v1\0";
const ROW_ROOT: &[u8] = b"pangrova.lance.managed-blob.tree-root.v3\0";
const ROW_LEAF: &[u8] = b"pangrova.lance.managed-blob.segment.v3\0";
const ROW_LEAF_WIRE: &[u8] = b"pangrova.lance.managed-blob.extent-row-leaf.v1\0";
const ROW_NODE: &[u8] = b"pangrova.lance.managed-blob.tree-node.v3\0";
const MAX_PACK: usize = 1024 * 1024;
const MAX_INDEX: usize = 64 * 1024;
const MAX_PAYLOAD: usize = 64 * 1024;
const MAX_ENTRIES: usize = 128;
const MAX_PRIOR: usize = 128;
const MAX_ROWS: u64 = 1 << 32;
const SEGMENT: u64 = 256;
const MAX_PEAKS: usize = 25;
const MAX_MEMBERS: u64 = 2_097_152;

fn digest(bytes: &[u8]) -> Hash { Sha256::digest(bytes).into() }
fn number(h: &mut Sha256, value: u64) { h.update(value.to_be_bytes()); }

/// Exact original independently observed semantic V3 frontier, not a hierarchy-content hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Peak { pub first: u64, pub rows: u64, pub digest: Hash }

pub(super) fn semantic_row_root(field: u32, rows: u64, peaks: &[Peak]) -> Option<Hash> {
    if field > i32::MAX as u32 || rows == 0 || rows > MAX_ROWS || peaks.is_empty()
        || peaks.len() > MAX_PEAKS { return None; }
    let mut leaves = rows / SEGMENT;
    let tail = rows % SEGMENT;
    if peaks.len() != leaves.count_ones() as usize + usize::from(tail != 0) { return None; }
    let mut start = 0_u64;
    let mut h = Sha256::new();
    h.update(ROW_ROOT); h.update(field.to_be_bytes()); number(&mut h, rows);
    h.update((peaks.len() as u32).to_be_bytes());
    for (i, p) in peaks.iter().enumerate() {
        let width = if leaves > 0 {
            let n = 1_u64 << (63 - leaves.leading_zeros());
            leaves -= n; n.checked_mul(SEGMENT)?
        } else if i + 1 == peaks.len() { tail } else { return None; };
        if width == 0 || p.first != start || p.rows != width { return None; }
        start = start.checked_add(width)?;
        number(&mut h,p.first); number(&mut h,p.rows); h.update(p.digest);
    }
    (start == rows && leaves == 0).then(|| h.finalize().into())
}

fn append_peak(field:u32,out:&mut Vec<Peak>,mut p:Peak)->Option<()> {
    let end=out.last().map_or(Some(0),|v|v.first.checked_add(v.rows))?;
    if p.rows==0 || p.first!=end {return None}
    while p.rows>=SEGMENT && p.rows%SEGMENT==0 &&
        out.last().is_some_and(|left|left.rows==p.rows) {
        let left=out.pop()?;let width=left.rows.checked_add(p.rows)?;
        if left.first.checked_add(left.rows)?!=p.first || left.first%width!=0
            || !(left.rows/SEGMENT).is_power_of_two(){return None}
        let mut h=Sha256::new();h.update(ROW_NODE);h.update(field.to_be_bytes());
        number(&mut h,left.first);number(&mut h,width);h.update(left.digest);h.update(p.digest);
        p=Peak{first:left.first,rows:width,digest:h.finalize().into()};
    }
    if out.len()>=MAX_PEAKS{return None}
    out.push(p);Some(())
}

/// Canonical ordered leaf/frontier fold shared with the independent observer.
/// Each input is an actual observed leaf or an authenticated complete subtree.
/// The resulting frontier must cover exactly the declared row count.
pub(super) fn frontier_from_leaves(field:u32,rows:u64,leaves:&[Peak])->Option<Vec<Peak>> {
    let mut out=Vec::new();
    for peak in leaves {
        if peak.rows>SEGMENT && (peak.rows%SEGMENT!=0 || !(peak.rows/SEGMENT).is_power_of_two()
                || peak.first%peak.rows!=0){return None}
        if peak.rows<=SEGMENT && peak.first%SEGMENT!=0{return None}
        append_peak(field,&mut out,*peak)?;
    }
    semantic_row_root(field,rows,&out)?;
    Some(out)
}

/// Canonical bounded actual stable-row facts. Null and a present empty value are
/// different. The semantic V3 leaf digest is recomputed from these bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RowLeaf {
    pub scope: Hash, pub field: u32, pub version: u64, pub first: u64,
    pub facts: Vec<Option<(u64, Hash)>>,
}
impl RowLeaf {
    pub(super) fn semantic(&self) -> Option<Hash> {
        let rows=self.facts.len() as u64;
        if self.field>i32::MAX as u32 || self.version==0 || self.first%SEGMENT!=0 ||
            rows==0 || rows>SEGMENT || self.first.checked_add(rows)?>MAX_ROWS { return None }
        let mut h=Sha256::new();
        h.update(ROW_LEAF);h.update(self.field.to_be_bytes());number(&mut h,self.first);
        h.update((rows as u32).to_be_bytes());
        for fact in &self.facts {
            match fact {None=>h.update([0]),Some((size,sha))=>{
                h.update([1]);number(&mut h,*size);h.update(sha);
            }}
        }
        Some(h.finalize().into())
    }
    pub(super) fn encode(&self) -> Option<Vec<u8>> {
        self.semantic()?;
        let mut out=Vec::new();out.extend_from_slice(ROW_LEAF_WIRE);out.extend_from_slice(&self.scope);
        u32out(&mut out,self.field);u64out(&mut out,self.version);u64out(&mut out,self.first);
        u16out(&mut out,self.facts.len().try_into().ok()?);
        for fact in &self.facts {
            match fact {None=>out.push(0),Some((size,sha))=>{
                out.push(1);u64out(&mut out,*size);out.extend_from_slice(sha);
            }}
        }
        Some(out)
    }
    pub(super) fn decode(bytes:&[u8],scope:Hash,field:u32,version:u64,first:u64,rows:u64,proof:Hash)->Option<Self> {
        if bytes.len()>MAX_PAYLOAD {return None}
        let mut c=Cursor{data:bytes.strip_prefix(ROW_LEAF_WIRE)?,at:0};
        if c.hash()?!=scope||c.u32()?!=field||c.u64()?!=version||c.u64()?!=first{return None}
        let n=c.u16()? as usize;
        if n==0||n>SEGMENT as usize||n as u64!=rows{return None}
        let mut facts=Vec::with_capacity(n);
        for _ in 0..n{facts.push(match c.u8()?{0=>None,1=>Some((c.u64()?,c.hash()?)),_=>return None});}
        let leaf=Self{scope,field,version,first,facts};
        (c.end()&&leaf.semantic()?==proof&&leaf.encode()?==bytes).then_some(leaf)
    }
}
/// Independent typed version identity; callers compare these exact facts with the accepted root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Identity {
    pub scope: Hash, pub intent: Hash, pub field: u32, pub version: u64, pub rows: u64,
    pub members: u64, pub member_bytes: u64, pub row_root: Hash, pub member_root: Hash,
    pub parent_pack: Option<Hash>,
}
impl Identity {
    fn valid(&self) -> bool {
        self.field <= i32::MAX as u32 && self.version >= 1
            && (self.version != 1 || (self.parent_pack.is_none() && self.rows <= 4096
                && self.members <= 256 && self.member_bytes <= 256 * 1024 * 1024)) && self.rows > 0 && self.rows <= MAX_ROWS
            && self.members > 0 && self.members <= MAX_MEMBERS && self.member_bytes > 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Kind { RowLeaf = 1, RowNode = 2, MemberPage = 3 }
impl Kind {
    fn decode(v: u8) -> Option<Self> { match v {1=>Some(Self::RowLeaf),2=>Some(Self::RowNode),3=>Some(Self::MemberPage),_=>None} }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Entry {
    pub kind: Kind, pub id: u16, pub first: u64, pub rows: u64, pub offset: u64,
    pub len: u32, pub sha: Hash, pub proof: Hash,
}
#[derive(Clone, Debug)]
pub(super) struct Payload {
    pub kind: Kind, pub id: u16, pub first: u64, pub rows: u64, pub bytes: Vec<u8>, pub proof: Hash,
}
/// Old range identity is opaque only after the caller resolves the original
/// accepted exact provider receipt and anchored prior directory. No receipt issued here.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PriorRow {
    pub receipt: Hash, pub intent: Hash, pub version: u64, pub offset: u64, pub len: u32,
    pub first: u64, pub rows: u64, pub sha: Hash, pub proof: Hash, pub semantic: Hash,
}
impl PriorRow {
    fn valid(&self, id: &Identity) -> bool {
        self.version > 0 && self.version < id.version && self.len > 0
            && self.len as usize <= MAX_PAYLOAD
            && self.offset.checked_add(u64::from(self.len)).is_some_and(|n| n <= MAX_PACK as u64)
            && self.rows >= SEGMENT && self.rows % SEGMENT == 0 && (self.rows/SEGMENT).is_power_of_two()
            && self.first % self.rows == 0 && self.first.checked_add(self.rows).is_some_and(|n| n <= id.rows)
    }
    pub(super) fn binding(&self, scope: Hash, field: u32) -> Hash {
        let mut h=Sha256::new();h.update(PRIOR);h.update(scope);h.update(field.to_be_bytes());
        h.update(self.receipt);h.update(self.intent);number(&mut h,self.version);
        number(&mut h,self.offset);number(&mut h,u64::from(self.len));number(&mut h,self.first);
        number(&mut h,self.rows);h.update(self.sha);h.update(self.proof);h.update(self.semantic);h.finalize().into()
    }
}
pub(super) fn local_row_binding(id: &Identity, entry: &Entry) -> Option<Hash> {
    if entry.kind == Kind::MemberPage || entry.len == 0 || entry.len as usize > MAX_PAYLOAD { return None; }
    let mut h=Sha256::new();h.update(SLOT);h.update(id.scope);h.update(id.intent);
    h.update(id.field.to_be_bytes());number(&mut h,id.version);h.update([entry.kind as u8]);
    h.update(entry.id.to_be_bytes());number(&mut h,entry.first);number(&mut h,entry.rows);
    number(&mut h,u64::from(entry.len));h.update(entry.sha);h.update(entry.proof);Some(h.finalize().into())
}
/// Prior links carry immutable receipt identity, not a content-only alias.
#[cfg(test)]
pub(super) enum DependencyReference<'a> {
    Row(&'a PriorRow),
    Member(&'a MemberPriorRef),
}
#[cfg(test)]
pub(super) struct DirectDependencies {
    pub parent_pack: Option<Hash>,
    pub rows: BTreeSet<PriorRow>,
    pub members: BTreeSet<MemberPriorRef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Seal {
    pub identity: Identity, pub index_bytes: u32, pub index_sha: Hash, pub object_bytes: u32, pub object_sha: Hash,
}
#[derive(Clone, Debug)]
pub(super) struct Directory {
    pub identity: Identity, pub peaks: Vec<Peak>, pub row_node: u16,
    pub member_link: Vec<u8>, pub entries: Vec<Entry>, pub prior: Vec<PriorRow>,
}
struct Cursor<'a> { data: &'a [u8], at: usize }
impl<'a> Cursor<'a> {
    fn take(&mut self,n:usize)->Option<&'a [u8]> {let end=self.at.checked_add(n)?;let b=self.data.get(self.at..end)?;self.at=end;Some(b)}
    fn u8(&mut self)->Option<u8>{Some(self.take(1)?[0])}
    fn u16(&mut self)->Option<u16>{Some(u16::from_be_bytes(self.take(2)?.try_into().ok()?))}
    fn u32(&mut self)->Option<u32>{Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))}
    fn u64(&mut self)->Option<u64>{Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))}
    fn hash(&mut self)->Option<Hash>{self.take(32)?.try_into().ok()}
    fn end(&self)->bool{self.at==self.data.len()}
}
fn u16out(v:&mut Vec<u8>,n:u16){v.extend_from_slice(&n.to_be_bytes());}
fn u32out(v:&mut Vec<u8>,n:u32){v.extend_from_slice(&n.to_be_bytes());}
fn u64out(v:&mut Vec<u8>,n:u64){v.extend_from_slice(&n.to_be_bytes());}
impl Directory {
    // No object receipt or whole-object hash in this directory. The exact outer receipt
    // and independently retained descriptor bind it from the original accepted owner.
    fn encode(&self) -> Option<Vec<u8>> {
        let id=&self.identity;
        if !id.valid() || semantic_row_root(id.field,id.rows,&self.peaks)? != id.row_root
            || self.entries.len()<2 || self.entries.len()>MAX_ENTRIES || self.prior.len()>MAX_PRIOR
            || (!self.prior.is_empty() && id.parent_pack.is_none()) {return None}
        let link=Link::decode_local_root(&self.member_link)?;
        if member_root::commitment_for(id.scope,id.version,id.intent,id.members,id.member_bytes,link.root_digest()?)? != id.member_root {
            return None
        }
        let row=self.entries.iter().find(|x|x.kind==Kind::RowNode && x.id==self.row_node)?;
        if row.first!=0 || row.rows!=id.rows || row.proof!=row.sha {return None}
        self.entries.iter().find(|x|x.kind==Kind::MemberPage && Some(x.id)==link.local_page())?;
        if self.entries.windows(2).any(|w|(w[0].kind,w[0].id)>=(w[1].kind,w[1].id))
            || self.prior.windows(2).any(|w|w[0]>=w[1]) {return None}
        let mut next_ids=[0_u16;3];
        let mut out=Vec::new();out.extend_from_slice(MAGIC);out.extend_from_slice(&id.scope);
        out.extend_from_slice(&id.intent);u32out(&mut out,id.field);u64out(&mut out,id.version);
        u64out(&mut out,id.rows);u64out(&mut out,id.members);u64out(&mut out,id.member_bytes);
        out.extend_from_slice(&id.row_root);out.extend_from_slice(&id.member_root);
        match id.parent_pack{None=>out.push(0),Some(h)=>{out.push(1);out.extend_from_slice(&h);}}
        u16out(&mut out,self.peaks.len().try_into().ok()?);
        for p in &self.peaks{u64out(&mut out,p.first);u64out(&mut out,p.rows);out.extend_from_slice(&p.digest);}
        u16out(&mut out,self.row_node);u16out(&mut out,self.member_link.len().try_into().ok()?);
        out.extend_from_slice(&self.member_link);u16out(&mut out,self.entries.len().try_into().ok()?);
        let mut expected_offset=self.entries[0].offset;
        for e in &self.entries {
            let category=e.kind as usize-1;
            if e.id!=next_ids[category] || e.len==0 || e.len as usize>MAX_PAYLOAD || e.offset!=expected_offset {return None}
            next_ids[category]=next_ids[category].checked_add(1)?;
            if e.kind==Kind::MemberPage {
                if e.first!=0 || e.rows!=0 || e.proof!=e.sha || e.id>=64 {return None}
            } else if e.rows==0 || e.first.checked_add(e.rows)? > id.rows
                || (e.kind==Kind::RowNode && e.proof!=e.sha) {return None}
            expected_offset=expected_offset.checked_add(u64::from(e.len))?;
            if expected_offset>MAX_PACK as u64 {return None}
            out.push(e.kind as u8);u16out(&mut out,e.id);u64out(&mut out,e.first);u64out(&mut out,e.rows);
            u64out(&mut out,e.offset);u32out(&mut out,e.len);out.extend_from_slice(&e.sha);out.extend_from_slice(&e.proof);
        }
        u16out(&mut out,self.prior.len().try_into().ok()?);
        // A prior exact receipt cannot supply overlapping or duplicate immutable ranges.
        for (i,p) in self.prior.iter().enumerate(){
            if !p.valid(id) || self.prior[..i].iter().any(|q| q.receipt==p.receipt &&
                (q.version!=p.version || q.intent!=p.intent ||
                    (q.offset<p.offset+u64::from(p.len) && p.offset<q.offset+u64::from(q.len)))) {return None}
            out.extend_from_slice(&p.receipt);out.extend_from_slice(&p.intent);u64out(&mut out,p.version);
            u64out(&mut out,p.offset);u32out(&mut out,p.len);u64out(&mut out,p.first);u64out(&mut out,p.rows);
            out.extend_from_slice(&p.sha);out.extend_from_slice(&p.proof);out.extend_from_slice(&p.semantic);
        }
        // Fixed-size records make preflight deterministic even before payload allocation.
        if out.len()>MAX_INDEX || self.entries[0].offset!=out.len() as u64 {return None}
        Some(out)
    }
    pub(super) fn verify(bytes:&[u8],seal:&Seal)->Option<Self>{
        if bytes.len()>MAX_INDEX || bytes.len()!=seal.index_bytes as usize || digest(bytes)!=seal.index_sha
            || seal.object_bytes as usize>MAX_PACK {return None}
        let mut c=Cursor{data:bytes.strip_prefix(MAGIC)?,at:0};
        let identity=Identity{scope:c.hash()?,intent:c.hash()?,field:c.u32()?,version:c.u64()?,rows:c.u64()?,
            members:c.u64()?,member_bytes:c.u64()?,row_root:c.hash()?,member_root:c.hash()?,
            parent_pack:match c.u8()?{0=>None,1=>Some(c.hash()?),_=>return None}};
        if identity!=seal.identity{return None}
        let n=c.u16()? as usize;if n==0||n>MAX_PEAKS{return None}
        let mut peaks=Vec::with_capacity(n);
        for _ in 0..n{peaks.push(Peak{first:c.u64()?,rows:c.u64()?,digest:c.hash()?});}
        let row_node=c.u16()?;let link_size=c.u16()? as usize;
        if link_size>128{return None}
        let member_link=c.take(link_size)?.to_vec();
        let n=c.u16()? as usize;if !(2..=MAX_ENTRIES).contains(&n){return None}
        let mut entries=Vec::with_capacity(n);
        for _ in 0..n{entries.push(Entry {kind:Kind::decode(c.u8()?)?,id:c.u16()?,first:c.u64()?,rows:c.u64()?,
            offset:c.u64()?,len:c.u32()?,sha:c.hash()?,proof:c.hash()?});}
        let n=c.u16()? as usize;if n>MAX_PRIOR{return None}
        let mut prior=Vec::with_capacity(n);
        for _ in 0..n{prior.push(PriorRow{receipt:c.hash()?,intent:c.hash()?,version:c.u64()?,offset:c.u64()?,
            len:c.u32()?,first:c.u64()?,rows:c.u64()?,sha:c.hash()?,proof:c.hash()?,semantic:c.hash()?});}
        let d=Self{identity,peaks,row_node,member_link,entries,prior};
        let end=d.entries.last()?.offset.checked_add(u64::from(d.entries.last()?.len))?;
        (c.end()&&end==u64::from(seal.object_bytes)&&d.encode()?==bytes).then_some(d)
    }
    pub(super) fn range(&self,kind:Kind,id:u16)->Option<Range<u64>>{
        let e=self.entries.iter().find(|x|x.kind==kind&&x.id==id)?;
        Some(e.offset..e.offset.checked_add(u64::from(e.len))?)
    }
    pub(super) fn verifies_payload(&self,kind:Kind,id:u16,bytes:&[u8])->bool{
        self.entries.iter().find(|x|x.kind==kind&&x.id==id)
            .is_some_and(|e|bytes.len()==e.len as usize&&digest(bytes)==e.sha)
    }
    /// Verify the actual index-selected row hierarchy root and member-root page.
    /// This is not a proof of all row facts or of a provider receipt.
    pub(super) fn verify_roots(&self,row_bytes:&[u8],member_bytes:&[u8])->Option<(Extent,Link)>{
        let id=&self.identity;
        if !self.verifies_payload(Kind::RowNode,self.row_node,row_bytes){return None}
        let row=Extent::require_root(row_bytes,digest(row_bytes),id.scope,id.field,id.version,id.rows)?;
        let link=Link::decode_local_root(&self.member_link)?;
        let page_id=link.local_page()?;
        if !self.verifies_payload(Kind::MemberPage,page_id,member_bytes){return None}
        let page=Page::decode(member_bytes,id.scope,id.version,id.intent,page_id,digest(member_bytes))?;
        if !page.verifies_root(&link){return None}
        Some((row,link))
    }
    /// Verify all local row nodes from the typed root, without re-reading the complete
    /// prior roster. Each prior reference requires the original accepted reader to verify
    /// its exact immutable range and reachability from the original retained parent.
    /// The callback is a verifier, not a provider grant (and is mandatory if prior links occur).
    pub(super) fn verify_row_graph(&self,root_bytes:&[u8],
            mut local:impl FnMut(Kind,u16)->Option<Vec<u8>>,
            mut verify_prior:impl FnMut(&PriorRow)->bool)->Option<()> {
        let id=&self.identity;
        if !self.verifies_payload(Kind::RowNode,self.row_node,root_bytes){return None}
        let root=Extent::require_root(root_bytes,digest(root_bytes),id.scope,id.field,id.version,id.rows)?;
        let mut visited=BTreeSet::new();visited.insert((Kind::RowNode,self.row_node));
        let mut old=BTreeSet::new();
        let mut frontier=Vec::<Peak>::new();
        fn visit(d:&Directory,node:&Extent,parent:u16,visited:&mut BTreeSet<(Kind,u16)>,
                old:&mut BTreeSet<Hash>,frontier:&mut Vec<Peak>,local:&mut impl FnMut(Kind,u16)->Option<Vec<u8>>,
                verify_prior:&mut impl FnMut(&PriorRow)->bool)->Option<()> {
            for (ordinal,child) in node.children.iter().enumerate() {
                let kind=if node.level==1 {Kind::RowLeaf}else{Kind::RowNode};
                let mut matching=d.entries.iter().filter(|e|e.kind==kind &&
                    local_row_binding(&d.identity,e)==Some(child.receipt));
                if let Some(e)=matching.next(){
                    if matching.next().is_some() || child.first!=e.first || child.rows!=e.rows
                        || child.version!=d.identity.version || child.bytes!=u64::from(e.len)
                        || child.content!=e.sha || child.proof!=e.proof ||
                        (kind==Kind::RowNode&&e.id>=parent) || !visited.insert((kind,e.id)){return None}
                    let bytes=local(kind,e.id)?;
                    if !d.verifies_payload(kind,e.id,&bytes){return None}
                    if kind==Kind::RowNode{
                        let next=node.child_node(ordinal,child.receipt,&bytes)?;
                        visit(d,&next,e.id,visited,old,frontier,local,verify_prior)?;
                    }else{
                        RowLeaf::decode(&bytes,d.identity.scope,d.identity.field,d.identity.version,
                            e.first,e.rows,e.proof)?;
                        append_peak(d.identity.field,frontier,Peak{first:e.first,rows:e.rows,digest:e.proof})?;
                    }
                }else{
                    let prior=d.prior_row(child.receipt)?;
                    if child.first!=prior.first || child.rows!=prior.rows || child.version!=prior.version
                        || child.bytes!=u64::from(prior.len)|| child.content!=prior.sha||child.proof!=prior.proof
                        || !old.insert(child.receipt) || !verify_prior(prior){return None}
                    if (kind==Kind::RowLeaf && (prior.rows!=SEGMENT || prior.semantic!=prior.proof))
                        || (kind==Kind::RowNode && prior.proof!=prior.sha) {return None}
                    append_peak(d.identity.field,frontier,Peak{first:prior.first,rows:prior.rows,
                        digest:prior.semantic})?;
                }
            }
            Some(())
        }
        visit(self,&root,self.row_node,&mut visited,&mut old,&mut frontier,&mut local,&mut verify_prior)?;
        if visited.len()!=self.entries.iter().filter(|e|e.kind!=Kind::MemberPage).count()
            || old.len()!=self.prior.len() || frontier!=self.peaks{return None}
        Some(())
    }
    /// Verify actual compacted current member pages and every exact local edge.
    /// The original retained pack authority must verify each prior reference.
    pub(super) fn verify_member_graph(&self,mut load:impl FnMut(u16)->Option<Vec<u8>>,
            verify_prior:impl FnMut(&MemberPriorRef)->bool)->Option<()> {
        let id=&self.identity;let link=Link::decode_local_root(&self.member_link)?;
        let mut pages=Vec::new();
        for e in self.entries.iter().filter(|e|e.kind==Kind::MemberPage){
            let bytes=load(e.id)?;
            if !self.verifies_payload(Kind::MemberPage,e.id,&bytes){return None}
            let page=Page::decode(&bytes,id.scope,id.version,id.intent,e.id,e.sha)?;
            if id.parent_pack.is_some()&&page.has_legacy_import(){return None}
            pages.push(page);
        }
        member_page::verify_local_graph(id.scope,id.version,id.intent,&pages,&link,verify_prior)
    }
    /// Collect only the actually root-reachable prior receipt edges after the
    /// original local row/member graph checks. A successful callback attests
    /// the original accepted prior range/semantic identity, never a new grant.
    #[cfg(test)]
    pub(super) fn verify_dependencies(&self, mut load: impl FnMut(Kind,u16)->Option<Vec<u8>>,
            mut verify: impl FnMut(DependencyReference<'_>)->bool) -> Option<DirectDependencies> {
        let mut rows = BTreeSet::new();
        let mut members = BTreeSet::new();
        let row = load(Kind::RowNode, self.row_node)?;
        self.verify_row_graph(&row, &mut load, |prior| {
            if !verify(DependencyReference::Row(prior)) { return false; }
            rows.insert(prior.clone())
        })?;
        self.verify_member_graph(|page| load(Kind::MemberPage,page), |prior| {
            if !verify(DependencyReference::Member(prior)) { return false; }
            members.insert(prior.clone())
        })?;
        Some(DirectDependencies { parent_pack: self.identity.parent_pack, rows, members })
    }

    /// Lookup a prior node only after caller's original accepted receipt/index/range verifier.
    pub(super) fn prior_row(&self,token:Hash)->Option<&PriorRow>{
        let mut hits=self.prior.iter().filter(|p|p.binding(self.identity.scope,self.identity.field)==token);
        let first=hits.next()?;if hits.next().is_some(){return None}Some(first)
    }
}

/// Build only after authoritative independent row proof and COW page plan exist. Payloads
/// must be in their original canonical kind/id order; no sorting or padded bytes are added.
pub(super) fn build(identity:Identity,peaks:Vec<Peak>,row_node:u16,member_link:&Link,
        payloads:&[Payload],prior:Vec<PriorRow>,verify_prior:impl FnMut(&PriorRow)->bool,
        verify_member_prior:impl FnMut(&MemberPriorRef)->bool)->Option<(Vec<u8>,Seal)> {
    if !(2..=MAX_ENTRIES).contains(&payloads.len())||prior.len()>MAX_PRIOR{return None}
    let member_link=member_link.local_root_bytes()?;
    // Header, including optional parent, canonical frontier and local member root link.
    let index_len=MAGIC.len()+32+32+4+8*4+32+32+1+
        if identity.parent_pack.is_some(){32}else{0};
    let index_len=index_len.checked_add(2+peaks.len().checked_mul(48)?+2+2+member_link.len()+2)?
        .checked_add(payloads.len().checked_mul(95)?)?.checked_add(2+prior.len().checked_mul(196)?)?;
    if index_len>MAX_INDEX{return None}
    let mut offset=index_len as u64;
    let mut entries=Vec::with_capacity(payloads.len());
    for p in payloads {
        if p.bytes.is_empty()||p.bytes.len()>MAX_PAYLOAD{return None}
        let len=u32::try_from(p.bytes.len()).ok()?;
        entries.push(Entry{kind:p.kind,id:p.id,first:p.first,rows:p.rows,offset,len,sha:digest(&p.bytes),proof:p.proof});
        offset=offset.checked_add(u64::from(len))?;
        if offset>MAX_PACK as u64{return None}
    }
    let d=Directory{identity:identity.clone(),peaks,row_node,member_link,entries,prior};
    let index=d.encode()?;
    let link=Link::decode_local_root(&d.member_link)?;
    let row=payloads.iter().find(|p|p.kind==Kind::RowNode&&p.id==row_node)?;
    let member=payloads.iter().find(|p|p.kind==Kind::MemberPage&&Some(p.id)==link.local_page())?;
    d.verify_roots(&row.bytes,&member.bytes)?;
    d.verify_row_graph(&row.bytes,|kind,id|payloads.iter().find(|p|p.kind==kind&&p.id==id)
        .map(|p|p.bytes.clone()),verify_prior)?;
    d.verify_member_graph(|page|payloads.iter().find(|p|p.kind==Kind::MemberPage&&p.id==page)
        .map(|p|p.bytes.clone()),verify_member_prior)?;
    let index_sha=digest(&index);
    let mut pack=Vec::with_capacity(offset as usize);pack.extend_from_slice(&index);
    for p in payloads{pack.extend_from_slice(&p.bytes);}
    let object_sha=digest(&pack);
    Some((pack,Seal{identity,index_bytes:index_len.try_into().ok()?,index_sha,
        object_bytes:offset.try_into().ok()?,object_sha}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::{hierarchical_extent::Child,member_page::Plan,member_root::Member,segment_tree_seal::SegmentTreeSeal};
    fn fixture_at(version:u64) -> (Identity,Vec<Peak>,Link,Vec<Payload>) {
        let scope=digest(b"ordinary synthetic original scope");let intent=digest(b"current accepted intent");
        let field=7;let rows=2;
        let mut row=SegmentTreeSeal::new(field,rows).unwrap();row.push(None).unwrap();row.push(None).unwrap();
        let row_root=row.finish().unwrap().digest();
        let mut h=Sha256::new();h.update(b"pangrova.lance.managed-blob.segment.v3\0");
        h.update((field as u32).to_be_bytes());h.update(0_u64.to_be_bytes());h.update(2_u32.to_be_bytes());
        h.update([0,0]);let proof=h.finalize().into();
        let peaks=vec![Peak{first:0,rows,digest:proof}];
        assert_eq!(semantic_row_root(field as u32,rows,&peaks),Some(row_root));
        let m=Member{relative_path:"data/item.lance".into(),role:3,created_version:version,
            created_intent:intent,size:100,receipt:digest(b"test original exact receipt")};
        let mut pages=Plan::new(scope,version,intent,MAX_PACK).unwrap();
        let link=pages.insert(None,&m,&[]).unwrap();
        let (compacted,link)=pages.finalize(&link).unwrap();
        let member_root=member_root::commitment_for(scope,version,intent,1,100,link.root_digest().unwrap()).unwrap();
        let identity=Identity{scope,intent,field:field as u32,version,rows,members:1,member_bytes:100,
            row_root,member_root,parent_pack:None};
        let leaf=RowLeaf{scope,field:field as u32,version,first:0,facts:vec![None,None]}.encode().unwrap();
        let e=Entry{kind:Kind::RowLeaf,id:0,first:0,rows,offset:0,len:leaf.len() as u32,sha:digest(&leaf),proof};
        let extent=Extent{scope,field:field as u32,version,level:1,first:0,rows,children:vec![Child{
            first:0,rows,version,bytes:u64::from(e.len),receipt:local_row_binding(&identity,&e).unwrap(),content:e.sha,proof}]};
        let root=extent.encode().unwrap();
        let mut payloads=vec![Payload{kind:Kind::RowLeaf,id:0,first:0,rows,bytes:leaf,proof},
            Payload{kind:Kind::RowNode,id:0,first:0,rows,proof:digest(&root),bytes:root}];
        for (i,bytes) in compacted.into_iter().enumerate(){
            payloads.push(Payload{kind:Kind::MemberPage,id:i as u16,first:0,rows:0,proof:digest(&bytes),bytes});
        }
        (identity,peaks,link,payloads)
    }
    fn fixture()->(Identity,Vec<Peak>,Link,Vec<Payload>){fixture_at(2)}
    #[test]
    fn direct_version_one_pack_only_has_current_members_and_no_parent() {
        let (id,peaks,link,payloads)=fixture_at(1);
        let (pack,seal)=build(id.clone(),peaks.clone(),0,&link,&payloads,vec![],|_|false,|_|false).unwrap();
        let directory=Directory::verify(&pack[..seal.index_bytes as usize],&seal).unwrap();
        assert_eq!(directory.identity.version,1);assert!(directory.identity.parent_pack.is_none());
        assert!(directory.prior.is_empty());assert_eq!(directory.identity.members,1);
        let mut wrong=id.clone();wrong.parent_pack=Some(digest(b"invented prior"));
        assert!(build(wrong,peaks.clone(),0,&link,&payloads,vec![],|_|false,|_|false).is_none());
        let mut wrong=id.clone();wrong.rows=4097;assert!(!wrong.valid());
        assert!(build(wrong,peaks.clone(),0,&link,&payloads,vec![],|_|false,|_|false).is_none());
        let mut wrong=id.clone();wrong.members=257;assert!(!wrong.valid());
        let mut wrong=id.clone();wrong.member_bytes=256*1024*1024+1;assert!(!wrong.valid());
        let mut wrong=id;wrong.version=0;
        assert!(build(wrong,peaks,0,&link,&payloads,vec![],|_|false,|_|false).is_none());
    }
    #[test]
    fn both_roots_exact_index_ranges_and_aggregate_limit() {
        let (id,peaks,link,payloads)=fixture();
        let (pack,seal)=build(id.clone(),peaks.clone(),0,&link,&payloads,vec![],|_|false,|_|false).unwrap();
        let directory=Directory::verify(&pack[..seal.index_bytes as usize],&seal).unwrap();
        assert_eq!(digest(&pack),seal.object_sha);
        let range=|kind,id| {let r=directory.range(kind,id).unwrap();&pack[r.start as usize..r.end as usize]};
        assert!(directory.verify_roots(range(Kind::RowNode,0),range(Kind::MemberPage,0)).is_some());
        assert!(directory.verify_row_graph(range(Kind::RowNode,0),|kind,id|Some(range(kind,id).to_vec()),|_|false).is_some());
        assert!(directory.verify_row_graph(range(Kind::RowNode,0),|_,_|None,|_|false).is_none());
        assert!(Directory::verify(&pack[..seal.index_bytes as usize-1],&seal).is_none());
        let mut wrong=seal.clone();wrong.identity.intent=[0;32];
        assert!(Directory::verify(&pack[..seal.index_bytes as usize],&wrong).is_none());
        let mut wrong=id.clone();wrong.row_root=[0;32];
        assert!(build(wrong,peaks.clone(),0,&link,&payloads,vec![],|_|false,|_|false).is_none());
        let mut wrong=id.clone();wrong.member_root=[0;32];
        assert!(build(wrong,peaks.clone(),0,&link,&payloads,vec![],|_|false,|_|false).is_none());
        let mut extra=payloads.clone();extra.insert(1,Payload{kind:Kind::RowLeaf,id:1,..payloads[0].clone()});
        assert!(build(id.clone(),peaks.clone(),0,&link,&extra,vec![],|_|false,|_|false).is_none());
        let oversized=(0..17).map(|id|Payload{kind:Kind::RowLeaf,id,first:0,rows:1,
            bytes:vec![0;MAX_PAYLOAD],proof:[0;32]}).collect::<Vec<_>>();
        assert!(build(id,peaks,0,&link,&oversized,vec![],|_|false,|_|false).is_none());
    }
    #[test]
    fn structurally_bounded_frontier_does_not_widen_legacy() {
        let peak=Peak{first:0,rows:MAX_ROWS,digest:[5;32]};
        assert!(semantic_row_root(7,MAX_ROWS,&[peak]).is_some());
        assert!(semantic_row_root(7,MAX_ROWS+1,&[peak]).is_none());
        assert!(semantic_row_root(7,MAX_ROWS,&[Peak{first:1,..peak}]).is_none());
        assert!(SegmentTreeSeal::new(7,4097).is_none());
    }
    #[test]
    fn complete_prior_leaf_requires_original_range_and_continues_semantic_root() {
        let (mut identity,_,link,mut payloads)=fixture();
        let field=identity.field;
        identity.rows=257;
        identity.parent_pack=Some(digest(b"accepted prior pack fixture"));
        let leaf_proof=|first:u64,count:u32| {
            let mut h=Sha256::new();h.update(b"pangrova.lance.managed-blob.segment.v3\0");h.update(field.to_be_bytes());
            h.update(first.to_be_bytes());h.update(count.to_be_bytes());h.update(vec![0;count as usize]);h.finalize().into()
        };
        let a=leaf_proof(0,256);let b=leaf_proof(256,1);
        let peaks=vec![Peak{first:0,rows:256,digest:a},Peak{first:256,rows:1,digest:b}];
        assert_eq!(frontier_from_leaves(field,257,&peaks),Some(peaks.clone()));
        identity.row_root=semantic_row_root(field,257,&peaks).unwrap();
        let mut original=SegmentTreeSeal::new(field as i32,257).unwrap();
        for _ in 0..257 {original.push(None).unwrap();}
        assert_eq!(identity.row_root,original.finish().unwrap().digest());
        let prior=PriorRow{receipt:digest(b"original exact old fixture receipt"),intent:digest(b"previous intent"),
            version:1,offset:100,len:11,first:0,rows:256,sha:digest(b"old payload"),proof:a,semantic:a};
        payloads[0].first=256;payloads[0].rows=1;payloads[0].proof=b;
        payloads[0].bytes=RowLeaf{scope:identity.scope,field,version:identity.version,first:256,facts:vec![None]}.encode().unwrap();
        let entry=Entry{kind:Kind::RowLeaf,id:0,first:256,rows:1,offset:0,len:payloads[0].bytes.len() as u32,
            sha:digest(&payloads[0].bytes),proof:b};
        let extent=Extent{scope:identity.scope,field,version:identity.version,level:1,first:0,rows:257,
            children:vec![Child{first:0,rows:256,version:1,bytes:u64::from(prior.len),
                receipt:prior.binding(identity.scope,field),content:prior.sha,proof:a},
            Child{first:256,rows:1,version:identity.version,bytes:u64::from(entry.len),
                receipt:local_row_binding(&identity,&entry).unwrap(),content:entry.sha,proof:b}]};
        payloads[1].rows=257;payloads[1].bytes=extent.encode().unwrap();payloads[1].proof=digest(&payloads[1].bytes);
        let pair=build(identity.clone(),peaks.clone(),0,&link,&payloads,vec![prior.clone()],|p|p==&prior,|_|false).unwrap();
        let d=Directory::verify(&pair.0[..pair.1.index_bytes as usize],&pair.1).unwrap();
        assert_eq!(d.prior_row(prior.binding(identity.scope,field)),Some(&prior));
        assert!(build(identity.clone(),peaks.clone(),0,&link,&payloads,vec![prior.clone()],|_|false,|_|false).is_none());
        // Equal independent directory/row link but a different semantic prefix is not a valid tree.
        let wrong=PriorRow{semantic:[0;32],..prior.clone()};
        assert!(build(identity.clone(),peaks.clone(),0,&link,&payloads,vec![wrong],|_|true,|_|false).is_none());
        assert!(build(identity,peaks,0,&link,&payloads,vec![prior.clone(),prior],|_|true,|_|false).is_none());
    }

    #[test]
    fn actual_row_leaf_canonical_null_and_empty_recompute_same_original_v3() {
        let scope=digest(b"source");let empty=digest(b"");let body=digest(b"actual");
        let leaf=RowLeaf{scope,field:7,version:3,first:0,facts:vec![None,Some((0,empty)),Some((6,body))]};
        let proof=leaf.semantic().unwrap();
        let mut original=SegmentTreeSeal::new(7,3).unwrap();original.push(None).unwrap();
        original.push(Some((0,&empty))).unwrap();original.push(Some((6,&body))).unwrap();
        assert_eq!(semantic_row_root(7,3,&[Peak{first:0,rows:3,digest:proof}]),Some(original.finish().unwrap().digest()));
        let bytes=leaf.encode().unwrap();
        assert_eq!(RowLeaf::decode(&bytes,scope,7,3,0,3,proof),Some(leaf.clone()));
        assert!(RowLeaf::decode(&bytes,scope,7,2,0,3,proof).is_none());
        assert!(RowLeaf::decode(&bytes,scope,7,3,0,2,proof).is_none());
        assert!(RowLeaf::decode(&bytes,scope,7,3,0,3,[0;32]).is_none());
        let mut changed=leaf.clone();changed.facts[0]=Some((0,empty));
        assert_ne!(changed.semantic(),Some(proof));
        assert!(RowLeaf::decode(&changed.encode().unwrap(),scope,7,3,0,3,proof).is_none());
    }

}
