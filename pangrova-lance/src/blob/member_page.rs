//! Bounded compressed sparse member nodes and immutable pages.
//! Structural profile evidence only; not an admitted provider read.
//! Original receipt/range authority is supplied by the accepted pack owner.
use super::member_root::{self as proof, Hash, Member};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const MAGIC: &[u8] = b"pangrova.lance.managed-blob.member-page.candidate.v1\0";
const DEPTH: u16 = 256;
const MAX_PAGES: usize = 64;
const MAX_NODES: usize = 32;
const MAX_PAGE: usize = 64 * 1024;
const MAX_PACK: usize = 1024 * 1024;
const MAX_PRIOR_PAGES: usize = 128;

fn digest(bytes:&[u8])->Hash { Sha256::digest(bytes).into() }
fn masked(mut key:Hash,depth:u16)->Hash {
    for d in usize::from(depth)..256 { key[d/8]&=!(128>>(d%8)); }
    key
}
fn common(a:Hash,b:Hash,limit:u16)->u16 {
    (0..limit).find(|&d|proof::bit(&a,d as usize)!=proof::bit(&b,d as usize)).unwrap_or(limit)
}
fn lift(prefix:Hash,depth:u16,hash:Hash,at:u16)->Option<Hash> {
    if depth>DEPTH || at>depth { return None; }
    let e=proof::empties();let mut h=hash;
    for d in (usize::from(at)..usize::from(depth)).rev() {
        h=if proof::bit(&prefix,d) {proof::branch(d,e[d+1],h)}
            else {proof::branch(d,h,e[d+1])};
    }
    Some(h)
}

#[derive(Clone,Debug,PartialEq,Eq)]
enum Location {
    Local { page:u16,slot:u16 },
    Prior { receipt:Hash,version:u64,offset:u64,bytes:u32,page_sha:Hash,page:u16,slot:u16 },
}
/// Original prior immutable node reference. The caller must resolve and authenticate
/// this exact old receipt/range and prove reachability from its accepted prior root.
#[derive(Clone,Debug,PartialEq,Eq,PartialOrd,Ord)]
pub(super) struct MemberPriorRef {
    pub scope:Hash,pub receipt:Hash,pub version:u64,pub offset:u64,pub bytes:u32,
    pub page_sha:Hash,pub page:u16,pub slot:u16,pub prefix:Hash,pub depth:u16,
    pub tree:Hash,pub content:Hash,
}
#[derive(Clone,Debug,PartialEq,Eq)]
pub(super) struct Link { prefix:Hash,depth:u16,tree:Hash,content:Hash,location:Location }
#[derive(Clone,Debug,PartialEq,Eq)]
enum Node { Leaf(Member), LegacyLeaf(Member), Branch { depth:u16,left:Link,right:Link } }

struct Cursor<'a>{bytes:&'a[u8],at:usize}
impl<'a> Cursor<'a> {
    fn take(&mut self,n:usize)->Option<&'a[u8]> {let end=self.at.checked_add(n)?;let x=self.bytes.get(self.at..end)?;self.at=end;Some(x)}
    fn u8(&mut self)->Option<u8>{Some(self.take(1)?[0])}
    fn u16(&mut self)->Option<u16>{Some(u16::from_be_bytes(self.take(2)?.try_into().ok()?))}
    fn u32(&mut self)->Option<u32>{Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))}
    fn u64(&mut self)->Option<u64>{Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))}
    fn hash(&mut self)->Option<Hash>{self.take(32)?.try_into().ok()}
    fn end(&self)->bool{self.at==self.bytes.len()}
}
impl Link {
    fn canonical(&self)->bool {
        self.depth<=DEPTH && self.prefix==masked(self.prefix,self.depth) && match &self.location {
            Location::Local{page,slot} => (*page as usize)<MAX_PAGES && (*slot as usize)<MAX_NODES,
            Location::Prior{version,offset,bytes,page,slot,..} => *version>0 && *bytes>0
                && *bytes as usize<=MAX_PAGE && offset.checked_add(u64::from(*bytes)).is_some()
                && (*page as usize)<MAX_PAGES && (*slot as usize)<MAX_NODES,
        }
    }
    fn encode(&self,out:&mut Vec<u8>)->Option<()> {
        if !self.canonical(){return None}
        out.extend_from_slice(&self.prefix);out.extend_from_slice(&self.depth.to_be_bytes());
        out.extend_from_slice(&self.tree);out.extend_from_slice(&self.content);
        match &self.location {
            Location::Local{page,slot}=>{out.push(1);out.extend_from_slice(&page.to_be_bytes());out.extend_from_slice(&slot.to_be_bytes());}
            Location::Prior{receipt,version,offset,bytes,page_sha,page,slot}=>{
                out.push(2);out.extend_from_slice(receipt);out.extend_from_slice(&version.to_be_bytes());
                out.extend_from_slice(&offset.to_be_bytes());out.extend_from_slice(&bytes.to_be_bytes());
                out.extend_from_slice(page_sha);out.extend_from_slice(&page.to_be_bytes());out.extend_from_slice(&slot.to_be_bytes());
            }
        }
        Some(())
    }
    fn decode(c:&mut Cursor<'_>)->Option<Self> {
        let prefix=c.hash()?;let depth=c.u16()?;let tree=c.hash()?;let content=c.hash()?;
        let location=match c.u8()? {
            1=>Location::Local{page:c.u16()?,slot:c.u16()?},
            2=>Location::Prior{receipt:c.hash()?,version:c.u64()?,offset:c.u64()?,bytes:c.u32()?,
                page_sha:c.hash()?,page:c.u16()?,slot:c.u16()?},
            _=>return None,
        };
        let link=Self{prefix,depth,tree,content,location};link.canonical().then_some(link)
    }
    pub(super) fn root_digest(&self)->Option<Hash>{lift(self.prefix,self.depth,self.tree,0)}
    pub(super) fn local_root_bytes(&self) -> Option<Vec<u8>> {
        if !matches!(self.location, Location::Local{..}) { return None; }
        let mut out=Vec::new();self.encode(&mut out)?;Some(out)
    }
    pub(super) fn decode_local_root(bytes: &[u8]) -> Option<Self> {
        let mut c=Cursor{bytes,at:0};let link=Self::decode(&mut c)?;
        (c.end() && matches!(link.location,Location::Local{..}) && link.local_root_bytes()?==bytes).then_some(link)
    }
    fn prior_reference(&self,scope:Hash)->Option<MemberPriorRef>{
        match self.location {
            Location::Prior{receipt,version,offset,bytes,page_sha,page,slot}=>Some(MemberPriorRef{
                scope,receipt,version,offset,bytes,page_sha,page,slot,prefix:self.prefix,depth:self.depth,
                tree:self.tree,content:self.content}),
            _=>None,
        }
    }
    pub(super) fn local_page(&self) -> Option<u16> {
        match self.location { Location::Local{page,..} => Some(page), _=>None }
    }
}
impl Node {
    fn semantic(&self,scope:Hash)->Option<(Hash,u16,Hash)> {
        match self {
            Self::Leaf(m)|Self::LegacyLeaf(m)=>Some((proof::key(scope,&m.relative_path)?,DEPTH,proof::leaf(scope,m)?)),
            Self::Branch{depth,left,right}=>{
                if *depth>=DEPTH || left.depth<=*depth || right.depth<=*depth
                    || common(left.prefix,right.prefix,*depth+1)!=*depth
                    || proof::bit(&left.prefix,*depth as usize) || !proof::bit(&right.prefix,*depth as usize)
                    || !left.canonical() || !right.canonical(){return None}
                Some((masked(left.prefix,*depth),*depth,proof::branch(*depth as usize,
                    lift(left.prefix,left.depth,left.tree,*depth+1)?,
                    lift(right.prefix,right.depth,right.tree,*depth+1)?)))
            }
        }
    }
    fn encode(&self,scope:Hash)->Option<Vec<u8>> {
        self.semantic(scope)?;let mut out=Vec::new();
        match self {
            Self::Leaf(m)|Self::LegacyLeaf(m)=>{
                out.push(if matches!(self,Self::LegacyLeaf(_)){3}else{1});out.extend_from_slice(&(m.relative_path.len() as u16).to_be_bytes());
                out.extend_from_slice(m.relative_path.as_bytes());out.push(m.role);
                out.extend_from_slice(&m.created_version.to_be_bytes());out.extend_from_slice(&m.created_intent);
                out.extend_from_slice(&m.size.to_be_bytes());out.extend_from_slice(&m.receipt);
            }
            Self::Branch{depth,left,right}=>{out.push(2);out.extend_from_slice(&depth.to_be_bytes());
                left.encode(&mut out)?;right.encode(&mut out)?;}
        }
        Some(out)
    }
    fn decode(scope:Hash,bytes:&[u8])->Option<Self> {
        let mut c=Cursor{bytes,at:0};
        let n=match c.u8()? {
            kind @ (1|3)=>{let len=c.u16()? as usize;let relative_path=std::str::from_utf8(c.take(len)?).ok()?.to_string();
                let member=Member{relative_path,role:c.u8()?,created_version:c.u64()?,created_intent:c.hash()?,
                    size:c.u64()?,receipt:c.hash()?};
                if kind==3 {Self::LegacyLeaf(member)}else{Self::Leaf(member)}}
            2=>Self::Branch{depth:c.u16()?,left:Link::decode(&mut c)?,right:Link::decode(&mut c)?},
            _=>return None,
        };
        if !c.end(){return None}n.semantic(scope)?;Some(n)
    }
}
#[derive(Clone,Debug)]
pub(super) struct Page { scope:Hash,version:u64,intent:Hash,index:u16,nodes:Vec<Node> }
impl Page {
    fn encode(&self)->Option<Vec<u8>> {
        if self.version==0 || self.index as usize>=MAX_PAGES || self.nodes.is_empty() || self.nodes.len()>MAX_NODES {return None}
        let mut out=Vec::new();out.extend_from_slice(MAGIC);out.extend_from_slice(&self.scope);
        out.extend_from_slice(&self.version.to_be_bytes());out.extend_from_slice(&self.intent);
        out.extend_from_slice(&self.index.to_be_bytes());
        out.extend_from_slice(&(self.nodes.len() as u16).to_be_bytes());
        for (slot,node) in self.nodes.iter().enumerate() {
            match node {
                Node::Leaf(m) if m.created_version!=self.version || m.created_intent!=self.intent=>return None,
                Node::LegacyLeaf(m) if m.created_version>=self.version=>return None,
                Node::Branch{left,right,..}=>for link in [left,right] {
                    match &link.location {
                        Location::Local{page,slot:other} if *page>self.index || (*page==self.index && *other as usize>=slot)=>return None,
                        Location::Prior{version,..} if *version>=self.version=>return None,
                        _=>{}
                    }
                },
                _=>{}
            }
            let bytes=node.encode(self.scope)?;out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            out.extend_from_slice(&bytes);
            if out.len()>MAX_PAGE{return None}
        }
        Some(out)
    }
    pub(super) fn decode(bytes:&[u8],scope:Hash,version:u64,intent:Hash,index:u16,expected:Hash)->Option<Self> {
        if bytes.len()>MAX_PAGE || digest(bytes)!=expected{return None}
        let mut c=Cursor{bytes:bytes.strip_prefix(MAGIC)?,at:0};
        if c.hash()?!=scope || c.u64()?!=version || c.hash()?!=intent || c.u16()?!=index{return None}
        let count=c.u16()? as usize;if count==0 || count>MAX_NODES{return None}
        let mut nodes=Vec::with_capacity(count);
        for _ in 0..count {let len=c.u32()? as usize;nodes.push(Node::decode(scope,c.take(len)?)?);}
        let page=Self{scope,version,intent,index,nodes};
        (c.end() && page.encode()?==bytes).then_some(page)
    }
    fn link(&self,slot:u16)->Option<Link> {
        let node=self.nodes.get(slot as usize)?;let (prefix,depth,tree)=node.semantic(self.scope)?;
        Some(Link{prefix,depth,tree,content:digest(&node.encode(self.scope)?),
            location:Location::Local{page:self.index,slot}})
    }
    pub(super) fn has_legacy_import(&self)->bool { self.nodes.iter().any(|n|matches!(n,Node::LegacyLeaf(_))) }
    pub(super) fn verifies_root(&self,link:&Link)->bool {
        match &link.location { Location::Local{page,slot}=>*page==self.index && self.matches(*slot,link),
            _=>false }
    }
    fn matches(&self,slot:u16,link:&Link)->bool {
        self.link(slot).is_some_and(|l|l.prefix==link.prefix && l.depth==link.depth
            && l.tree==link.tree && l.content==link.content)
    }
}

/// Exact old immutable page observation. The actual caller must supply the
/// original accepted outer receipt; this fixture never issues one.
#[derive(Clone)]
pub(super) struct PriorPage { receipt:Hash,offset:u64,bytes:u32,page_sha:Hash,page:Page }
impl PriorPage {
    pub(super) fn reopen(receipt:Hash,offset:u64,bytes:&[u8],scope:Hash,version:u64,intent:Hash,index:u16,
            expected:Hash)->Option<Self> {
        if offset.checked_add(bytes.len() as u64)? > MAX_PACK as u64 {return None}
        Some(Self{receipt,offset,bytes:bytes.len().try_into().ok()?,page_sha:expected,
            page:Page::decode(bytes,scope,version,intent,index,expected)?})
    }
    pub(super) fn has_legacy_import(&self)->bool{self.page.has_legacy_import()}
    pub(super) fn verifies_prior(&self,expected:&MemberPriorRef)->bool {
        if self.page.scope!=expected.scope||self.receipt!=expected.receipt||self.page.version!=expected.version
            ||self.offset!=expected.offset||self.bytes!=expected.bytes||self.page_sha!=expected.page_sha
            ||self.page.index!=expected.page{return false}
        self.page.link(expected.slot).is_some_and(|actual|actual.prefix==expected.prefix
            &&actual.depth==expected.depth&&actual.tree==expected.tree&&actual.content==expected.content)
    }
    fn prior_link(&self,link:&Link,slot:u16)->Option<Link> {
        if !self.page.matches(slot,link){return None}
        Some(Link{location:Location::Prior{receipt:self.receipt,version:self.page.version,
            offset:self.offset,bytes:self.bytes,page_sha:self.page_sha,page:self.page.index,slot},..link.clone()})
    }
}
pub(super) fn retain(root:&Link,pages:&[PriorPage],receipt:Hash,scope:Hash,version:u64,intent:Hash)->Option<Link> {
    let Location::Local{page,slot}=root.location else{return None};
    let mut sources=pages.iter().filter(|p|p.page.index==page && p.receipt==receipt
        && p.page.scope==scope && p.page.version==version && p.page.intent==intent);
    let prior=sources.next()?;
    if sources.next().is_some(){return None}
    prior.prior_link(root,slot)
}

/// Verify every bounded root-reachable local child against its actual typed page/slot.
/// Only a distinct original accepted verifier may attest a prior reference.
pub(super) fn verify_local_graph(scope:Hash,version:u64,intent:Hash,pages:&[Page],root:&Link,
        mut verify_prior:impl FnMut(&MemberPriorRef)->bool)->Option<()> {
    if pages.is_empty()||pages.len()>MAX_PAGES{return None}
    for (i,page) in pages.iter().enumerate(){
        if page.scope!=scope||page.version!=version||page.intent!=intent||page.index as usize!=i{
            return None
        }
        page.encode()?;
    }
    if !matches!(root.location,Location::Local{..}){return None}
    let mut local=BTreeSet::new();let mut previous=BTreeSet::new();
    fn visit(link:&Link,scope:Hash,version:u64,pages:&[Page],local:&mut BTreeSet<(u16,u16)>,
            previous:&mut BTreeSet<(Hash,u64,u16,u16)>,verify_prior:&mut impl FnMut(&MemberPriorRef)->bool)->Option<()> {
        match link.location {
            Location::Local{page,slot}=>{
                let p=pages.get(page as usize)?;
                if !p.matches(slot,link)||!local.insert((page,slot)){return None}
                if let Node::Branch{left,right,..}=p.nodes.get(slot as usize)? {
                    visit(left,scope,version,pages,local,previous,verify_prior)?;
                    visit(right,scope,version,pages,local,previous,verify_prior)?;
                }
            }
            Location::Prior{receipt,version:old_version,page,slot,..}=>{
                let exact=link.prior_reference(scope)?;
                if old_version>=version||!previous.insert((receipt,old_version,page,slot))
                    ||!verify_prior(&exact){return None}
            }
        }
        Some(())
    }
    visit(root,scope,version,pages,&mut local,&mut previous,&mut verify_prior)?;
    (local.len()==pages.iter().map(|p|p.nodes.len()).sum::<usize>()).then_some(())
}

/// Discover only the older references reachable from one exact retained node.
/// The caller has already reopened all local pages of that accepted pack;
/// unrelated siblings/roots in the same pack are deliberately not traversed.
/// This returns coordinates, never an authorization or proof of the older bytes.
pub(super) fn retained_subtree_references(expected:&MemberPriorRef,accepted_root:&Link,
        pages:&[PriorPage])->Option<Vec<MemberPriorRef>>{
    let mut candidates=pages.iter().filter(|p|p.verifies_prior(expected));
    let root=candidates.next()?;
    if candidates.next().is_some(){return None}
    let scope=root.page.scope;let version=root.page.version;let intent=root.page.intent;let receipt=root.receipt;
    let link=root.page.link(expected.slot)?;
    // Verify the precise ancestor-root path to this local node. An older
    // external subtree cannot establish reachability of a local page in this pack.
    let mut cursor=accepted_root.clone();let mut path=BTreeSet::new();
    loop{
        let Location::Local{page,slot}=cursor.location else{return None};
        let mut candidates=pages.iter().filter(|p|p.receipt==receipt&&p.page.scope==scope
            &&p.page.version==version&&p.page.intent==intent&&p.page.index==page);
        let p=candidates.next()?;
        if candidates.next().is_some()||!p.page.matches(slot,&cursor)||!path.insert((page,slot))
            ||link.depth<cursor.depth||masked(link.prefix,cursor.depth)!=cursor.prefix{return None}
        if cursor==link{break}
        let Node::Branch{depth,left,right}=p.page.nodes.get(slot as usize)? else{return None};
        if link.depth<=*depth||path.len()>DEPTH as usize{return None}
        cursor=if proof::bit(&link.prefix,*depth as usize){right.clone()}else{left.clone()};
    }
    let mut visited=BTreeSet::new();let mut prior=BTreeSet::new();
    fn visit(link:&Link,scope:Hash,version:u64,intent:Hash,receipt:Hash,pages:&[PriorPage],
            visited:&mut BTreeSet<(u16,u16)>,prior:&mut BTreeSet<MemberPriorRef>)->Option<()>{
        match link.location{
            Location::Local{page,slot}=>{
                let mut candidates=pages.iter().filter(|p|p.receipt==receipt&&p.page.scope==scope
                    &&p.page.version==version&&p.page.intent==intent&&p.page.index==page);
                let p=candidates.next()?;
                if candidates.next().is_some()||!p.page.matches(slot,link)||!visited.insert((page,slot))
                    ||visited.len()>MAX_PAGES*MAX_NODES{return None}
                if let Node::Branch{left,right,..}=p.page.nodes.get(slot as usize)?{
                    visit(left,scope,version,intent,receipt,pages,visited,prior)?;
                    visit(right,scope,version,intent,receipt,pages,visited,prior)?;
                }
            }
            Location::Prior{version:older,..}=>{
                if older>=version||!prior.insert(link.prior_reference(scope)?)||prior.len()>MAX_PAGES*MAX_NODES{
                    return None
                }
            }
        }
        Some(())
    }
    visit(&link,scope,version,intent,receipt,pages,&mut visited,&mut prior)?;
    Some(prior.into_iter().collect())
}

/// One immutable directory context. A retained receipt is the original accepted
/// pack, not the current pack containing a reference to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SelectionContext {
    pub scope: Hash,
    pub version: u64,
    pub intent: Hash,
    pub receipt: Option<Hash>,
}

/// The caller must use its original exact pack authority to resolve these.
/// Local continuations are relative to this context, including in older packs.
/// A prior reference requires independently verified ancestor reachability.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum SelectionRequest {
    Local { context: SelectionContext, page: u16 },
    Prior(MemberPriorRef),
}

/// Decoded and authenticated immutable bytes from the caller's exact receipt
/// and directory entry. A retained result preserves the original outer receipt
/// and range identity; it cannot be substituted for the current local pack.
pub(super) enum SelectionPage {
    Current(Page),
    Retained(PriorPage),
}

impl SelectionPage {
    fn page(&self) -> &Page {
        match self {
            Self::Current(page) => page,
            Self::Retained(prior) => &prior.page,
        }
    }

    fn context(&self) -> SelectionContext {
        let page = self.page();
        SelectionContext { scope: page.scope, version: page.version, intent: page.intent,
            receipt: match self { Self::Current(_) => None, Self::Retained(p) => Some(p.receipt) } }
    }

    fn matches_request(&self, request: &SelectionRequest) -> bool {
        match request {
            SelectionRequest::Local { context, page } => self.context() == *context
                && self.page().index == *page,
            SelectionRequest::Prior(expected) => match self {
                Self::Retained(page) => page.verifies_prior(expected),
                Self::Current(_) => false,
            },
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SelectionRoot {
    pub scope: Hash,
    pub version: u64,
    pub intent: Hash,
    pub count: u64,
    pub bytes: u64,
    pub commitment: Hash,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SelectionBudget {
    // Measured distinct immutable page reads and encoded payload bytes. A
    // callback receives the remaining byte limit before submitting any read.
    pub pages: usize,
    pub bytes: usize,
}

pub(super) struct SelectedMember {
    pub member: Option<Member>,
    pub proof: proof::Proof,
    #[cfg(test)]
    pub read_pages: usize,
    #[cfg(test)]
    pub read_bytes: usize,
}

/// Walk only the exact root-to-key path and produce the original canonical
/// compressed sparse proof. No historical roster scan, no provider or grant
/// creation. None means unqualified/error; Some with member=None proves absence.
/// The callback must independently authenticate directory/range and prior
/// reachability, and refuse a read exceeding the supplied remaining bytes.
pub(super) fn select_member(root: SelectionRoot, root_link: &Link, path: &str, budget: SelectionBudget,
        mut read: impl FnMut(&SelectionRequest, usize) -> Option<SelectionPage>) -> Option<SelectedMember> {
    let key = proof::key(root.scope, path)?;
    let tree = root_link.root_digest()?;
    let max_nodes = usize::from(DEPTH) + 1;
    if !matches!(root_link.location, Location::Local { .. }) || !root_link.canonical()
        || proof::commitment_for(root.scope, root.version, root.intent, root.count, root.bytes, tree)
            != Some(root.commitment)
        || budget.pages == 0 || budget.pages > max_nodes || budget.bytes == 0
        || budget.bytes > max_nodes.checked_mul(MAX_PAGE)? {
        return None;
    }
    let mut context = SelectionContext { scope: root.scope, version: root.version, intent: root.intent,
        receipt: None };
    let mut link = root_link.clone();
    let mut cached: Option<SelectionPage> = None;
    let mut siblings = Vec::new();
    let mut previous_depth = None;
    let mut read_pages = 0usize;
    let mut read_bytes = 0usize;
    let member = loop {
        if previous_depth.is_some_and(|depth| link.depth <= depth) {
            return None;
        }
        previous_depth = Some(link.depth);
        let (request, slot) = match link.location {
            Location::Local { page, slot } => (SelectionRequest::Local { context, page }, slot),
            Location::Prior { version, slot, .. } => {
                if version >= context.version { return None; }
                (SelectionRequest::Prior(link.prior_reference(root.scope)?), slot)
            },
        };
        if !cached.as_ref().is_some_and(|page| page.matches_request(&request)) {
            if read_pages >= budget.pages || read_bytes >= budget.bytes { return None; }
            let remaining = budget.bytes.checked_sub(read_bytes)?;
            let page = read(&request, remaining)?;
            if !page.matches_request(&request) { return None; }
            let charged = page.page().encode()?.len();
            if charged > remaining { return None; }
            read_pages = read_pages.checked_add(1)?;
            read_bytes = read_bytes.checked_add(charged)?;
            cached = Some(page);
        }
        let current = cached.as_ref()?;
        if !current.page().matches(slot, &link) { return None; }
        context = current.context();
        let node = current.page().nodes.get(usize::from(slot))?;
        // A mismatch within a compressed edge proves the whole committed
        // subtree is the non-default sibling at the first differing bit.
        let split = common(link.prefix, key, link.depth);
        if split < link.depth {
            let sibling = lift(link.prefix, link.depth, link.tree, split + 1)?;
            siblings.push((split, sibling));
            break None;
        }
        match node {
            Node::Leaf(member) | Node::LegacyLeaf(member) => {
                // A path hash match is not enough to substitute another
                // relative path or an entry created after this accepted root.
                if member.relative_path != path || member.created_version > context.version {
                    return None;
                }
                break Some(member.clone());
            },
            Node::Branch { depth, left, right } => {
                let (next, other) = if proof::bit(&key, usize::from(*depth)) {
                    (right, left)
                } else {
                    (left, right)
                };
                siblings.push((*depth, lift(other.prefix, other.depth, other.tree, *depth + 1)?));
                link = next.clone();
            },
        }
    };
    let proof = proof::Proof::from_siblings(siblings)?;
    if !proof::verifies_selection(root.scope, root.version, root.intent, root.count, root.bytes,
            root.commitment, tree, path, member.as_ref(), &proof) {
        return None;
    }
    Some(SelectedMember { member, proof,
        #[cfg(test)] read_pages,
        #[cfg(test)] read_bytes })
}

#[derive(Clone)]
pub(super) struct Plan { scope:Hash,version:u64,intent:Hash,pages:Vec<Page>,limit:usize,encoded_bytes:usize,
    new_members:u16,new_bytes:u64,last_root:Option<Link> }
impl Plan {
    pub(super) fn new(scope:Hash,version:u64,intent:Hash,limit:usize)->Option<Self> {
        (version>0 && limit>0 && limit<=MAX_PACK).then_some(Self{scope,version,intent,pages:Vec::new(),limit,encoded_bytes:0,new_members:0,new_bytes:0,last_root:None})
    }
    /// Only the first bounded, independently verified legacy conversion may import
    /// historical creator identities. The original caller supplies the exact retained
    /// complete roster; later additions must use the new original intent/version.
    pub(super) fn from_verified_legacy(scope:Hash,version:u64,intent:Hash,limit:usize,
            old:&[Member])->Option<(Self,Link)> {
        if version<2 || old.is_empty() || old.len()>256 || old.windows(2)
            .any(|w|w[0].relative_path>=w[1].relative_path){return None}
        let mut bytes=0_u64;
        let mut plan=Self::new(scope,version,intent,limit)?;
        let mut root=None;
        for m in old {
            if m.created_version>=version || proof::leaf(scope,m).is_none(){return None}
            bytes=bytes.checked_add(m.size)?;
            if bytes>256*1024*1024{return None}
            root=Some(match root {
                None=>plan.push(Node::LegacyLeaf(m.clone()))?,
                Some(link)=>plan.insert_inner(link,m,&[],true)?,
            });
        }
        let root=root?;plan.last_root=Some(root.clone());
        Some((plan,root))
    }
    /// Deterministic compacted final pack: remove intermediate COW nodes that
    /// are no longer reachable, remap exact local slots/content, and preserve
    /// independent sparse semantic root. Prior links are not copied or guessed.
    pub(super) fn finalize(&self,root:&Link)->Option<(Vec<Vec<u8>>,Link)> {
        if self.last_root.as_ref()!=Some(root){return None}
        let mut out=Self::new(self.scope,self.version,self.intent,self.limit)?;
        let mut visited=BTreeSet::new();
        fn copy(old:&Plan,out:&mut Plan,link:&Link,visited:&mut BTreeSet<(u16,u16)>)->Option<Link>{
            match link.location {
                Location::Prior{version,..}=>{
                    if version>=old.version{return None}Some(link.clone())
                }
                Location::Local{page,slot}=>{
                    let p=old.pages.get(page as usize)?;
                    if !p.matches(slot,link)||!visited.insert((page,slot)){return None}
                    let node=match p.nodes.get(slot as usize)?.clone(){
                        Node::Branch{depth,left,right}=>Node::Branch{depth,
                            left:copy(old,out,&left,visited)?,right:copy(old,out,&right,visited)?},
                        node=>node,
                    };
                    out.push(node)
                }
            }
        }
        let compact=copy(self,&mut out,root,&mut visited)?;
        if !matches!(compact.location,Location::Local{..})||compact.root_digest()!=root.root_digest(){return None}
        Some((out.bytes()?,compact))
    }
    pub(super) fn bytes(&self)->Option<Vec<Vec<u8>>> {
        let pages=self.pages.iter().map(Page::encode).collect::<Option<Vec<_>>>()?;
        (pages.iter().map(Vec::len).sum::<usize>()==self.encoded_bytes).then_some(pages)
    }
    fn push(&mut self,node:Node)->Option<Link> {
        let mut put_new=true;
        let mut delta=0;
        if let Some(last)=self.pages.last_mut() {
            if last.nodes.len()<MAX_NODES {
                let before=last.encode()?.len();
                last.nodes.push(node.clone());
                if let Some(after)=last.encode(){put_new=false;delta=after.len().checked_sub(before)?}
                else{last.nodes.pop();}
            }
        }
        if put_new {
            if self.pages.len()>=MAX_PAGES{return None}
            let page=Page{scope:self.scope,version:self.version,intent:self.intent,index:self.pages.len() as u16,nodes:vec![node]};
            delta=page.encode()?.len();self.pages.push(page);
        }
        self.encoded_bytes=self.encoded_bytes.checked_add(delta)?;
        if self.encoded_bytes>self.limit{return None}
        let last=self.pages.last()?;
        last.link((last.nodes.len()-1) as u16)
    }

    fn unique_prior_pages(&self,old:&[PriorPage])->bool {
        if old.len()>MAX_PRIOR_PAGES{return false}
        for (i,p) in old.iter().enumerate() {
            if p.page.scope!=self.scope || p.page.version>=self.version ||
                old[..i].iter().any(|q|q.receipt==p.receipt &&
                    (q.page.version!=p.page.version || q.page.intent!=p.page.intent ||
                     q.page.index==p.page.index ||
                     (q.offset<p.offset+u64::from(p.bytes) && p.offset<q.offset+u64::from(q.bytes)))) {
                return false
            }
        }
        true
    }

    fn load(&self,link:&Link,old:&[PriorPage])->Option<Node> {
        match &link.location {
            Location::Local{page,slot}=>{
                let p=self.pages.get(*page as usize)?;
                p.matches(*slot,link).then(||p.nodes[*slot as usize].clone())
            }
            Location::Prior{receipt,version,offset,bytes,page_sha,page,slot}=>{
                let p=old.iter().find(|x|x.receipt==*receipt && x.page.version==*version && x.offset==*offset
                    && x.bytes==*bytes && x.page_sha==*page_sha && x.page.index==*page
                    && x.page.scope==self.scope && *version<self.version)?;
                if !p.page.matches(*slot,link){return None}
                let mut node=p.page.nodes[*slot as usize].clone();
                if let Node::Branch{left,right,..}=&mut node{
                    for child in [left,right]{
                        if let Location::Local{page,slot}=child.location{
                            let owner=old.iter().find(|x|x.receipt==p.receipt && x.page.version==p.page.version
                                && x.page.index==page && x.page.scope==self.scope && x.page.intent==p.page.intent)?;
                            *child=owner.prior_link(child,slot)?;
                        }
                    }
                }
                Some(node)
            }
        }
    }
    fn insert_inner(&mut self,root:Link,member:&Member,old:&[PriorPage],legacy:bool)->Option<Link> {
        let k=proof::key(self.scope,&member.relative_path)?;
        let node=self.load(&root,old)?;let split=common(root.prefix,k,root.depth);
        if split<root.depth {
            let new=self.push(if legacy {Node::LegacyLeaf(member.clone())}else{Node::Leaf(member.clone())})?;
            let (left,right)=if proof::bit(&k,split as usize){(root,new)}else{(new,root)};
            return self.push(Node::Branch{depth:split,left,right})
        }
        let Node::Branch{depth,mut left,mut right}=node else{return None};
        if proof::bit(&k,depth as usize){right=self.insert_inner(right,member,old,legacy)?}
        else{left=self.insert_inner(left,member,old,legacy)?}
        self.push(Node::Branch{depth,left,right})
    }
    pub(super) fn insert(&mut self,root:Option<Link>,member:&Member,old:&[PriorPage])->Option<Link> {
        let new_bytes=self.new_bytes.checked_add(member.size)?;
        if member.created_version!=self.version || member.created_intent!=self.intent
            || !self.unique_prior_pages(old) || (self.last_root.is_some() && root!=self.last_root) || self.new_members>=256 || new_bytes>256*1024*1024 {
            return None
        }
        // Preflight bounded private bytes; nothing is published on failure.
        let mut trial=self.clone();
        let result=match root{None=>trial.push(Node::Leaf(member.clone()))?,
            Some(root)=>trial.insert_inner(root,member,old,false)?};
        trial.new_members+=1;trial.new_bytes=new_bytes;trial.last_root=Some(result.clone());
        *self=trial;Some(result)
    }
}

#[test]
fn compressed_cow_preserves_exact_old_receipt_and_root() {
    use proof::Reference;
    let scope=digest(b"scope");let v1=digest(b"v1");let v2=digest(b"v2");
    let make=|p:&str,v:u64,i:Hash|Member{relative_path:p.into(),role:3,created_version:v,
        created_intent:i,size:123,receipt:digest(p.as_bytes())};
    let a=make("data/a",1,v1);let b=make("data/b",1,v1);let c=make("data/c",2,v2);
    let mut first=Plan::new(scope,1,v1,MAX_PACK).unwrap();
    let root=first.insert(None,&a,&[]).unwrap();let root=first.insert(Some(root),&b,&[]).unwrap();
    assert_eq!(root.root_digest(),Some(Reference::build(scope,1,v1,&[a.clone(),b.clone()]).unwrap().root.tree_digest()));
    let bytes=first.bytes().unwrap();let receipt=digest(b"private accepted fixture pack receipt");
    assert_eq!(bytes[0].len(),530);
    assert_eq!(digest(&bytes[0]).iter().map(|b|format!("{b:02x}")).collect::<String>(),
        "5366b333a4d7760146b928f3f6025bc4c74cfff3121a873f77c76635b8009ad6");
    let old=vec![PriorPage::reopen(receipt,0,&bytes[0],scope,1,v1,0,digest(&bytes[0])).unwrap()];
    let retained=retain(&root,&old,receipt,scope,1,v1).unwrap();
    let mut next=Plan::new(scope,2,v2,MAX_PACK).unwrap();
    let new_root=next.insert(Some(retained.clone()),&c,&old).unwrap();
    let expected=Reference::build(scope,2,v2,&[a,b,c.clone()]).unwrap();
    assert_eq!(new_root.root_digest(),Some(expected.root.tree_digest()));
    assert!(next.insert(Some(new_root),&c,&old).is_none());
    let mut budget=Plan::new(scope,2,v2,1).unwrap();
    assert!(budget.insert(Some(retained.clone()),&c,&old).is_none());
    assert!(budget.bytes().unwrap().is_empty());
    let mut changed=bytes[0].clone();changed[0]^=1;
    assert!(PriorPage::reopen(receipt,0,&changed,scope,1,v1,0,digest(&bytes[0])).is_none());
    assert!(PriorPage::reopen(receipt,0,&bytes[0],scope,1,v2,0,digest(&bytes[0])).is_none());
    let other=vec![PriorPage::reopen(digest(b"wrong receipt"),0,&bytes[0],scope,1,v1,0,digest(&bytes[0])).unwrap()];
    assert!(Plan::new(scope,2,v2,MAX_PACK).unwrap().insert(Some(retained),&c,&other).is_none());
}

#[test]
fn multiple_pages_and_two_prior_pack_versions_reopen_without_roster_recopy() {
    use proof::Reference;
    let scope=digest(b"scope");let v1=digest(b"v1");let v2=digest(b"v2");let v3=digest(b"v3");
    let make=|p:String,v:u64,i:Hash|Member{receipt:digest(p.as_bytes()),relative_path:p,role:3,
        created_version:v,created_intent:i,size:64};
    let mut members=(0..48).map(|i|make(format!("data/{i:04}"),1,v1)).collect::<Vec<_>>();
    let mut old=Plan::new(scope,1,v1,MAX_PACK).unwrap();let mut root=None;
    for m in &members {root=Some(old.insert(root,m,&[]).unwrap());}
    let root=root.unwrap();assert_eq!(root.root_digest(),Some(Reference::build(scope,1,v1,&members).unwrap().root.tree_digest()));
    let (bytes,root)=old.finalize(&root).unwrap();assert!(bytes.len()>1);
    let pages=bytes.iter().enumerate().map(|(i,p)|Page::decode(p,scope,1,v1,i as u16,digest(p)).unwrap()).collect::<Vec<_>>();
    assert!(verify_local_graph(scope,1,v1,&pages,&root,|_|false).is_some());
    let r1=digest(b"original prior receipt1");let mut offset=0u64;let mut prior=Vec::new();
    for (i,page) in bytes.iter().enumerate(){
        prior.push(PriorPage::reopen(r1,offset,page,scope,1,v1,i as u16,digest(page)).unwrap());offset+=page.len() as u64;
    }
    let root=retain(&root,&prior,r1,scope,1,v1).unwrap();
    let mut duplicated=prior.clone();duplicated.push(prior[0].clone());
    let m=make("data/new-a".into(),2,v2);let mut next=Plan::new(scope,2,v2,MAX_PACK).unwrap();
    assert!(next.insert(Some(root.clone()),&m,&duplicated).is_none());
    assert!(next.bytes().unwrap().is_empty());
    let root=next.insert(Some(root),&m,&prior).unwrap();members.push(m);
    assert_eq!(root.root_digest(),Some(Reference::build(scope,2,v2,&members).unwrap().root.tree_digest()));
    let (new_bytes,root)=next.finalize(&root).unwrap();
    let pages=new_bytes.iter().enumerate().map(|(i,p)|Page::decode(p,scope,2,v2,i as u16,digest(p)).unwrap()).collect::<Vec<_>>();
    assert!(verify_local_graph(scope,2,v2,&pages,&root,|_|false).is_none());
    assert!(verify_local_graph(scope,2,v2,&pages,&root,|r|prior.iter().filter(|p|p.verifies_prior(r)).count()==1).is_some());
    let r2=digest(b"original prior receipt2");let mut offset=0u64;
    for (i,page) in new_bytes.iter().enumerate(){
        prior.push(PriorPage::reopen(r2,offset,page,scope,2,v2,i as u16,digest(page)).unwrap());offset+=page.len() as u64;
    }
    let root=retain(&root,&prior,r2,scope,2,v2).unwrap();
    let m=make("data/new-b".into(),3,v3);let mut third=Plan::new(scope,3,v3,MAX_PACK).unwrap();
    let root=third.insert(Some(root),&m,&prior).unwrap();members.push(m);
    assert_eq!(root.root_digest(),Some(Reference::build(scope,3,v3,&members).unwrap().root.tree_digest()));
    // New immutable bytes contain only the new path, not 49 inherited leaves.
    let (third_bytes,root)=third.finalize(&root).unwrap();
    let pages=third_bytes.iter().enumerate().map(|(i,p)|Page::decode(p,scope,3,v3,i as u16,digest(p)).unwrap()).collect::<Vec<_>>();
    assert!(verify_local_graph(scope,3,v3,&pages,&root,|r|prior.iter().filter(|p|p.verifies_prior(r)).count()==1).is_some());
    assert!(verify_local_graph(scope,3,v3,&pages,&root,|r|{
        let mut altered=r.clone();altered.content[0]^=1;
        prior.iter().any(|p|p.verifies_prior(&altered))
    }).is_none());
    assert!(third_bytes.iter().map(Vec::len).sum::<usize>()<bytes.iter().map(Vec::len).sum());
}

#[test]
fn omitted_or_stale_current_root_cannot_discard_previous_member() {
    let scope=digest(b"scope");let intent=digest(b"intent");
    let make=|p:&str|Member{relative_path:p.into(),role:3,created_version:1,created_intent:intent,
        size:100,receipt:digest(p.as_bytes())};
    let mut plan=Plan::new(scope,1,intent,MAX_PACK).unwrap();
    let root=plan.insert(None,&make("data/a"),&[]).unwrap();
    let original=plan.bytes().unwrap();
    assert!(plan.insert(None,&make("data/b"),&[]).is_none());
    assert_eq!(plan.bytes().unwrap(),original);
    let next=plan.insert(Some(root.clone()),&make("data/b"),&[]).unwrap();
    let current=plan.bytes().unwrap();
    assert!(plan.insert(Some(root),&make("data/c"),&[]).is_none());
    assert_eq!(plan.bytes().unwrap(),current);
    assert!(plan.insert(Some(next),&make("data/c"),&[]).is_some());
}

#[test]
fn wrong_same_version_intent_cannot_enter_page_plan() {
    let scope=digest(b"scope");let intent=digest(b"intent");
    let mut plan=Plan::new(scope,1,intent,MAX_PACK).unwrap();
    let a=Member{relative_path:"data/a".into(),role:3,created_version:1,created_intent:intent,
        size:100,receipt:digest(b"a")};
    let root=plan.insert(None,&a,&[]).unwrap();let before=plan.bytes().unwrap();
    let foreign=Member{relative_path:"data/b".into(),created_intent:digest(b"foreign intent"),..a};
    assert!(plan.insert(Some(root),&foreign,&[]).is_none());
    assert_eq!(plan.bytes().unwrap(),before);
}

#[test]
fn explicit_legacy_conversion_preserves_original_creator_and_current_intent() {
    use proof::Reference;
    let scope=digest(b"scope");let old_intent=digest(b"old intent");let current=digest(b"current");
    let a=Member{relative_path:"data/part=1.lance".into(),role:3,created_version:1,created_intent:old_intent,
        size:40,receipt:digest(b"old exact receipt")};
    let b=Member{relative_path:"data/part=2.lance".into(),role:3,created_version:2,created_intent:digest(b"second intent"),
        size:45,receipt:digest(b"second exact receipt")};
    let new=Member{relative_path:"data/part=3.lance".into(),role:3,created_version:3,created_intent:current,
        size:50,receipt:digest(b"new exact receipt")};
    let old=[a.clone(),b.clone()];
    let (mut plan,root)=Plan::from_verified_legacy(scope,3,current,MAX_PACK,&old).unwrap();
    assert_eq!(root.root_digest(),Some(Reference::build(scope,3,current,&old).unwrap().root.tree_digest()));
    let before=plan.bytes().unwrap();
    assert!(plan.insert(None,&new,&[]).is_none());
    assert!(plan.insert(Some(root.clone()),&a,&[]).is_none());
    assert_eq!(plan.bytes().unwrap(),before);
    let root=plan.insert(Some(root),&new,&[]).unwrap();
    assert_eq!(root.root_digest(),Some(Reference::build(scope,3,current,&[a.clone(),b.clone(),new]).unwrap().root.tree_digest()));
    assert!(Plan::from_verified_legacy(scope,3,current,MAX_PACK,&[b.clone(),a.clone()]).is_none());
    assert!(Plan::from_verified_legacy(scope,3,current,MAX_PACK,&[a.clone(),a]).is_none());
    let page=plan.bytes().unwrap().remove(0);
    assert!(Page::decode(&page,scope,3,current,0,digest(&page)).is_some());
}

#[test]
fn compacted_graph_requires_exact_actual_local_edges_and_no_dead_nodes() {
    let scope=digest(b"graph scope");let intent=digest(b"graph intent");
    let make=|i:u16|Member{relative_path:format!("data/part={i:04}.lance"),role:3,created_version:2,
        created_intent:intent,size:100,receipt:digest(&i.to_be_bytes())};
    let mut plan=Plan::new(scope,2,intent,MAX_PACK).unwrap();let mut root=None;
    for i in 0..24 {root=Some(plan.insert(root,&make(i),&[]).unwrap());}
    let root=root.unwrap();
    // Original mutable COW planning retains dead intermediate nodes; only
    // compacted immutable encoding is admissible in the combined pack.
    assert!(verify_local_graph(scope,2,intent,&plan.pages,&root,|_|false).is_none());
    let (bytes,root)=plan.finalize(&root).unwrap();assert!(bytes.len()>1);
    let pages=bytes.iter().enumerate().map(|(i,p)|Page::decode(p,scope,2,intent,i as u16,digest(p)).unwrap())
        .collect::<Vec<_>>();
    assert!(verify_local_graph(scope,2,intent,&pages,&root,|_|false).is_some());
    assert!(verify_local_graph(scope,2,intent,&pages[1..],&root,|_|false).is_none());
    let Location::Local{page,slot}=root.location else{panic!("expected local root")};
    let mut invalid=pages.clone();
    if let Node::Branch{left,..}=&mut invalid[page as usize].nodes[slot as usize] {
        // This is an earlier, canonically encodable, but wrong actual target.
        left.location=Location::Local{page:0,slot:0};
        left.content[0]^=1;
    }else{panic!("expected root branch")}
    let wrong=invalid[page as usize].link(slot).unwrap();
    assert!(invalid[page as usize].encode().is_some());
    assert!(invalid[page as usize].verifies_root(&wrong));
    assert!(verify_local_graph(scope,2,intent,&invalid,&wrong,|_|false).is_none());
    let mut invalid=pages.clone();
    if let Node::Branch{left,..}=&mut invalid[page as usize].nodes[slot as usize] {
        left.location=Location::Local{page,slot};
    }
    assert!(invalid[page as usize].encode().is_none()); // local self/cycle
}

#[test]
fn selected_path_matches_independent_sparse_oracle_across_three_packs() {
    use proof::Reference;
    let scope = digest(b"selected scope");
    let v1 = digest(b"selected v1");
    let v2 = digest(b"selected v2");
    let v3 = digest(b"selected v3");
    let make = |path: String, version, intent| Member { receipt: digest(path.as_bytes()),
        relative_path: path, role: 3, created_version: version, created_intent: intent, size: 64 };
    let mut members = (0..48).map(|i| make(format!("data/{i:04}"), 1, v1)).collect::<Vec<_>>();
    let mut plan = Plan::new(scope, 1, v1, MAX_PACK).unwrap();
    let mut root = None;
    for member in &members { root = Some(plan.insert(root, member, &[]).unwrap()); }
    let (first_bytes, first_root) = plan.finalize(&root.unwrap()).unwrap();
    assert!(first_bytes.len() > 1);
    let mut old = Vec::new();
    let first_receipt = digest(b"selected exact first receipt");
    let mut offset = 128u64;
    for (i, bytes) in first_bytes.iter().enumerate() {
        old.push(PriorPage::reopen(first_receipt, offset, bytes, scope, 1, v1, i as u16,
            digest(bytes)).unwrap());
        offset += bytes.len() as u64;
    }
    let root = retain(&first_root, &old, first_receipt, scope, 1, v1).unwrap();
    let second = make("data/new-two".into(), 2, v2);
    let mut plan = Plan::new(scope, 2, v2, MAX_PACK).unwrap();
    let root = plan.insert(Some(root), &second, &old).unwrap();
    let (second_bytes, second_root) = plan.finalize(&root).unwrap();
    members.push(second);
    let second_receipt = digest(b"selected exact second receipt");
    let mut offset = 256u64;
    for (i, bytes) in second_bytes.iter().enumerate() {
        old.push(PriorPage::reopen(second_receipt, offset, bytes, scope, 2, v2, i as u16,
            digest(bytes)).unwrap());
        offset += bytes.len() as u64;
    }
    let root = retain(&second_root, &old, second_receipt, scope, 2, v2).unwrap();
    let third = make("data/new-three".into(), 3, v3);
    let mut plan = Plan::new(scope, 3, v3, MAX_PACK).unwrap();
    let root = plan.insert(Some(root), &third, &old).unwrap();
    let (current_bytes, root) = plan.finalize(&root).unwrap();
    members.push(third);
    let reference = Reference::build(scope, 3, v3, &members).unwrap();
    let accepted = SelectionRoot { scope, version: 3, intent: v3,
        count: reference.root.count, bytes: reference.root.bytes, commitment: reference.root.commitment() };
    let limit = SelectionBudget { pages: 64, bytes: MAX_PACK };
    let saw_prior = std::cell::Cell::new(false);
    let saw_prior_local = std::cell::Cell::new(false);
    let mut saw_sparse = false;
    let mut call = |request: &SelectionRequest, remaining: usize| -> Option<SelectionPage> {
        match request {
            SelectionRequest::Local { context, page } if context.receipt.is_none() => {
                let bytes = current_bytes.get(usize::from(*page))?;
                if bytes.len() > remaining { return None; }
                Some(SelectionPage::Current(Page::decode(bytes, context.scope, context.version,
                    context.intent, *page, digest(bytes))?))
            },
            SelectionRequest::Local { context, page } => {
                saw_prior_local.set(true);
                let prior = old.iter().find(|p| Some(p.receipt) == context.receipt
                    && p.page.scope == context.scope && p.page.version == context.version
                    && p.page.intent == context.intent && p.page.index == *page)?;
                if prior.bytes as usize > remaining { return None; }
                Some(SelectionPage::Retained(prior.clone()))
            },
            SelectionRequest::Prior(reference) => {
                saw_prior.set(true);
                let prior = old.iter().find(|p| p.verifies_prior(reference))?;
                if prior.bytes as usize > remaining { return None; }
                Some(SelectionPage::Retained(prior.clone()))
            },
        }
    };
    let paths = members.iter().map(|m| m.relative_path.clone())
        .chain((0..16).map(|i| format!("data/missing-{i}"))).collect::<Vec<_>>();
    for path in paths {
        let selected = select_member(accepted, &root, &path, limit, &mut call).unwrap();
        assert_eq!(selected.member.as_ref(), members.iter().find(|m| m.relative_path == path));
        assert_eq!(selected.proof.encode(), reference.prove(&path).unwrap().encode());
        assert!(selected.read_pages > 0 && selected.read_bytes > 0);
        assert!(selected.read_pages <= limit.pages && selected.read_bytes <= limit.bytes);
        saw_sparse |= selected.read_pages < current_bytes.len() + old.len();
    }
    assert!(saw_prior.get() && saw_prior_local.get() && saw_sparse);
    let wrong = SelectionRoot { commitment: digest(b"wrong accepted root"), ..accepted };
    let mut called = false;
    assert!(select_member(wrong, &root, "data/new-three", limit, |_, _| { called = true; None }).is_none());
    assert!(!called);
    assert!(select_member(accepted, &root, "data/../escape", limit, |_, _| {
        panic!("noncanonical path must fail before provider request")
    }).is_none());
    assert!(select_member(accepted, &root, "data/0001",
        SelectionBudget { pages: 1, bytes: MAX_PACK }, &mut call).is_none());
    assert!(select_member(accepted, &root, "data/new-three",
        SelectionBudget { pages: 64, bytes: 1 }, &mut call).is_none());
    assert!(select_member(accepted, &root, "data/0001", limit, |request, remaining| {
        match request {
            SelectionRequest::Prior(expected) => {
                let mut wrong = old.iter().find(|p| p.verifies_prior(expected))?.clone();
                wrong.receipt = digest(b"foreign prior receipt");
                Some(SelectionPage::Retained(wrong))
            },
            _ => call(request, remaining),
        }
    }).is_none());
}

#[test]
fn selected_member_single_page_budget_and_proven_absence() {
    let scope = digest(b"small scope");
    let intent = digest(b"small intent");
    let member = Member { relative_path: "data/part=1.lance".into(), role: 3, created_version: 1,
        created_intent: intent, size: 16, receipt: digest(b"original exact receipt") };
    let mut plan = Plan::new(scope, 1, intent, MAX_PACK).unwrap();
    let root = plan.insert(None, &member, &[]).unwrap();
    let (bytes, root) = plan.finalize(&root).unwrap();
    let tree = root.root_digest().unwrap();
    let accepted = SelectionRoot { scope, version: 1, intent, count: 1, bytes: member.size,
        commitment: proof::commitment_for(scope, 1, intent, 1, member.size, tree).unwrap() };
    let budget = SelectionBudget { pages: 1, bytes: bytes[0].len() };
    let mut read = |request: &SelectionRequest, remaining| {
        let SelectionRequest::Local { context, page } = request else { return None; };
        let raw = bytes.get(usize::from(*page))?;
        assert!(raw.len() <= remaining);
        Some(SelectionPage::Current(Page::decode(raw, scope, context.version, intent, *page, digest(raw))?))
    };
    let selected = select_member(accepted, &root, &member.relative_path, budget, &mut read).unwrap();
    assert_eq!(selected.member.as_ref(), Some(&member));
    assert_eq!((selected.read_pages, selected.read_bytes), (1, bytes[0].len()));
    let absent = select_member(accepted, &root, "data/part=2.lance", budget, &mut read).unwrap();
    assert!(absent.member.is_none());
    assert!(proof::verifies_selection(scope, 1, intent, 1, member.size, accepted.commitment,
        tree, "data/part=2.lance", None, &absent.proof));
    assert!(select_member(accepted, &root, "data/part=2.lance", budget, |_, _| None).is_none());
}

#[test]
fn exact_retained_member_subtree_does_not_discover_unrelated_old_root_links(){
    let scope=digest(b"scope");let v1=digest(b"v1");let v2=digest(b"v2");
    let make=|path:&str,version:u64,intent:Hash|Member{relative_path:path.into(),role:3,created_version:version,
        created_intent:intent,size:123,receipt:digest(path.as_bytes())};
    let a=make("data/a",1,v1);let b=make("data/b",1,v1);let c=make("data/c",2,v2);
    let mut first=Plan::new(scope,1,v1,MAX_PACK).unwrap();
    let link=first.insert(None,&a,&[]).unwrap();let link=first.insert(Some(link),&b,&[]).unwrap();
    let (bytes,link)=first.finalize(&link).unwrap();let receipt=digest(b"test accepted first receipt");
    let old=bytes.iter().enumerate().map(|(i,p)|PriorPage::reopen(receipt,(i as u64)*MAX_PAGE as u64,
        p,scope,1,v1,i as u16,digest(p)).unwrap()).collect::<Vec<_>>();
    let retained=retain(&link,&old,receipt,scope,1,v1).unwrap();
    let mut next=Plan::new(scope,2,v2,MAX_PACK).unwrap();let root=next.insert(Some(retained),&c,&old).unwrap();
    let (bytes,root)=next.finalize(&root).unwrap();let receipt2=digest(b"test accepted second receipt");
    let pages=bytes.iter().enumerate().map(|(i,p)|PriorPage::reopen(receipt2,(i as u64)*MAX_PAGE as u64,
        p,scope,2,v2,i as u16,digest(p)).unwrap()).collect::<Vec<_>>();
    let current=bytes.iter().enumerate().map(|(i,p)|Page::decode(p,scope,2,v2,i as u16,digest(p)).unwrap()).collect::<Vec<_>>();
    let mut total=Vec::new();verify_local_graph(scope,2,v2,&current,&root,|r|{total.push(r.clone());true}).unwrap();
    assert!(!total.is_empty());
    let p=pages.iter().find(|p|p.page.nodes.iter().any(|n|matches!(n,Node::Leaf(m) if m==&c))).unwrap();
    let slot=p.page.nodes.iter().position(|n|matches!(n,Node::Leaf(m) if m==&c)).unwrap() as u16;
    let leaf=p.page.link(slot).unwrap();let expected=p.prior_link(&leaf,slot).unwrap().prior_reference(scope).unwrap();
    assert!(retained_subtree_references(&expected,&root,&pages).unwrap().is_empty());
    assert!(retained_subtree_references(&expected,&link,&pages).is_none());
    let root_link=retain(&root,&pages,receipt2,scope,2,v2).unwrap().prior_reference(scope).unwrap();
    let actual=retained_subtree_references(&root_link,&root,&pages).unwrap();
    assert_eq!(actual.into_iter().collect::<BTreeSet<_>>(),total.into_iter().collect());
    let mut bad=expected.clone();bad.page_sha=[0;32];assert!(retained_subtree_references(&bad,&root,&pages).is_none());
}
