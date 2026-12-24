//! Test-only compressed sparse member nodes and bounded immutable pages.
//! Original receipt/range authority is supplied by the accepted pack owner.
use super::member_root::{self as proof, Hash, Member};
use sha2::{Digest, Sha256};

const MAGIC: &[u8] = b"pangrova.lance.managed-blob.member-page.candidate.v1\0";
const DEPTH: u16 = 256;
const MAX_PAGES: usize = 64;
const MAX_NODES: usize = 32;
const MAX_PAGE: usize = 64 * 1024;
const MAX_PACK: usize = 1024 * 1024;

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
#[derive(Clone,Debug,PartialEq,Eq)]
pub(super) struct Link { prefix:Hash,depth:u16,tree:Hash,content:Hash,location:Location }
#[derive(Clone,Debug,PartialEq,Eq)]
enum Node { Leaf(Member), Branch { depth:u16,left:Link,right:Link } }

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
}
impl Node {
    fn semantic(&self,scope:Hash)->Option<(Hash,u16,Hash)> {
        match self {
            Self::Leaf(m)=>Some((proof::key(scope,&m.relative_path)?,DEPTH,proof::leaf(scope,m)?)),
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
            Self::Leaf(m)=>{
                out.push(1);out.extend_from_slice(&(m.relative_path.len() as u16).to_be_bytes());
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
            1=>{let len=c.u16()? as usize;let relative_path=std::str::from_utf8(c.take(len)?).ok()?.to_string();
                Self::Leaf(Member{relative_path,role:c.u8()?,created_version:c.u64()?,created_intent:c.hash()?,
                    size:c.u64()?,receipt:c.hash()?})}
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
        offset.checked_add(bytes.len() as u64)?;
        Some(Self{receipt,offset,bytes:bytes.len().try_into().ok()?,page_sha:expected,
            page:Page::decode(bytes,scope,version,intent,index,expected)?})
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

#[derive(Clone)]
pub(super) struct Plan { scope:Hash,version:u64,intent:Hash,pages:Vec<Page>,limit:usize,encoded_bytes:usize,
    new_members:u16,new_bytes:u64,last_root:Option<Link> }
impl Plan {
    pub(super) fn new(scope:Hash,version:u64,intent:Hash,limit:usize)->Option<Self> {
        (version>0 && limit>0 && limit<=MAX_PACK).then_some(Self{scope,version,intent,pages:Vec::new(),limit,encoded_bytes:0,new_members:0,new_bytes:0,last_root:None})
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
    fn insert_inner(&mut self,root:Link,member:&Member,old:&[PriorPage])->Option<Link> {
        let k=proof::key(self.scope,&member.relative_path)?;
        let node=self.load(&root,old)?;let split=common(root.prefix,k,root.depth);
        if split<root.depth {
            let new=self.push(Node::Leaf(member.clone()))?;
            let (left,right)=if proof::bit(&k,split as usize){(root,new)}else{(new,root)};
            return self.push(Node::Branch{depth:split,left,right})
        }
        let Node::Branch{depth,mut left,mut right}=node else{return None};
        if proof::bit(&k,depth as usize){right=self.insert_inner(right,member,old)?}
        else{left=self.insert_inner(left,member,old)?}
        self.push(Node::Branch{depth,left,right})
    }
    pub(super) fn insert(&mut self,root:Option<Link>,member:&Member,old:&[PriorPage])->Option<Link> {
        let new_bytes=self.new_bytes.checked_add(member.size)?;
        if member.created_version!=self.version || member.created_intent!=self.intent
            || (self.new_members>0 && root!=self.last_root) || self.new_members>=256 || new_bytes>256*1024*1024 {
            return None
        }
        // Preflight bounded private bytes; nothing is published on failure.
        let mut trial=self.clone();
        let result=match root{None=>trial.push(Node::Leaf(member.clone()))?,
            Some(root)=>trial.insert_inner(root,member,old)?};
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
    let bytes=old.bytes().unwrap();assert!(bytes.len()>1);
    let r1=digest(b"original prior receipt1");let mut offset=0u64;let mut prior=Vec::new();
    for (i,page) in bytes.iter().enumerate(){
        prior.push(PriorPage::reopen(r1,offset,page,scope,1,v1,i as u16,digest(page)).unwrap());offset+=page.len() as u64;
    }
    let root=retain(&root,&prior,r1,scope,1,v1).unwrap();
    let m=make("data/new-a".into(),2,v2);let mut next=Plan::new(scope,2,v2,MAX_PACK).unwrap();
    let root=next.insert(Some(root),&m,&prior).unwrap();members.push(m);
    assert_eq!(root.root_digest(),Some(Reference::build(scope,2,v2,&members).unwrap().root.tree_digest()));
    let r2=digest(b"original prior receipt2");let mut offset=0u64;
    for (i,page) in next.bytes().unwrap().iter().enumerate(){
        prior.push(PriorPage::reopen(r2,offset,page,scope,2,v2,i as u16,digest(page)).unwrap());offset+=page.len() as u64;
    }
    let root=retain(&root,&prior,r2,scope,2,v2).unwrap();
    let m=make("data/new-b".into(),3,v3);let mut third=Plan::new(scope,3,v3,MAX_PACK).unwrap();
    let root=third.insert(Some(root),&m,&prior).unwrap();members.push(m);
    assert_eq!(root.root_digest(),Some(Reference::build(scope,3,v3,&members).unwrap().root.tree_digest()));
    // New immutable bytes contain only the new path, not 49 inherited leaves.
    assert!(third.bytes().unwrap().iter().map(Vec::len).sum::<usize>()<bytes.iter().map(Vec::len).sum());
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
