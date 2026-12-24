//! Canonical append-only exact-member structural proof. The production receipt
//! digest must be the existing scope-verified LanceReadObjectReceipt commitment,
//! not a newly issued authority or a content-only object identity.
use sha2::{Digest, Sha256};

const KEY: &[u8] = b"pangrova.lance.managed-blob.member-key.candidate.v1\0";
const LEAF: &[u8] = b"pangrova.lance.managed-blob.member-leaf.candidate.v1\0";
const EMPTY: &[u8] = b"pangrova.lance.managed-blob.member-empty.candidate.v1\0";
const NODE: &[u8] = b"pangrova.lance.managed-blob.member-node.candidate.v1\0";
const ROOT: &[u8] = b"pangrova.lance.managed-blob.member-root.candidate.v1\0";
const DEPTH: usize = 256;
const MAX_MEMBERS: u64 = 2_097_152; // existing original closure seal count bound
#[cfg(test)]
const MAX_NEW: u64 = 256;
const MAX_OBJECT: u64 = 64 * 1024 * 1024;
#[cfg(test)]
const MAX_APPEND_BYTES: u64 = 256 * 1024 * 1024;
pub(super) type Hash = [u8; 32];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Member {
    pub relative_path: String,
    pub role: u8, // Original DATA=3 or MEDIA=4.
    pub created_version: u64,
    pub created_intent: Hash,
    pub size: u64,
    pub receipt: Hash,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Root {
    // Complete original accepted source identity, not just tenant or provider.
    pub scope: Hash,
    pub version: u64,
    pub intent: Hash,
    pub count: u64,
    pub bytes: u64,
    tree: Hash,
}

#[derive(Clone, Debug)]
pub(super) struct Proof {
    // Canonical compressed sparse siblings: increasing depth, no default nodes.
    siblings: Vec<(u16, Hash)>,
}

fn hash(parts: &[&[u8]]) -> Hash {
    let mut h = Sha256::new(); for part in parts { h.update(part); } h.finalize().into()
}

fn path_ok(path: &str) -> bool {
    !path.is_empty() && path.len() <= 1024
        && path.bytes().all(|c| c.is_ascii_alphanumeric() || b"/._-=".contains(&c))
        && path.split('/').all(|p| !p.is_empty() && p != "." && p != "..")
        && (path.starts_with("data/") || path.starts_with("_blobs/"))
}

pub(super) fn key(scope: Hash, path: &str) -> Option<Hash> {
    if !path_ok(path) { return None; }
    Some(hash(&[KEY,&scope,&(path.len() as u32).to_be_bytes(),path.as_bytes()]))
}

pub(super) fn leaf(scope: Hash, m: &Member) -> Option<Hash> {
    if !matches!((m.role,m.relative_path.starts_with("data/")),(3,true)|(4,false))
        || m.created_version==0 || m.size==0 || m.size>MAX_OBJECT { return None; }
    let k=key(scope,&m.relative_path)?;
    Some(hash(&[LEAF,&k,&[m.role],&m.created_version.to_be_bytes(),&m.created_intent,
        &m.size.to_be_bytes(),&m.receipt]))
}

pub(super) fn branch(depth: usize, left: Hash, right: Hash) -> Hash {
    hash(&[NODE,&(depth as u16).to_be_bytes(),&left,&right])
}

pub(super) fn empties() -> &'static [Hash; DEPTH+1] {
    static EMPTY_HASHES: std::sync::OnceLock<[Hash; DEPTH+1]> = std::sync::OnceLock::new();
    EMPTY_HASHES.get_or_init(|| {
        let mut e=[[0;32];DEPTH+1];e[DEPTH]=hash(&[EMPTY]);
        for d in (0..DEPTH).rev() { e[d]=branch(d,e[d+1],e[d+1]); }
        e
    })
}

pub(super) fn bit(key: &Hash, depth: usize) -> bool { key[depth/8] & (0x80 >> (depth%8)) != 0 }

impl Proof {
    pub(super) fn from_siblings(siblings: Vec<(u16, Hash)>) -> Option<Self> {
        let proof = Self { siblings };
        proof.canonical(empties()).then_some(proof)
    }

    fn canonical(&self,e: &[Hash;DEPTH+1]) -> bool {
        self.siblings.len()<=DEPTH && !self.siblings.windows(2).any(|pair| pair[0].0>=pair[1].0)
            && !self.siblings.iter().any(|(d,h)| usize::from(*d)>=DEPTH || *h==e[usize::from(*d)+1])
    }

    pub(super) fn encode(&self) -> Option<Vec<u8>> {
        if !self.canonical(&empties()) { return None; }
        let mut bytes=Vec::with_capacity(2+34*self.siblings.len());
        bytes.extend_from_slice(&(self.siblings.len() as u16).to_be_bytes());
        for (d,h) in &self.siblings { bytes.extend_from_slice(&d.to_be_bytes());bytes.extend_from_slice(h); }
        Some(bytes)
    }

    pub(super) fn decode(bytes:&[u8]) -> Option<Self> {
        if bytes.len()<2 || bytes.len()>2+34*DEPTH { return None; }
        let n=u16::from_be_bytes(bytes[..2].try_into().ok()?) as usize;
        if bytes.len()!=2+34*n { return None; }
        let siblings=bytes[2..].chunks_exact(34).map(|v| {
            Some((u16::from_be_bytes(v[..2].try_into().ok()?),v[2..].try_into().ok()?))
        }).collect::<Option<Vec<_>>>()?;
        let proof=Self{siblings};
        proof.canonical(&empties()).then_some(proof)
    }
}

fn reconstruct(k: Hash, leaf: Hash, proof: &Proof) -> Option<Hash> {
    let e=empties();
    if !proof.canonical(&e) { return None; }
    let mut node=leaf;
    for d in (0..DEPTH).rev() {
        let sibling=proof.siblings.binary_search_by_key(&(d as u16),|pair| pair.0).ok()
            .map(|i| proof.siblings[i].1).unwrap_or(e[d+1]);
        node=if bit(&k,d) { branch(d,sibling,node) } else { branch(d,node,sibling) };
    }
    Some(node)
}

pub(super) fn commitment_for(scope: Hash, version: u64, intent: Hash, count: u64, bytes: u64, tree: Hash) -> Option<Hash> {
    if version == 0 || count == 0 || count > MAX_MEMBERS || bytes == 0 { return None; }
    Some(hash(&[ROOT, &scope, &version.to_be_bytes(), &intent, &count.to_be_bytes(), &bytes.to_be_bytes(), &tree]))
}

impl Root {
    #[cfg(test)]
    pub(super) fn tree_digest(&self) -> Hash { self.tree }
    pub(super) fn commitment(&self) -> Hash {
        hash(&[ROOT,&self.scope,&self.version.to_be_bytes(),&self.intent,
            &self.count.to_be_bytes(),&self.bytes.to_be_bytes(),&self.tree])
    }

    pub(super) fn verify(&self, scope: Hash, version: u64, intent: Hash, expected: Hash,
            member: &Member, proof: &Proof) -> bool {
        scope==self.scope && version==self.version && intent==self.intent
            && self.commitment()==expected && member.created_version<=version
            && key(scope,&member.relative_path).and_then(|k| reconstruct(k,leaf(scope,member)?,proof))
                == Some(self.tree)
    }

    pub(super) fn absent(&self, scope: Hash, version: u64, intent: Hash, expected: Hash,
            path: &str, proof: &Proof) -> bool {
        scope==self.scope && version==self.version && intent==self.intent && self.commitment()==expected
            && key(scope,path).and_then(|k| reconstruct(k,empties()[DEPTH],proof))==Some(self.tree)
    }
}

/// Reconstruct the original authenticated sparse-root commitment from a selected
/// path. A proven absence is distinct from a missing/unreadable immutable page.
pub(super) fn verifies_selection(scope: Hash, version: u64, intent: Hash, count: u64,
        bytes: u64, expected: Hash, tree: Hash, path: &str, member: Option<&Member>,
        proof: &Proof) -> bool {
    if commitment_for(scope, version, intent, count, bytes, tree) != Some(expected) {
        return false;
    }
    let root = Root { scope, version, intent, count, bytes, tree };
    match member {
        Some(member) => member.relative_path == path
            && root.verify(scope, version, intent, expected, member, proof),
        None => root.absent(scope, version, intent, expected, path, proof),
    }
}

/// Verify a selected exact member independently without requiring any stored tree
/// digest other than the original typed accepted root commitment.
pub(super) fn verify_committed_member(scope:Hash,version:u64,intent:Hash,count:u64,bytes:u64,
        expected:Hash,member:&Member,proof:&Proof)->bool {
    member.created_version<=version && member.size<=bytes && key(scope,&member.relative_path)
        .and_then(|k|reconstruct(k,leaf(scope,member)?,proof))
        .and_then(|tree|commitment_for(scope,version,intent,count,bytes,tree))==Some(expected)
}

/// Pure original member append proof. Current private transaction authority
/// would separately pin the actual original scope, parent/version and intent.
#[cfg(test)]
pub(super) struct Append {
    current: Root,
    new_count: u64,
    new_bytes: u64,
}
#[cfg(test)]
impl Append {
    pub(super) fn begin(parent: &Root, expected: Hash, successor: u64, intent: Hash) -> Option<Self> {
        if parent.commitment()!=expected || parent.version==0 || parent.version.checked_add(1)?!=successor {
            return None;
        }
        Some(Self {current: Root {version:successor,intent,..parent.clone()},new_count:0,new_bytes:0})
    }
    pub(super) fn add(&mut self, member: &Member, absent_proof: &Proof) -> Option<()> {
        let k=key(self.current.scope,&member.relative_path)?;
        if member.created_version!=self.current.version || member.created_intent!=self.current.intent
            || self.new_count>=MAX_NEW || self.current.count>=MAX_MEMBERS
            || reconstruct(k,empties()[DEPTH],absent_proof)?!=self.current.tree { return None; }
        let new_bytes=self.new_bytes.checked_add(member.size)?;
        if new_bytes>MAX_APPEND_BYTES { return None; }
        let total_bytes=self.current.bytes.checked_add(member.size)?;
        self.current.tree=reconstruct(k,leaf(self.current.scope,member)?,absent_proof)?;
        self.current.count+=1;self.current.bytes=total_bytes;
        self.new_count+=1;self.new_bytes=new_bytes;
        Some(())
    }
    pub(super) fn finish(self) -> Option<Root> { (self.new_count>0).then_some(self.current) }
}

/// Independent bounded reference implementation for qualification only; the
/// streaming production COW pack must not reconstruct all historical members.
#[cfg(test)]
pub(super) struct Reference {
    pub root: Root,
    entries: Vec<(Hash,Hash)>,
}
#[cfg(test)]
fn reference_subtree(entries: &[(Hash,Hash)], depth: usize, e: &[Hash;DEPTH+1]) -> Hash {
    if entries.is_empty() { return e[depth]; }
    if depth==DEPTH { assert_eq!(entries.len(),1);return entries[0].1; }
    let split=entries.partition_point(|entry| !bit(&entry.0,depth));
    branch(depth,reference_subtree(&entries[..split],depth+1,e),
        reference_subtree(&entries[split..],depth+1,e))
}
#[cfg(test)]
impl Reference {
    pub(super) fn build(scope: Hash, version: u64, intent: Hash, members: &[Member]) -> Option<Self> {
        // Only exact original bounded stage/legacy fixture input is retained here.
        if version==0 || members.is_empty() || members.len()>512 { return None; }
        let mut entries=Vec::with_capacity(members.len());let mut bytes=0u64;
        for m in members {
            if m.created_version>version { return None; }
            bytes=bytes.checked_add(m.size)?;
            entries.push((key(scope,&m.relative_path)?,leaf(scope,m)?));
        }
        entries.sort_by_key(|entry| entry.0);
        if entries.windows(2).any(|pair| pair[0].0==pair[1].0) { return None; }
        let tree=reference_subtree(&entries,0,&empties());
        Some(Self{root:Root{scope,version,intent,count:members.len() as u64,bytes,tree},entries})
    }
    pub(super) fn prove(&self,path:&str) -> Option<Proof> {
        let k=key(self.root.scope,path)?;
        let e=empties();let mut entries=self.entries.as_slice();let mut siblings=Vec::new();
        for d in 0..DEPTH {
            let split=entries.partition_point(|entry| !bit(&entry.0,d));
            let (next,other)=if bit(&k,d) { (&entries[split..],&entries[..split]) }
                else { (&entries[..split],&entries[split..]) };
            let h=reference_subtree(other,d+1,&e);if h!=e[d+1] { siblings.push((d as u16,h)); }
            entries=next;
        }
        Some(Proof{siblings})
    }
}

#[test]
fn exact_presence_absence_and_append_no_replacement() {
    let scope=hash(&[b"original scope"]);let v1=hash(&[b"intent1"]);let v2=hash(&[b"intent2"]);
    let a=Member{relative_path:"data/a.lance".into(),role:3,created_version:1,created_intent:v1,
        size:100,receipt:hash(&[b"original exact receipt v1"])};
    let b=Member{relative_path:"_blobs/b".into(),role:4,created_version:2,created_intent:v2,
        size:200,receipt:hash(&[b"original exact receipt v2"])};
    let old=Reference::build(scope,1,v1,&[a.clone()]).unwrap();let seal=old.root.commitment();
    let hex=|h:Hash|h.iter().map(|b|format!("{b:02x}")).collect::<String>();
    assert_eq!(hex(seal),"5adc8d4bd5d98fdc6f727098ae10247374c9642880b724aac00e38f847d0c897");
    let pa=old.prove(&a.relative_path).unwrap();let pb=old.prove(&b.relative_path).unwrap();
    assert!(old.root.verify(scope,1,v1,seal,&a,&pa));
    assert!(old.root.absent(scope,1,v1,seal,&b.relative_path,&pb));
    let proof_bytes=pb.encode().unwrap();
    assert!(old.root.absent(scope,1,v1,seal,&b.relative_path,&Proof::decode(&proof_bytes).unwrap()));
    assert!(Proof::decode(&proof_bytes[..proof_bytes.len()-1]).is_none());
    let mut wrong=pb.clone();wrong.siblings.push(wrong.siblings[0]);
    assert!(wrong.encode().is_none());
    let mut wrong=pb.clone();wrong.siblings[0].1=empties()[usize::from(wrong.siblings[0].0)+1];
    assert!(wrong.encode().is_none());
    assert!(!old.root.absent(scope,1,v1,seal,&a.relative_path,&pa));
    let mut forged=a.clone();forged.receipt=hash(&[b"same key different version"]);
    assert!(!old.root.verify(scope,1,v1,seal,&forged,&pa));
    assert!(!old.root.verify([0;32],1,v1,seal,&a,&pa));
    assert!(!old.root.verify(scope,2,v1,seal,&a,&pa));
    assert!(!old.root.verify(scope,1,v2,seal,&a,&pa));
    assert!(old.prove("data/../data/a.lance").is_none());
    assert!(old.prove("data//a").is_none());
    assert!(old.prove("data/part=1.lance").is_some());
    let mut next=Append::begin(&old.root,seal,2,v2).unwrap();
    assert!(next.add(&Member{created_version:2,created_intent:v2,..a.clone()},&pa).is_none());
    assert!(next.add(&b,&pb).is_some());
    assert!(next.add(&b,&pb).is_none());
    let new=Reference::build(scope,2,v2,&[a,b]).unwrap();
    assert_eq!(hex(new.root.commitment()),"e5907eead9559115c4dc72bffbdf397d580f1712f09bced799ad2ef9c52200f0");
    assert_eq!(next.finish(),Some(new.root));
}

/// Exact Java original NativeDatasetReadReceiptCodec.encodeObject vectors,
/// decoded and re-encoded by the actual generated Rust prost types. These are
/// synthetic qualification receipts, never real provider authority.
#[cfg(feature = "official-candidate")]
#[test]
fn java_canonical_s3_oss_receipt_wire_and_member_proof() {
    use crate::canonical::pangrova::protocol::v2::{LanceReadObjectReceipt, exact_object_revision_ref::Provider};
    use prost::Message;
    fn unhex(s:&str)->Vec<u8> {
        s.as_bytes().chunks_exact(2).map(|p|u8::from_str_radix(std::str::from_utf8(p).unwrap(),16).unwrap()).collect()
    }
    for (name,provider,wire,receipt_hex,root_hex,absence_hex) in [
        ("s3",Provider::S3,
            concat!("0a11646174612f706172742d612e6c616e6365124408011220",
                "eb67cdbe1007dc169918971398aa2cb5e3221816b8c03f270790ea0307ebd422",
                "1a1664622f742f646174612f706172742d612e6c616e63652204762d30312864",
                "1a24080112202ac5c94b67a49210be45a2d52a8743e78d79123e12d0bcbe83857c4aac403fea"),
            "5938c592bf6ea8378b93370baefd57d5d728ab4c3ecf189746c1ff94020f096e",
            "f18f838980e02392120c3c2c5b98f1a252541774ba8f503caa85b0411e732ea5",
            "00010000f244c9f48e9baf6384376292b15b04a1d67ac24b37801e54d3482bc81f58997f"),
        ("oss",Provider::Oss,
            concat!("0a11646174612f706172742d612e6c616e6365124408021220",
                "79f898e9717d5bff96df61ae9aaa3d329d4c7f600398625d2c2cf245be94acfe",
                "1a1664622f742f646174612f706172742d612e6c616e63652204762d30312864",
                "1a24080112202ac5c94b67a49210be45a2d52a8743e78d79123e12d0bcbe83857c4aac403fea"),
            "6c29760934d77bfea9b3f3ef5177f92d942d0bdd5b8d0a12319680d28dbb0d55",
            "b325fc628e7ec6fde639401ad53ca9917bcd061b65d69981999d6e5596860612",
            "0001000082e3bf9591b30b5f82fa12e02461bd6dbd388d547cf0df093f732374f12f221c")
    ] {
        let bytes=unhex(wire);
        let receipt=LanceReadObjectReceipt::decode(bytes.as_slice()).unwrap();
        assert_eq!(receipt.encode_to_vec(),bytes);
        let revision=receipt.revision.as_ref().unwrap();
        assert_eq!(revision.provider,provider as i32);
        assert_eq!(revision.scope_sha256,hash(&[format!("synthetic original {name} scope").as_bytes()]));
        assert_eq!(revision.object_key,"db/t/data/part-a.lance");
        assert_eq!(revision.version_id,"v-01");
        assert_eq!(revision.size_bytes,Some(100));
        assert_eq!(receipt.content_sha256.as_ref().unwrap().digest,hash(&[b"actual source payload fixture"]));
        let scope=hash(&[format!("synthetic accepted {name} root").as_bytes()]);
        let intent=hash(&[b"synthetic accepted intent"]);
        let digest=hash(&[&receipt.encode_to_vec()]);
        assert_eq!(digest.as_slice(),unhex(receipt_hex));
        let member=Member{relative_path:receipt.relative_path.clone(),role:3,created_version:1,
            created_intent:intent,size:100,receipt:digest};
        let reference=Reference::build(scope,1,intent,&[member.clone()]).unwrap();
        let expected=reference.root.commitment();
        assert_eq!(expected.as_slice(),unhex(root_hex));
        let proof=Proof::decode(&[0,0]).unwrap();
        assert!(reference.root.verify(scope,1,intent,expected,&member,&proof));
        let absence=reference.prove("data/part-b.lance").unwrap().encode().unwrap();
        assert_eq!(absence,unhex(absence_hex));
        assert!(reference.root.absent(scope,1,intent,expected,"data/part-b.lance",
            &Proof::decode(&absence).unwrap()));
        let mut next=receipt.clone();next.revision.as_mut().unwrap().version_id="v-02".into();
        let wrong=Member{receipt:hash(&[&next.encode_to_vec()]),..member.clone()};
        assert!(!reference.root.verify(scope,1,intent,expected,&wrong,&proof));
        let mut foreign=receipt.clone();
        foreign.revision.as_mut().unwrap().provider=if provider==Provider::S3 {Provider::Oss} else {Provider::S3} as i32;
        let wrong=Member{receipt:hash(&[&foreign.encode_to_vec()]),..member.clone()};
        assert!(!reference.root.verify(scope,1,intent,expected,&wrong,&proof));
    }
}
