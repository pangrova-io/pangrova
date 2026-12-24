//! Pure canonical COW composition used by the actual extent stage. Exact old
//! receipts are supplied by the stage's original accepted pack reader; this
//! module issues neither a receipt nor a new persistence authority.
use sha2::{Digest,Sha256};
use super::super::{extent_directory::{self as directory,Directory,Identity,Kind,Payload,Peak,PriorRow,RowLeaf},
    extent_successor_rows,member_page::{Link,Plan,PriorPage},member_root::{self,Member}};
type Hash=[u8;32];
type Fact=Option<(u64,Hash)>;
const MAX_PACK:usize=1024*1024;
fn hash(bytes:&[u8])->Hash{Sha256::digest(bytes).into()}

/// Independently reconstruct both the accepted previous root and the new root
/// from only its complete authenticated ranges, observed partial tail and suffix.
pub(in super::super) fn row_root(previous:&Directory,old:&[PriorRow],version:u64,rows:u64,tail:&[Fact],suffix:&[Fact])
        ->Option<Hash>{
    let id=&previous.identity;
    if version!=id.version.checked_add(1)?||tail.len() as u64!=id.rows%256||suffix.is_empty()||suffix.len()>4096
        ||rows!=id.rows.checked_add(suffix.len() as u64)?||rows>1u64<<32||old.len()>128{return None}
    let completed=id.rows-id.rows%256;
    let mut at=0u64;let mut peaks=Vec::new();
    for range in old{
        if range.first!=at||range.rows<256||range.rows%256!=0||!(range.rows/256).is_power_of_two()
            ||range.first%range.rows!=0||range.version>id.version{return None}
        at=at.checked_add(range.rows)?;
        peaks.push(Peak{first:range.first,rows:range.rows,digest:range.semantic});
    }
    if at!=completed{return None}
    let mut previous_peaks=peaks.clone();
    if !tail.is_empty(){
        let leaf=RowLeaf{scope:id.scope,field:id.field,version:id.version,first:completed,facts:tail.to_vec()};
        previous_peaks.push(Peak{first:completed,rows:tail.len() as u64,digest:leaf.semantic()?});
    }
    let previous_frontier=directory::frontier_from_leaves(id.field,id.rows,&previous_peaks)?;
    if previous_frontier!=previous.peaks||directory::semantic_row_root(id.field,id.rows,&previous_frontier)!=Some(id.row_root){
        return None
    }
    let facts=tail.iter().chain(suffix).copied().collect::<Vec<_>>();
    for (ordinal,chunk) in facts.chunks(256).enumerate(){
        let first=completed.checked_add((ordinal as u64).checked_mul(256)?)?;
        let leaf=RowLeaf{scope:id.scope,field:id.field,version,first,facts:chunk.to_vec()};
        peaks.push(Peak{first,rows:chunk.len() as u64,digest:leaf.semantic()?});
    }
    let frontier=directory::frontier_from_leaves(id.field,rows,&peaks)?;
    directory::semantic_row_root(id.field,rows,&frontier)
}

/// Real one-pack successor builder. The immutable old member root and old
/// row ranges are verified before a new root is returned. One checked total
/// directory/row/member budget governs the output object, not one per family.
pub(in super::super) fn build(previous:&Directory,parent_pack_sha:Hash,old_rows:&[PriorRow],old_pages:&[PriorPage],
        old_link:&Link,intent:Hash,version:u64,rows:u64,expected_row_root:Hash,tail:&[Fact],suffix:&[Fact],
        current:&[Member],mut verify_row:impl FnMut(&PriorRow)->bool)->Result<(Vec<u8>,directory::Seal),String>{
    let prior=&previous.identity;
    if row_root(previous,old_rows,version,rows,tail,suffix)!=Some(expected_row_root)
        ||member_root::commitment_for(prior.scope,prior.version,prior.intent,prior.members,
            prior.member_bytes,old_link.root_digest().ok_or("Original typed accepted member root invalid")?)
            !=Some(prior.member_root)||current.is_empty()||current.len()>256 {
        return Err("Original typed successor accepted roots or delta differ".into())
    }
    let mut member_bytes=prior.member_bytes;
    let mut member_count=prior.members;
    let mut plan=Plan::new(prior.scope,version,intent,MAX_PACK).ok_or("Original typed COW plan invalid")?;
    let mut link=old_link.clone();
    for member in current{
        link=plan.insert(Some(link),member,old_pages).ok_or("Original typed COW member delta cannot fit")?;
        member_count=member_count.checked_add(1).ok_or("Extent member count overflow")?;
        member_bytes=member_bytes.checked_add(member.size).ok_or("Extent member byte overflow")?;
    }
    let (pages,link)=plan.finalize(&link).ok_or("Original typed COW member compact root differs")?;
    let member_root=member_root::commitment_for(prior.scope,version,intent,member_count,
        member_bytes,link.root_digest().ok_or("Original typed successor member root invalid")?)
        .ok_or("Original typed successor commitment invalid")?;
    let identity=Identity{scope:prior.scope,intent,field:prior.field,version,rows,members:member_count,
        member_bytes,row_root:expected_row_root,member_root,parent_pack:Some(parent_pack_sha)};
    let row=extent_successor_rows::build(previous,&identity,old_rows,tail,suffix,&mut verify_row)
        .ok_or("Original typed successor row proof differs")?;
    let mut payloads=row.payloads;
    for (ordinal,bytes) in pages.into_iter().enumerate(){
        payloads.push(Payload{kind:Kind::MemberPage,id:ordinal as u16,first:0,rows:0,proof:hash(&bytes),bytes});
    }
    directory::build(identity,row.peaks,row.root_node,&link,&payloads,row.prior,verify_row,
        |member|old_pages.iter().any(|page|page.verifies_prior(member)))
        .ok_or_else(||"Original typed successor directory exceeds its verified bounded pack".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::super::{extent_directory::{Entry,Seal},hierarchical_extent::{Child,Extent},
        member_page,member_root::Reference};
    const SCOPE:Hash=[1;32]; const FIELD:u32=7;
    fn fact(i:u64)->Fact{if i%3==0{None}else{Some((i,hash(&i.to_be_bytes())))}}
    fn member(path:&str,version:u64,intent:Hash)->Member{Member{relative_path:path.into(),role:3,
        created_version:version,created_intent:intent,size:123,receipt:hash(path.as_bytes())}}
    fn full(rows:u64,version:u64)->(Vec<Peak>,Hash){
        let facts=(0..rows).map(fact).collect::<Vec<_>>();
        let leaves=facts.chunks(256).enumerate().map(|(i,chunk)|{
            let leaf=RowLeaf{scope:SCOPE,field:FIELD,version,first:(i as u64)*256,facts:chunk.to_vec()};
            Peak{first:leaf.first,rows:chunk.len() as u64,digest:leaf.semantic().unwrap()}
        }).collect::<Vec<_>>();
        let peaks=directory::frontier_from_leaves(FIELD,rows,&leaves).unwrap();
        let root=directory::semantic_row_root(FIELD,rows,&peaks).unwrap();(peaks,root)
    }
    struct Pack {bytes:Vec<u8>,seal:Seal,directory:Directory,receipt:Hash}
    impl Pack {
        fn new(bytes:Vec<u8>,seal:Seal,receipt:Hash)->Self{
            assert_eq!(hash(&bytes),seal.object_sha);
            let directory=Directory::verify(&bytes[..seal.index_bytes as usize],&seal).unwrap();
            Self{bytes,seal,directory,receipt}
        }
        fn data(&self,e:&Entry)->&[u8]{
            let range=self.directory.range(e.kind,e.id).unwrap();
            let bytes=&self.bytes[range.start as usize..range.end as usize];
            assert!(self.directory.verifies_payload(e.kind,e.id,bytes));bytes
        }
        fn pages(&self)->Vec<PriorPage>{let id=&self.directory.identity;
            self.directory.entries.iter().filter(|e|e.kind==Kind::MemberPage).map(|e|
                PriorPage::reopen(self.receipt,e.offset,self.data(e),id.scope,id.version,id.intent,e.id,e.sha).unwrap()).collect()}
        fn root_link(&self,pages:&[PriorPage])->Link{let id=&self.directory.identity;
            member_page::retain(&Link::decode_local_root(&self.directory.member_link).unwrap(),pages,
                self.receipt,id.scope,id.version,id.intent).unwrap()}
        fn verifies(&self,p:&PriorRow)->bool{let id=&self.directory.identity;
            self.receipt==p.receipt&&id.version==p.version&&id.intent==p.intent&&self.directory.entries.iter().any(|e|
                e.kind!=Kind::MemberPage&&e.first==p.first&&e.rows==p.rows&&e.offset==p.offset&&e.len==p.len
                &&e.sha==p.sha&&e.proof==p.proof&&self.directory.verifies_payload(e.kind,e.id,self.data(e)))}
        fn ranges(&self)->Vec<PriorRow>{let id=&self.directory.identity;let covered=id.rows-id.rows%256;
            if covered==4096&&id.rows==4096{let e=self.directory.entries.iter().find(|e|e.kind==Kind::RowNode).unwrap();
                return vec![self.prior(e,self.directory.peaks[0].digest)]}
            self.directory.entries.iter().filter(|e|e.kind==Kind::RowLeaf&&e.rows==256&&e.first<covered)
                .map(|e|self.prior(e,RowLeaf::decode(self.data(e),id.scope,id.field,id.version,e.first,e.rows,e.proof).unwrap().semantic().unwrap())).collect()
        }
        fn prior(&self,e:&Entry,semantic:Hash)->PriorRow{let id=&self.directory.identity;
            PriorRow{receipt:self.receipt,intent:id.intent,version:id.version,offset:e.offset,len:e.len,first:e.first,
                rows:e.rows,sha:e.sha,proof:e.proof,semantic}}
    }
    fn first(rows:u64)->(Pack,Vec<Member>){
        let intent=[2;32];let version=2;let original=vec![member("data/first.lance",version,intent),member("data/second.lance",version,intent)];
        let mut plan=Plan::new(SCOPE,version,intent,MAX_PACK).unwrap();let mut link=None;
        for m in &original{link=Some(plan.insert(link,m,&[]).unwrap());}
        let (pages,root_link)=plan.finalize(&link.unwrap()).unwrap();
        let (peaks,row_root)=full(rows,version);
        let member_root=Reference::build(SCOPE,version,intent,&original).unwrap().root.commitment();
        let identity=Identity{scope:SCOPE,intent,field:FIELD,version,rows,members:original.len() as u64,
            member_bytes:246,row_root,member_root,parent_pack:None};
        let facts=(0..rows).map(fact).collect::<Vec<_>>();let mut payloads=Vec::new();let mut children=Vec::new();
        for (ordinal,chunk) in facts.chunks(256).enumerate(){
            let leaf=RowLeaf{scope:SCOPE,field:FIELD,version,first:ordinal as u64*256,facts:chunk.to_vec()};
            let bytes=leaf.encode().unwrap();let proof=leaf.semantic().unwrap();
            let entry=Entry{kind:Kind::RowLeaf,id:ordinal as u16,first:leaf.first,rows:chunk.len() as u64,
                offset:0,len:bytes.len() as u32,sha:hash(&bytes),proof};
            children.push(Child{first:entry.first,rows:entry.rows,version,bytes:u64::from(entry.len),
                receipt:directory::local_row_binding(&identity,&entry).unwrap(),content:entry.sha,proof});
            payloads.push(Payload{kind:entry.kind,id:entry.id,first:entry.first,rows:entry.rows,bytes,proof});
        }
        let node=Extent{scope:SCOPE,field:FIELD,version,level:1,first:0,rows,children}.encode().unwrap();
        payloads.push(Payload{kind:Kind::RowNode,id:0,first:0,rows,proof:hash(&node),bytes:node});
        for (i,bytes) in pages.into_iter().enumerate(){payloads.push(Payload{kind:Kind::MemberPage,id:i as u16,
            first:0,rows:0,proof:hash(&bytes),bytes});}
        let (bytes,seal)=directory::build(identity,peaks,0,&root_link,&payloads,vec![],|_|false,|_|false).unwrap();
        (Pack::new(bytes,seal,hash(b"test only exact first pack receipt")),original)
    }

    #[test]
    fn actual_composition_matches_full_row_and_member_oracles_across_small_and_large_boundaries(){
        for old_count in [256,512,1024,2048,4096]{
            let (parent,mut members)=first(old_count);let pages=parent.pages();let old_link=parent.root_link(&pages);
            let ranges=parent.ranges();let suffix=vec![fact(old_count)];let new=member("data/third.lance",3,[3;32]);
            let expected=full(old_count+1,3).1;
            assert_eq!(row_root(&parent.directory,&ranges,3,old_count+1,&[],&suffix),Some(expected));
            let (bytes,seal)=build(&parent.directory,parent.seal.object_sha,&ranges,&pages,&old_link,[3;32],3,
                old_count+1,expected,&[],&suffix,std::slice::from_ref(&new),|p|parent.verifies(p)).unwrap();
            members.push(new.clone());assert_eq!(seal.identity.parent_pack,Some(parent.seal.object_sha));
            assert_eq!(seal.identity.row_root,expected);
            assert_eq!(seal.identity.member_root,Reference::build(SCOPE,3,[3;32],&members).unwrap().root.commitment());
            let next=Pack::new(bytes,seal,hash(b"test only exact successor pack receipt"));
            assert_eq!(next.directory.entries.iter().filter(|e|e.kind==Kind::RowLeaf).count(),1);
            assert_eq!(next.directory.prior.len(),ranges.len());
            assert!(next.directory.prior.iter().all(|p|parent.verifies(p)));
            assert!(build(&parent.directory,parent.seal.object_sha,&ranges,&pages,&old_link,[3;32],3,
                old_count+1,expected,&[],&suffix,std::slice::from_ref(&new),|_|false).is_err());
            assert!(build(&parent.directory,parent.seal.object_sha,&ranges,&[],&old_link,[3;32],3,
                old_count+1,expected,&[],&suffix,std::slice::from_ref(&new),|p|parent.verifies(p)).is_err());
        }
    }

    #[test]
    fn exact_older_pages_and_true_partial_tail_survive_next_append_without_copying_old_leaves(){
        let (first,mut members)=first(512);let mut pages=first.pages();let old_link=first.root_link(&pages);
        let ranges=first.ranges();let suffix=[fact(512)];let new=member("data/third.lance",3,[3;32]);
        let root=full(513,3).1;let (bytes,seal)=build(&first.directory,first.seal.object_sha,&ranges,&pages,&old_link,
            [3;32],3,513,root,&[],&suffix,std::slice::from_ref(&new),|p|first.verifies(p)).unwrap();
        members.push(new);let second=Pack::new(bytes,seal,hash(b"test only exact second pack receipt"));
        let second_pages=second.pages();let root_link=second.root_link(&second_pages);pages.extend(second_pages);
        let mut old=second.directory.prior.clone();old.sort_by_key(|p|p.first);let tail=[fact(512)];
        let suffix=[fact(513),fact(514)];let fourth=member("data/fourth.lance",4,[4;32]);let expected=full(515,4).1;
        assert_eq!(row_root(&second.directory,&old,4,515,&tail,&suffix),Some(expected));
        assert!(row_root(&second.directory,&old,4,515,&[Some((9,[9;32]))],&suffix).is_none());
        let (bytes,seal)=build(&second.directory,second.seal.object_sha,&old,&pages,&root_link,[4;32],4,515,
            expected,&tail,&suffix,std::slice::from_ref(&fourth),|p|first.verifies(p)||second.verifies(p)).unwrap();
        members.push(fourth);assert_eq!(seal.identity.member_root,Reference::build(SCOPE,4,[4;32],&members).unwrap().root.commitment());
        let result=Pack::new(bytes,seal,hash(b"test only exact third pack receipt"));
        assert_eq!(result.directory.entries.iter().filter(|e|e.kind==Kind::RowLeaf).count(),1);
        assert_eq!(result.directory.prior.len(),2);assert!(result.directory.prior.iter().all(|p|first.verifies(p)));
        let mut wrong=old.clone();wrong[0].semantic=[0;32];
        assert!(row_root(&second.directory,&wrong,4,515,&tail,&suffix).is_none());
        assert!(build(&second.directory,second.seal.object_sha,&old,&second.pages(),&root_link,[4;32],4,515,
            expected,&tail,&suffix,&[member("data/new.lance",4,[4;32])],|p|first.verifies(p)||second.verifies(p)).is_err());
        assert!(build(&second.directory,second.seal.object_sha,&old,&pages,&root_link,[4;32],4,515,
            expected,&tail,&suffix,&[member("data/first.lance",4,[4;32])],|p|first.verifies(p)||second.verifies(p)).is_err());
    }
}
