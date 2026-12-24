//! Original typed append row extent, keeping the old semantic root and exact
//! retained ranges separate from new local bytes.
use sha2::{Digest,Sha256};
use super::{extent_directory::{self as dir,Directory,Entry,Identity,Kind,Payload,Peak,PriorRow,RowLeaf},
    hierarchical_extent::{Child,Extent}};
type Hash=[u8;32];type Fact=Option<(u64,Hash)>;
const LEAF:u64=256;
const MAX_DELTA:usize=4096;
fn hash(v:&[u8])->Hash{Sha256::digest(v).into()}
fn span(level:u8)->Option<u64>{LEAF.checked_mul(16_u64.checked_pow(level.into())?)}
pub(super) struct SuccessorRows {
    pub peaks:Vec<Peak>,pub root_node:u16,pub payloads:Vec<Payload>,pub prior:Vec<PriorRow>,
}
struct Build<'a>{id:&'a Identity,old:&'a[PriorRow],leaves:Vec<RowLeaf>,payloads:Vec<Payload>,leaf:u16,node:u16}
impl Build<'_>{
    fn local(&mut self,kind:Kind,first:u64,rows:u64,bytes:Vec<u8>,proof:Hash)->Option<Child>{
        let counter=match kind{Kind::RowLeaf=>&mut self.leaf,Kind::RowNode=>&mut self.node,_=>return None};
        let slot=*counter;*counter=counter.checked_add(1)?;
        let e=Entry{kind,id:slot,first,rows,offset:0,len:bytes.len().try_into().ok()?,sha:hash(&bytes),proof};
        let child=Child{first,rows,version:self.id.version,bytes:e.len.into(),
            receipt:dir::local_row_binding(self.id,&e)?,content:e.sha,proof};
        self.payloads.push(Payload{kind,id:slot,first,rows,bytes,proof});Some(child)
    }
    fn child(&mut self,level:u8,first:u64,rows:u64)->Option<Child>{
        if let Some(p)=self.old.iter().find(|r|r.first==first&&r.rows==rows){
            if rows!=span(level)?||(level==0&&p.proof!=p.semantic)||(level>0&&p.proof!=p.sha){return None}
            return Some(Child{first,rows,version:p.version,bytes:p.len.into(),receipt:p.binding(self.id.scope,self.id.field),
                content:p.sha,proof:p.proof})
        }
        if level==0{
            let l=self.leaves.iter().find(|l|l.first==first&&l.facts.len() as u64==rows)?;
            let b=l.encode()?;let p=l.semantic()?;return self.local(Kind::RowLeaf,first,rows,b,p)
        }
        self.node(level,first,rows)
    }
    fn node(&mut self,level:u8,first:u64,rows:u64)->Option<Child>{
        let width=span(level.checked_sub(1)?)?;let end=first.checked_add(rows)?;let mut at=first;
        let mut children=Vec::new();
        while at<end{let n=(end-at).min(width);children.push(self.child(level-1,at,n)?);at=at.checked_add(n)?;}
        let b=Extent{scope:self.id.scope,field:self.id.field,version:self.id.version,level,first,rows,children}.encode()?;
        let p=hash(&b);self.local(Kind::RowNode,first,rows,b,p)
    }
}
/// Absolute-coordinate complete binary semantic subtree. The original V3
/// domain uses the original stable row ordinal, not pack-local coordinates.
pub(super) fn fold_complete_range(field:u32,first:u64,rows:u64,peaks:&[Peak])->Option<Peak>{
    if rows<256||rows%256!=0||!(rows/256).is_power_of_two()||first%rows!=0{return None}
    let mut stack:Vec<Peak>=Vec::new();let mut at=first;
    for mut p in peaks.iter().copied(){
        if p.first!=at||p.rows<256||p.rows%256!=0||!(p.rows/256).is_power_of_two()||p.first%p.rows!=0{return None}
        at=at.checked_add(p.rows)?;
        while stack.last().is_some_and(|left|left.rows==p.rows){
            let l=stack.pop()?;let width=l.rows.checked_add(p.rows)?;
            if l.first%width!=0||l.first.checked_add(l.rows)?!=p.first{return None}
            let mut h=Sha256::new();h.update(b"pangrova.lance.managed-blob.tree-node.v3\0");
            h.update(field.to_be_bytes());h.update(l.first.to_be_bytes());h.update(width.to_be_bytes());h.update(l.digest);h.update(p.digest);
            p=Peak{first:l.first,rows:width,digest:h.finalize().into()};
        }
        stack.push(p)
    }
    if stack.len()!=1||at!=first.checked_add(rows)?||stack[0].rows!=rows{return None}stack.pop()
}

/// Old immutable complete ranges must be independently authenticated by the
/// exact accepted original pack reader. Tail is actual re-observed old row
/// bytes, not a stored digest; suffix is actual independently observed new rows.
pub(super) fn build(previous:&Directory,id:&Identity,old:&[PriorRow],tail:&[Fact],suffix:&[Fact],
        mut verify:impl FnMut(&PriorRow)->bool)->Option<SuccessorRows>{
    let prior=&previous.identity;
    if id.scope!=prior.scope||id.field!=prior.field||id.version!=prior.version.checked_add(1)?
        ||id.parent_pack.is_none()||suffix.is_empty()||suffix.len()>MAX_DELTA
        ||id.rows!=prior.rows.checked_add(suffix.len() as u64)?||id.rows>1u64<<32
        ||tail.len() as u64!=prior.rows%LEAF||old.len()>128{return None}
    let completed=prior.rows-prior.rows%LEAF;let mut at=0u64;let mut prefix=Vec::new();
    for p in old{
        if p.first!=at||p.rows==0||p.rows%LEAF!=0||p.first%p.rows!=0||p.version>prior.version||!verify(p){return None}
        at=at.checked_add(p.rows)?;prefix.push(Peak{first:p.first,rows:p.rows,digest:p.semantic});
    }
    if at!=completed{return None}
    let mut prior_peaks=prefix.clone();
    if !tail.is_empty(){
        let l=RowLeaf{scope:prior.scope,field:prior.field,version:prior.version,first:completed,facts:tail.to_vec()};
        prior_peaks.push(Peak{first:completed,rows:tail.len() as u64,digest:l.semantic()?});
    }
    let frontier=dir::frontier_from_leaves(prior.field,prior.rows,&prior_peaks)?;
    if frontier!=previous.peaks||dir::semantic_row_root(prior.field,prior.rows,&frontier)?!=prior.row_root{return None}
    let mut observed=Vec::with_capacity(tail.len()+suffix.len());observed.extend_from_slice(tail);observed.extend_from_slice(suffix);
    let mut leaves=Vec::new();
    for (i,chunk) in observed.chunks(LEAF as usize).enumerate(){
        let first=completed.checked_add((i as u64).checked_mul(LEAF)?)?;
        let l=RowLeaf{scope:id.scope,field:id.field,version:id.version,first,facts:chunk.to_vec()};
        prefix.push(Peak{first,rows:chunk.len() as u64,digest:l.semantic()?});leaves.push(l);
    }
    let peaks=dir::frontier_from_leaves(id.field,id.rows,&prefix)?;
    if dir::semantic_row_root(id.field,id.rows,&peaks)?!=id.row_root{return None}
    let mut level=1u8;while id.rows>span(level)?{level=level.checked_add(1)?;}
    let mut b=Build{id,old,leaves,payloads:Vec::new(),leaf:0,node:0};b.node(level,0,id.rows)?;
    let root_node=b.node.checked_sub(1)?;b.payloads.sort_by_key(|p|(p.kind,p.id));
    let mut prior=old.to_vec();prior.sort();
    Some(SuccessorRows{peaks,root_node,payloads:b.payloads,prior})
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fact(i:u64)->Fact {if i%3==0{None}else{Some((i,hash(&i.to_be_bytes())))}}
    fn complete(scope:Hash,field:u32,version:u64,rows:u64)->(Vec<Peak>,Hash){
        let leaves=(0..rows).map(fact).collect::<Vec<_>>().chunks(256).enumerate().map(|(i,c)|{
            let l=RowLeaf{scope,field,version,first:i as u64*256,facts:c.to_vec()};
            Peak{first:l.first,rows:c.len() as u64,digest:l.semantic().unwrap()}
        }).collect::<Vec<_>>();
        let p=dir::frontier_from_leaves(field,rows,&leaves).unwrap();
        let r=dir::semantic_row_root(field,rows,&p).unwrap();(p,r)
    }
    #[test]
    fn independent_full_oracle_across_capacity_and_actual_partial_tail(){
        let scope=[1;32];let field=7;
        for old_rows in [4096,4097,4100]{
            let (old_peaks,old_root)=complete(scope,field,2,old_rows);
            let (new_peaks,new_root)=complete(scope,field,3,old_rows+2);
            let previous=Directory{identity:Identity{scope,intent:[2;32],field,version:2,rows:old_rows,members:1,
                member_bytes:10,row_root:old_root,member_root:[5;32],parent_pack:None},
                peaks:old_peaks.clone(),row_node:0,member_link:vec![],entries:vec![],prior:vec![]};
            let mut target=previous.identity.clone();target.version=3;target.intent=[3;32];target.rows=old_rows+2;
            target.row_root=new_root;target.parent_pack=Some([4;32]);
            let retained=PriorRow{receipt:[9;32],intent:[2;32],version:2,offset:100,len:42,first:0,rows:4096,
                sha:[8;32],proof:[8;32],semantic:old_peaks[0].digest};
            let tail=(4096..old_rows).map(fact).collect::<Vec<_>>();
            let suffix=(old_rows..old_rows+2).map(fact).collect::<Vec<_>>();
            let actual=build(&previous,&target,&[retained.clone()],&tail,&suffix,|x|x==&retained).unwrap();
            assert_eq!(actual.peaks,new_peaks);assert_eq!(actual.prior,vec![retained.clone()]);
            assert_eq!(actual.payloads.iter().filter(|p|p.kind==Kind::RowLeaf).count(),1);
            assert!(actual.payloads.iter().any(|p|p.kind==Kind::RowNode&&p.id==actual.root_node));
            assert!(build(&previous,&target,&[retained.clone()],&tail,&suffix,|_|false).is_none());
            if !tail.is_empty(){let mut bad=tail.clone();bad[0]=Some((9,[8;32]));
                assert!(build(&previous,&target,&[retained.clone()],&bad,&suffix,|_|true).is_none());}
            let mut wrong=retained.clone();wrong.semantic=[0;32];
            assert!(build(&previous,&target,&[wrong],&tail,&suffix,|_|true).is_none());
        }
    }
}
