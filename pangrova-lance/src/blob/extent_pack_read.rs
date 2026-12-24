//! Immutable original pack reconstruction, using only the original exact
//! provider receipt and selected historical link authority.
use futures::StreamExt;
use prost::Message;
use sha2::{Digest,Sha256};
use crate::{canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef,LanceBlobExtentRoot,LanceReadObjectReceipt,LanceBlobMemberProof,LanceBlobSelection,LanceBlobExtentPriorNeed},
    storage::exact_object::ExactObject,table::managed_reference::blob_extent_scope,write::write_identity::hex_digest};
use super::{extent_directory::{self as dir,Directory,Identity,Kind,Seal,Entry,PriorRow,Peak,RowLeaf},
    hierarchical_extent::{Extent,Child},
    member_root::{self,Member,Proof},
    member_page::{self,Link,MemberPriorRef,Page,PriorPage,SelectedMember,SelectionBudget,SelectionContext,
        SelectionPage,SelectionRequest,SelectionRoot,select_member}};
type Hash=[u8;32];
fn hash(v:&[u8])->Hash{Sha256::digest(v).into()}
fn digest(v:&[u8])->Result<Hash,String>{v.try_into().map_err(|_|"Invalid extent digest".into())}
pub(crate) struct AcceptedPack {directory:Directory,bytes:Vec<u8>,receipt:Hash}
pub(super) enum SelectFailure { Invalid, MissingPrior(MemberPriorRef) }
impl AcceptedPack {
    pub(crate) async fn open(source:&AcceptedSourceSnapshotRef,root:&LanceBlobExtentRoot,
        receipt:&LanceReadObjectReceipt,object:&ExactObject)->Result<Self,String>{
        crate::table::managed_reference::validate_extent_snapshot(source)?;
        let scope=blob_extent_scope(source)?;
        let intent=digest(&root.publication_intent_sha256)?;
        let expected=digest(&root.pack_sha256)?;
        let path=format!("_pangrova/blob-extents/{}/{}.bin",hex_digest(&intent),hex_digest(&expected));
        let canonical=hash(&receipt.encode_to_vec());
        let (bytes,physical)=super::extent_stage::exact_receipt(source,receipt)?;
        if source.closure_profile!=2||source.version!=root.version||source.membership_id!=hex_digest(&intent)
            ||root.version==0||(root.version==1&&(!root.parent_pack_sha256.is_empty()||root.rows>4096
                ||root.data_objects>256||root.data_bytes>256*1024*1024))
            ||root.format_version!=1||root.source_scope_sha256!=scope||root.rows==0||root.rows>1u64<<32
            ||root.data_objects==0||root.data_objects>2_097_152||root.data_bytes==0
            ||root.pack_bytes==0||root.pack_bytes>1024*1024||root.pack_index_bytes==0
            ||root.pack_index_bytes>64*1024||root.pack_index_bytes>=root.pack_bytes
            ||receipt.relative_path!=path||physical!=expected||bytes!=root.pack_bytes
            ||object.blob_receipt()!=Some(canonical)||object.size()!=root.pack_bytes{return Err("Original extent pack receipt differs".into())}
        let field=root.blob_field_id.filter(|f|*f>=0).ok_or("Invalid extent field")? as u32;
        let id=Identity{scope,intent,field,version:root.version,rows:root.rows,members:root.data_objects,
            member_bytes:root.data_bytes,row_root:digest(&root.row_root_sha256)?,member_root:digest(&root.member_root_sha256)?,
            parent_pack:if root.parent_pack_sha256.is_empty(){None}else{Some(digest(&root.parent_pack_sha256)?)}};
        let seal=Seal{identity:id,index_bytes:root.pack_index_bytes.try_into().map_err(|_|"Invalid index bytes")?,
            index_sha:digest(&root.pack_index_sha256)?,object_bytes:root.pack_bytes.try_into().map_err(|_|"Invalid pack bytes")?,
            object_sha:expected};
        let mut stream=object.stream_range(0..object.size(),64*1024).await.map_err(|e|e.to_string())?;
        let mut data=Vec::with_capacity(root.pack_bytes as usize);
        while let Some(p)=stream.next().await{
            let p=p.map_err(|e|e.to_string())?;
            if data.len().checked_add(p.len()).is_none_or(|n|n>root.pack_bytes as usize){return Err("Extent pack length changed".into())}
            data.extend_from_slice(&p);
        }
        if data.len() as u64!=root.pack_bytes||hash(&data)!=expected{return Err("Extent pack bytes changed".into())}
        let directory=Directory::verify(&data[..seal.index_bytes as usize],&seal).ok_or("Extent directory differs")?;
        Ok(Self{directory,bytes:data,receipt:canonical})
    }
    fn page(&self,index:u16,retained:bool,remaining:usize)->Option<SelectionPage>{
        let e=self.directory.entries.iter().find(|e|e.kind==Kind::MemberPage&&e.id==index)?;
        if e.len as usize>remaining{return None}
        let r=self.directory.range(Kind::MemberPage,index)?;let b=self.bytes.get(r.start as usize..r.end as usize)?;
        let id=&self.directory.identity;
        if retained{PriorPage::reopen(self.receipt,e.offset,b,id.scope,id.version,id.intent,index,e.sha).map(SelectionPage::Retained)}
        else{Page::decode(b,id.scope,id.version,id.intent,index,e.sha).map(SelectionPage::Current)}
    }
    fn context(&self,c:&SelectionContext)->bool{
        let id=&self.directory.identity;
        c.scope==id.scope&&c.version==id.version&&c.intent==id.intent&&c.receipt==Some(self.receipt)
    }
    fn prior(&self,p:&MemberPriorRef)->bool{
        self.receipt==p.receipt&&self.directory.identity.scope==p.scope&&self.directory.identity.version==p.version
            &&self.directory.entries.iter().any(|e|e.kind==Kind::MemberPage&&e.id==p.page&&e.offset==p.offset&&e.len==p.bytes&&e.sha==p.page_sha)
    }
    /// A missing previously authenticated edge is returned to the original
    /// pinned ancestor authority; no discovery or guessing of a provider path.
    pub(super) fn select(&self,path:&str,ancestors:&[AcceptedPack],budget:SelectionBudget)->Result<SelectedMember,SelectFailure>{
        if ancestors.len()>128||self.bytes.len().checked_add(ancestors.iter().try_fold(0usize,|n,p|n.checked_add(p.bytes.len()))
            .ok_or(SelectFailure::Invalid)?).is_none_or(|n|n>8*1024*1024){return Err(SelectFailure::Invalid)}
        let id=&self.directory.identity;
        if ancestors.iter().enumerate().any(|(i,p)|p.directory.identity.scope!=id.scope||p.directory.identity.version>=id.version
            ||ancestors[..i].iter().any(|q|q.receipt==p.receipt||q.directory.identity.version==p.directory.identity.version)){
            return Err(SelectFailure::Invalid)
        }
        let root=SelectionRoot{scope:id.scope,version:id.version,intent:id.intent,count:id.members,bytes:id.member_bytes,commitment:id.member_root};
        let link=Link::decode_local_root(&self.directory.member_link).ok_or(SelectFailure::Invalid)?;
        let mut missing=None;
        select_member(root,&link,path,budget,|request,remaining|{
            match request{
                SelectionRequest::Local{context,page} if context.receipt.is_none()=>self.page(*page,false,remaining),
                SelectionRequest::Local{context,page}=>ancestors.iter().find(|p|p.context(context))?.page(*page,true,remaining),
                SelectionRequest::Prior(prior)=>{
                    if let Some(p)=ancestors.iter().find(|p|p.prior(prior)){p.page(prior.page,true,remaining)}
                    else if ancestors.iter().any(|p|p.receipt==prior.receipt||p.directory.identity.version==prior.version){None}
                    else{missing=Some(prior.clone());None}
                }
            }
        }).ok_or_else(||missing.map_or(SelectFailure::Invalid,SelectFailure::MissingPrior))
    }
}


/// Same original typed root binding checked before any selected provider read.
pub(crate) fn require_member(source:&AcceptedSourceSnapshotRef,root:&LanceBlobExtentRoot,
        receipt:&LanceReadObjectReceipt,proof:&LanceBlobMemberProof)->Result<(),String>{
    let scope=blob_extent_scope(source)?;
    let intent=digest(&root.publication_intent_sha256)?;
    let (size,_)=super::extent_stage::exact_receipt(source,receipt)?;
    if source.closure_profile!=2||source.version!=root.version||source.membership_id!=hex_digest(&intent)
        ||root.version==0||(root.version==1&&(!root.parent_pack_sha256.is_empty()||root.rows>4096
                ||root.data_objects>256||root.data_bytes>256*1024*1024))
            ||root.format_version!=1||root.source_scope_sha256!=scope||root.rows==0||root.rows>1u64<<32
        ||root.data_objects==0||root.data_objects>2_097_152||root.data_bytes==0
        ||root.blob_field_id.is_none_or(|x|x<0)||root.pack_bytes==0||root.pack_bytes>1024*1024
        ||root.pack_index_bytes==0||root.pack_index_bytes>64*1024||root.pack_index_bytes>=root.pack_bytes
        ||root.pack_sha256.len()!=32||root.pack_index_sha256.len()!=32||root.row_root_sha256.len()!=32
        ||(!root.parent_pack_sha256.is_empty()&&root.parent_pack_sha256.len()!=32)
        ||proof.relative_path!=receipt.relative_path||proof.created_version==0||proof.created_version>root.version
        ||!matches!(proof.role,3|4)||(proof.role==3)!=receipt.relative_path.starts_with("data/")
        ||(proof.created_version==root.version&&proof.created_intent_sha256!=intent){
        return Err("Selected member differs from original typed extent".into())
    }
    let member=Member{relative_path:proof.relative_path.clone(),role:proof.role as u8,
        created_version:proof.created_version,created_intent:digest(&proof.created_intent_sha256)?,
        size,receipt:hash(&receipt.encode_to_vec())};
    let sparse=Proof::decode(&proof.sparse_proof).ok_or("Original selected sparse proof is malformed")?;
    if !member_root::verify_committed_member(scope,root.version,intent,root.data_objects,root.data_bytes,
            digest(&root.member_root_sha256)?,&member,&sparse){return Err("Selected member is not in the exact accepted extent".into())}
    Ok(())
}

/// Typed descriptor selection only. Legacy flat complete-membership hash is
/// never accepted here; each actual selected exact receipt has its own proof.
pub(crate) fn require_selection(selection:&LanceBlobSelection)->Result<(),String>{
    let source=selection.accepted_snapshot.as_ref().ok_or("Missing original extent snapshot")?;
    let root=selection.extent_root.as_ref().ok_or("Missing original extent root")?;
    let pack=selection.extent_pack.as_ref().ok_or("Missing original extent pack")?;
    let (size,digest)=super::extent_stage::exact_receipt(source,pack)?;
    let expected_path=format!("_pangrova/blob-extents/{}/{}.bin",source.membership_id,hex_digest(&digest));
    if selection.closure_profile!=2||selection.extent_role_sha256.len()!=32
        ||selection.complete_membership_sha256.is_some()||selection.complete_data_objects!=0
        ||root.blob_field_id!=Some(selection.field_id)||selection.stable_row_id>=root.rows
        ||pack.relative_path!=expected_path||size!=root.pack_bytes||digest.as_slice()!=root.pack_sha256
        ||selection.descriptor_objects.is_empty()||selection.descriptor_objects.len()>3
        ||selection.member_proofs.len()!=selection.descriptor_objects.len(){
        return Err("Invalid original extent descriptor cohort".into())
    }
    let mut last="";
    for (receipt,proof) in selection.descriptor_objects.iter().zip(&selection.member_proofs){
        if receipt.relative_path.as_str()<=last{return Err("Original extent descriptor order differs".into())}
        last=&receipt.relative_path;require_member(source,root,receipt,proof)?;
    }
    let observed=crate::table::managed_reference::lance_object_membership_digest(&source.dataset_uri,
        &source.exact_revision_scope_sha256,&selection.descriptor_objects)?;
    if crate::blob::retained_source::digest32(selection.selected_membership_sha256.as_ref())?!=observed{
        return Err("Original extent selected receipt digest differs".into())
    }
    Ok(())
}


pub(crate) enum WireSelect { Member(LanceBlobMemberProof), Prior(LanceBlobExtentPriorNeed), Absent }

impl AcceptedPack{
    pub(crate) fn select_wire(&self,path:&str,ancestors:&[AcceptedPack])->Result<WireSelect,String>{
        match self.select(path,ancestors,SelectionBudget{pages:257,bytes:8*1024*1024}){
            Ok(selected)=>match selected.member {
                None=>Ok(WireSelect::Absent),
                Some(m)=>Ok(WireSelect::Member(LanceBlobMemberProof{relative_path:m.relative_path,role:m.role.into(),
                    created_version:m.created_version,created_intent_sha256:m.created_intent.to_vec(),
                    sparse_proof:selected.proof.encode().ok_or("Original selected proof is not canonical")?})),
            },
            Err(SelectFailure::MissingPrior(p))=>Ok(WireSelect::Prior(LanceBlobExtentPriorNeed{
                version:p.version,receipt_sha256:p.receipt.to_vec(),offset:p.offset,length:p.bytes,page_sha256:p.page_sha.to_vec()
            })),
            Err(SelectFailure::Invalid)=>Err("Original selected member extent proof is invalid".into())
        }
    }
}


impl AcceptedPack{
    pub(super) fn directory(&self)->&Directory{&self.directory}
    pub(super) fn receipt(&self)->Hash{self.receipt}
    pub(super) fn pack_sha(&self)->Hash{hash(&self.bytes)}
    pub(super) fn pack_bytes(&self)->usize{self.bytes.len()}
    fn bytes_for(&self,e:&Entry)->Option<&[u8]>{
        let range=self.directory.range(e.kind,e.id)?;
        let bytes=self.bytes.get(range.start as usize..range.end as usize)?;
        self.directory.verifies_payload(e.kind,e.id,bytes).then_some(bytes)
    }
    fn local_child(&self,child:&Child,level:u8)->Option<&Entry>{
        let kind=if level==1{Kind::RowLeaf}else{Kind::RowNode};
        let mut entries=self.directory.entries.iter().filter(|e| e.kind==kind &&
            dir::local_row_binding(&self.directory.identity,e)==Some(child.receipt));
        let e=entries.next()?;
        if entries.next().is_some()||e.first!=child.first||e.rows!=child.rows||e.sha!=child.content
            ||e.proof!=child.proof||u64::from(e.len)!=child.bytes||child.version!=self.directory.identity.version{return None}
        Some(e)
    }
    pub(super) fn verifies_row_prior(&self,prior:&PriorRow,scope:Hash,field:u32)->bool{
        let id=&self.directory.identity;
        self.receipt==prior.receipt&&id.scope==scope&&id.field==field&&id.version==prior.version&&id.intent==prior.intent
            &&self.directory.entries.iter().any(|e|e.kind!=Kind::MemberPage&&e.offset==prior.offset
                &&e.len==prior.len&&e.first==prior.first&&e.rows==prior.rows&&e.sha==prior.sha&&e.proof==prior.proof
                &&self.bytes_for(e).is_some())
    }
    /// Exact complete prior subtrees from the *current* accepted root. Local
    /// rows are recomputed from actual canonical facts; older ranges retain
    /// their authenticated accepted semantic commitment and exact receipt.
    pub(super) fn complete_row_ranges(&self,ancestors:&[AcceptedPack])->Option<Vec<PriorRow>>{
        let id=&self.directory.identity;
        let completed=id.rows-id.rows%256;
        let root=self.directory.entries.iter().find(|e|e.kind==Kind::RowNode&&e.id==self.directory.row_node)?;
        let root_bytes=self.bytes_for(root)?;
        self.directory.verify_row_graph(root_bytes,|kind,slot|{
            self.directory.entries.iter().find(|e|e.kind==kind&&e.id==slot).and_then(|e|self.bytes_for(e)).map(ToOwned::to_owned)
        },|p|ancestors.iter().any(|a|a.verifies_row_prior(p,id.scope,id.field)))?;
        // Expand only the right boundary: complete aligned subtrees retain
        // their current exact pack entry or original historical receipt.
        fn semantic(pack:&AcceptedPack,e:&Entry)->Option<Peak>{
            let id=&pack.directory.identity;
            if e.kind==Kind::RowLeaf{
                return Some(Peak{first:e.first,rows:e.rows,digest:RowLeaf::decode(pack.bytes_for(e)?,
                    id.scope,id.field,id.version,e.first,e.rows,e.proof)?.semantic()?})
            }
            let node=Extent::decode(pack.bytes_for(e)?,e.sha)?;
            let mut peaks=Vec::new();
            for child in &node.children{
                if let Some(local)=pack.local_child(child,node.level){peaks.push(semantic(pack,local)?);}
                else{
                    let old=pack.directory.prior_row(child.receipt)?;
                    peaks.push(Peak{first:old.first,rows:old.rows,digest:old.semantic});
                }
            }
            // A complete power-of-two range has one semantic peak. Rebase
            // ordinal only in the frontier folding algorithm by using actual
            // semantic leaves with their absolute coordinates; see range fold.
            super::extent_successor_rows::fold_complete_range(id.field,e.first,e.rows,&peaks)
        }
        fn visit(pack:&AcceptedPack,e:&Entry,end:u64,out:&mut Vec<PriorRow>)->Option<()> {
            let id=&pack.directory.identity;
            if e.first>=end{return Some(())}
            let last=e.first.checked_add(e.rows)?;
            // The semantic frontier is binary, but physical COW routing
            // is a 16-ary tree. A binary-aligned partial row NODE (e.g.
            // 512 rows at level1) cannot replace a complete 4096-row node
            // or either of its 256-row children in the next larger extent.
            // Retain only the exact full span of this physical level.
            let full_span=match e.kind{
                Kind::RowLeaf=>256,
                Kind::RowNode=>256_u64.checked_mul(16_u64.checked_pow(
                    Extent::decode(pack.bytes_for(e)?,e.sha)?.level.into())?)?,
                Kind::MemberPage=>return None,
            };
            if last<=end && e.rows==full_span && e.first%full_span==0{
                let peak=semantic(pack,e)?;
                out.push(PriorRow{receipt:pack.receipt,intent:id.intent,version:id.version,offset:e.offset,
                    len:e.len,first:e.first,rows:e.rows,sha:e.sha,proof:e.proof,semantic:peak.digest});
                return Some(())
            }
            if e.kind!=Kind::RowNode{return None}
            let node=Extent::decode(pack.bytes_for(e)?,e.sha)?;
            for child in &node.children{
                if child.first>=end{break}
                if let Some(local)=pack.local_child(child,node.level){visit(pack,local,end,out)?;}
                else{
                    let old=pack.directory.prior_row(child.receipt)?;
                    let span=256_u64.checked_mul(16_u64.checked_pow(
                        node.level.checked_sub(1)?.into())?)?;
                    if old.first.checked_add(old.rows)?>end||old.rows!=span||old.first%span!=0{return None}
                    out.push(old.clone());
                }
            }
            Some(())
        }
        let mut out=Vec::new();
        if completed>0{visit(self,root,completed,&mut out)?;}
        let mut at=0u64;
        for p in &out{if p.first!=at{return None}at=at.checked_add(p.rows)?;}
        (at==completed&&out.len()<=128).then_some(out)
    }

    /// Actual exact physical member pages, bounded by the already read pack.
    pub(super) fn retained_member_pages(&self)->Option<Vec<PriorPage>>{
        let id=&self.directory.identity;
        self.directory.entries.iter().filter(|e|e.kind==Kind::MemberPage).map(|e|{
            let page=PriorPage::reopen(self.receipt,e.offset,self.bytes_for(e)?,id.scope,id.version,id.intent,e.id,e.sha)?;
            if id.parent_pack.is_some()&&page.has_legacy_import(){return None}Some(page)
        }).collect()
    }
    pub(super) fn retained_member_root(&self,pages:&[PriorPage])->Option<Link>{
        let id=&self.directory.identity;
        member_page::retain(&Link::decode_local_root(&self.directory.member_link)?,pages,self.receipt,id.scope,id.version,id.intent)
    }
}

/// One bounded command61 successor discovery. A missing reference below is
/// observed only while traversing an authenticated current local root or the
/// exact subtree named by an already authenticated earlier link. A tentative
/// semantic value enables structural discovery only; a missing witness never
/// makes this method return successful readiness or authorizes provider IO.
struct SuccessorDiscovery<'a>{
    ancestors:&'a [AcceptedPack],
    missing:Option<LanceBlobExtentPriorNeed>,
    row_nodes:std::collections::BTreeSet<(Hash,Kind,u16)>,
    reached:std::collections::BTreeSet<Hash>,
}
impl SuccessorDiscovery<'_>{
    fn need(&mut self,version:u64,receipt:Hash,offset:u64,length:u32,sha:Hash){
        if self.missing.is_none(){self.missing=Some(LanceBlobExtentPriorNeed{version,
            receipt_sha256:receipt.to_vec(),offset,length,page_sha256:sha.to_vec()});}
    }
    fn row_prior(&mut self,owner:&AcceptedPack,prior:&PriorRow)->Option<Peak>{
        let id=&owner.directory.identity;
        if prior.version==0||prior.version>=id.version||prior.receipt==owner.receipt{return None}
        let matching=self.ancestors.iter().position(|p|p.receipt==prior.receipt&&p.directory.identity.version==prior.version);
        let Some(index)=matching else{
            if self.ancestors.iter().any(|p|p.receipt==prior.receipt||p.directory.identity.version==prior.version){return None}
            self.need(prior.version,prior.receipt,prior.offset,prior.len,prior.sha);
            return Some(Peak{first:prior.first,rows:prior.rows,digest:prior.semantic})
        };
        let ancestors=self.ancestors;let pack=&ancestors[index];
        self.reached.insert(pack.receipt);
        if prior.version.checked_add(1)==Some(id.version)&&id.parent_pack!=Some(pack.pack_sha()){return None}
        if !pack.verifies_row_prior(prior,id.scope,id.field){return None}
        let mut entries=pack.directory.entries.iter().filter(|e|e.kind!=Kind::MemberPage&&e.offset==prior.offset
            &&e.len==prior.len&&e.first==prior.first&&e.rows==prior.rows&&e.sha==prior.sha&&e.proof==prior.proof);
        let entry=entries.next()?;if entries.next().is_some()||!pack.reaches_local_row_entry(entry){return None}
        let actual=self.row_node(pack,entry)?;
        (actual.first==prior.first&&actual.rows==prior.rows&&actual.digest==prior.semantic).then_some(actual)
    }
    fn row_node(&mut self,owner:&AcceptedPack,entry:&Entry)->Option<Peak>{
        let id=&owner.directory.identity;
        if !self.row_nodes.insert((owner.receipt,entry.kind,entry.id))||self.row_nodes.len()>16384{return None}
        let bytes=owner.bytes_for(entry)?;
        match entry.kind{
            Kind::RowLeaf=>{
                if entry.rows!=256||entry.first%256!=0{return None}
                let leaf=RowLeaf::decode(bytes,id.scope,id.field,id.version,entry.first,entry.rows,entry.proof)?;
                Some(Peak{first:entry.first,rows:entry.rows,digest:leaf.semantic()?})
            }
            Kind::RowNode=>{
                let node=Extent::decode(bytes,entry.sha)?;
                let width=256u64.checked_mul(16u64.checked_pow(node.level.into())?)?;
                if node.scope!=id.scope||node.field!=id.field||node.version!=id.version||node.first!=entry.first
                    ||node.rows!=entry.rows||entry.rows!=width||entry.first%width!=0||entry.proof!=entry.sha{return None}
                let mut peaks=Vec::new();
                let expected_width=256u64.checked_mul(16u64.checked_pow(node.level.checked_sub(1)?.into())?)?;
                for child in &node.children{
                    if child.rows!=expected_width||child.first%expected_width!=0{return None}
                    if let Some(local)=owner.local_child(child,node.level){peaks.push(self.row_node(owner,local)?);}
                    else{
                        let prior=owner.directory.prior_row(child.receipt)?;
                        if child.first!=prior.first||child.rows!=prior.rows||child.version!=prior.version
                            ||child.bytes!=u64::from(prior.len)||child.content!=prior.sha||child.proof!=prior.proof{return None}
                        if prior.rows!=expected_width{return None}
                        peaks.push(self.row_prior(owner,prior)?);
                    }
                }
                super::extent_successor_rows::fold_complete_range(id.field,entry.first,entry.rows,&peaks)
            }
            _=>None,
        }
    }
}

impl AcceptedPack{
    /// Verify the actual local ancestor path to one exact entry in an older
    /// accepted directory. Do not trust a loose index entry or traverse an unrelated branch.
    fn reaches_local_row_entry(&self,target:&Entry)->bool{
        let id=&self.directory.identity;
        let Some(mut current)=self.directory.entries.iter().find(|e|e.kind==Kind::RowNode&&e.id==self.directory.row_node) else{return false};
        let Some(target_end)=target.first.checked_add(target.rows) else{return false};
        let mut seen=std::collections::BTreeSet::new();
        loop{
            if !seen.insert((current.kind,current.id))||seen.len()>8{return false}
            let Some(bytes)=self.bytes_for(current) else{return false};
            if current==target{return true}
            if current.kind!=Kind::RowNode{return false}
            let Some(node)=Extent::decode(bytes,current.sha) else{return false};
            if node.scope!=id.scope||node.field!=id.field||node.version!=id.version||node.first!=current.first
                ||node.rows!=current.rows{return false}
            let mut children=node.children.iter().filter(|c|c.first<=target.first
                &&c.first.checked_add(c.rows).is_some_and(|end|end>=target_end));
            let Some(child)=children.next() else{return false};
            if children.next().is_some(){return false}
            let Some(next)=self.local_child(child,node.level) else{return false};current=next;
        }
    }

    pub(crate) fn next_successor_prior(&self,ancestors:&[AcceptedPack])->Result<Option<LanceBlobExtentPriorNeed>,String>{
        let id=&self.directory.identity;
        let mut total=self.bytes.len();let mut receipts=std::collections::BTreeSet::from([self.receipt]);
        let mut versions=std::collections::BTreeSet::from([id.version]);
        if ancestors.len()>128{return Err("Original successor discovery pack budget exceeded".into())}
        for pack in ancestors{
            let old=&pack.directory.identity;
            if old.scope!=id.scope||old.field!=id.field||old.version>=id.version||old.rows>=id.rows
                ||!receipts.insert(pack.receipt)||!versions.insert(old.version){return Err("Invalid original successor ancestor roster".into())}
            total=total.checked_add(pack.bytes.len()).ok_or("Original successor discovery byte overflow")?;
        }
        if total>8*1024*1024{return Err("Original successor discovery grant exhausted".into())}
        let mut state=SuccessorDiscovery{ancestors,missing:None,row_nodes:std::collections::BTreeSet::new(),
            reached:std::collections::BTreeSet::new()};
        let root=self.directory.entries.iter().find(|e|e.kind==Kind::RowNode&&e.id==self.directory.row_node)
            .and_then(|e|self.bytes_for(e)).ok_or("Original successor row root is absent")?;
        self.directory.verify_row_graph(root,|kind,slot|self.directory.entries.iter()
                .find(|e|e.kind==kind&&e.id==slot).and_then(|e|self.bytes_for(e)).map(ToOwned::to_owned),
            |prior|state.row_prior(self,prior).is_some()).ok_or("Original successor row ancestry invalid")?;
        let mut queue=std::collections::VecDeque::new();
        self.directory.verify_member_graph(|page|self.directory.entries.iter().find(|e|e.kind==Kind::MemberPage&&e.id==page)
                .and_then(|e|self.bytes_for(e)).map(ToOwned::to_owned),|prior|{
                    queue.push_back((id.version,id.parent_pack,prior.clone()));true})
            .ok_or("Original successor local member graph invalid")?;
        let mut pages=Vec::new();
        let local_pages=self.directory.entries.iter().filter(|entry|entry.kind==Kind::MemberPage).count();
        for pack in ancestors{
            pages.extend(pack.retained_member_pages().ok_or("Original successor retained page invalid")?);
            if local_pages.checked_add(pages.len()).is_none_or(|n|n>128){
                return Err("Original successor retained page grant exhausted".into())
            }
        }
        let mut visited=std::collections::BTreeSet::new();
        while let Some((origin_version,origin_parent,prior))=queue.pop_front(){
            if prior.version==0||!visited.insert((prior.receipt,prior.version,prior.page,prior.slot))||visited.len()>4096{
                return Err("Original successor member ancestry repeats or exceeds its bound".into())
            }
            if let Some(pack)=ancestors.iter().find(|p|p.receipt==prior.receipt&&p.directory.identity.version==prior.version){
                if prior.version.checked_add(1)==Some(origin_version)&&origin_parent!=Some(pack.pack_sha()){
                    return Err("Original successor immediate parent pack differs".into())
                }
                state.reached.insert(prior.receipt);
                let root=Link::decode_local_root(&pack.directory.member_link).ok_or("Original prior member root invalid")?;
                let older=member_page::retained_subtree_references(&prior,&root,&pages)
                    .ok_or("Original successor exact prior member subtree invalid")?;
                queue.extend(older.into_iter().map(|reference|(pack.directory.identity.version,
                    pack.directory.identity.parent_pack,reference)));
            }else{
                if ancestors.iter().any(|p|p.receipt==prior.receipt||p.directory.identity.version==prior.version){
                    return Err("Original successor prior member identity differs".into())
                }
                state.need(prior.version,prior.receipt,prior.offset,prior.bytes,prior.page_sha);
            }
        }
        if state.missing.is_none()&&state.reached.len()!=ancestors.len(){
            return Err("Original successor ancestor roster contains unrelated accepted packs".into())
        }
        Ok(state.missing)
    }
}

#[cfg(test)]
mod aligned_row_range_tests {
    use super::*;
    use super::super::{extent_directory::{self as directory,Payload},member_page::Plan,
        extent_successor_rows};

    pub(super) fn fixture(rows:u64)->AcceptedPack {
        let scope=hash(b"test original accepted scope");let intent=hash(b"test original intent");
        let field=7;let version=2;
        let leaves=(0..rows).step_by(256).map(|first|RowLeaf{scope,field,version,first,
            facts:vec![None;(rows-first).min(256) as usize]}).collect::<Vec<_>>();
        let leaf_peaks=leaves.iter().map(|l|Peak{first:l.first,rows:l.facts.len() as u64,
            digest:l.semantic().unwrap()}).collect::<Vec<_>>();
        let peaks=directory::frontier_from_leaves(field,rows,&leaf_peaks).unwrap();
        let row_root=directory::semantic_row_root(field,rows,&peaks).unwrap();
        let member=Member{relative_path:"data/item.lance".into(),role:3,created_version:version,
            created_intent:intent,size:100,receipt:hash(b"fixture only exact member")};
        let mut plan=Plan::new(scope,version,intent,1024*1024).unwrap();
        let link=plan.insert(None,&member,&[]).unwrap();
        let (pages,link)=plan.finalize(&link).unwrap();
        let member_root=member_root::commitment_for(scope,version,intent,1,100,link.root_digest().unwrap()).unwrap();
        let identity=Identity{scope,intent,field,version,rows,members:1,member_bytes:100,
            row_root,member_root,parent_pack:None};
        let mut children=Vec::new();let mut payloads=Vec::new();
        for (index,leaf) in leaves.into_iter().enumerate(){
            let proof=leaf.semantic().unwrap();let bytes=leaf.encode().unwrap();let len=bytes.len() as u32;
            let e=Entry{kind:Kind::RowLeaf,id:index as u16,first:leaf.first,rows:leaf.facts.len() as u64,
                offset:0,len,sha:hash(&bytes),proof};
            children.push(Child{first:e.first,rows:e.rows,version,bytes:u64::from(len),
                receipt:directory::local_row_binding(&identity,&e).unwrap(),content:e.sha,proof});
            payloads.push(Payload{kind:e.kind,id:e.id,first:e.first,rows:e.rows,bytes,proof});
        }
        let root=Extent{scope,field,version,level:1,first:0,rows,children}.encode().unwrap();
        payloads.push(Payload{kind:Kind::RowNode,id:0,first:0,rows,proof:hash(&root),bytes:root});
        for (index,bytes) in pages.into_iter().enumerate(){
            payloads.push(Payload{kind:Kind::MemberPage,id:index as u16,first:0,rows:0,proof:hash(&bytes),bytes});
        }
        let (bytes,seal)=directory::build(identity,peaks,0,&link,&payloads,vec![],|_|false,|_|false).unwrap();
        let directory=Directory::verify(&bytes[..seal.index_bytes as usize],&seal).unwrap();
        AcceptedPack{directory,bytes,receipt:hash(b"fixture only original pack receipt")}
    }

    #[test]
    fn partial_power_of_two_nodes_descend_to_reusable_complete_physical_children(){
        for count in [256_u64,512,1024,2048,4096]{
            let parent=fixture(count);
            let prior=parent.complete_row_ranges(&[]).unwrap();
            let expected_width=if count==4096{4096}else{256};
            assert_eq!(prior.len() as u64,count/expected_width);
            assert!(prior.iter().all(|p|p.rows==expected_width));
            let old=&parent.directory.identity;
            let mut new=old.clone();new.version+=1;new.intent=hash(b"next actual fixture");
            new.rows+=1;new.parent_pack=Some(hash(&parent.bytes));
            let leaves=(0..new.rows).step_by(256).map(|first| {
                let values=RowLeaf{scope:new.scope,field:new.field,version:new.version,first,
                    facts:vec![None;(new.rows-first).min(256) as usize]};
                Peak{first,rows:values.facts.len() as u64,digest:values.semantic().unwrap()}
            }).collect::<Vec<_>>();
            let peaks=directory::frontier_from_leaves(new.field,new.rows,&leaves).unwrap();
            new.row_root=directory::semantic_row_root(new.field,new.rows,&peaks).unwrap();
            let successor=extent_successor_rows::build(&parent.directory,&new,&prior,&[],&[None],
                |p|parent.verifies_row_prior(p,old.scope,old.field)).unwrap();
            assert_eq!(successor.peaks,peaks);
            assert_eq!(successor.prior,prior);
        }
    }
}

#[cfg(test)]
mod successor_discovery_tests {
    use super::*;
    use super::super::{extent_stage::extent_successor_pack,member_root::Member};
    use super::aligned_row_range_tests::fixture;
    fn successor(parent:&AcceptedPack,ancestors:&[AcceptedPack])->AcceptedPack{
        successor_with_parent(parent,ancestors,hash(&parent.bytes))
    }
    fn successor_with_parent(parent:&AcceptedPack,ancestors:&[AcceptedPack],parent_sha:Hash)->AcceptedPack{
        assert!(parent.next_successor_prior(ancestors).unwrap().is_none());
        let id=&parent.directory.identity;let version=id.version+1;let intent=hash(&version.to_be_bytes());
        let old=parent.complete_row_ranges(ancestors).unwrap();let mut pages=parent.retained_member_pages().unwrap();
        let root=parent.retained_member_root(&pages).unwrap();
        for old_pack in ancestors{pages.extend(old_pack.retained_member_pages().unwrap());}
        let tail=vec![None;(id.rows%256) as usize];let suffix=[None];
        let row_root=extent_successor_pack::row_root(&parent.directory,&old,version,id.rows+1,&tail,&suffix).unwrap();
        let member=Member{relative_path:format!("data/append-{version}.lance"),role:3,created_version:version,
            created_intent:intent,size:100,receipt:hash(&intent)};
        let (bytes,seal)=extent_successor_pack::build(&parent.directory,parent_sha,&old,&pages,&root,intent,
            version,id.rows+1,row_root,&tail,&suffix,&[member],|p|std::iter::once(parent).chain(ancestors)
                .any(|a|a.verifies_row_prior(p,id.scope,id.field))).unwrap();
        let directory=Directory::verify(&bytes[..seal.index_bytes as usize],&seal).unwrap();
        AcceptedPack{directory,bytes,receipt:hash(&version.to_be_bytes())}
    }
    #[test]
    fn exact_current_root_discovers_only_actual_reachable_prior_receipt_then_ready(){
        let parent=fixture(512);assert!(parent.next_successor_prior(&[]).unwrap().is_none());
        let child=successor(&parent,&[]);
        let need=child.next_successor_prior(&[]).unwrap().unwrap();
        assert_eq!(need.version,2);assert_eq!(need.receipt_sha256,parent.receipt);
        assert!(parent.directory.entries.iter().any(|e|e.offset==need.offset&&e.len==need.length
            &&e.sha==need.page_sha256.as_slice()));
        let mut wrong=fixture(1024);wrong.receipt=[9;32];
        assert!(child.next_successor_prior(&[wrong]).is_err());
        assert!(child.next_successor_prior(std::slice::from_ref(&parent)).unwrap().is_none());
        let bad_parent=successor_with_parent(&parent,&[],[7;32]);
        assert!(bad_parent.next_successor_prior(&[]).unwrap().is_some());
        assert!(bad_parent.next_successor_prior(std::slice::from_ref(&parent)).is_err());
        let grandchild=successor(&child,std::slice::from_ref(&parent));
        let need=grandchild.next_successor_prior(&[]).unwrap().unwrap();
        assert!(need.version==2||need.version==3);
        assert!(grandchild.next_successor_prior(std::slice::from_ref(&child)).unwrap().is_some());
        assert!(grandchild.next_successor_prior(&[parent,child]).unwrap().is_none());
    }
}
