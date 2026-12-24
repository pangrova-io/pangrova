//! Owned local immutable snapshot data file. File name derives solely from
//! canonical manifest checksum; no peer-supplied path and no second authority.
//! Selection lives in the same GroupDb and is NOT inferred from directory names.
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom},
    path::{Path,PathBuf},
    sync::{Arc,Mutex,Weak,atomic::{AtomicU64,Ordering}},
};
use sha2::{Digest,Sha256};

static NEXT_STAGING:AtomicU64=AtomicU64::new(1);
fn invalid(msg:&'static str)->io::Error{io::Error::new(io::ErrorKind::InvalidData,msg)}
fn hex(digest:&[u8])->String{
    const DIGITS:&[u8;16]=b"0123456789abcdef";
    let mut out=String::with_capacity(digest.len()*2);
    for byte in digest{out.push(DIGITS[usize::from(byte>>4)] as char);out.push(DIGITS[usize::from(byte&15)] as char)}
    out
}
struct Root { path:PathBuf }
impl Root {
    fn validate(path:&Path)->io::Result<()>{
        if !path.is_absolute()||fs::canonicalize(path)?!=path{return Err(invalid("snapshot root not exact canonical local path"))}
        for ancestor in path.ancestors(){
            let meta=fs::symlink_metadata(ancestor)?;
            if !meta.is_dir()||meta.file_type().is_symlink(){return Err(invalid("snapshot root has symlink or non-directory"))}
        }
        #[cfg(unix)] {
            use std::os::unix::fs::PermissionsExt;
            if fs::metadata(path)?.permissions().mode()&0o022!=0{return Err(invalid("snapshot root writable by another principal"))}
        }
        Ok(())
    }
    fn artifact_path(&self,manifest:&[u8])->PathBuf{
        self.path.join(format!("snapshot-{}.bin",hex(&Sha256::digest(manifest))))
    }
    fn sync(&self)->io::Result<()>{File::open(&self.path)?.sync_all()}
}

pub(crate) struct ArtifactStore{root:Root,max_files:usize,max_bytes:u64,leases:Mutex<BTreeMap<PathBuf,Weak<()>>>}
pub(crate) struct StagingFile {
    path:PathBuf,
    file:File,
    reserve_bytes:u64,
}
/// An owned validated read handle with immutable manifest bytes. Not a path,
/// not a peer-generated id, not a selected-state handle.
pub struct SnapshotData {
    manifest:Vec<u8>,
    file:File,
    _lease:Arc<()>,
}
impl SnapshotData {
    pub(crate) fn manifest(&self)->&[u8]{&self.manifest}
    pub(crate) fn read_handle(&mut self)->io::Result<&mut File>{
        self.file.seek(SeekFrom::Start(0))?;
        Ok(&mut self.file)
    }
}
impl StagingFile {
    pub(crate) fn writer(&mut self)->&mut File{&mut self.file}
    pub(crate) fn read_handle(&mut self)->io::Result<&mut File>{
        self.file.seek(SeekFrom::Start(0))?;
        Ok(&mut self.file)
    }
}
impl ArtifactStore {
    /// Only trusted group placement owner supplies this dedicated private root.
    pub(crate) fn open(root:&Path,max_files:usize,max_bytes:u64)->io::Result<Self>{
        Root::validate(root)?;
        if max_files<2||max_bytes==0{return Err(invalid("invalid snapshot artifact quota"))}
        Ok(Self{root:Root{path:root.to_owned()},max_files,max_bytes,leases:Mutex::new(BTreeMap::new())})
    }
    pub(crate) fn new_stage(&self,reserve_bytes:u64)->io::Result<StagingFile>{
        Root::validate(&self.root.path)?;
        // Serialized caller is the state owner. Preserve uncertain artifacts;
        // refuse new stages rather than creating unbounded local copies.
        let mut files=2usize; // stage + immutable hard link until stage cleanup
        let mut bytes=reserve_bytes.checked_mul(2).ok_or_else(||invalid("snapshot reservation overflow"))?;
        if files>self.max_files||bytes>self.max_bytes{return Err(invalid("snapshot reservation exceeds quota"))}
        for row in fs::read_dir(&self.root.path)?{
            let row=row?;let meta=fs::symlink_metadata(row.path())?;
            if !meta.is_file()||meta.file_type().is_symlink(){return Err(invalid("unexpected snapshot root entry"))}
            files=files.checked_add(1).ok_or_else(||invalid("snapshot file count overflow"))?;
            bytes=bytes.checked_add(meta.len()).ok_or_else(||invalid("snapshot byte count overflow"))?;
            if files>self.max_files||bytes>self.max_bytes{return Err(invalid("snapshot artifact quota exhausted"))}
        }
        for _ in 0..16 {
            let n=NEXT_STAGING.fetch_update(Ordering::Relaxed,Ordering::Relaxed,|n|n.checked_add(1))
                .map_err(|_|invalid("snapshot staging id exhausted"))?;
            let path=self.root.path.join(format!("incoming-{}-{}",std::process::id(),n));
            let mut opts=OpenOptions::new();opts.read(true).write(true).create_new(true);
            #[cfg(unix)] {use std::os::unix::fs::OpenOptionsExt;opts.mode(0o600);}
            match opts.open(&path){
                Ok(file)=>return Ok(StagingFile{path,file,reserve_bytes}),
                Err(e) if e.kind()==io::ErrorKind::AlreadyExists=>continue,
                Err(e)=>return Err(e),
            }
        }
        Err(invalid("unable to exclusively allocate snapshot staging file"))
    }
    fn lease(&self,path:&Path)->io::Result<Arc<()>>{
        let mut leases=self.leases.lock().map_err(|_|invalid("snapshot artifact lease registry poisoned"))?;
        if let Some(lease)=leases.get(path).and_then(Weak::upgrade){return Ok(lease)}
        let lease=Arc::new(());
        leases.insert(path.to_owned(),Arc::downgrade(&lease));
        Ok(lease)
    }
    /// Run under the state owner's same serialized gate, after exact durable
    /// current selection and active generation have been verified. Never
    /// unlink a selected artifact or a file with a live SnapshotData handle.
    /// Previous interrupted incoming files are not current authority.
    pub(crate) fn collect_unselected(&self,selected:Option<&[u8]>,maximum:usize)->io::Result<usize>{
        Root::validate(&self.root.path)?;
        let selected_path=selected.map(|manifest|self.root.artifact_path(manifest));
        let mut leases=self.leases.lock().map_err(|_|invalid("snapshot artifact lease registry poisoned"))?;
        let mut removed=0usize;let mut visited=0usize;
        for row in fs::read_dir(&self.root.path)?{
            let row=row?;let path=row.path();
            visited=visited.checked_add(1).ok_or_else(||invalid("snapshot artifact inventory overflow"))?;
            if visited>self.max_files{return Err(invalid("snapshot artifact inventory exceeds bound"))}
            let meta=fs::symlink_metadata(&path)?;
            if !meta.is_file()||meta.file_type().is_symlink(){return Err(invalid("unknown snapshot artifact entry"))}
            let name=row.file_name();let name=name.to_str().ok_or_else(||invalid("unknown snapshot artifact name"))?;
            let immutable=name.strip_prefix("snapshot-").and_then(|v|v.strip_suffix(".bin"))
                .is_some_and(|v|v.len()==64&&v.bytes().all(|b|b.is_ascii_digit()||(b'a'..=b'f').contains(&b)));
            let incoming=name.strip_prefix("incoming-").and_then(|v|v.split_once('-'))
                .is_some_and(|(pid,seq)|!pid.is_empty()&&!seq.is_empty()&&pid.bytes().all(|b|b.is_ascii_digit())&&seq.bytes().all(|b|b.is_ascii_digit()));
            if !immutable&&!incoming{return Err(invalid("unknown non-owned snapshot artifact; preserve"))}
            if selected_path.as_ref()==Some(&path)||leases.get(&path).and_then(Weak::upgrade).is_some(){continue}
            if removed<maximum{
                fs::remove_file(&path)?;
                leases.remove(&path);
                removed+=1;
            }
        }
        if removed>0{self.root.sync()?}
        leases.retain(|path,weak|weak.strong_count()>0||selected_path.as_ref()==Some(path));
        Ok(removed)
    }
    fn open_path(&self,path:&Path)->io::Result<File>{
        Root::validate(&self.root.path)?;
        let meta=fs::symlink_metadata(path)?;
        if !meta.is_file()||meta.file_type().is_symlink(){return Err(invalid("snapshot artifact not a regular file"))}
        #[cfg(unix)] {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode()&0o022!=0{return Err(invalid("snapshot artifact writable by another principal"))}
        }
        File::open(path)
    }
    /// Publish an immutable file, never overwrite an existing artifact. Exact
    /// typed validation callback verifies manifest scope/framing/content hash.
    /// Neither link success nor file presence selects it in the state machine.
    pub(crate) fn seal<V>(&self,mut stage:StagingFile,manifest:Vec<u8>,max_file_bytes:u64,mut verify:V)->io::Result<SnapshotData>
    where V:FnMut(&mut File,&[u8])->io::Result<()> {
        if stage.file.metadata()?.len()>max_file_bytes.min(stage.reserve_bytes){return Err(invalid("snapshot staging file exceeds bound"))}
        verify(stage.read_handle()?,&manifest)?;
        stage.file.sync_all()?;
        let path=self.root.artifact_path(&manifest);
        match fs::hard_link(&stage.path,&path){
            Ok(())=>(),
            Err(e) if e.kind()==io::ErrorKind::AlreadyExists=>(),
            Err(e)=>return Err(e),
        }
        let mut file=self.open_path(&path)?;
        if file.metadata()?.len()>max_file_bytes{return Err(invalid("snapshot artifact exceeds bound"))}
        verify(&mut file,&manifest)?;
        // Durably publish complete immutable file before any caller can
        // select its manifest in the one authority database.
        self.root.sync()?;
        // This exact exclusively created stage is no longer needed after
        // durable immutable artifact publication. Never delete an uncertain
        // candidate, another stage or an installed artifact.
        fs::remove_file(&stage.path)?;
        self.root.sync()?;
        file.seek(SeekFrom::Start(0))?;
        Ok(SnapshotData{manifest,file,_lease:self.lease(&path)?})
    }
    pub(crate) fn open_selected<V>(&self,manifest:Vec<u8>,max_file_bytes:u64,mut verify:V)->io::Result<SnapshotData>
    where V:FnMut(&mut File,&[u8])->io::Result<()> {
        let path=self.root.artifact_path(&manifest);
        let mut file=self.open_path(&path)?;
        if file.metadata()?.len()>max_file_bytes{return Err(invalid("selected snapshot exceeds bound"))}
        verify(&mut file,&manifest)?;
        file.seek(SeekFrom::Start(0))?;
        Ok(SnapshotData{manifest,file,_lease:self.lease(&path)?})
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    use std::io::{Read,Write};
    #[test] fn exclusive_stage_and_exact_selected_artifact(){
        // Unique fixture-owned temp directory, never any existing root.
        let root=std::env::temp_dir().join(format!("snapshot-artifact-test-{}",std::process::id()));
        let mut dir=fs::DirBuilder::new();
        #[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;dir.mode(0o700);}
        dir.create(&root).unwrap();
        let root=fs::canonicalize(root).unwrap();
        let store=ArtifactStore::open(&root,8,512).unwrap();
        let verify=|file:&mut File,manifest:&[u8]|{
            let mut bytes=Vec::new();file.seek(SeekFrom::Start(0))?;file.read_to_end(&mut bytes)?;
            if bytes!=manifest{return Err(invalid("fixture bytes differ"))}Ok(())
        };
        let mut stage=store.new_stage(64).unwrap();stage.writer().write_all(b"exact").unwrap();
        let mut artifact=store.seal(stage,b"exact".to_vec(),64,verify).unwrap();
        let mut data=Vec::new();artifact.read_handle().unwrap().read_to_end(&mut data).unwrap();
        assert_eq!(data,b"exact");assert_eq!(artifact.manifest(),b"exact");
        let mut peer=store.new_stage(64).unwrap();peer.writer().write_all(b"changed").unwrap();
        assert!(store.seal(peer,b"exact".to_vec(),64,verify).is_err());
        assert!(store.open_selected(b"exact".to_vec(),64,verify).is_ok());
        assert!(store.open_selected(b"unknown".to_vec(),64,verify).is_err());
        assert!(store.new_stage(1024).is_err());
        assert!(store.collect_unselected(None,8).unwrap()>0); // known failed incoming only
        assert!(store.open_selected(b"exact".to_vec(),64,verify).is_ok());
        assert_eq!(store.collect_unselected(Some(b"exact"),8).unwrap(),0);
        drop(artifact);
        assert_eq!(store.collect_unselected(None,8).unwrap(),1);
        assert!(store.open_selected(b"exact".to_vec(),64,verify).is_err());
        drop(store);
        // Remove only files created inside this exact fresh disposable fixture.
        for entry in fs::read_dir(&root).unwrap(){fs::remove_file(entry.unwrap().path()).unwrap();}
        fs::remove_dir(root).unwrap();
    }
}
