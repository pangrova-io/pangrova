// SPDX-License-Identifier: Apache-2.0
//! A candidate contains no writable URI. Both object keys derive from its declared
//! root. The manifest may be issued only after the exact transaction was verified.
use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Candidate {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub revision: u64,
    pub principal: String,
    pub source: SourceIdentity,
    pub schema: Hash,
    pub release: Hash,
    pub version: u8,
    pub membership: Hash,
    pub producer: Issuer,
    pub prepared: Hash,
    pub transaction: String,
    pub transaction_size: u64,
    pub transaction_sha256: Hash,
    pub manifest_size: u64,
    pub manifest_sha256: Hash,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Phase {
    IssueTransaction,
    ConfirmTransaction(String),
    IssueManifest(String),
    ConfirmManifest(String, String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pair {
    pub input: Candidate,
    pub phase: Phase,
}

impl Candidate {
    fn initial_transaction(&self) -> String {
        let mut id = [0;16];
        id.copy_from_slice(&self.membership[..16]);
        id[6] = (id[6] & 0x0f) | 0x80;
        id[8] = (id[8] & 0x3f) | 0x80;
        let v = format!("{:032x}",u128::from_be_bytes(id));
        format!("{}-{}-{}-{}-{}",&v[..8],&v[8..12],&v[12..16],&v[16..20],&v[20..])
    }

    pub fn issuance(&self)->Genesis{
        Genesis{
            owner:self.owner.clone(),acceptance:self.acceptance,revision:self.revision,
            principal:self.principal.clone(),source:self.source.clone(),schema:self.schema,
            release:self.release,membership:self.membership,producer:self.producer.clone(),
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.source.provider() != ObjectProvider::S3
            || !(1..=2).contains(&self.version)
            || !(1..=i64::MAX as u64).contains(&self.revision)
            || !canonical_uuid(&self.transaction)
            || self.transaction!=self.initial_transaction()
            || [self.acceptance, self.schema, self.release, self.membership, self.prepared,
                self.transaction_sha256, self.manifest_sha256].contains(&[0;32])
            || self.transaction_size == 0 || self.manifest_size == 0
            || self.transaction_size.saturating_add(self.manifest_size) > MAX_METADATA_BYTES
        {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(p)?;
        p.extend(self.acceptance);
        p.extend(self.revision.to_be_bytes());
        encode(p, &self.principal)?;
        self.source.append(p)?;
        p.extend(self.schema);
        p.extend(self.release);
        p.push(self.version);
        p.extend(self.membership);
        self.producer.append(p)?;
        p.extend(self.prepared);
        encode(p, &self.transaction)?;
        p.extend(self.transaction_size.to_be_bytes());
        p.extend(self.transaction_sha256);
        p.extend(self.manifest_size.to_be_bytes());
        p.extend(self.manifest_sha256);
        Ok(())
    }

    fn object(&self, version: &str, transaction: bool) -> Result<ImmutableObjectRef, CodecError> {
        let (path, size, sha) = if transaction {
            (format!("_transactions/{}-{}.txn",self.version-1, self.transaction),
                self.transaction_size, self.transaction_sha256)
        } else {
            (format!("_pangrova/prepared/{}.manifest",hex(&self.membership)),
                self.manifest_size, self.manifest_sha256)
        };
        let object = ImmutableObjectRef {
            provider: self.source.provider(),
            scope_sha256: self.source.exact_storage_scope_sha256,
            object_key: self.source.source_object_key(&path)?,
            version_id: version.to_owned(),
            size_bytes: size as i64,
            content_sha256: sha,
        };
        object.append(&mut Vec::new(), MAX_METADATA_BYTES)?;
        Ok(object)
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance: bytes(r)?,
            revision: r.u64()?,
            principal: decode(r)?,
            source: SourceIdentity::read(r)?,
            schema: bytes(r)?,
            release: bytes(r)?,
            version: r.u8()?,
            membership: bytes(r)?,
            producer: Issuer::read(r)?,
            prepared: bytes(r)?,
            transaction: decode(r)?,
            transaction_size: r.u64()?,
            transaction_sha256: bytes(r)?,
            manifest_size: r.u64()?,
            manifest_sha256: bytes(r)?,
        })
    }
}

impl Pair {
    pub fn key_for(g: u64, source: &SourceIdentity, version: u8) -> Result<Vec<u8>, CodecError> {
        if !(1..=2).contains(&version) { return Err(CodecError::Inconsistent); }
        let mut p = generation_prefix(g)?;
        p.extend([TAG,4]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.extend(source.table_uuid()?);
        p.push(version);
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::key_for(g, &self.input.source, self.input.version)
    }
    pub fn entered(&self) -> bool {
        matches!(self.phase, Phase::IssueTransaction | Phase::IssueManifest(_))
    }
    pub fn advances(&self, old: Option<&Self>) -> bool {
        let Some(prior) = old else { return self.phase == Phase::IssueTransaction; };
        self.input == prior.input && match (&prior.phase, &self.phase) {
            (Phase::IssueTransaction, Phase::ConfirmTransaction(_)) => true,
            (Phase::ConfirmTransaction(tx), Phase::IssueManifest(version))
            | (Phase::IssueManifest(tx), Phase::ConfirmManifest(version, _)) => tx == version,
            _ => false,
        }
    }
    pub(super) fn contains(&self, old:&Self) -> bool {
        self.input == old.input && (self == old || self.advances(Some(old))
            || matches!(old.phase, Phase::IssueTransaction)
            || matches!((&old.phase, &self.phase),
                (Phase::ConfirmTransaction(a),Phase::ConfirmManifest(b,_)) if a == b))
    }
    pub fn matches_creation(&self, step: &Intent) -> bool {
        let original = &step.original;
        let i = &self.input;
        i.owner == step.owner && i.acceptance == step.acceptance && i.principal == step.principal
            && i.revision == step.revision && i.source == original.source && i.schema == original.schema
            && i.release == original.release
    }
    pub fn verified(&self, step: &Intent) -> Result<bool, CodecError> {
        let Phase::ConfirmManifest(tx, manifest) = &self.phase else {return Ok(false)};
        if !self.matches_creation(step) {return Ok(false)}
        let i = &self.input;
        let (membership, m, t) = match i.version {
            1 => (&step.original.membership, &step.original.manifest, &step.original.transaction),
            2 => {
                let (Action::Observe(o) | Action::Adopt(o,_,_)) = &step.action else {return Ok(false)};
                if o.prepared != i.prepared || step.original.preparer != i.producer {return Ok(false)}
                (&o.membership, &o.manifest, &o.transaction)
            }
            _ => return Err(CodecError::Inconsistent),
        };
        Ok(membership == &i.membership && *m == i.object(manifest,false)? && *t == i.object(tx,true)?)
    }
    pub(super) fn append(&self, p:&mut Vec<u8>) -> Result<(),CodecError> {
        self.input.append(p)?;
        match &self.phase {
            Phase::IssueTransaction => p.push(1),
            Phase::ConfirmTransaction(tx) | Phase::IssueManifest(tx) => {
                self.input.object(tx,true)?;
                p.push(if self.entered(){3}else{2});
                encode(p,tx)?;
            }
            Phase::ConfirmManifest(tx, manifest) => {
                self.input.object(tx,true)?;
                self.input.object(manifest,false)?;
                p.push(4);
                encode(p,tx)?;
                encode(p,manifest)?;
            }
        }
        Ok(())
    }
    pub(super) fn read(r:&mut Cursor<'_>)-> Result<Self,CodecError> {
        let input = Candidate::read(r)?;
        let phase = match r.u8()? {
            1 => Phase::IssueTransaction,
            2 => Phase::ConfirmTransaction(decode(r)?),
            3 => Phase::IssueManifest(decode(r)?),
            4 => Phase::ConfirmManifest(decode(r)?,decode(r)?),
            _ => return Err(CodecError::Kind),
        };
        let v = Self {input, phase};
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

/// An exact, side-effect-free Worker call precedes any v1 object reservation.
/// Its request digest is already known when the metadata bytes are not.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Genesis {
    pub owner:DdlExecutionOwner,
    pub acceptance:Hash,
    pub revision:u64,
    pub principal:String,
    pub source:SourceIdentity,
    pub schema:Hash,
    pub release:Hash,
    pub membership:Hash,
    pub producer:Issuer,
}

impl Genesis {
    pub fn declaration(
        &self,
        declaration: &crate::source::lance::Declaration,
        namespace_generation: u64,
        version: u8,
    ) -> Result<crate::source::lance::Command, CodecError> {
        if declaration.source != self.source || declaration.schema_sha256 != self.schema
            || !declaration.event_table() {
            return Err(CodecError::Inconsistent);
        }
        let original = crate::source::lance::Command {
            owner:self.owner.clone(),
            acceptance_sha256:self.acceptance,
            actor:crate::source::session::SqlOwner {
                tenant:self.source.table.tenant.clone(),
                principal:self.principal.clone(),
            },
            authorization_revision:self.revision,
            namespace_generation,
            declaration:declaration.clone(),
        };
        let domain=match version {
            1=>"pangrova.event.empty.v1:",
            2=>"pangrova.event.memwal.v2:",
            _=>return Err(CodecError::Kind),
        };
        let expected=digest(format!("{}{}",domain,hex(&original.statement_sha256()?)).as_bytes());
        if self.membership != expected {return Err(CodecError::Inconsistent)}
        Ok(original)
    }


    pub fn key(&self,g:u64)->Result<Vec<u8>,CodecError>{
        let mut p=generation_prefix(g)?;
        p.extend([TAG,5]);
        framed(&mut p,SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.extend(self.source.table_uuid()?);
        Ok(p)
    }
    pub(super) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        if self.source.provider()!=ObjectProvider::S3 || !(1..=i64::MAX as u64).contains(&self.revision)
            || [self.acceptance,self.schema,self.release,self.membership].contains(&[0;32]) {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(p)?;
        p.extend(self.acceptance);
        p.extend(self.revision.to_be_bytes());
        encode(p,&self.principal)?;
        self.source.append(p)?;
        p.extend(self.schema);
        p.extend(self.release);
        p.extend(self.membership);
        self.producer.append(p)
    }
    pub(super) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{owner:DdlExecutionOwner::read(r)?,acceptance:bytes(r)?,revision:r.u64()?,
            principal:decode(r)?,source:SourceIdentity::read(r)?,schema:bytes(r)?,
            release:bytes(r)?,membership:bytes(r)?,producer:Issuer::read(r)?};
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
