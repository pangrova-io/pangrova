//! One external authenticated source-wide historical physical-name custody.
//! Both original SQL uniqueness identities survive terminal/abort/retirement.
//! A tombstone proves name reservation only, NOT object existence, ownership
//! of a current table, or any right to read/write/delete the object. No
//! history row in Meta. Original SDK START remains gated by current exact
//! authorized slot and both globally sealed name identities.
use crate::{
    command::{framed, read_frame},
    index::pages::{self as pages, DomainLeaf, NodeRef, OriginalPath, PageChange, MAX_PAGE_BYTES},
    index::{self as index, Hash, IndexDomain},
    managed::format::{self as format, ManagedFormatWrite},
    managed::policy::NativeProofPolicyBody,
    managed::slots::{NativeSlot, NativeSlotId, NativeSlotKind, NativeSlotPhase, NativeSlotPlan},
    object::{
        self, ImmutableObjectRef, ImmutableObjectTarget, ImmutableRootRef, ObjectProvider,
        RootLimits, RootOwner, RootType,
    },
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    storage::{CodecError, Cursor, PersistedLogId},
};
use sha2::{Digest, Sha256};
fn h(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nz(v: &Hash) -> Result<(), CodecError> {
    if *v == [0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn digest(domain: &[u8], p: &[u8]) -> Hash {
    let mut h = Sha256::new();
    h.update(domain);
    h.update(p);
    h.finalize().into()
}
fn text(r: &mut Cursor<'_>, max: usize) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, max)?).map_err(|_| CodecError::Utf8)
}
fn later(a: PersistedLogId, b: PersistedLogId) -> bool {
    a.index < b.index && a.at_or_before(b)
}
fn scheme(p: ObjectProvider) -> &'static str {
    match p {
        ObjectProvider::S3 => "s3",
        ObjectProvider::Oss => "oss",
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeNameDomain {
    /// Stable original exclusive physical namespace across actual authority
    /// transfer and signer/actor renewal. NOT route or current policy digest.
    pub exclusive_namespace_sha256: Hash,
    pub proof_root_uri: String,
    pub proof_provider_scope_sha256: Hash,
}
impl NativeNameDomain {
    pub fn from_policy(body: &NativeProofPolicyBody) -> Result<Self, CodecError> {
        body.canonical_bytes()?;
        let v = Self {
            exclusive_namespace_sha256: body.exclusive_namespace_sha256,
            proof_root_uri: body.proof_root_uri.clone(),
            proof_provider_scope_sha256: body.proof_provider_scope_sha256,
        };
        v.commitment()?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        nz(&self.exclusive_namespace_sha256)?;
        nz(&self.proof_provider_scope_sha256)?;
        format::canonical_root(&self.proof_root_uri)?;
        let mut p = self.exclusive_namespace_sha256.to_vec();
        p.extend(self.proof_provider_scope_sha256);
        framed(&mut p, self.proof_root_uri.as_bytes())?;
        Ok(digest(b"PANGROVA-META-NATIVE-GLOBAL-NAME-DOMAIN-V17\0", &p))
    }
    fn prefix(&self) -> Result<String, CodecError> {
        let (_, _, root) = format::canonical_root(&self.proof_root_uri)?;
        Ok(format!(
            "{root}/native-name-custody/{}/",
            crate::source::publication::hex(&self.commitment()?)
        ))
    }
    fn root_owner(&self) -> RootOwner {
        RootOwner::NativePhysicalNames {
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            exclusive_namespace_sha256: self.exclusive_namespace_sha256,
        }
    }
    fn limits(&self) -> RootLimits {
        RootLimits {
            max_object_bytes: MAX_PAGE_BYTES as u64,
            max_member_count: i64::MAX as u64,
            activated_features: format::MANAGED_SOURCE_FEATURES,
        }
    }
    pub fn identity(
        &self,
        claim: &NativeNameClaim,
        kind: NativeNameKeyKind,
    ) -> Result<Vec<u8>, CodecError> {
        claim.append(&mut Vec::new())?;
        self.name_identity(claim.storage_scope_sha256,claim.provider,&claim.object_key,&claim.canonical_uri,kind)
    }
    /// Lookup identity for an actual SDK target before the same CAS issues a reservation.
    /// Neither the physical key nor the canonical URI is derived from a guessed slot ID.
    pub fn prospective_identity(&self,write:&ManagedFormatWrite,target:&ImmutableObjectTarget,kind:NativeNameKeyKind)->Result<Vec<u8>,CodecError>{
        NativeSlotKind::IcebergOriginal.require_target(write,target)?;
        let (_,host,_)=format::canonical_root(&write.identity.table_root)?;
        let uri=format!("{}://{host}/{}",scheme(target.provider),target.object_key);
        self.name_identity(target.scope_sha256,target.provider,&target.object_key,&uri,kind)
    }
    fn name_identity(&self,scope:Hash,provider:ObjectProvider,key:&str,canonical_uri:&str,kind:NativeNameKeyKind)->Result<Vec<u8>,CodecError>{
        let mut p = self.commitment()?.to_vec();
        match kind {
            NativeNameKeyKind::ScopeKey => {
                p.push(1);
                p.extend(scope);
                framed(&mut p,key.as_bytes())?
            }
            NativeNameKeyKind::ProviderUri => {
                p.push(2);
                p.push(provider as u8);
                framed(&mut p,canonical_uri.as_bytes())?
            }
        }
        Ok(p)
    }
    fn parse_identity(&self, id: &[u8]) -> Result<NativeNameKeyKind, CodecError> {
        let mut r = Cursor::new(id);
        if h(&mut r)? != self.commitment()? {
            return Err(CodecError::Inconsistent);
        }
        let kind = match r.u8()? {
            1 => {
                nz(&h(&mut r)?)?;
                object::require_object_key(&text(&mut r, 1024)?)?;
                NativeNameKeyKind::ScopeKey
            }
            2 => {
                let provider = ObjectProvider::read(&mut r)?;
                let uri = text(&mut r, 1300)?;
                let (actual, _, _) = format::canonical_root(&uri)?;
                if actual != provider {
                    return Err(CodecError::Inconsistent);
                }
                NativeNameKeyKind::ProviderUri
            }
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        Ok(kind)
    }
    /// Exact absence from the selected current root. No digest-only collision
    /// acceptance: an occupied leaf, even a different canonical identity
    /// colliding on its SHA path, cannot be treated as absence.
    pub fn require_absent(
        &self,
        node: Option<&NodeRef>,
        claim: &NativeNameClaim,
        kind: NativeNameKeyKind,
        path: &OriginalPath,
    ) -> Result<(), CodecError> {
        if path.root() != node
            || path.identity() != self.identity(claim, kind)?
            || path.body().is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        path.proof(self)?;
        Ok(())
    }
    pub fn require_claim(
        &self,
        node: &NodeRef,
        claim: &NativeNameClaim,
        kind: NativeNameKeyKind,
        path: &OriginalPath,
    ) -> Result<(), CodecError> {
        if path.root() != Some(node)
            || path.identity() != self.identity(claim, kind)?
            || path.body() != Some(claim.canonical_bytes()?.as_slice())
        {
            return Err(CodecError::Inconsistent);
        }
        path.proof(self)?;
        Ok(())
    }
    pub fn prepare_insert(
        &self,
        node: Option<&NodeRef>,
        claim: &NativeNameClaim,
        kind: NativeNameKeyKind,
        path: &OriginalPath,
    ) -> Result<PageChange, CodecError> {
        self.require_absent(node, claim, kind, path)?;
        pages::prepare_change(self, node, path, None, Some(&claim.canonical_bytes()?))
    }
}
impl DomainLeaf for NativeNameDomain {
    const DOMAIN: IndexDomain = IndexDomain::NativePhysicalNameCustody;
    fn max_page_bytes(&self) -> usize {
        MAX_PAGE_BYTES
    }
    fn permits_empty_pivot(&self) -> bool {
        false
    }
    fn require_object(&self, o: &ImmutableObjectRef) -> Result<(), CodecError> {
        o.validate(MAX_PAGE_BYTES as u64)?;
        let (provider, _, _) = format::canonical_root(&self.proof_root_uri)?;
        if o.provider != provider || o.scope_sha256 != self.proof_provider_scope_sha256 {
            return Err(CodecError::Inconsistent);
        }
        let prefix = self.prefix()?;
        let (seq, name) = o
            .object_key
            .strip_prefix(&prefix)
            .and_then(|r| r.split_once('/'))
            .ok_or(CodecError::Inconsistent)?;
        let n = seq.parse::<u64>().map_err(|_| CodecError::NonCanonical)?;
        if n == 0
            || seq != n.to_string()
            || name != format!("{}.bin", crate::source::publication::hex(&o.content_sha256))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn require_identity(&self, id: &[u8]) -> Result<(), CodecError> {
        self.parse_identity(id)?;
        Ok(())
    }
    fn require_body(&self, id: &[u8], body: &[u8]) -> Result<(), CodecError> {
        let kind = self.parse_identity(id)?;
        let claim = NativeNameClaim::decode(body)?;
        if self.identity(&claim, kind)? != id {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NativeNameKeyKind {
    ScopeKey,
    ProviderUri,
}
/// Small typed historical tombstone. The same exact canonical body is on
/// both derived identities in one root; no independent pointer, object
/// version or physical data member is copied into Meta. Domain disallows
/// deletion permanently, even when original slot is terminal/aborted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeNameClaim {
    pub storage_scope_sha256: Hash,
    pub provider: ObjectProvider,
    pub object_key: String,
    pub canonical_uri: String,
    pub execution_id: String,
    pub original_reservation: NativeSlotId,
    pub original_write_sha256: Hash,
    pub exact_original_plan_sha256: Hash,
    pub reserved_at: PersistedLogId,
}
impl NativeNameClaim {
    pub fn from_slot(write: &ManagedFormatWrite, slot: &NativeSlot) -> Result<Self, CodecError> {
        if slot.plan.kind.is_private_proof() {
            return Err(CodecError::Kind);
        }
        let plan = slot.plan.commitment(write)?;
        let (_, host, _) = format::canonical_root(&write.identity.table_root)?;
        let v = Self {
            storage_scope_sha256: slot.plan.target.scope_sha256,
            provider: slot.plan.target.provider,
            object_key: slot.plan.target.object_key.clone(),
            canonical_uri: format!(
                "{}://{host}/{}",
                scheme(slot.plan.target.provider),
                slot.plan.target.object_key
            ),
            execution_id: write.owner.execution_id.clone(),
            original_reservation: slot.plan.reservation,
            original_write_sha256: write.commitment()?,
            exact_original_plan_sha256: plan,
            reserved_at: slot.reserved_at,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nz(&self.storage_scope_sha256)?;
        nz(&self.original_write_sha256)?;
        nz(&self.exact_original_plan_sha256)?;
        self.original_reservation
            .sequence()?
            .ok_or(CodecError::Inconsistent)?;
        if self.reserved_at.index == 0 {
            return Err(CodecError::Bounds);
        }
        object::require_object_key(&self.object_key)?;
        let (provider, _, key) = format::canonical_root(&self.canonical_uri)?;
        if provider != self.provider || key != self.object_key || self.canonical_uri.len() > 1300 {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.storage_scope_sha256);
        p.push(self.provider as u8);
        framed(p, self.object_key.as_bytes())?;
        framed(p, self.canonical_uri.as_bytes())?;
        crate::command::text(&self.execution_id)?;
        if self.execution_id.len() > 1024 {
            return Err(CodecError::Bounds);
        }
        framed(p, self.execution_id.as_bytes())?;
        p.extend(self.original_reservation.0);
        p.extend(self.original_write_sha256);
        p.extend(self.exact_original_plan_sha256);
        self.reserved_at.append_payload(p);
        Ok(())
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        Ok(digest(
            b"PANGROVA-META-ORIGINAL-NATIVE-NAME-CLAIM-V17\0",
            &self.canonical_bytes()?,
        ))
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(raw);
        let v = Self {
            storage_scope_sha256: h(&mut r)?,
            provider: ObjectProvider::read(&mut r)?,
            object_key: text(&mut r, 1024)?,
            canonical_uri: text(&mut r, 1300)?,
            execution_id: text(&mut r, 1024)?,
            original_reservation: NativeSlotId(
                r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            ),
            original_write_sha256: h(&mut r)?,
            exact_original_plan_sha256: h(&mut r)?,
            reserved_at: PersistedLogId::read_payload(&mut r)?,
        };
        r.finish()?;
        if v.canonical_bytes()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
/// Published compact root. Existing history always remains reachable after
/// atomic promotion. Counts are original reservation pairs, not two
/// independent names. No per-write format maximum caps this global history.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeNameRoot {
    pub member_count: u64,
    pub last_promoted: Option<PersistedLogId>,
    pub root: Option<ImmutableRootRef>,
}
impl NativeNameRoot {
    pub fn empty() -> Self {
        Self {
            member_count: 0,
            last_promoted: None,
            root: None,
        }
    }
    pub fn node(&self, d: &NativeNameDomain) -> Result<Option<NodeRef>, CodecError> {
        match (&self.root, self.last_promoted, self.member_count) {
            (None, None, 0) => Ok(None),
            (Some(r), Some(at), n) if at.index > 0 && n > 0 => {
                r.encode(d.limits())?;
                if r.root_type != RootType::NativePhysicalNameCustody
                    || r.owner != d.root_owner()
                    || r.member_count != n
                    || r.accepted_source_sha256 != d.commitment()?
                    || r.required_features != format::MANAGED_SOURCE_FEATURES
                    || r.ancestor_sha256.is_some() != (n > 1)
                {
                    return Err(CodecError::Inconsistent);
                }
                d.require_object(&r.object)?;
                let node = NodeRef {
                    object: r.object.clone(),
                    height: index::DEPTH as u16,
                    tree_sha256: r.semantic_root_sha256,
                };
                node.require(IndexDomain::NativePhysicalNameCustody, index::DEPTH)?;
                Ok(Some(node))
            }
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub fn issued_highwater(&self, d: &NativeNameDomain) -> Result<u64, CodecError> {
        let Some(n) = self.node(d)? else { return Ok(0) };
        let seq = n
            .object
            .object_key
            .rsplit('/')
            .nth(1)
            .ok_or(CodecError::Inconsistent)?
            .parse::<u64>()
            .map_err(|_| CodecError::NonCanonical)?;
        if seq == 0 {
            return Err(CodecError::Inconsistent);
        }
        Ok(seq)
    }
    pub fn commitment(&self, d: &NativeNameDomain) -> Result<Hash, CodecError> {
        self.node(d)?;
        let mut p = self.member_count.to_be_bytes().to_vec();
        if let Some(at) = self.last_promoted {
            at.append_payload(&mut p);
        }
        if let Some(r) = &self.root {
            p.extend(r.commitment(d.limits())?);
        }
        Ok(digest(b"PANGROVA-META-NATIVE-NAME-CURRENT-ROOT-V17\0", &p))
    }
}
/// One current bounded global fold. The actual selected source transaction
/// must simultaneously reserve the same original slot and both identities,
/// prohibit parallel old-root change, and freeze durable one-shot page
/// dispatch/ACK/Verify before calling these pure checked path transitions.
/// No source command is registered here; dirty/unknown intermediate remains
/// held. Only current complete pair can promote a new root and open SDK START.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeNameFold {
    pub claim: NativeNameClaim,
    pub prior_root_sha256: Hash,
    pub created: PersistedLogId,
    pub first_page: Option<NodeRef>,
    pub first_verified_at: Option<PersistedLogId>,
    pub first_verified_slot: Option<NativeSlot>,
    pub pending_page: Option<NativeSlot>,
}
impl NativeNameFold {
    fn begin_claim(
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        claim: NativeNameClaim,
        scope: &OriginalPath,
        uri: &OriginalPath,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let node = root.node(d)?;
        let prior_sequence = root.issued_highwater(d)?;
        if claim.reserved_at != at
            || claim
                .original_reservation
                .sequence()?
                .is_none_or(|n| n <= prior_sequence)
            || root.last_promoted.is_some_and(|v| !later(v, at))
        {
            return Err(CodecError::Inconsistent);
        }
        d.require_absent(node.as_ref(), &claim, NativeNameKeyKind::ScopeKey, scope)?;
        d.require_absent(node.as_ref(), &claim, NativeNameKeyKind::ProviderUri, uri)?;
        Ok(Self {
            claim,
            prior_root_sha256: root.commitment(d)?,
            created: at,
            first_page: None,
            first_verified_at: None,
            first_verified_slot: None,
            pending_page: None,
        })
    }
    pub fn begin(
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        write: &ManagedFormatWrite,
        original: &NativeSlot,
        scope: &OriginalPath,
        uri: &OriginalPath,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if !matches!(original.phase, NativeSlotPhase::Reserved) {
            return Err(CodecError::Inconsistent);
        }
        original.require_selected_write(write)?;
        Self::begin_claim(
            d,
            root,
            NativeNameClaim::from_slot(write, original)?,
            scope,
            uri,
            at,
        )
    }
    fn require_prior(&self, d: &NativeNameDomain, root: &NativeNameRoot) -> Result<(), CodecError> {
        let prior_sequence = root.issued_highwater(d)?;
        if self.prior_root_sha256 != root.commitment(d)?
            || self.claim.reserved_at != self.created
            || self
                .claim
                .original_reservation
                .sequence()?
                .is_none_or(|n| n <= prior_sequence)
            || self.first_page.is_some() != self.first_verified_at.is_some()
            || self
                .first_verified_at
                .is_some_and(|at| !later(self.created, at))
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(n) = &self.first_page {
            n.require(IndexDomain::NativePhysicalNameCustody, index::DEPTH)?;
            d.require_object(&n.object)?;
        }
        Ok(())
    }
    pub fn prepare_first(
        &self,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        path: &OriginalPath,
    ) -> Result<PageChange, CodecError> {
        self.require_prior(d, root)?;
        if self.first_page.is_some() {
            return Err(CodecError::Inconsistent);
        }
        d.prepare_insert(
            root.node(d)?.as_ref(),
            &self.claim,
            NativeNameKeyKind::ScopeKey,
            path,
        )
    }
    fn verify_first_bytes(
        &self,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        path: &OriginalPath,
        object: ImmutableObjectRef,
        bytes: &[u8],
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if !later(self.created, at) {
            return Err(CodecError::Inconsistent);
        }
        let node = self
            .prepare_first(d, root, path)?
            .verify_readback(d, Some(object), Some(bytes))?
            .ok_or(CodecError::Inconsistent)?;
        let out = Self {
            first_page: Some(node),
            first_verified_at: Some(at),
            ..self.clone()
        };
        out.require_prior(d, root)?;
        Ok(out)
    }
    pub fn prepare_second(
        &self,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        path: &OriginalPath,
    ) -> Result<PageChange, CodecError> {
        self.require_prior(d, root)?;
        d.prepare_insert(
            Some(self.first_page.as_ref().ok_or(CodecError::Inconsistent)?),
            &self.claim,
            NativeNameKeyKind::ProviderUri,
            path,
        )
    }
    fn complete_bytes(
        &self,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        path: &OriginalPath,
        object: ImmutableObjectRef,
        bytes: &[u8],
        at: PersistedLogId,
    ) -> Result<NativeNameRoot, CodecError> {
        if self.first_verified_at.is_none_or(|v| !later(v, at)) {
            return Err(CodecError::Inconsistent);
        }
        let node = self
            .prepare_second(d, root, path)?
            .verify_readback(d, Some(object), Some(bytes))?
            .ok_or(CodecError::Inconsistent)?;
        let count = root.member_count.checked_add(1).ok_or(CodecError::Bounds)?;
        let next = NativeNameRoot {
            member_count: count,
            last_promoted: Some(at),
            root: Some(ImmutableRootRef {
                root_type: RootType::NativePhysicalNameCustody,
                owner: d.root_owner(),
                writer_schema_version: 1,
                format_version: 1,
                semantic_root_sha256: node.tree_sha256,
                object: node.object,
                member_count: count,
                required_features: format::MANAGED_SOURCE_FEATURES,
                accepted_source_sha256: d.commitment()?,
                ancestor_sha256: root
                    .root
                    .as_ref()
                    .map(|r| r.commitment(d.limits()))
                    .transpose()?,
            }),
        };
        next.node(d)?;
        Ok(next)
    }
}
impl NativeNameFold {
    /// No duplicated write body: the sole currently selected original journal
    /// supplies the exact typed write/slot. Both current page witnesses are
    /// structurally decoded and then checked against this same original owner.
    pub fn require_selected(
        &self,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        write: &ManagedFormatWrite,
        original: &NativeSlot,
    ) -> Result<(), CodecError> {
        self.require_prior(d, root)?;
        original.require_selected_write(write)?;
        if !matches!(original.phase, NativeSlotPhase::Reserved)
            || self.claim != NativeNameClaim::from_slot(write, original)?
            || self.first_page.is_some() != self.first_verified_slot.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        let mut seq = original
            .plan
            .reservation
            .sequence()?
            .ok_or(CodecError::Inconsistent)?;
        if let Some(first) = &self.first_verified_slot {
            first.require_selected_write(write)?;
            let v = first.require_verified(write)?;
            if first.plan.kind != NativeSlotKind::GlobalNamePage
                || !later(self.created, first.reserved_at)
                || self.first_verified_at.is_none_or(|at| !later(v.at, at))
                || self
                    .first_page
                    .as_ref()
                    .is_none_or(|n| n.object != v.ack.original)
            {
                return Err(CodecError::Inconsistent);
            }
            d.require_object(&v.ack.original)?;
            let next = first
                .plan
                .reservation
                .sequence()?
                .ok_or(CodecError::Inconsistent)?;
            if next <= seq {
                return Err(CodecError::Inconsistent);
            }
            seq = next;
        }
        if let Some(page) = &self.pending_page {
            page.require_selected_write(write)?;
            let next = page
                .plan
                .reservation
                .sequence()?
                .ok_or(CodecError::Inconsistent)?;
            if page.plan.kind != NativeSlotKind::GlobalNamePage
                || next <= seq
                || !later(
                    self.first_verified_at.unwrap_or(self.created),
                    page.reserved_at,
                )
            {
                return Err(CodecError::Inconsistent);
            }
            d.require_target(&page.plan.target)?;
        }
        Ok(())
    }
    pub fn reserve_page(
        &self,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        write: &ManagedFormatWrite,
        original: &NativeSlot,
        plan: NativeSlotPlan,
        path: &OriginalPath,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.require_selected(d, root, write, original)?;
        if self.pending_page.is_some() || plan.kind != NativeSlotKind::GlobalNamePage {
            return Err(CodecError::Inconsistent);
        }
        let change = if self.first_page.is_none() {
            self.prepare_first(d, root, path)?
        } else {
            self.prepare_second(d, root, path)?
        };
        let bytes = change.bytes().ok_or(CodecError::Inconsistent)?;
        if plan.target.size_bytes != bytes.len() as i64
            || plan.target.content_sha256 != <[u8; 32]>::from(Sha256::digest(bytes))
        {
            return Err(CodecError::Inconsistent);
        }
        d.require_target(&plan.target)?;
        let next = Self {
            pending_page: Some(NativeSlot::reserve(write, plan, at)?),
            ..self.clone()
        };
        next.require_selected(d, root, write, original)?;
        Ok(next)
    }
    pub fn replace_page(
        &self,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        write: &ManagedFormatWrite,
        original: &NativeSlot,
        expected: &NativeSlot,
        next: NativeSlot,
    ) -> Result<Self, CodecError> {
        self.require_selected(d, root, write, original)?;
        if self.pending_page.as_ref() != Some(expected) {
            return Err(CodecError::Inconsistent);
        }
        expected.require_transition(&next, write)?;
        let out = Self {
            pending_page: Some(next),
            ..self.clone()
        };
        out.require_selected(d, root, write, original)?;
        Ok(out)
    }
    pub fn confirm_first(
        &self,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        write: &ManagedFormatWrite,
        original: &NativeSlot,
        path: &OriginalPath,
        bytes: &[u8],
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.require_selected(d, root, write, original)?;
        let slot = self.pending_page.as_ref().ok_or(CodecError::Inconsistent)?;
        let verified = slot.require_verified(write)?;
        if !later(verified.at, at) {
            return Err(CodecError::Inconsistent);
        }
        let first =
            self.verify_first_bytes(d, root, path, verified.ack.original.clone(), bytes, at)?;
        let out = Self {
            first_verified_slot: Some(slot.clone()),
            pending_page: None,
            ..first
        };
        out.require_selected(d, root, write, original)?;
        Ok(out)
    }
    pub fn complete(
        &self,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
        write: &ManagedFormatWrite,
        original: &NativeSlot,
        path: &OriginalPath,
        bytes: &[u8],
        at: PersistedLogId,
    ) -> Result<NativeNameRoot, CodecError> {
        self.require_selected(d, root, write, original)?;
        let slot = self.pending_page.as_ref().ok_or(CodecError::Inconsistent)?;
        let verified = slot.require_verified(write)?;
        if self.first_verified_slot.is_none() || !later(verified.at, at) {
            return Err(CodecError::Inconsistent);
        }
        self.complete_bytes(d, root, path, verified.ack.original.clone(), bytes, at)
    }
}
impl NativeNameDomain {
    fn require_target(&self, t: &ImmutableObjectTarget) -> Result<(), CodecError> {
        t.validate(MAX_PAGE_BYTES as u64)?;
        let (provider, _, _) = format::canonical_root(&self.proof_root_uri)?;
        if t.provider != provider || t.scope_sha256 != self.proof_provider_scope_sha256 {
            return Err(CodecError::Inconsistent);
        }
        let prefix = self.prefix()?;
        let (seq, name) = t
            .object_key
            .strip_prefix(&prefix)
            .and_then(|r| r.split_once('/'))
            .ok_or(CodecError::Inconsistent)?;
        let n = seq.parse::<u64>().map_err(|_| CodecError::NonCanonical)?;
        if n == 0
            || seq != n.to_string()
            || name != format!("{}.bin", crate::source::publication::hex(&t.content_sha256))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

impl NativeNameDomain {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.commitment()?;
        p.extend(self.exclusive_namespace_sha256);
        p.extend(self.proof_provider_scope_sha256);
        framed(p, self.proof_root_uri.as_bytes())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            exclusive_namespace_sha256: h(r)?,
            proof_provider_scope_sha256: h(r)?,
            proof_root_uri: text(r, 4096)?,
        };
        v.commitment()?;
        Ok(v)
    }
    fn require_original_origin(&self, o: &ImmutableObjectRef) -> Result<(), CodecError> {
        let (provider, _, root) = format::canonical_root(&self.proof_root_uri)?;
        o.validate(crate::managed::origin::MAX_NATIVE_ORIGIN_WIRE_BYTES)?;
        if o.provider != provider
            || o.scope_sha256 != self.proof_provider_scope_sha256
            || o.object_key
                != format!(
                    "{root}/native-origin/signed-proof/{}.bin",
                    crate::source::publication::hex(&o.content_sha256)
                )
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn maximum_page_key_bytes(&self) -> Result<usize, CodecError> {
        let n = self.prefix()?.len() + 20 + 1 + 64 + 4;
        object::native_object_ref_max_bytes(n)?;
        Ok(n)
    }
}
impl NativeNameRoot {
    pub(crate) fn append(&self, p: &mut Vec<u8>, d: &NativeNameDomain) -> Result<(), CodecError> {
        self.node(d)?;
        p.extend(self.member_count.to_be_bytes());
        match self.last_promoted {
            None => p.push(0),
            Some(at) => {
                p.push(1);
                at.append_payload(p);
            }
        }
        match &self.root {
            None => p.push(0),
            Some(r) => {
                p.push(1);
                framed(p, &r.encode(d.limits())?)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, d: &NativeNameDomain) -> Result<Self, CodecError> {
        let v = Self {
            member_count: r.u64()?,
            last_promoted: match r.u8()? {
                0 => None,
                1 => Some(PersistedLogId::read_payload(r)?),
                _ => return Err(CodecError::Kind),
            },
            root: match r.u8()? {
                0 => None,
                1 => Some(ImmutableRootRef::decode(
                    &read_frame(r, object::MAX_ROOT_REF_BYTES)?,
                    d.limits(),
                )?),
                _ => return Err(CodecError::Kind),
            },
        };
        v.node(d)?;
        Ok(v)
    }
}
impl NativeNameFold {
    pub(crate) fn append(
        &self,
        p: &mut Vec<u8>,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
    ) -> Result<(), CodecError> {
        self.require_prior(d, root)?;
        if self.first_page.is_some() != self.first_verified_slot.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let mut sequence = self
            .claim
            .original_reservation
            .sequence()?
            .ok_or(CodecError::Inconsistent)?;
        if let Some(first) = &self.first_verified_slot {
            first.append_structural(&mut Vec::new())?;
            let NativeSlotPhase::Verified(v) = &first.phase else {
                return Err(CodecError::Inconsistent);
            };
            let next = first
                .plan
                .reservation
                .sequence()?
                .ok_or(CodecError::Inconsistent)?;
            if next <= sequence
                || first.plan.kind != NativeSlotKind::GlobalNamePage
                || first.plan.write_sha256 != self.claim.original_write_sha256
                || !later(self.created, first.reserved_at)
                || self.first_verified_at.is_none_or(|at| !later(v.at, at))
                || self
                    .first_page
                    .as_ref()
                    .is_none_or(|n| n.object != v.ack.original)
            {
                return Err(CodecError::Inconsistent);
            }
            d.require_object(&v.ack.original)?;
            sequence = next;
        }
        if let Some(page) = &self.pending_page {
            page.append_structural(&mut Vec::new())?;
            let next = page
                .plan
                .reservation
                .sequence()?
                .ok_or(CodecError::Inconsistent)?;
            if next <= sequence
                || page.plan.kind != NativeSlotKind::GlobalNamePage
                || page.plan.write_sha256 != self.claim.original_write_sha256
                || !later(
                    self.first_verified_at.unwrap_or(self.created),
                    page.reserved_at,
                )
            {
                return Err(CodecError::Inconsistent);
            }
            d.require_target(&page.plan.target)?;
        }
        framed(p, &self.claim.canonical_bytes()?)?;
        p.extend(self.prior_root_sha256);
        self.created.append_payload(p);
        match &self.first_page {
            None => p.push(0),
            Some(n) => {
                p.push(1);
                n.append(p, d, index::DEPTH)?;
            }
        }
        match self.first_verified_at {
            None => p.push(0),
            Some(at) => {
                p.push(1);
                at.append_payload(p);
            }
        }
        for slot in [&self.first_verified_slot, &self.pending_page] {
            match slot {
                None => p.push(0),
                Some(slot) => {
                    p.push(1);
                    slot.append_structural(p)?;
                }
            }
        }
        Ok(())
    }
    fn read(
        r: &mut Cursor<'_>,
        d: &NativeNameDomain,
        root: &NativeNameRoot,
    ) -> Result<Self, CodecError> {
        let v = Self {
            claim: NativeNameClaim::decode(&read_frame(r, 4096)?)?,
            prior_root_sha256: h(r)?,
            created: PersistedLogId::read_payload(r)?,
            first_page: match r.u8()? {
                0 => None,
                1 => Some(NodeRef::read(r, d, index::DEPTH)?),
                _ => return Err(CodecError::Kind),
            },
            first_verified_at: match r.u8()? {
                0 => None,
                1 => Some(PersistedLogId::read_payload(r)?),
                _ => return Err(CodecError::Kind),
            },
            first_verified_slot: match r.u8()? {
                0 => None,
                1 => Some(NativeSlot::read_structural(r)?),
                _ => return Err(CodecError::Kind),
            },
            pending_page: match r.u8()? {
                0 => None,
                1 => Some(NativeSlot::read_structural(r)?),
                _ => return Err(CodecError::Kind),
            },
        };
        v.append(&mut Vec::new(), d, root)?;
        Ok(v)
    }
}
/// One replayable promotion on the existing singleton. Only sparse absence-path *references*,
/// the immutable previous root, and the two versioned/independently verified original slot
/// receipts are retained. No provider body and no unbounded list of earlier promotions.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct NativeNamePromotion {
    pub prior:NativeNameRoot, pub fold:NativeNameFold, pub original:NativeSlot,
    pub scope_path:Vec<u8>,pub uri_path:Vec<u8>,
}
impl NativeNamePromotion {
    pub fn require(&self,d:&NativeNameDomain,published:&NativeNameRoot,write:&ManagedFormatWrite)->Result<(),CodecError>{
        let f=&self.fold;let o=&self.original;
        f.require_selected(d,&self.prior,write,o)?;
        let first=f.first_verified_slot.as_ref().ok_or(CodecError::Inconsistent)?;
        let second=f.pending_page.as_ref().ok_or(CodecError::Inconsistent)?;
        let at=published.last_promoted.ok_or(CodecError::Inconsistent)?;
        first.require_verified(write)?;second.require_verified(write)?;
        let scope=if self.scope_path.is_empty() {
            if self.prior.node(d)?.is_some(){return Err(CodecError::Inconsistent)}
            OriginalPath::empty_tree(d,d.identity(&f.claim,NativeNameKeyKind::ScopeKey)?)?
        }else{OriginalPath::decode(&self.scope_path,d)?};
        let uri=OriginalPath::decode(&self.uri_path,d)?;
        if scope.body().is_some() ||uri.body().is_some(){return Err(CodecError::Inconsistent)}
        let seed=NativeNameFold{claim:f.claim.clone(),prior_root_sha256:f.prior_root_sha256,created:f.created,
             first_page:None,first_verified_at:None, first_verified_slot:None,pending_page:Some(first.clone())};
        let x=seed.prepare_first(d,&self.prior,&scope)?;
        let raw=x.bytes().ok_or(CodecError::Inconsistent)?;
        let kind=seed.confirm_first(d,&self.prior,write,o,&scope,raw,f.first_verified_at.ok_or(CodecError::Inconsistent)?)?;
        let replay=NativeNameFold{pending_page:Some(second.clone()),..kind};
        if &replay!=f{return Err(CodecError::Inconsistent)}
        let y=replay.prepare_second(d,&self.prior,&uri)?;
        if replay.complete(d,&self.prior,write,o,&uri,y.bytes().ok_or(CodecError::Inconsistent)?,at)?!=*published{return Err(CodecError::Inconsistent)}
        Ok(())
    }
    pub(crate) fn append(&self,p:&mut Vec<u8>,d:&NativeNameDomain)->Result<(),CodecError>{
        let from=p.len();
        self.prior.append(p,d)?;self.fold.append(p,d,&self.prior)?;self.original.append_structural(p)?;
        framed(p,&self.scope_path)?;framed(p,&self.uri_path)?;
        if p.len()-from>Self::BOUND{return Err(CodecError::Bounds)}
        Ok(())
    }
    const BOUND:usize=32*1024;
    pub(crate) fn read(r:&mut Cursor<'_>,d:&NativeNameDomain)->Result<Self,CodecError>{
        let prior=NativeNameRoot::read(r,d)?;let fold=NativeNameFold::read(r,d,&prior)?;
        Ok(Self{prior,fold,original:NativeSlot::read_structural(r)?,scope_path:read_frame(r,Self::BOUND)?,uri_path:read_frame(r,Self::BOUND)?})
    }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct NativeActiveReservation{
    pub initial:crate::managed::format::NativeOriginalReservation,
    pub after_scope_uri:Vec<u8>,
}
/// Single canonical current singleton, SourceCell21, relative32 subtype10.
/// No new scope, authority, secondary root or one row per native object.
/// Structural codec never qualifies a dispatch: the selected original write
/// and current original Reserved slot remain mandatory on every action.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeNameCustody {
    pub active_reservation:Option<Box<NativeActiveReservation>>,
    pub last_promotion:Option<Box<NativeNamePromotion>>,
    pub confirmed_scope:Vec<u8>,
    pub domain: NativeNameDomain,
    pub original_origin: ImmutableObjectRef,
    pub published: NativeNameRoot,
    pub active: Option<NativeNameFold>,
    pub changed_at: PersistedLogId,
}
impl NativeNameCustody {
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.changed_at.index == 0
            || self
                .published
                .last_promoted
                .is_some_and(|at| !at.at_or_before(self.changed_at))
        {
            return Err(CodecError::Inconsistent);
        }
        self.domain.append(p)?;
        self.domain.require_original_origin(&self.original_origin)?;
        self.original_origin
            .append(p, crate::managed::origin::MAX_NATIVE_ORIGIN_WIRE_BYTES)?;
        self.published.append(p, &self.domain)?;
        self.changed_at.append_payload(p);
        match &self.active {
            None => p.push(0),
            Some(f) => {
                if !f.created.at_or_before(self.changed_at)
                    || f.first_verified_at
                        .is_some_and(|at| !at.at_or_before(self.changed_at))
                    || f.pending_page
                        .as_ref()
                        .is_some_and(|slot| !slot.current_applied().at_or_before(self.changed_at))
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                f.append(p, &self.domain, &self.published)?;
            }
        }
        // Old empty/first-reservation records retain their exact canonical prefix and body.
        // A trailing typed extension is only present when a real path or promotion exists.
        if self.last_promotion.is_some()||!self.confirmed_scope.is_empty()||self.active_reservation.is_some(){
            let begin=p.len();
            if let Some(rs)=&self.active_reservation{
                let f=self.active.as_ref().ok_or(CodecError::Inconsistent)?;
                if rs.initial.id!=f.claim.original_reservation || rs.initial.target.object_key!=f.claim.object_key || rs.initial.paths.iter().all(|p|p.is_empty())
                    ||!self.confirmed_scope.is_empty(){return Err(CodecError::Inconsistent)}
                p.push(0xc2);rs.initial.append(p)?;
                if !rs.after_scope_uri.is_empty() {
                    if f.first_page.is_none()||f.pending_page.is_none(){return Err(CodecError::Inconsistent)}
                    let path=OriginalPath::decode(&rs.after_scope_uri,&self.domain)?;
                    if path.root()!=f.first_page.as_ref()||path.body().is_some()
                        ||path.identity()!=self.domain.identity(&f.claim,NativeNameKeyKind::ProviderUri)?.as_slice(){return Err(CodecError::Inconsistent)}
                }else if f.first_page.is_some()&&f.pending_page.is_some(){return Err(CodecError::Inconsistent)}
                framed(p,&rs.after_scope_uri)?;
            }else{p.push(0xc1);}
            if self.confirmed_scope.is_empty(){p.push(0)}else{
               if self.active.as_ref().is_none_or(|f|f.first_verified_slot.is_none()) || self.published.root.is_none(){return Err(CodecError::Inconsistent)}
               let path=OriginalPath::decode(&self.confirmed_scope,&self.domain)?;
               if path.body().is_some(){return Err(CodecError::Inconsistent)}
               p.push(1);framed(p,&self.confirmed_scope)?;
            }
            if let Some(last)=&self.last_promotion{p.push(1);last.append(p,&self.domain)?;}else{p.push(0);}
            if p.len()-begin>NativeNamePromotion::BOUND{return Err(CodecError::Bounds)}
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let domain = NativeNameDomain::read(r)?;
        let original_origin =
            ImmutableObjectRef::read(r, crate::managed::origin::MAX_NATIVE_ORIGIN_WIRE_BYTES)?;
        let published = NativeNameRoot::read(r, &domain)?;
        let changed_at = PersistedLogId::read_payload(r)?;
        let active = match r.u8()? {
            0 => None,
            1 => Some(NativeNameFold::read(r, &domain, &published)?),
            _ => return Err(CodecError::Kind),
        };
        let (confirmed_scope,last_promotion,active_reservation)=if r.rest.is_empty(){(Vec::new(),None,None)}else{
            let active_path=match r.u8()?{0xc1=>None,0xc2=>Some(Box::new(NativeActiveReservation{initial:crate::managed::format::NativeOriginalReservation::read(r)?,
                after_scope_uri:read_frame(r,NativeNamePromotion::BOUND)?})),_=>return Err(CodecError::Kind)};
            let scope=match r.u8()?{0=>Vec::new(),1=>{let v=read_frame(r,NativeNamePromotion::BOUND)?;if v.is_empty(){return Err(CodecError::NonCanonical)}v},_=>return Err(CodecError::Kind)};
            let last=match r.u8()?{0=>None,1=>Some(Box::new(NativeNamePromotion::read(r,&domain)?)),_=>return Err(CodecError::Kind)};
            if scope.is_empty()&&last.is_none()&&active_path.is_none(){return Err(CodecError::NonCanonical)}
            (scope,last,active_path)
        };
        let v = Self {
            active_reservation,last_promotion,confirmed_scope,domain,
            original_origin,
            published,
            active,
            changed_at,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(digest(
            b"PANGROVA-META-GLOBAL-NATIVE-NAME-CUSTODY-V17\0",
            &p,
        ))
    }
    /// Bounded future growth on the same existing SourceDomainBudget. Reserve
    /// both potential exact original page slots simultaneously while first
    /// verified evidence is retained; never charge cold history by full count.
    pub fn future_domain_reserve(&self) -> Result<u64, CodecError> {
        let mut raw = Vec::new();
        self.append(&mut raw)?;
        let Some(f) = &self.active else { return Ok(0) };
        let key = self.domain.maximum_page_key_bytes()?;
        let node = object::native_object_ref_max_bytes(key)? + 2 + 32;
        let root = object::native_global_name_root_max_bytes(key)?;
        let slot = 622usize + 2 * key + 1024;
        let mut origin = Vec::new();
        self.original_origin.append(
            &mut origin,
            crate::managed::origin::MAX_NATIVE_ORIGIN_WIRE_BYTES,
        )?;
        let max = 32
            + 32
            + 2
            + self.domain.proof_root_uri.len()
            + origin.len()
            + 8
            + 1
            + 24
            + 1
            + 2
            + root
            + 24
            + 1
            + 2
            + f.claim.canonical_bytes()?.len()
            + 32
            + 24
            + 1
            + node
            + 1
            + 24
            + 2 * (1 + slot);
        // Extension is replaced atomically; budget for the entire bounded last receipt
        // and any transient first path already at reservation, not after I/O.
        let max=max.checked_add(NativeNamePromotion::BOUND).ok_or(CodecError::Bounds)?;
        if max.checked_add(1).is_none_or(|n| n > 64 * 1024) {
            return Err(CodecError::Bounds);
        }
        Ok(max.checked_sub(raw.len()).ok_or(CodecError::Bounds)? as u64)
    }
    pub fn issued_highwater(&self) -> Result<u64, CodecError> {
        self.commitment()?;
        let mut n = self.published.issued_highwater(&self.domain)?;
        if let Some(f) = &self.active {
            n = n.max(
                f.claim
                    .original_reservation
                    .sequence()?
                    .ok_or(CodecError::Inconsistent)?,
            );
            for page in f.first_verified_slot.iter().chain(f.pending_page.iter()) {
                n = n.max(
                    page.plan
                        .reservation
                        .sequence()?
                        .ok_or(CodecError::Inconsistent)?,
                );
            }
        }
        Ok(n)
    }
    pub fn future_receipt_count(&self) -> Result<u64, CodecError> {
        self.commitment()?;
        let Some(f) = &self.active else { return Ok(0) };
        let remaining = |s: &NativeSlot| match s.phase {
            NativeSlotPhase::Reserved => 5,
            NativeSlotPhase::Started(_) => 4,
            NativeSlotPhase::Admitted(_) => 3,
            NativeSlotPhase::Acknowledged(_) => 2,
            NativeSlotPhase::Verified(_) => 1,
        };
        Ok(if f.first_verified_slot.is_some() {
            f.pending_page.as_ref().map(remaining).unwrap_or(6)
        } else {
            6 + f.pending_page.as_ref().map(remaining).unwrap_or(6)
        })
    }
}

/// Compact deterministic two-name witness. The actual authorized host must
/// independently traverse both exact current immutable physical paths and
/// verify their original fixed-retention receipts before proposing. This
/// value alone does not assert physical availability or grant an I/O permit.
/// A committed source effect re-derives the full claim from its selected
/// journal/slot and checks both existing authenticated-index proofs against
/// the selected exact physical root, never a caller-selected digest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeNameClaimProof {
    pub expected_custody_sha256: Hash,
    pub scope_key: index::Proof,
    pub provider_uri: index::Proof,
}
impl NativeNameClaimProof {
    pub const ENCODED_BYTES: usize = 32 + 2 * index::PROOF_BYTES;
    pub fn from_original_paths(
        custody: &NativeNameCustody,
        claim: &NativeNameClaim,
        scope: &OriginalPath,
        uri: &OriginalPath,
    ) -> Result<Self, CodecError> {
        let d = &custody.domain;
        let root = custody.published.node(d)?.ok_or(CodecError::Inconsistent)?;
        d.require_claim(&root, claim, NativeNameKeyKind::ScopeKey, scope)?;
        d.require_claim(&root, claim, NativeNameKeyKind::ProviderUri, uri)?;
        let value = Self {
            expected_custody_sha256: custody.commitment()?,
            scope_key: scope.proof(d)?,
            provider_uri: uri.proof(d)?,
        };
        value.require(custody, claim)?;
        Ok(value)
    }
    pub fn require(
        &self,
        custody: &NativeNameCustody,
        claim: &NativeNameClaim,
    ) -> Result<(), CodecError> {
        if self.expected_custody_sha256 != custody.commitment()? {
            return Err(CodecError::Inconsistent);
        }
        self.require_historical_root(&custody.domain, &custody.published, claim)
    }
    /// Revalidate the immutable root actually frozen by the original durable
    /// START. New effects must use require(current custody,claim), not this
    /// historical proof. Current provider path/retention/actor still mandatory.
    pub(crate) fn require_historical_root(
        &self,
        d: &NativeNameDomain,
        published: &NativeNameRoot,
        claim: &NativeNameClaim,
    ) -> Result<(), CodecError> {
        nz(&self.expected_custody_sha256)?;
        let root = published.node(d)?.ok_or(CodecError::Inconsistent)?;
        let body = claim.canonical_bytes()?;
        for (kind, proof) in [
            (NativeNameKeyKind::ScopeKey, &self.scope_key),
            (NativeNameKeyKind::ProviderUri, &self.provider_uri),
        ] {
            let identity = d.identity(claim, kind)?;
            d.require_identity(&identity)?;
            d.require_body(&identity, &body)?;
            let key = index::key(IndexDomain::NativePhysicalNameCustody, &identity)
                .map_err(|_| CodecError::Bounds)?;
            let leaf = index::leaf(key, &body).map_err(|_| CodecError::Bounds)?;
            proof
                .verify(key, Some(leaf), &root.tree_sha256)
                .map_err(|_| CodecError::Checksum)?;
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nz(&self.expected_custody_sha256)?;
        p.extend(self.expected_custody_sha256);
        p.extend(self.scope_key.encode());
        p.extend(self.provider_uri.encode());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let expected_custody_sha256 = h(r)?;
        nz(&expected_custody_sha256)?;
        let scope_key =
            index::Proof::decode(r.take(index::PROOF_BYTES)?).map_err(|_| CodecError::Bounds)?;
        let provider_uri =
            index::Proof::decode(r.take(index::PROOF_BYTES)?).map_err(|_| CodecError::Bounds)?;
        Ok(Self {
            expected_custody_sha256,
            scope_key,
            provider_uri,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::BTreeMap;
    #[derive(Default)]
    struct Provider(BTreeMap<String, (ImmutableObjectRef, Vec<u8>)>);
    impl pages::OriginalIndexReader for Provider {
        fn read_original(&mut self, r: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
            let (a, b) = self.0.get(&r.version_id).ok_or(CodecError::Inconsistent)?;
            if a != r {
                return Err(CodecError::Inconsistent);
            }
            Ok(b.clone())
        }
    }
    fn log(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn claim(i: u64, scope: u8, host: &str, key: &str) -> NativeNameClaim {
        NativeNameClaim {
            storage_scope_sha256: [scope; 32],
            provider: ObjectProvider::S3,
            object_key: key.into(),
            canonical_uri: format!("s3://{host}/{key}"),
            execution_id: format!("execution-{i}"),
            original_reservation: NativeSlotId::from_sequence(i).unwrap(),
            original_write_sha256: [6; 32],
            exact_original_plan_sha256: [7; 32],
            reserved_at: log(i),
        }
    }
    fn path(
        d: &NativeNameDomain,
        root: Option<&NodeRef>,
        c: &NativeNameClaim,
        kind: NativeNameKeyKind,
        p: &mut Provider,
    ) -> OriginalPath {
        pages::read_path(
            d,
            root,
            &d.identity(c, kind).unwrap(),
            p,
            pages::PathReadLimits {
                max_page_reads: 257,
                max_total_bytes: 257 * 1024 * 1024,
            },
        )
        .unwrap()
    }
    fn output(
        d: &NativeNameDomain,
        change: &PageChange,
        seq: u64,
        p: &mut Provider,
    ) -> (ImmutableObjectRef, Vec<u8>) {
        let bytes = change.bytes().unwrap().to_vec();
        let sha: Hash = Sha256::digest(&bytes).into();
        let o = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: d.proof_provider_scope_sha256,
            object_key: format!(
                "{}{seq}/{}.bin",
                d.prefix().unwrap(),
                crate::source::publication::hex(&sha)
            ),
            version_id: format!("v{seq}"),
            size_bytes: bytes.len() as i64,
            content_sha256: sha,
        };
        p.0.insert(o.version_id.clone(), (o.clone(), bytes.clone()));
        (o, bytes)
    }
    pub(crate) fn proved_original_name(
        write: &ManagedFormatWrite,
        original: &NativeSlot,
    ) -> (NativeNameCustody, NativeNameClaimProof) {
        let d = NativeNameDomain {
            exclusive_namespace_sha256: write.proof_namespace.exclusive_namespace_sha256,
            proof_root_uri: write.proof_namespace.root_uri.clone(),
            proof_provider_scope_sha256: write.proof_namespace.provider_scope_sha256,
        };
        let mut p = Provider::default();
        let empty = NativeNameRoot::empty();
        let c = NativeNameClaim::from_slot(write, original).unwrap();
        let a = path(&d, None, &c, NativeNameKeyKind::ScopeKey, &mut p);
        let b = path(&d, None, &c, NativeNameKeyKind::ProviderUri, &mut p);
        let fold = NativeNameFold::begin(&d, &empty, write, original, &a, &b, log(1)).unwrap();
        let change = fold.prepare_first(&d, &empty, &a).unwrap();
        let (o, bytes) = output(&d, &change, 2, &mut p);
        let first = fold
            .verify_first_bytes(&d, &empty, &a, o, &bytes, log(3))
            .unwrap();
        let b = path(
            &d,
            first.first_page.as_ref(),
            &c,
            NativeNameKeyKind::ProviderUri,
            &mut p,
        );
        let change = first.prepare_second(&d, &empty, &b).unwrap();
        let (o, bytes) = output(&d, &change, 4, &mut p);
        let published = first
            .complete_bytes(&d, &empty, &b, o, &bytes, log(5))
            .unwrap();
        let origin_hash = [29; 32];
        let (_, _, prefix) = format::canonical_root(&d.proof_root_uri).unwrap();
        let origin = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: d.proof_provider_scope_sha256,
            object_key: format!(
                "{prefix}/native-origin/signed-proof/{}.bin",
                crate::source::publication::hex(&origin_hash)
            ),
            version_id: "original-origin".into(),
            size_bytes: 1,
            content_sha256: origin_hash,
        };
        let custody = NativeNameCustody {
            active_reservation:None,last_promotion:None,confirmed_scope:Vec::new(),
            domain: d.clone(),
            original_origin: origin,
            published,
            active: None,
            changed_at: log(5),
        };
        let node = custody.published.node(&d).unwrap().unwrap();
        let a = path(&d, Some(&node), &c, NativeNameKeyKind::ScopeKey, &mut p);
        let b = path(&d, Some(&node), &c, NativeNameKeyKind::ProviderUri, &mut p);
        let proof = NativeNameClaimProof::from_original_paths(&custody, &c, &a, &b).unwrap();
        proof.require(&custody, &c).unwrap();
        assert!(NativeNameClaimProof::from_original_paths(&custody, &c, &b, &a).is_err());
        let mut raw = Vec::new();
        proof.append(&mut raw).unwrap();
        assert_eq!(raw.len(), NativeNameClaimProof::ENCODED_BYTES);
        let mut cursor = Cursor::new(&raw);
        assert_eq!(NativeNameClaimProof::read(&mut cursor).unwrap(), proof);
        cursor.finish().unwrap();
        let mut foreign = c.clone();
        foreign.storage_scope_sha256 = [95; 32];
        assert!(proof.require(&custody, &foreign).is_err());
        let mut changed = custody.clone();
        changed.changed_at = log(6);
        assert!(proof.require(&changed, &c).is_err());
        let mut corrupt = raw.clone();
        corrupt[32] ^= 1;
        let mut cursor = Cursor::new(&corrupt);
        assert!(NativeNameClaimProof::read(&mut cursor)
            .unwrap()
            .require(&custody, &c)
            .is_err());
        (custody, proof)
    }
    #[test]
    fn same_global_name_history_both_keys_survive_scope_write_retirement() {
        let d = NativeNameDomain {
            exclusive_namespace_sha256: [1; 32],
            proof_root_uri: "s3://control/private/native".into(),
            proof_provider_scope_sha256: [2; 32],
        };
        let mut p = Provider::default();
        let empty = NativeNameRoot::empty();
        let c = claim(1, 3, "bucket", "data/file");
        let a = path(&d, None, &c, NativeNameKeyKind::ScopeKey, &mut p);
        let b = path(&d, None, &c, NativeNameKeyKind::ProviderUri, &mut p);
        let fold = NativeNameFold::begin_claim(&d, &empty, c.clone(), &a, &b, log(1)).unwrap();
        assert!(fold.prepare_second(&d, &empty, &b).is_err());
        let change = fold.prepare_first(&d, &empty, &a).unwrap();
        let (o, bytes) = output(&d, &change, 2, &mut p);
        let first = fold
            .verify_first_bytes(&d, &empty, &a, o, &bytes, log(3))
            .unwrap();
        assert!(empty.node(&d).unwrap().is_none());
        assert!(first.prepare_second(&d, &empty, &b).is_err());
        let b2 = path(
            &d,
            first.first_page.as_ref(),
            &c,
            NativeNameKeyKind::ProviderUri,
            &mut p,
        );
        let change = first.prepare_second(&d, &empty, &b2).unwrap();
        let (o, bytes) = output(&d, &change, 4, &mut p);
        let root = first
            .complete_bytes(&d, &empty, &b2, o, &bytes, log(5))
            .unwrap();
        let node = root.node(&d).unwrap().unwrap();
        assert_eq!(root.member_count, 1);
        for kind in [NativeNameKeyKind::ScopeKey, NativeNameKeyKind::ProviderUri] {
            let exact = path(&d, Some(&node), &c, kind, &mut p);
            d.require_claim(&node, &c, kind, &exact).unwrap();
            assert!(d.prepare_insert(Some(&node), &c, kind, &exact).is_err());
        }
        // Distinct deployment/signed scope aliases cannot make the same provider
        // full URI reusable; likewise the original scope/key stays reserved.
        for duplicate in [
            claim(6, 4, "bucket", "data/file"),
            claim(6, 3, "other", "data/file"),
        ] {
            let a = path(
                &d,
                Some(&node),
                &duplicate,
                NativeNameKeyKind::ScopeKey,
                &mut p,
            );
            let b = path(
                &d,
                Some(&node),
                &duplicate,
                NativeNameKeyKind::ProviderUri,
                &mut p,
            );
            assert!(NativeNameFold::begin_claim(&d, &root, duplicate, &a, &b, log(6)).is_err());
        }
        let foreign = claim(6, 4, "bucket", "data/other");
        assert!(d
            .require_body(
                &d.identity(&foreign, NativeNameKeyKind::ProviderUri)
                    .unwrap(),
                &c.canonical_bytes().unwrap()
            )
            .is_err());
        let a = path(
            &d,
            Some(&node),
            &foreign,
            NativeNameKeyKind::ScopeKey,
            &mut p,
        );
        let b = path(
            &d,
            Some(&node),
            &foreign,
            NativeNameKeyKind::ProviderUri,
            &mut p,
        );
        let next = NativeNameFold::begin_claim(&d, &root, foreign, &a, &b, log(6)).unwrap();
        assert!(next.prepare_first(&d, &empty, &a).is_err());
    }
    #[test]
    fn same_original_global_name_page_slots_require_durable_verified_phases_and_preserve_exact_highwater(
    ) {
        let w = crate::managed::slots::tests::write();
        let d = NativeNameDomain {
            exclusive_namespace_sha256: w.proof_namespace.exclusive_namespace_sha256,
            proof_root_uri: w.proof_namespace.root_uri.clone(),
            proof_provider_scope_sha256: w.proof_namespace.provider_scope_sha256,
        };
        let mut p = Provider::default();
        let empty = NativeNameRoot::empty();
        let original = NativeSlot::reserve(
            &w,
            NativeSlotPlan {
                reservation: NativeSlotId::from_sequence(1).unwrap(),
                ordinal: 1,
                write_sha256: w.commitment().unwrap(),
                kind: NativeSlotKind::PaimonOrdinary,
                target: ImmutableObjectTarget {
                    provider: ObjectProvider::S3,
                    scope_sha256: w.identity.storage_namespace_sha256,
                    object_key: "db/t/data".into(),
                    size_bytes: 1,
                    content_sha256: Sha256::digest(b"x").into(),
                },
            },
            log(1),
        )
        .unwrap();
        let c = NativeNameClaim::from_slot(&w, &original).unwrap();
        let a = path(&d, None, &c, NativeNameKeyKind::ScopeKey, &mut p);
        let b = path(&d, None, &c, NativeNameKeyKind::ProviderUri, &mut p);
        let mut fold = NativeNameFold::begin(&d, &empty, &w, &original, &a, &b, log(1)).unwrap();
        let origin_hash = [29; 32];
        let (_, _, root) = format::canonical_root(&d.proof_root_uri).unwrap();
        let origin = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: d.proof_provider_scope_sha256,
            object_key: format!(
                "{root}/native-origin/signed-proof/{}.bin",
                crate::source::publication::hex(&origin_hash)
            ),
            version_id: "original-origin-version".into(),
            size_bytes: 20,
            content_sha256: origin_hash,
        };
        let mut state = NativeNameCustody {
            active_reservation:None,last_promotion:None,confirmed_scope:Vec::new(),
            domain: d.clone(),
            original_origin: origin.clone(),
            published: empty.clone(),
            active: Some(fold.clone()),
            changed_at: log(1),
        };
        assert_eq!(state.future_receipt_count().unwrap(), 12);
        assert!(state.future_domain_reserve().unwrap() > 0);
        for phase in 0..2u64 {
            let root = fold.first_page.as_ref();
            let kind = if phase == 0 {
                NativeNameKeyKind::ScopeKey
            } else {
                NativeNameKeyKind::ProviderUri
            };
            let original_path = path(&d, root, &c, kind, &mut p);
            let change = if phase == 0 {
                fold.prepare_first(&d, &empty, &original_path).unwrap()
            } else {
                fold.prepare_second(&d, &empty, &original_path).unwrap()
            };
            let bytes = change.bytes().unwrap();
            let sequence = phase + 2;
            let sha: Hash = Sha256::digest(bytes).into();
            let idx = phase * 10 + 2;
            let target = ImmutableObjectTarget {
                provider: ObjectProvider::S3,
                scope_sha256: d.proof_provider_scope_sha256,
                object_key: format!(
                    "{}{sequence}/{}.bin",
                    d.prefix().unwrap(),
                    crate::source::publication::hex(&sha)
                ),
                size_bytes: bytes.len() as i64,
                content_sha256: sha,
            };
            let plan = NativeSlotPlan {
                reservation: NativeSlotId::from_sequence(sequence).unwrap(),
                ordinal: sequence,
                write_sha256: w.commitment().unwrap(),
                kind: NativeSlotKind::GlobalNamePage,
                target,
            };
            let mut f = fold
                .reserve_page(&d, &empty, &w, &original, plan, &original_path, log(idx))
                .unwrap();
            let reserved = f.pending_page.clone().unwrap();
            let verified = crate::managed::slots::tests::verify_slot(&w, &reserved, idx + 1);
            assert!(f
                .replace_page(&d, &empty, &w, &original, &reserved, verified.clone())
                .is_err());
            assert!(f
                .complete(
                    &d,
                    &empty,
                    &w,
                    &original,
                    &original_path,
                    bytes,
                    log(idx + 5)
                )
                .is_err());
            let NativeSlotPhase::Verified(v) = &verified.phase else {
                panic!()
            };
            let started = NativeSlot {
                phase: NativeSlotPhase::Started(v.ack.admission.start.clone()),
                ..reserved.clone()
            };
            let admitted = NativeSlot {
                phase: NativeSlotPhase::Admitted(v.ack.admission.clone()),
                ..reserved.clone()
            };
            let ack = NativeSlot {
                phase: NativeSlotPhase::Acknowledged(v.ack.clone()),
                ..reserved.clone()
            };
            f = f
                .replace_page(&d, &empty, &w, &original, &reserved, started.clone())
                .unwrap()
                .replace_page(&d, &empty, &w, &original, &started, admitted.clone())
                .unwrap()
                .replace_page(&d, &empty, &w, &original, &admitted, ack.clone())
                .unwrap()
                .replace_page(&d, &empty, &w, &original, &ack, verified.clone())
                .unwrap();
            let original_page = v.ack.original.clone();
            p.0.insert(
                original_page.version_id.clone(),
                (original_page, bytes.to_vec()),
            );
            state.active = Some(f.clone());
            state.changed_at = log(idx + 4);
            let mut raw = Vec::new();
            state.append(&mut raw).unwrap();
            let mut cursor = Cursor::new(&raw);
            let restored = NativeNameCustody::read(&mut cursor).unwrap();
            cursor.finish().unwrap();
            assert_eq!(restored, state);
            assert_eq!(restored.issued_highwater().unwrap(), sequence);
            restored
                .active
                .as_ref()
                .unwrap()
                .require_selected(&d, &empty, &w, &original)
                .unwrap();
            let mut wrong = w.clone();
            wrong.owner.owner_incarnation = "foreign".into();
            assert!(restored
                .active
                .as_ref()
                .unwrap()
                .require_selected(&d, &empty, &wrong, &original)
                .is_err());
            let mut corrupt = bytes.to_vec();
            corrupt[0] ^= 1;
            if phase == 0 {
                assert!(f
                    .confirm_first(
                        &d,
                        &empty,
                        &w,
                        &original,
                        &original_path,
                        &corrupt,
                        log(idx + 5)
                    )
                    .is_err());
                fold = f
                    .confirm_first(
                        &d,
                        &empty,
                        &w,
                        &original,
                        &original_path,
                        bytes,
                        log(idx + 5),
                    )
                    .unwrap();
                assert!(empty.node(&d).unwrap().is_none());
                state.active = Some(fold.clone());
                state.changed_at = log(idx + 5);
                assert_eq!(state.future_receipt_count().unwrap(), 6);
            } else {
                assert!(f
                    .complete(
                        &d,
                        &empty,
                        &w,
                        &original,
                        &original_path,
                        &corrupt,
                        log(idx + 5)
                    )
                    .is_err());
                let root = f
                    .complete(
                        &d,
                        &empty,
                        &w,
                        &original,
                        &original_path,
                        bytes,
                        log(idx + 5),
                    )
                    .unwrap();
                state = NativeNameCustody {
                    active_reservation:None,last_promotion:None,confirmed_scope:Vec::new(),
                    domain: d.clone(),
                    original_origin: origin.clone(),
                    published: root,
                    active: None,
                    changed_at: log(idx + 5),
                };
                assert_eq!(state.issued_highwater().unwrap(), 3);
                assert_eq!(state.future_domain_reserve().unwrap(), 0);
                assert_eq!(state.future_receipt_count().unwrap(), 0);
                let node = state.published.node(&d).unwrap().unwrap();
                for kind in [NativeNameKeyKind::ScopeKey, NativeNameKeyKind::ProviderUri] {
                    let path = path(&d, Some(&node), &c, kind, &mut p);
                    d.require_claim(&node, &c, kind, &path).unwrap();
                }
                let cell = crate::source::publication::SourceCell::NativeNameCustody(Box::new(
                    state.clone(),
                ));
                assert!(cell.encode(idx + 4).is_err());
                let raw = cell.encode(idx + 5).unwrap();
                assert_eq!(
                    crate::source::publication::SourceCell::decode(&raw).unwrap(),
                    (idx + 5, cell)
                );
            }
        }
    }
}
