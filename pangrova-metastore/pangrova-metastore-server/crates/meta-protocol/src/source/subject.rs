//! A dedicated issuer binds the admitted SQL session or one retained FILE
//! execution. A bare Coordinator or a caller-supplied principal is insufficient.
use crate::{
    command::{framed, opaque, read_frame, text, InstantValue, MetaScopeRoute},
    index::Hash,
    root::directory::{
        RootActorEnrollment, RootActorRole, ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    source::acl::FEATURE_SOURCE_PUBLICATION,
    source::{query::QueryOrigin, task::{OriginalSourceTaskPlan, OriginalTaskSource}},
    storage::{self, CodecError, Cursor, Kind},
};
use sha2::{Digest, Sha256};

const MAX: usize = 16384;
fn string(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.len() > 2048 || s.contains('\0') {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn read_string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let v = String::from_utf8(read_frame(r, 2048)?).map_err(|_| CodecError::Utf8)?;
    string(&mut Vec::new(), &v)?;
    Ok(v)
}
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn require_hash(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}

/// FILE has no SQL session. Its authority is confined to one exact original
/// plan, including the source input, physical destination and execution owner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SubjectAuthority {
    Session { id: [u8; 16], revision: u64 },
    RetainedFile(Box<OriginalSourceTaskPlan>),
}

/// No raw credentials, groups payload or reusable general rights are stored.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceSubjectAttestation {
    pub issuer_certificate_sha256: Hash,
    pub issuer_enrollment_revision: u64,
    pub query_operation_id: Vec<u8>,
    pub tenant: String,
    pub principal: String,
    pub authority: SubjectAuthority,
    pub original_query_admission_sha256: Hash,
    pub authenticated_at: InstantValue,
    pub admitted_at: InstantValue,
    pub expires_at: InstantValue,
    pub statement_sha256: Hash,
}
impl SourceSubjectAttestation {
    pub fn origin(&self) -> QueryOrigin {
        match &self.authority {
            SubjectAuthority::Session { id, revision } => QueryOrigin::Session { id: *id, revision: *revision },
            SubjectAuthority::RetainedFile(_) => QueryOrigin::Ordinary,
        }
    }

    pub fn file_plan(&self) -> Option<&OriginalSourceTaskPlan> {
        match &self.authority {
            SubjectAuthority::Session { .. } => None,
            SubjectAuthority::RetainedFile(plan) => Some(plan),
        }
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.issuer_certificate_sha256)?;
        require_hash(&self.statement_sha256)?;
        require_hash(&self.original_query_admission_sha256)?;
        opaque(&self.query_operation_id)?;
        string(p, &self.tenant)?;
        string(p, &self.principal)?;
        self.authenticated_at.validate()?;
        self.admitted_at.validate()?;
        self.expires_at.validate()?;
        if self.issuer_enrollment_revision == 0
            || self.authenticated_at > self.admitted_at
            || self.admitted_at >= self.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.issuer_certificate_sha256);
        p.extend(self.issuer_enrollment_revision.to_be_bytes());
        framed(p, &self.query_operation_id)?;
        match &self.authority {
            SubjectAuthority::Session { id, revision } => {
                if *id == [0; 16] || *revision > 4096 {
                    return Err(CodecError::Bounds);
                }
                p.extend(id);
                p.extend(revision.to_be_bytes());
            }
            SubjectAuthority::RetainedFile(plan) => {
                let OriginalTaskSource::LanceRetainedFile { target, .. } = &plan.source else {
                    return Err(CodecError::Kind);
                };
                if target.table.tenant != self.tenant || plan.principal != self.principal
                    || plan.execution.as_bytes() != self.query_operation_id
                    || plan.query_admission_sha256 != self.original_query_admission_sha256
                    || plan.base_version == 0 || plan.commitment()? != self.statement_sha256
                    || plan.coordinator_certificate_sha256 == self.issuer_certificate_sha256 {
                    return Err(CodecError::Inconsistent);
                }
                // The reserved all-zero discriminator cannot encode a session.
                p.extend([0; 16]);
                plan.append(p)?;
            }
        }
        p.extend(self.original_query_admission_sha256);
        self.authenticated_at.append(p);
        self.admitted_at.append(p);
        self.expires_at.append(p);
        p.extend(self.statement_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        // tenant and principal precede issuer fields in the canonical body.
        let tenant = read_string(r)?;
        let principal = read_string(r)?;
        let v = Self {
            tenant,
            principal,
            issuer_certificate_sha256: hash(r)?,
            issuer_enrollment_revision: r.u64()?,
            query_operation_id: read_frame(r, 128)?,
            authority: {
                let id: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
                if id == [0; 16] {
                    SubjectAuthority::RetainedFile(Box::new(OriginalSourceTaskPlan::read(r)?))
                } else {
                    SubjectAuthority::Session { id, revision: r.u64()? }
                }
            },
            original_query_admission_sha256: hash(r)?,
            authenticated_at: InstantValue::read(r)?,
            admitted_at: InstantValue::read(r)?,
            expires_at: InstantValue::read(r)?,
            statement_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-FOREGROUND-SUBJECT-V17\0".to_vec();
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        self.append(&mut p)?;
        storage::encode(
            Kind::SourceSubjectAttestation,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, feature, p) = storage::decode(
            Kind::SourceSubjectAttestation,
            bytes,
            FEATURE_SOURCE_PUBLICATION,
            MAX,
        )?;
        if feature != FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = Self::read(&mut r)?;
        r.finish()?;
        if v.encode(revision)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, v))
    }
    /// Distinct issuance operation from the original query operation shared
    /// receipt, deterministic and non-replayable for another query.
    pub fn issuance_operation_id(&self) -> Result<Vec<u8>, CodecError> {
        self.commitment()?;
        let mut p = b"PANGROVA-META-FOREGROUND-SUBJECT-ISSUE-V17\0".to_vec();
        framed(&mut p, &self.query_operation_id)?;
        Ok(Sha256::digest(p).to_vec())
    }
}

/// Exact selected original issuer and authenticated SQL session admission
/// facts. The actual co-located state adapter MUST read these from current
/// registered dedicated authentication issuer and original session/credential
/// authority. An ingress request or ordinary Coordinator certificate cannot
/// manufacture these facts.
/// Exact existing original session and frozen query admission identity,
/// selected from the actual co-located original authority. The signed
/// dedicated auth issuer establishes genuine AuthenticationManager identity;
/// a current session row alone cannot authenticate a user.
pub struct OriginalSqlAdmissionEvidence<'a> {
    pub query_operation_id: &'a [u8],
    pub tenant: &'a str,
    pub principal: &'a str,
    pub origin: QueryOrigin,
    pub admitted_at: InstantValue,
    pub expires_at: InstantValue,
    pub original_query_admission_sha256: Hash,
}
pub struct CurrentSubjectIssuer<'a> {
    pub route: &'a MetaScopeRoute,
    pub root_route: &'a MetaScopeRoute,
    pub enrollment: &'a RootActorEnrollment,
    pub enrollment_revision: u64,
    pub original_admission: OriginalSqlAdmissionEvidence<'a>,
    pub current_at: InstantValue,
}
impl CurrentSubjectIssuer<'_> {
    pub fn require(
        &self,
        route: &MetaScopeRoute,
        subject: &SourceSubjectAttestation,
    ) -> Result<(), CodecError> {
        self.current_at.validate()?;
        subject.commitment()?;
        let issuer = self.enrollment;
        issuer.encode(self.enrollment_revision)?;
        self.root_route.validate()?;
        let admission = &self.original_admission;
        admission.admitted_at.validate()?;
        admission.expires_at.validate()?;
        if route != self.route
            || route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.root_route.scope_id != ROOT_DIRECTORY_SCOPE
            || !issuer.active
            || issuer.role != RootActorRole::AuthenticationIssuer
            || issuer.cluster_incarnation != route.cluster_incarnation
            || issuer.cluster_incarnation != self.root_route.cluster_incarnation
            || self.root_route.group_id != route.group_id
            || issuer.root_authority_epoch != self.root_route.authority_epoch
            || issuer.allowed_scopes.as_slice() != [SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()]
            || issuer.certificate_sha256 != subject.issuer_certificate_sha256
            || self.enrollment_revision != subject.issuer_enrollment_revision
            || admission.query_operation_id != subject.query_operation_id
            || admission.tenant != subject.tenant
            || admission.principal != subject.principal
            || admission.origin != subject.origin()
            || admission.admitted_at != subject.admitted_at
            || subject.expires_at > admission.expires_at
            || admission.original_query_admission_sha256 != subject.original_query_admission_sha256
            || self.current_at < subject.admitted_at
            || self.current_at >= subject.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

pub fn source_subject_key(
    generation: u64,
    query_operation_id: &[u8],
) -> Result<Vec<u8>, CodecError> {
    opaque(query_operation_id)?;
    let mut p = crate::state::generation_prefix(generation)?;
    p.extend([35, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    framed(&mut p, query_operation_id)?;
    Ok(p)
}
