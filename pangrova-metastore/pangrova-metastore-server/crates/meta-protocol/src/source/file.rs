//! Bounded authoritative FILE/Stage namespace and immutable storage-profile
//! registry for the existing source-publication scope. Meta pins directory
//! observations and grants against stable Stage IDs and profile revisions.
//! File contents remain in the original object store.
pub mod declaration;
pub mod identity;
pub mod import;
use crate::{
    command::{framed, read_frame, InstantValue},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use meta_common::hex::encode_lower;
use sha2::{Digest, Sha256};

pub const FILE_SPACE_INTENT_TAG: u16 = 41;
pub const STORAGE_PROFILE_INTENT_TAG: u16 = 42;
pub const FILE_SPACE_OUTCOME_TAG: u8 = 17;
pub const STORAGE_PROFILE_OUTCOME_TAG: u8 = 18;
pub const MAX_FILE_SPACE_NAME_CHARS: usize = 255;
pub const MAX_FILE_SPACE_LOCATION_BYTES: usize = 2048;
pub const MAX_FILE_SPACE_COMMENT_BYTES: usize = 8192;
pub const MAX_FILE_SPACE_OWNER_CHARS: usize = 255;
pub const MAX_PROFILE_NAME_CHARS: usize = 255;
pub const MAX_PROFILE_OPTIONS: usize = 64;
pub const MAX_PROFILE_OPTION_KEY_BYTES: usize = 256;
pub const MAX_PROFILE_OPTION_VALUE_BYTES: usize = 2048;
pub const MAX_COORDINATOR_TEXT: usize = 1024;
pub const MAX_FILE_REGISTRY_READ_RECORDS: usize = 512;
pub const MAX_FILE_REGISTRY_READ_BYTES: usize = 4 * 1024 * 1024;
const FILE_SPACE_ID_DOMAIN: &[u8] = b"PANGROVA-META-FILE-SPACE-ID-V17\0";
const PROFILE_INCARNATION_DOMAIN: &[u8] = b"PANGROVA-META-STORAGE-PROFILE-INCARNATION-V17\0";

fn id_text(id: &[u8; 16]) -> String {
    let h = encode_lower(id);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

fn valid_named_text(value: &str, max_chars: usize) -> Result<(), CodecError> {
    if value.is_empty()
        || value.chars().count() > max_chars
        || value.chars().any(|c| c == '\0' || c.is_control())
        || value.chars().all(char::is_whitespace)
    {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn valid_bounded_text(value: &str, max_bytes: usize, allow_empty: bool) -> Result<(), CodecError> {
    if value.len() > max_bytes
        || value.chars().any(|c| c == '\0')
        || (!allow_empty && value.is_empty())
    {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn string(
    p: &mut Vec<u8>,
    value: &str,
    max_bytes: usize,
    allow_empty: bool,
) -> Result<(), CodecError> {
    valid_bounded_text(value, max_bytes, allow_empty)?;
    framed(p, value.as_bytes())
}

fn read_string(
    r: &mut Cursor<'_>,
    max_bytes: usize,
    allow_empty: bool,
) -> Result<String, CodecError> {
    let raw = read_frame(r, max_bytes)?;
    if raw.len() > max_bytes {
        return Err(CodecError::Bounds);
    }
    let value = String::from_utf8(raw).map_err(|_| CodecError::Utf8)?;
    valid_bounded_text(&value, max_bytes, allow_empty)?;
    Ok(value)
}

fn name(p: &mut Vec<u8>, value: &str) -> Result<(), CodecError> {
    valid_named_text(value, MAX_FILE_SPACE_NAME_CHARS)?;
    framed(p, value.as_bytes())
}

fn read_name(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let value = String::from_utf8(read_frame(r, MAX_FILE_SPACE_NAME_CHARS * 4)?)
        .map_err(|_| CodecError::Utf8)?;
    valid_named_text(&value, MAX_FILE_SPACE_NAME_CHARS)?;
    Ok(value)
}

fn flag(p: &mut Vec<u8>, value: bool) {
    p.push(u8::from(value));
}

fn read_flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum FileSpaceType {
    Volume = 1,
    Stage = 2,
}

impl FileSpaceType {
    pub fn as_u8(self) -> u8 {
        self as u8
    }
    pub fn from_u8(value: u8) -> Result<Self, CodecError> {
        match value {
            1 => Ok(Self::Volume),
            2 => Ok(Self::Stage),
            _ => Err(CodecError::Kind),
        }
    }
    pub fn managed_segment(self) -> &'static str {
        match self {
            Self::Volume => "volumes",
            Self::Stage => "stages",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum FileStorageType {
    Local = 1,
    S3 = 2,
    Oss = 3,
    Gcs = 4,
    Adls = 5,
}

impl FileStorageType {
    pub fn as_u8(self) -> u8 {
        self as u8
    }
    pub fn from_u8(value: u8) -> Result<Self, CodecError> {
        match value {
            1 => Ok(Self::Local),
            2 => Ok(Self::S3),
            3 => Ok(Self::Oss),
            4 => Ok(Self::Gcs),
            5 => Ok(Self::Adls),
            _ => Err(CodecError::Kind),
        }
    }
}

pub fn managed_root(space_type: FileSpaceType, id: &[u8; 16]) -> String {
    format!("managed/{}/{}", space_type.managed_segment(), id_text(id))
}

pub fn derived_uuid(domain: &[u8], operation_id: &[u8]) -> [u8; 16] {
    let mut digest = Sha256::new();
    digest.update(domain);
    digest.update(operation_id);
    let raw = digest.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&raw[..16]);
    out[6] = (out[6] & 0x0f) | 0x40;
    out[8] = (out[8] & 0x3f) | 0x80;
    out
}

pub fn file_space_id(operation_id: &[u8]) -> [u8; 16] {
    derived_uuid(FILE_SPACE_ID_DOMAIN, operation_id)
}

pub fn storage_profile_incarnation(operation_id: &[u8]) -> [u8; 16] {
    derived_uuid(PROFILE_INCARNATION_DOMAIN, operation_id)
}

/// Credential-free absolute hierarchical location, kept in the canonical form
/// declared by the original Java `FileSpaceLayout.normalizeLocation` contract.
pub fn require_canonical_location(location: &str) -> Result<(), CodecError> {
    if location.is_empty()
        || location.len() > MAX_FILE_SPACE_LOCATION_BYTES
        || location.chars().any(|c| {
            c == '\0'
                || c == '\\'
                || c == '?'
                || c == '#'
                || c == '@'
                || c.is_whitespace()
                || c.is_control()
        })
    {
        return Err(CodecError::Bounds);
    }
    let Some((scheme, rest)) = location.split_once("://") else {
        return Err(CodecError::Inconsistent);
    };
    let scheme = scheme.to_ascii_lowercase();
    if !matches!(scheme.as_str(), "s3" | "oss" | "gs" | "abfss" | "file") {
        return Err(CodecError::Inconsistent);
    }
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, format!("/{path}")),
        None => (rest, String::new()),
    };
    if scheme == "file" {
        if !authority.is_empty() || path.is_empty() || !path.starts_with('/') {
            return Err(CodecError::Inconsistent);
        }
    } else if authority.is_empty() {
        return Err(CodecError::Inconsistent);
    }
    if !path.is_empty() {
        if !path.starts_with('/') || path.ends_with('/') && !(scheme == "file" && path == "/") {
            return Err(CodecError::Inconsistent);
        }
        for segment in path.split('/') {
            if segment == "." || segment == ".." {
                return Err(CodecError::Inconsistent);
            }
        }
    }
    Ok(())
}

pub fn external_locations_overlap(left: &str, right: &str) -> bool {
    left == right
        || left.starts_with(&format!("{right}/"))
        || right.starts_with(&format!("{left}/"))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileSpaceState {
    pub id: [u8; 16],
    pub space_type: FileSpaceType,
    pub catalog: String,
    pub schema: String,
    pub name: String,
    pub external: bool,
    pub storage_profile: String,
    pub location: String,
    pub managed_root: String,
    pub directory_enabled: bool,
    pub comment: String,
    pub owner: String,
    pub created_at: InstantValue,
    pub updated_at: InstantValue,
}

impl FileSpaceState {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.id == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        valid_named_text(&self.catalog, MAX_FILE_SPACE_NAME_CHARS)?;
        valid_named_text(&self.schema, MAX_FILE_SPACE_NAME_CHARS)?;
        valid_named_text(&self.name, MAX_FILE_SPACE_NAME_CHARS)?;
        valid_named_text(&self.owner, MAX_FILE_SPACE_OWNER_CHARS)?;
        valid_bounded_text(&self.storage_profile, MAX_PROFILE_NAME_CHARS * 4, true)?;
        valid_bounded_text(&self.location, MAX_FILE_SPACE_LOCATION_BYTES, true)?;
        valid_bounded_text(&self.comment, MAX_FILE_SPACE_COMMENT_BYTES, true)?;
        valid_bounded_text(&self.managed_root, 256, true)?;
        if self.space_type != FileSpaceType::Stage && self.directory_enabled {
            return Err(CodecError::Inconsistent);
        }
        if self.external {
            if self.location.is_empty()
                || self.storage_profile.trim().is_empty()
                || !self.managed_root.is_empty()
            {
                return Err(CodecError::Inconsistent);
            }
            require_canonical_location(&self.location)?;
        } else if !self.location.is_empty()
            || self.managed_root != managed_root(self.space_type, &self.id)
        {
            return Err(CodecError::Inconsistent);
        }
        self.created_at.validate()?;
        self.updated_at.validate()?;
        if self.updated_at < self.created_at {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.id);
        p.push(self.space_type.as_u8());
        name(p, &self.catalog)?;
        name(p, &self.schema)?;
        name(p, &self.name)?;
        flag(p, self.external);
        string(p, &self.storage_profile, MAX_PROFILE_NAME_CHARS * 4, true)?;
        string(p, &self.location, MAX_FILE_SPACE_LOCATION_BYTES, true)?;
        string(p, &self.managed_root, 256, true)?;
        flag(p, self.directory_enabled);
        string(p, &self.comment, MAX_FILE_SPACE_COMMENT_BYTES, true)?;
        string(p, &self.owner, MAX_FILE_SPACE_OWNER_CHARS * 4, false)?;
        self.created_at.append(p);
        self.updated_at.append(p);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let id: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
        let space_type = FileSpaceType::from_u8(r.u8()?)?;
        let catalog = read_name(r)?;
        let schema = read_name(r)?;
        let name = read_name(r)?;
        let external = read_flag(r)?;
        let storage_profile = read_string(r, MAX_PROFILE_NAME_CHARS * 4, true)?;
        let location = read_string(r, MAX_FILE_SPACE_LOCATION_BYTES, true)?;
        let managed_root = read_string(r, 256, true)?;
        let directory_enabled = read_flag(r)?;
        let comment = read_string(r, MAX_FILE_SPACE_COMMENT_BYTES, true)?;
        let owner = read_string(r, MAX_FILE_SPACE_OWNER_CHARS * 4, false)?;
        let created_at = InstantValue::read(r)?;
        let updated_at = InstantValue::read(r)?;
        let value = Self {
            id,
            space_type,
            catalog,
            schema,
            name,
            external,
            storage_profile,
            location,
            managed_root,
            directory_enabled,
            comment,
            owner,
            created_at,
            updated_at,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileSpaceNameIndex {
    pub space_type: FileSpaceType,
    pub catalog: String,
    pub schema: String,
    pub name: String,
    pub file_space_id: [u8; 16],
}

impl FileSpaceNameIndex {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.file_space_id == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        valid_named_text(&self.catalog, MAX_FILE_SPACE_NAME_CHARS)?;
        valid_named_text(&self.schema, MAX_FILE_SPACE_NAME_CHARS)?;
        valid_named_text(&self.name, MAX_FILE_SPACE_NAME_CHARS)?;
        Ok(())
    }
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.push(self.space_type.as_u8());
        name(p, &self.catalog)?;
        name(p, &self.schema)?;
        name(p, &self.name)?;
        p.extend(self.file_space_id);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            space_type: FileSpaceType::from_u8(r.u8()?)?,
            catalog: read_name(r)?,
            schema: read_name(r)?,
            name: read_name(r)?,
            file_space_id: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageProfileDefinition {
    pub name: String,
    pub storage_type: FileStorageType,
    pub bucket: String,
    pub prefix: String,
    pub endpoint: String,
    pub region: String,
    pub options: Vec<(String, String)>,
}

fn option<'a>(options: &'a [(String, String)], key: &str) -> Option<&'a str> {
    options
        .iter()
        .find(|(candidate, _)| candidate == key)
        .map(|(_, value)| value.as_str())
}

fn valid_dns_origin(endpoint: &str) -> bool {
    let Some(rest) = endpoint.strip_prefix("https://") else {
        return false;
    };
    if rest.contains('/') || rest.contains('@') || rest.contains('?') || rest.contains('#') {
        return false;
    }
    let (host, port) = match rest.split_once(':') {
        Some((host, port)) => {
            let Ok(parsed) = port.parse::<u32>() else {
                return false;
            };
            if parsed == 0 || parsed > 65535 {
                return false;
            }
            (host, Some(parsed))
        }
        None => (rest, None),
    };
    let _ = port;
    host.len() <= 253
        && host.contains('.')
        && host == host.to_ascii_lowercase()
        && !host.chars().all(|c| c.is_ascii_digit() || c == '.')
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
                && !label.starts_with('-')
                && !label.ends_with('-')
        })
}

impl StorageProfileDefinition {
    pub fn validate(&self) -> Result<(), CodecError> {
        valid_named_text(&self.name, MAX_PROFILE_NAME_CHARS)?;
        valid_bounded_text(&self.bucket, 1024, true)?;
        valid_bounded_text(&self.prefix, 1024, true)?;
        valid_bounded_text(&self.endpoint, 2048, true)?;
        valid_bounded_text(&self.region, 255, true)?;
        if self.options.len() > MAX_PROFILE_OPTIONS {
            return Err(CodecError::Bounds);
        }
        for windows in self.options.windows(2) {
            if windows[0].0 >= windows[1].0 {
                return Err(CodecError::Bounds);
            }
        }
        for (key, value) in &self.options {
            if key.is_empty()
                || key.len() > MAX_PROFILE_OPTION_KEY_BYTES
                || key.chars().any(|c| c == '\0' || c.is_control())
                || value.len() > MAX_PROFILE_OPTION_VALUE_BYTES
                || value.chars().any(|c| c == '\0')
            {
                return Err(CodecError::Bounds);
            }
        }
        if let Some(value) = option(&self.options, "path-style-access") {
            if value != "true" && value != "false" {
                return Err(CodecError::Inconsistent);
            }
        }
        let path_style = option(&self.options, "path-style-access") == Some("true");
        if let Some(mode) = option(&self.options, "addressing-mode") {
            if !matches!(mode, "virtual-hosted" | "path-style" | "cname")
                || (mode == "path-style") != path_style
                || mode == "cname" && self.storage_type != FileStorageType::Oss
                || mode == "cname" && !valid_dns_origin(&self.endpoint)
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if let Some(owner) = option(&self.options, "expected-bucket-owner") {
            if self.storage_type != FileStorageType::S3
                || owner.len() != 12
                || !owner.chars().all(|c| c.is_ascii_digit())
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if let Some(mode) = option(&self.options, "artifact-write-mode") {
            if mode != "verified-multipart-v1" {
                return Err(CodecError::Inconsistent);
            }
            let algorithm = option(&self.options, "sse-type").unwrap_or("");
            let key = option(&self.options, "sse-kms-key-id").unwrap_or("");
            let provider_kms = match self.storage_type {
                FileStorageType::S3 => algorithm == "aws:kms",
                FileStorageType::Oss => algorithm == "KMS",
                _ => return Err(CodecError::Inconsistent),
            };
            let valid_encryption = if algorithm == "AES256" {
                key.is_empty()
            } else {
                provider_kms && !key.trim().is_empty()
            };
            if self.storage_type == FileStorageType::S3
                && option(&self.options, "expected-bucket-owner").is_none()
                || !valid_encryption
                || key.len() > MAX_PROFILE_OPTION_VALUE_BYTES
                || key.chars().any(|c| c.is_whitespace() || c.is_control())
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }

    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        name(p, &self.name)?;
        p.push(self.storage_type.as_u8());
        string(p, &self.bucket, 1024, true)?;
        string(p, &self.prefix, 1024, true)?;
        string(p, &self.endpoint, 2048, true)?;
        string(p, &self.region, 255, true)?;
        p.extend((self.options.len() as u16).to_be_bytes());
        for (key, value) in &self.options {
            string(p, key, MAX_PROFILE_OPTION_KEY_BYTES, false)?;
            string(p, value, MAX_PROFILE_OPTION_VALUE_BYTES, true)?;
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let name = read_name(r)?;
        let storage_type = FileStorageType::from_u8(r.u8()?)?;
        let bucket = read_string(r, 1024, true)?;
        let prefix = read_string(r, 1024, true)?;
        let endpoint = read_string(r, 2048, true)?;
        let region = read_string(r, 255, true)?;
        let count = usize::from(r.u16()?);
        if count > MAX_PROFILE_OPTIONS {
            return Err(CodecError::Bounds);
        }
        let mut options = Vec::with_capacity(count);
        for _ in 0..count {
            options.push((
                read_string(r, MAX_PROFILE_OPTION_KEY_BYTES, false)?,
                read_string(r, MAX_PROFILE_OPTION_VALUE_BYTES, true)?,
            ));
        }
        let value = Self {
            name,
            storage_type,
            bucket,
            prefix,
            endpoint,
            region,
            options,
        };
        value.validate()?;
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageProfileState {
    pub definition: StorageProfileDefinition,
    pub incarnation_id: [u8; 16],
    pub revision: u64,
}

impl StorageProfileState {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.definition.validate()?;
        if self.incarnation_id == [0; 16] || self.revision == 0 || self.revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.definition.append(p)?;
        p.extend(self.incarnation_id);
        p.extend(self.revision.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let definition = StorageProfileDefinition::read(r)?;
        let incarnation_id: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
        let revision = r.u64()?;
        let value = Self {
            definition,
            incarnation_id,
            revision,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageProfileCurrentIndex {
    pub name: String,
    pub incarnation_id: [u8; 16],
    pub revision: u64,
}

impl StorageProfileCurrentIndex {
    pub fn validate(&self) -> Result<(), CodecError> {
        valid_named_text(&self.name, MAX_PROFILE_NAME_CHARS)?;
        if self.incarnation_id == [0; 16] || self.revision == 0 || self.revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        name(p, &self.name)?;
        p.extend(self.incarnation_id);
        p.extend(self.revision.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            name: read_name(r)?,
            incarnation_id: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            revision: r.u64()?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FileSpaceMutation {
    SetStorageProfile(String),
    SetLocation(String),
    SetDirectoryEnabled(bool),
    SetComment(String),
    SetOwner(String),
}

impl FileSpaceMutation {
    pub fn tag(&self) -> u8 {
        match self {
            Self::SetStorageProfile(_) => 1,
            Self::SetLocation(_) => 2,
            Self::SetDirectoryEnabled(_) => 3,
            Self::SetComment(_) => 4,
            Self::SetOwner(_) => 5,
        }
    }
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.tag());
        match self {
            Self::SetStorageProfile(value) => {
                valid_named_text(value, MAX_PROFILE_NAME_CHARS)?;
                framed(p, value.as_bytes())?;
            }
            Self::SetLocation(value) => string(p, value, MAX_FILE_SPACE_LOCATION_BYTES, false)?,
            Self::SetDirectoryEnabled(value) => flag(p, *value),
            Self::SetComment(value) => string(p, value, MAX_FILE_SPACE_COMMENT_BYTES, true)?,
            Self::SetOwner(value) => {
                valid_named_text(value, MAX_FILE_SPACE_OWNER_CHARS)?;
                framed(p, value.as_bytes())?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = match r.u8()? {
            1 => {
                let value = String::from_utf8(read_frame(r, MAX_FILE_SPACE_NAME_CHARS * 4)?)
                    .map_err(|_| CodecError::Utf8)?;
                valid_named_text(&value, MAX_FILE_SPACE_NAME_CHARS)?;
                Self::SetStorageProfile(value)
            }
            2 => Self::SetLocation(read_string(r, MAX_FILE_SPACE_LOCATION_BYTES, false)?),
            3 => Self::SetDirectoryEnabled(read_flag(r)?),
            4 => Self::SetComment(read_string(r, MAX_FILE_SPACE_COMMENT_BYTES, true)?),
            5 => {
                let value = String::from_utf8(read_frame(r, MAX_FILE_SPACE_OWNER_CHARS * 4)?)
                    .map_err(|_| CodecError::Utf8)?;
                valid_named_text(&value, MAX_FILE_SPACE_OWNER_CHARS)?;
                Self::SetOwner(value)
            }
            _ => return Err(CodecError::Kind),
        };
        if value.tag() == 0 {
            return Err(CodecError::Kind);
        }
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FileSpaceAction {
    Create {
        space_type: FileSpaceType,
        catalog: String,
        schema: String,
        name: String,
        external: bool,
        storage_profile: String,
        location: String,
        directory_enabled: bool,
        comment: String,
        owner: String,
        if_not_exists: bool,
    },
    Alter {
        space_type: FileSpaceType,
        catalog: String,
        schema: String,
        name: String,
        mutation: FileSpaceMutation,
    },
    Rename {
        space_type: FileSpaceType,
        catalog: String,
        schema: String,
        name: String,
        new_name: String,
    },
    Drop {
        space_type: FileSpaceType,
        catalog: String,
        schema: String,
        name: String,
        if_exists: bool,
    },
}

impl FileSpaceAction {
    pub fn tag(&self) -> u8 {
        match self {
            Self::Create { .. } => 1,
            Self::Alter { .. } => 2,
            Self::Rename { .. } => 3,
            Self::Drop { .. } => 4,
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.tag());
        match self {
            Self::Create {
                space_type,
                catalog,
                schema,
                name: space_name,
                external,
                storage_profile,
                location,
                directory_enabled,
                comment,
                owner,
                if_not_exists,
            } => {
                p.push(space_type.as_u8());
                name(p, catalog)?;
                name(p, schema)?;
                name(p, space_name)?;
                flag(p, *external);
                string(p, storage_profile, MAX_PROFILE_NAME_CHARS * 4, true)?;
                string(p, location, MAX_FILE_SPACE_LOCATION_BYTES, true)?;
                flag(p, *directory_enabled);
                string(p, comment, MAX_FILE_SPACE_COMMENT_BYTES, true)?;
                string(p, owner, MAX_FILE_SPACE_OWNER_CHARS * 4, false)?;
                flag(p, *if_not_exists);
            }
            Self::Alter {
                space_type,
                catalog,
                schema,
                name: space_name,
                mutation,
            } => {
                p.push(space_type.as_u8());
                name(p, catalog)?;
                name(p, schema)?;
                name(p, space_name)?;
                mutation.append(p)?;
            }
            Self::Rename {
                space_type,
                catalog,
                schema,
                name: space_name,
                new_name,
            } => {
                p.push(space_type.as_u8());
                name(p, catalog)?;
                name(p, schema)?;
                name(p, space_name)?;
                name(p, new_name)?;
            }
            Self::Drop {
                space_type,
                catalog,
                schema,
                name: space_name,
                if_exists,
            } => {
                p.push(space_type.as_u8());
                name(p, catalog)?;
                name(p, schema)?;
                name(p, space_name)?;
                flag(p, *if_exists);
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = match r.u8()? {
            1 => {
                let space_type = FileSpaceType::from_u8(r.u8()?)?;
                let catalog = read_name(r)?;
                let schema = read_name(r)?;
                let name = read_name(r)?;
                let external = read_flag(r)?;
                let storage_profile = read_string(r, MAX_PROFILE_NAME_CHARS * 4, true)?;
                let location = read_string(r, MAX_FILE_SPACE_LOCATION_BYTES, true)?;
                let directory_enabled = read_flag(r)?;
                let comment = read_string(r, MAX_FILE_SPACE_COMMENT_BYTES, true)?;
                let owner = read_string(r, MAX_FILE_SPACE_OWNER_CHARS * 4, false)?;
                let if_not_exists = read_flag(r)?;
                Self::Create {
                    space_type,
                    catalog,
                    schema,
                    name,
                    external,
                    storage_profile,
                    location,
                    directory_enabled,
                    comment,
                    owner,
                    if_not_exists,
                }
            }
            2 => Self::Alter {
                space_type: FileSpaceType::from_u8(r.u8()?)?,
                catalog: read_name(r)?,
                schema: read_name(r)?,
                name: read_name(r)?,
                mutation: FileSpaceMutation::read(r)?,
            },
            3 => Self::Rename {
                space_type: FileSpaceType::from_u8(r.u8()?)?,
                catalog: read_name(r)?,
                schema: read_name(r)?,
                name: read_name(r)?,
                new_name: read_name(r)?,
            },
            4 => Self::Drop {
                space_type: FileSpaceType::from_u8(r.u8()?)?,
                catalog: read_name(r)?,
                schema: read_name(r)?,
                name: read_name(r)?,
                if_exists: read_flag(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileSpaceIntent {
    pub coordinator_certificate_sha256: [u8; 32],
    pub coordinator_enrollment_revision: u64,
    pub coordinator_id: String,
    pub coordinator_incarnation: String,
    pub action: FileSpaceAction,
}

impl FileSpaceIntent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.coordinator_certificate_sha256 == [0; 32]
            || self.coordinator_enrollment_revision == 0
            || self.coordinator_enrollment_revision > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        valid_named_text(&self.coordinator_id, MAX_COORDINATOR_TEXT)?;
        valid_named_text(&self.coordinator_incarnation, MAX_COORDINATOR_TEXT)?;
        p.extend(self.coordinator_certificate_sha256);
        p.extend(self.coordinator_enrollment_revision.to_be_bytes());
        string(p, &self.coordinator_id, MAX_COORDINATOR_TEXT * 4, false)?;
        string(
            p,
            &self.coordinator_incarnation,
            MAX_COORDINATOR_TEXT * 4,
            false,
        )?;
        self.action.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            coordinator_certificate_sha256: r
                .take(32)?
                .try_into()
                .map_err(|_| CodecError::Truncated)?,
            coordinator_enrollment_revision: r.u64()?,
            coordinator_id: read_string(r, MAX_COORDINATOR_TEXT * 4, false)?,
            coordinator_incarnation: read_string(r, MAX_COORDINATOR_TEXT * 4, false)?,
            action: FileSpaceAction::read(r)?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
    pub fn encode_body(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn decode_body(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(bytes);
        let value = Self::read(&mut r)?;
        r.finish()?;
        if value.encode_body()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StorageProfileAction {
    CreateIfAbsent(StorageProfileDefinition),
    Unregister { name: String },
}

impl StorageProfileAction {
    pub fn tag(&self) -> u8 {
        match self {
            Self::CreateIfAbsent(_) => 1,
            Self::Unregister { .. } => 2,
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.tag());
        match self {
            Self::CreateIfAbsent(profile) => profile.append(p)?,
            Self::Unregister { name: profile_name } => name(p, profile_name)?,
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = match r.u8()? {
            1 => Self::CreateIfAbsent(StorageProfileDefinition::read(r)?),
            2 => Self::Unregister {
                name: read_name(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageProfileIntent {
    pub coordinator_certificate_sha256: [u8; 32],
    pub coordinator_enrollment_revision: u64,
    pub coordinator_id: String,
    pub coordinator_incarnation: String,
    pub action: StorageProfileAction,
}

impl StorageProfileIntent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.coordinator_certificate_sha256 == [0; 32]
            || self.coordinator_enrollment_revision == 0
            || self.coordinator_enrollment_revision > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        valid_named_text(&self.coordinator_id, MAX_COORDINATOR_TEXT)?;
        valid_named_text(&self.coordinator_incarnation, MAX_COORDINATOR_TEXT)?;
        p.extend(self.coordinator_certificate_sha256);
        p.extend(self.coordinator_enrollment_revision.to_be_bytes());
        string(p, &self.coordinator_id, MAX_COORDINATOR_TEXT * 4, false)?;
        string(
            p,
            &self.coordinator_incarnation,
            MAX_COORDINATOR_TEXT * 4,
            false,
        )?;
        self.action.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            coordinator_certificate_sha256: r
                .take(32)?
                .try_into()
                .map_err(|_| CodecError::Truncated)?,
            coordinator_enrollment_revision: r.u64()?,
            coordinator_id: read_string(r, MAX_COORDINATOR_TEXT * 4, false)?,
            coordinator_incarnation: read_string(r, MAX_COORDINATOR_TEXT * 4, false)?,
            action: StorageProfileAction::read(r)?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
    pub fn encode_body(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn decode_body(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(bytes);
        let value = Self::read(&mut r)?;
        r.finish()?;
        if value.encode_body()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
}

pub(crate) const FILE_REGISTRY_TAG: u8 = 70;

fn registry_key(generation: u64, identity: &[u8]) -> Result<Vec<u8>, CodecError> {
    let mut p = file_registry_prefix(generation)?;
    framed(&mut p, identity)?;
    Ok(p)
}

pub fn file_registry_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(generation)?;
    p.extend([FILE_REGISTRY_TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(p)
}

pub fn file_space_key(generation: u64, id: &[u8; 16]) -> Result<Vec<u8>, CodecError> {
    if id == &[0; 16] {
        return Err(CodecError::Inconsistent);
    }
    let mut identity = vec![1];
    identity.extend(id);
    registry_key(generation, &identity)
}

pub fn file_space_name_key(
    generation: u64,
    space_type: FileSpaceType,
    catalog: &str,
    schema: &str,
    name_text: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut identity = vec![2, space_type.as_u8()];
    for value in [catalog, schema, name_text] {
        valid_named_text(value, MAX_FILE_SPACE_NAME_CHARS)?;
        framed(&mut identity, value.as_bytes())?;
    }
    registry_key(generation, &identity)
}

pub fn storage_profile_key(
    generation: u64,
    name_text: &str,
    incarnation_id: &[u8; 16],
    revision: u64,
) -> Result<Vec<u8>, CodecError> {
    valid_named_text(name_text, MAX_PROFILE_NAME_CHARS)?;
    if incarnation_id == &[0; 16] || revision == 0 || revision > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    let mut identity = vec![3];
    framed(&mut identity, name_text.as_bytes())?;
    identity.extend(incarnation_id);
    identity.extend(revision.to_be_bytes());
    registry_key(generation, &identity)
}

pub fn storage_profile_current_key(
    generation: u64,
    name_text: &str,
) -> Result<Vec<u8>, CodecError> {
    valid_named_text(name_text, MAX_PROFILE_NAME_CHARS)?;
    let mut identity = vec![4];
    framed(&mut identity, name_text.as_bytes())?;
    registry_key(generation, &identity)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FileRegistryQuery {
    FileSpaceById {
        file_space_id: [u8; 16],
    },
    FileSpaceByName {
        space_type: FileSpaceType,
        catalog: String,
        schema: String,
        name: String,
    },
    ListFileSpaces {
        space_type: FileSpaceType,
        catalog: Option<String>,
        schema: Option<String>,
    },
    StorageProfileCurrent {
        name: String,
    },
    StorageProfileRevision {
        name: String,
        incarnation_id: [u8; 16],
        revision: u64,
    },
    ListStorageProfiles,
    StageImport(Box<import::Query>),
    StageWork(Box<import::Work>),
    ExternalRegistration(Box<crate::source::external::Query>),
    ExternalSnapshots {
        tenant: String,
        principal: String,
        dataset: String,
        version: Option<u64>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FileRegistryObservation {
    RetainedStage(Box<import::retained::Root>, [u8; 32]),
    FileSpace(Option<FileSpaceState>),
    FileSpaces(Vec<FileSpaceState>),
    StorageProfile(Option<StorageProfileState>),
    StorageProfiles(Vec<StorageProfileState>),
    StageImport(import::Observation),
    Directory(Box<import::directory::Published>, [u8;32], Vec<Vec<u8>>),
    CopySource(Box<import::CopyRow>, [u8;32], InstantValue),
    StageDiscovery(u64, Box<import::Job>),
    StageExact(u64, u16, Vec<u8>),
    StageOwned(u64, Box<import::Job>, Vec<import::CopyEntry>, Option<import::Child>, Vec<u8>, bool, u64, Option<[u8; 32]>),
    StageProgress(u64, Box<import::Job>, Vec<(u16, Option<[u8; 32]>)>),
    Preparation(u64, Box<import::Job>, Vec<u8>, Vec<u8>),
    StageCandidate(u64,Option<u16>),
    StageWork(import::Page),
    StageBase(Box<import::Capture>, u64),
    ExternalRegistration(Option<Box<crate::source::external::Observation>>),
    ExternalSnapshots(Vec<declaration::SnapshotRegistration>),
}

pub fn validate_file_space_outcome(
    action: u8,
    space: &Option<Box<FileSpaceState>>,
    changed: bool,
) -> Result<(), CodecError> {
    match action {
        1 | 2 | 3 => {
            let state = space.as_deref().ok_or(CodecError::Inconsistent)?;
            state.validate()?;
            if action != 1 && !changed {
                return Err(CodecError::Inconsistent);
            }
            Ok(())
        }
        4 => {
            if changed != space.is_some() {
                return Err(CodecError::Inconsistent);
            }
            if let Some(state) = space {
                state.validate()?;
            }
            Ok(())
        }
        _ => Err(CodecError::Kind),
    }
}

pub fn validate_storage_profile_outcome(
    action: u8,
    profile: &Option<Box<StorageProfileState>>,
    changed: bool,
) -> Result<(), CodecError> {
    match action {
        1 => {
            let state = profile.as_deref().ok_or(CodecError::Inconsistent)?;
            state.validate()?;
            Ok(())
        }
        2 => {
            if changed != profile.is_some() {
                return Err(CodecError::Inconsistent);
            }
            if let Some(state) = profile {
                state.validate()?;
            }
            Ok(())
        }
        _ => Err(CodecError::Kind),
    }
}

pub fn require_file_space_outcome(
    intent: &FileSpaceAction,
    action: u8,
    space: Option<&FileSpaceState>,
    changed: bool,
) -> Result<(), CodecError> {
    if intent.tag() != action {
        return Err(CodecError::Inconsistent);
    }
    let Some(state) = space else {
        return match intent {
            FileSpaceAction::Drop {
                if_exists: true, ..
            } if !changed => Ok(()),
            _ => Err(CodecError::Inconsistent),
        };
    };
    state.validate()?;
    let matches_key = |space_type: FileSpaceType, catalog: &str, schema: &str, name: &str| {
        state.space_type == space_type
            && state.catalog == catalog
            && state.schema == schema
            && state.name == name
    };
    match intent {
        FileSpaceAction::Create {
            space_type,
            catalog,
            schema,
            name,
            ..
        } => {
            if !matches_key(*space_type, catalog, schema, name) {
                return Err(CodecError::Inconsistent);
            }
            Ok(())
        }
        FileSpaceAction::Alter {
            space_type,
            catalog,
            schema,
            name,
            ..
        } => {
            if !changed || !matches_key(*space_type, catalog, schema, name) {
                return Err(CodecError::Inconsistent);
            }
            Ok(())
        }
        FileSpaceAction::Rename {
            space_type,
            catalog,
            schema,
            new_name,
            ..
        } => {
            if !changed || !matches_key(*space_type, catalog, schema, new_name) {
                return Err(CodecError::Inconsistent);
            }
            Ok(())
        }
        FileSpaceAction::Drop {
            space_type,
            catalog,
            schema,
            name,
            ..
        } => {
            if changed && matches_key(*space_type, catalog, schema, name) {
                Ok(())
            } else {
                Err(CodecError::Inconsistent)
            }
        }
    }
}

pub fn require_storage_profile_outcome(
    intent: &StorageProfileAction,
    action: u8,
    profile: Option<&StorageProfileState>,
    changed: bool,
) -> Result<(), CodecError> {
    if intent.tag() != action {
        return Err(CodecError::Inconsistent);
    }
    match intent {
        StorageProfileAction::CreateIfAbsent(definition) => {
            let state = profile.ok_or(CodecError::Inconsistent)?;
            state.validate()?;
            if state.definition.name != definition.name {
                return Err(CodecError::Inconsistent);
            }
            if changed && (state.definition != *definition || state.revision != 1) {
                return Err(CodecError::Inconsistent);
            }
            Ok(())
        }
        StorageProfileAction::Unregister { name } => match profile {
            None if !changed => Ok(()),
            Some(state) if changed => {
                state.validate()?;
                if state.definition.name != *name {
                    return Err(CodecError::Inconsistent);
                }
                Ok(())
            }
            _ => Err(CodecError::Inconsistent),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instant(second: i64) -> InstantValue {
        InstantValue {
            epoch_second: second,
            nano: 0,
        }
    }

    fn space(space_type: FileSpaceType, external: bool) -> FileSpaceState {
        let id = file_space_id(b"create-op");
        FileSpaceState {
            id,
            space_type,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "stage".into(),
            external,
            storage_profile: if external {
                "media".into()
            } else {
                String::new()
            },
            location: if external {
                "s3://bucket/prefix".into()
            } else {
                String::new()
            },
            managed_root: if external {
                String::new()
            } else {
                managed_root(space_type, &id)
            },
            directory_enabled: space_type == FileSpaceType::Stage,
            comment: "original".into(),
            owner: "writer".into(),
            created_at: instant(10),
            updated_at: instant(10),
        }
    }

    #[test]
    fn file_space_and_profile_canonical_roundtrip_and_bounds() {
        let managed = space(FileSpaceType::Stage, false);
        let mut encoded = Vec::new();
        managed.append(&mut encoded).unwrap();
        assert_eq!(
            FileSpaceState::read(&mut Cursor::new(&encoded)).unwrap(),
            managed
        );
        let external = space(FileSpaceType::Volume, true);
        let mut encoded = Vec::new();
        external.append(&mut encoded).unwrap();
        assert_eq!(
            FileSpaceState::read(&mut Cursor::new(&encoded)).unwrap(),
            external
        );
        let mut invalid = managed.clone();
        invalid.managed_root = "managed/stages/other".into();
        assert!(invalid.validate().is_err());
        let mut invalid = managed.clone();
        invalid.directory_enabled = true;
        invalid.space_type = FileSpaceType::Volume;
        assert!(invalid.validate().is_err());
        assert!(require_canonical_location("s3://bucket/prefix/").is_err());
        assert!(require_canonical_location("s3://bucket/prefix/../x").is_err());
        assert!(require_canonical_location("s3://user:pass@bucket/prefix").is_err());
        assert!(require_canonical_location("file:///tmp/root").is_ok());
        assert!(external_locations_overlap("s3://b/a", "s3://b/a/c"));
        assert!(!external_locations_overlap("s3://b/a", "s3://b/ab"));

        let profile = StorageProfileDefinition {
            name: "media".into(),
            storage_type: FileStorageType::S3,
            bucket: "bucket".into(),
            prefix: "prefix".into(),
            endpoint: "https://s3.example".into(),
            region: "us".into(),
            options: vec![
                ("expected-bucket-owner".into(), "123456789012".into()),
                ("path-style-access".into(), "false".into()),
            ],
        };
        let mut encoded = Vec::new();
        profile.append(&mut encoded).unwrap();
        assert_eq!(
            StorageProfileDefinition::read(&mut Cursor::new(&encoded)).unwrap(),
            profile
        );
        let mut unsorted = profile.clone();
        unsorted.options.reverse();
        assert!(unsorted.validate().is_err());
        let mut bad_owner = profile.clone();
        bad_owner.options = vec![("expected-bucket-owner".into(), "123".into())];
        assert!(bad_owner.validate().is_err());
        let state = StorageProfileState {
            definition: profile,
            incarnation_id: storage_profile_incarnation(b"profile-op"),
            revision: 1,
        };
        let mut encoded = Vec::new();
        state.append(&mut encoded).unwrap();
        assert_eq!(
            StorageProfileState::read(&mut Cursor::new(&encoded)).unwrap(),
            state
        );
        verify_registry_snapshot_keys(managed, state);
    }

    fn verify_registry_snapshot_keys(space: FileSpaceState, profile: StorageProfileState) {
        use crate::{
            source::publication::SourceCell,
            state::{validate_relative_record, RelativeValue},
        };

        let name = FileSpaceNameIndex {
            space_type: space.space_type,
            catalog: space.catalog.clone(),
            schema: space.schema.clone(),
            name: space.name.clone(),
            file_space_id: space.id,
        };
        let current = StorageProfileCurrentIndex {
            name: profile.definition.name.clone(),
            incarnation_id: profile.incarnation_id,
            revision: profile.revision,
        };
        for cell in [
            SourceCell::FileSpace(Box::new(space)),
            SourceCell::FileSpaceName(Box::new(name)),
            SourceCell::StorageProfile(Box::new(profile)),
            SourceCell::StorageProfileCurrent(Box::new(current)),
        ] {
            let key = cell.key(2).unwrap();
            let raw = cell.encode(3).unwrap();
            let relative = key
                .strip_prefix(generation_prefix(2).unwrap().as_slice())
                .unwrap();
            let decoded = validate_relative_record(false, relative, &raw, 4096, 8).unwrap();
            assert!(matches!(decoded.value, RelativeValue::SourceAuthority(_)));
            assert_eq!(decoded.revision, 3);
            assert!(validate_relative_record(true, relative, &raw, 4096, 8).is_err());
            let mut root = relative.to_vec();
            root[0] = 34;
            assert!(validate_relative_record(false, &root, &raw, 4096, 8).is_err());
        }
    }

    #[test]
    fn intent_body_roundtrip_and_derived_ids_are_stable() {
        let id = file_space_id(b"op-1");
        assert_eq!(id, file_space_id(b"op-1"));
        assert_ne!(id, file_space_id(b"op-2"));
        let intent = FileSpaceIntent {
            coordinator_certificate_sha256: [3; 32],
            coordinator_enrollment_revision: 2,
            coordinator_id: "coord".into(),
            coordinator_incarnation: "inc".into(),
            action: FileSpaceAction::Create {
                space_type: FileSpaceType::Volume,
                catalog: "lake".into(),
                schema: "raw".into(),
                name: "v".into(),
                external: false,
                storage_profile: String::new(),
                location: String::new(),
                directory_enabled: false,
                comment: String::new(),
                owner: "writer".into(),
                if_not_exists: false,
            },
        };
        let body = intent.encode_body().unwrap();
        assert_eq!(FileSpaceIntent::decode_body(&body).unwrap(), intent);
        assert!(FileSpaceIntent::decode_body(&[body.as_slice(), &[0]].concat()).is_err());
        let profile = StorageProfileIntent {
            coordinator_certificate_sha256: [3; 32],
            coordinator_enrollment_revision: 2,
            coordinator_id: "coord".into(),
            coordinator_incarnation: "inc".into(),
            action: StorageProfileAction::Unregister {
                name: "media".into(),
            },
        };
        let body = profile.encode_body().unwrap();
        assert_eq!(StorageProfileIntent::decode_body(&body).unwrap(), profile);
    }

    #[test]
    fn canonical_typed_command_roundtrips_file_space_and_storage_profile() {
        let route = crate::command::MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let registry_scope = crate::source::transport::registry_scope(
            &crate::root::directory::RootActorRole::Coordinator,
        )
        .unwrap();
        let actor = crate::source::transport::SourceTransportActor {
            certificate_sha256: [3; 32],
            enrollment_revision: 2,
            enrollment_sha256: [2; 32],
            permanent_process_sha256: [3; 32],
            root_route: crate::command::MetaScopeRoute {
                scope_id: crate::root::directory::ROOT_DIRECTORY_SCOPE.to_vec(),
                ..route.clone()
            },
            registry_route: crate::command::MetaScopeRoute {
                scope_id: registry_scope.to_vec(),
                ..route.clone()
            },
        };
        let file = FileSpaceIntent {
            coordinator_certificate_sha256: [3; 32],
            coordinator_enrollment_revision: 2,
            coordinator_id: "coord".into(),
            coordinator_incarnation: "inc".into(),
            action: FileSpaceAction::Create {
                space_type: FileSpaceType::Stage,
                catalog: "lake".into(),
                schema: "raw".into(),
                name: "events".into(),
                external: false,
                storage_profile: String::new(),
                location: String::new(),
                directory_enabled: true,
                comment: String::new(),
                owner: "writer".into(),
                if_not_exists: false,
            },
        };
        let profile = StorageProfileIntent {
            coordinator_certificate_sha256: [3; 32],
            coordinator_enrollment_revision: 2,
            coordinator_id: "coord".into(),
            coordinator_incarnation: "inc".into(),
            action: StorageProfileAction::Unregister {
                name: "media".into(),
            },
        };
        for intent in [
            crate::source::publication::SourceIntent::FileSpace(Box::new(file)),
            crate::source::publication::SourceIntent::StorageProfile(Box::new(profile)),
            crate::source::publication::SourceIntent::DeclareSnapshot(Box::new(
                declaration::DeclareSnapshotIntent {
                    coordinator_certificate_sha256: [3; 32],
                    coordinator_enrollment_revision: 2,
                    coordinator_id: "coord".into(),
                    coordinator_incarnation: "inc".into(),
                    principal: "producer".into(),
                    snapshot: declaration::ExternalSnapshot {
                        tenant: "t".into(),
                        dataset_uri: "s3://bucket/dataset".into(),
                        version: 1,
                        manifest_path: "manifest".into(),
                        manifest_sha256: [2; 32],
                        schema_sha256: [3; 32],
                    },
                },
            )),
        ] {
            let mut command = crate::source::publication::SourceAuthorityCommand {
                transport_actor: actor.clone(),
                route: route.clone(),
                operation_id: b"op-1".to_vec(),
                absolute_deadline: instant(100),
                intent,
                intent_sha256: [0; 32],
                observed_at: instant(50),
                activation_version: 1,
                archive_evidence: None,
            };
            command.intent_sha256 = command.digest().unwrap();
            let typed = crate::command::TypedCommand::SourceAuthority(command);
            let encoded = typed.encode_payload(65536).unwrap();
            assert_eq!(
                crate::command::TypedCommand::decode_payload(
                    &encoded,
                    typed.required_features(),
                    1,
                    65536
                )
                .unwrap(),
                typed
            );
        }
    }

    #[test]
    fn canonical_intent_body_golden_vectors_match_java_client() {
        let actor = || ([0x11u8; 32], 3u64, "coord".to_string(), "inc".to_string());
        let (certificate, revision, coordinator_id, coordinator_incarnation) = actor();
        let file = FileSpaceIntent {
            coordinator_certificate_sha256: certificate,
            coordinator_enrollment_revision: revision,
            coordinator_id: coordinator_id.clone(),
            coordinator_incarnation: coordinator_incarnation.clone(),
            action: FileSpaceAction::Create {
                space_type: FileSpaceType::Stage,
                catalog: "lake".into(),
                schema: "raw".into(),
                name: "events".into(),
                external: false,
                storage_profile: String::new(),
                location: String::new(),
                directory_enabled: true,
                comment: "first".into(),
                owner: "writer".into(),
                if_not_exists: false,
            },
        };
        assert_eq!(
            encode_lower(&file.encode_body().unwrap()),
            "111111111111111111111111111111111111111111111111111111111111111100000000000000030005636f6f72640003696e63010200046c616b65000372617700066576656e747300000000000100056669727374000677726974657200"
        );
        let profile = StorageProfileIntent {
            coordinator_certificate_sha256: certificate,
            coordinator_enrollment_revision: revision,
            coordinator_id,
            coordinator_incarnation,
            action: StorageProfileAction::CreateIfAbsent(StorageProfileDefinition {
                name: "media".into(),
                storage_type: FileStorageType::S3,
                bucket: "bucket".into(),
                prefix: "prefix".into(),
                endpoint: "https://s3.example".into(),
                region: "us-east-1".into(),
                options: vec![
                    ("expected-bucket-owner".into(), "123456789012".into()),
                    ("path-style-access".into(), "false".into()),
                ],
            }),
        };
        assert_eq!(
            encode_lower(&profile.encode_body().unwrap()),
            "111111111111111111111111111111111111111111111111111111111111111100000000000000030005636f6f72640003696e630100056d656469610200066275636b65740006707265666978001268747470733a2f2f73332e6578616d706c65000975732d656173742d310002001565787065637465642d6275636b65742d6f776e6572000c3132333435363738393031320011706174682d7374796c652d616363657373000566616c7365"
        );
    }

    #[test]
    fn registry_keys_are_scoped_and_distinct_per_identity() {
        let a = file_space_name_key(1, FileSpaceType::Stage, "lake", "raw", "events").unwrap();
        let b = file_space_name_key(1, FileSpaceType::Volume, "lake", "raw", "events").unwrap();
        assert_ne!(a, b);
        let prefix = file_registry_prefix(1).unwrap();
        assert!(a.starts_with(&prefix));
        let id = file_space_id(b"x");
        let key = file_space_key(1, &id).unwrap();
        assert!(key.starts_with(&prefix));
        assert_ne!(key, a);
    }
}
