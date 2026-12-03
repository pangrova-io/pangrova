//! Explicit V2 identity for a validated modern Lance Arrow schema.
//!
//! V1 is a different, already persisted metadata-free physical fingerprint.
//! Never substitute this identity in a V1 catalog, split, or write receipt.
//! The V2 codec uses the pinned official Arrow IPC 58.4.0 schema writer rather
//! than a second owned type encoder. It preserves table, field, nested field,
//! and extension metadata. The writer sorts metadata keys and assigns
//! dictionary IDs in schema traversal order. Exact Lance field IDs, file
//! carriers, and object revisions remain governed by the manifest identity and
//! accepted inventory, not by this Arrow schema identity.
//!
//! This module is linked by the independent modern SDK cohort. The pinned
//! production 0.20 SDK does not yet admit V2 identities or semantic Blob reads.
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use arrow_schema::Schema;
use sha2::{Digest, Sha256};

// The bytes and encoding are versioned together. Never change them in place.
const DOMAIN: &[u8] = b"pangrova.lance.semantic-schema.v2\0";

/// A V2 digest is deliberately not interchangeable with a historical V1 digest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SemanticSchemaIdentity([u8; 32]);

impl SemanticSchemaIdentity {
    /// Compute the identity of an already validated, bounded Arrow schema.
    /// This is an identity codec, not a format-admission or ownership check.
    pub(crate) fn from_arrow(schema: &Schema) -> Self {
        let message = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
            schema,
            &mut DictionaryTracker::new(false),
            &IpcWriteOptions::default(),
        );
        let mut digest = Sha256::new();
        digest.update(DOMAIN);
        digest.update(&message.ipc_message);
        Self(digest.finalize().into())
    }

    /// Decode bytes only after the enclosing authority explicitly declares V2.
    pub(crate) fn from_digest(digest: [u8; 32]) -> Self {
        Self(digest)
    }

    pub(crate) fn digest(self) -> [u8; 32] {
        self.0
    }

    pub(crate) fn matches(self, schema: &Schema) -> bool {
        self == Self::from_arrow(schema)
    }
}
